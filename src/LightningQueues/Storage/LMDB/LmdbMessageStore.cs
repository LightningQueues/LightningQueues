using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using LightningDB;
using LightningQueues.Serialization;
using LightningQueues.Serialization.V2;

namespace LightningQueues.Storage.LMDB;

public class LmdbMessageStore : IMessageStore
{
    private const string OutgoingQueue = "outgoing";
    private const int MaxPooledReadTransactions = 8;
    private const int Utf8DbCacheSize = 64;
    private const int Utf8DbCacheMask = Utf8DbCacheSize - 1;
    private const int MaxStorageChunkMessages = 512;
    private const int MaxStorageChunkBytes = 240 * 1024;

    private readonly ReaderWriterLockSlim? _rwLock;
    private readonly Lock _writeLock = new();
    private readonly LightningEnvironment _environment;
    private readonly LightningDatabase _outgoingDb;
    private readonly IMessageSerializer _serializer;
    private readonly V2MessageSerializer? _v2Serializer;
    private readonly ConcurrentDictionary<string, LightningDatabase> _cachedDatabases;
    private readonly Utf8DatabaseCacheEntry?[] _utf8DbCache = new Utf8DatabaseCacheEntry?[Utf8DbCacheSize];
    private readonly IComparer<MDBValue>? _keyComparer;
    private readonly bool _useAppendData;
    private readonly bool _useReserveSpace;
    private readonly int _reserveSpaceThresholdBytes;
    private readonly bool _useManagedReadLock;
    private readonly bool _isNoSync;
    private readonly ConcurrentQueue<PooledReadSession> _readSessionPool = new();
    private int _readSessionPoolCount;
    private int _activeReaders;
    private long _writeGeneration;
    private long _outgoingWriteGeneration;
    private volatile bool _hasBatchRecords;
    private volatile bool _disposed;

    internal long CaptureWriteGeneration() => Volatile.Read(ref _writeGeneration);
    internal long CaptureOutgoingWriteGeneration() => Volatile.Read(ref _outgoingWriteGeneration);
    internal bool IsDurableSync => !_isNoSync;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void BumpWriteGeneration() => Interlocked.Increment(ref _writeGeneration);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void BumpOutgoingWriteGeneration() => Interlocked.Increment(ref _outgoingWriteGeneration);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void EnterWrite()
    {
        if (_rwLock is not null) _rwLock.EnterWriteLock();
        else _writeLock.Enter();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryEnterWrite()
        => _rwLock is not null ? _rwLock.TryEnterWriteLock(0) : _writeLock.TryEnter();

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ExitWrite()
    {
        if (_rwLock is not null) _rwLock.ExitWriteLock();
        else _writeLock.Exit();
    }

    internal bool TryGetQueueDatabase(string queueName, out LightningDatabase? db)
    {
        return _cachedDatabases.TryGetValue(queueName, out db);
    }

    [ThreadStatic]
    private static MdbSlice[]? _tlsReadSlices;

    [ThreadStatic]
    private static byte[]? _tlsStorageKeys;

    internal readonly struct MdbSlice(nint ptr, int length)
    {
        public readonly nint Ptr = ptr;
        public readonly int Length = length;
    }

    private sealed class Utf8DatabaseCacheEntry(byte[] utf8Bytes, LightningDatabase database)
    {
        public readonly byte[] Utf8Bytes = utf8Bytes;
        public readonly LightningDatabase Database = database;
    }

    private sealed class PooledReadSession(LightningTransaction txn) : IDisposable
    {
        public LightningTransaction? Txn = txn;
        public LightningDatabase? LastDb;
        public LightningCursor? LastCursor;
        public Dictionary<LightningDatabase, LightningCursor>? ExtraCursors;

        public LightningCursor GetOrRenewCursor(LightningDatabase db)
        {
            var txn = Txn!;
            if (LastCursor is not null && ReferenceEquals(LastDb, db))
            {
                if (LastCursor.Renew(txn) == MDBResultCode.Success)
                    return LastCursor;
                LastCursor.Dispose();
                LastCursor = null;
                LastDb = null;
            }

            if (LastCursor is null)
            {
                var cursor = txn.CreateCursor(db);
                LastDb = db;
                LastCursor = cursor;
                return cursor;
            }

            ExtraCursors ??= new Dictionary<LightningDatabase, LightningCursor>(4);
            if (ExtraCursors.TryGetValue(db, out var existing))
            {
                if (existing.Renew(txn) == MDBResultCode.Success)
                    return existing;
                existing.Dispose();
                ExtraCursors.Remove(db);
            }

            var newCursor = txn.CreateCursor(db);
            ExtraCursors[db] = newCursor;
            return newCursor;
        }

        public void Dispose()
        {
            if (LastCursor is not null)
            {
                LastCursor.Dispose();
                LastCursor = null;
                LastDb = null;
            }

            if (ExtraCursors is not null)
            {
                foreach (var kvp in ExtraCursors)
                    kvp.Value.Dispose();
                ExtraCursors.Clear();
            }

            if (Txn is not null)
            {
                Txn.Dispose();
                Txn = null;
            }
        }
    }

    // Unified write-transaction coalescer (strict single-thread LMDB txn affinity + 0-message-loss ACID durability):
    // When uncontended, callers take TryEnterWrite() directly with zero overhead.
    // When contended (e.g. concurrent producers or incoming writes + consumer acks during a real-disk fsync),
    // waiting ops piggyback onto the next single mdb_txn_begin..mdb_txn_commit (1 fsync) on the leader thread.
    private readonly Lock _writeQueueLock = new();
    private readonly ConcurrentQueue<GroupCommitBatch> _groupBatchPool = new();
    private int _groupBatchPoolCount;
    private List<PendingWriteOp> _pendingWriteOps = new(32);
    private List<PendingWriteOp> _sparePendingWriteOps = new(32);
    private List<RawV2FrameSlice> _pendingFrames = new(16);
    private List<RawV2FrameSlice> _sparePendingFrames = new(16);
    private List<ReadOnlyMemory<byte>> _pendingMemoryBatches = new(16);
    private List<ReadOnlyMemory<byte>> _sparePendingMemoryBatches = new(16);
    private readonly List<Message> _leaderOutgoingScratch = new(32);
    private GroupCommitBatch _currentWriteBatch = new();
    private bool _writeBatchScheduled;
    private int _pendingWriteCount;

    private enum PendingWriteKind : byte
    {
        StoreOutgoingSingle,
        StoreOutgoingBatch,
        StoreIncomingSingle,
        SuccessfullySentFlatIds,
        SuccessfullySentFlatIdBatches,
        StoreRawIncomingV2Frames,
        DeleteIncomingByStorageKeys,
        DeleteIncomingByStorageKeysArray,
        SuccessfullyReceivedSingle
    }

    private struct PendingWriteOp
    {
        public PendingWriteKind Kind;
        public bool IsAsync;
        public LightningDatabase? Database;
        public nint Ptr;
        public int Count;
        public int Offset;
        public long ExpectedGen;
        public Guid MessageId;
        public Message Message;
        public Message[]? MessagesArray;
        public byte[]? KeysArray;
    }

    private sealed class GroupCommitBatch
    {
        public readonly ManualResetEventSlim Event = new(false);
        public TaskCompletionSource? AsyncCompletion;
        public Action? OnCommitted;
        public LmdbMessageStore? Owner;
        public Exception? Error;
        public Exception? AsyncError;
        public Dictionary<int, Exception>? PerOpErrors;
        public int RemainingReferences = 1; // 1 for leader; incremented for each sync follower under _writeQueueLock

        public Task GetOrCreateAsyncTask()
        {
            AsyncCompletion ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            return AsyncCompletion.Task;
        }

        public void Complete()
        {
            var tcs = AsyncCompletion;
            var onCommitted = OnCommitted;
            var err = Error ?? AsyncError;
            try
            {
                Event.Set();
            }
            catch (ObjectDisposedException)
            {
                // Defensive guard during shutdown teardown
            }

            if (tcs is not null)
            {
                if (err is not null)
                {
                    tcs.TrySetException(err);
                }
                else
                {
                    onCommitted?.Invoke();
                    tcs.TrySetResult();
                }
            }
            else if (Error is null)
            {
                onCommitted?.Invoke();
            }
        }
    }

    private GroupCommitBatch RentGroupCommitBatch()
    {
        if (_groupBatchPool.TryDequeue(out var pooled))
        {
            Interlocked.Decrement(ref _groupBatchPoolCount);
            pooled.Error = null;
            pooled.AsyncError = null;
            pooled.AsyncCompletion = null;
            pooled.OnCommitted = null;
            pooled.Owner = null;
            pooled.PerOpErrors?.Clear();
            pooled.RemainingReferences = 1;
            pooled.Event.Reset();
            return pooled;
        }
        return new GroupCommitBatch();
    }

    private void ReleaseGroupCommitBatch(GroupCommitBatch batch)
    {
        if (Interlocked.Decrement(ref batch.RemainingReferences) != 0)
            return;

        if (!_disposed && Volatile.Read(ref _groupBatchPoolCount) < 8)
        {
            batch.Error = null;
            batch.AsyncError = null;
            batch.AsyncCompletion = null;
            batch.OnCommitted = null;
            batch.Owner = null;
            batch.PerOpErrors?.Clear();
            _groupBatchPool.Enqueue(batch);
            Interlocked.Increment(ref _groupBatchPoolCount);
            return;
        }

        batch.Event.Dispose();
    }

    private ValueTask EnqueueAsyncCoalescedWrite(
        PendingWriteOp op,
        Action? onCommitted = null,
        Message[]? rentedToReturn = null,
        byte[]? rentedBytesToReturn = null,
        CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            if (rentedToReturn is not null)
                System.Buffers.ArrayPool<Message>.Shared.Return(rentedToReturn, clearArray: true);
            if (rentedBytesToReturn is not null)
                System.Buffers.ArrayPool<byte>.Shared.Return(rentedBytesToReturn);
            return ValueTask.FromCanceled(cancellationToken);
        }

        CheckDisposed();
        op.IsAsync = true;

        GroupCommitBatch batchHandle;
        Task asyncTask;
        bool shouldQueueLeader;

        lock (_writeQueueLock)
        {
            if (_disposed)
            {
                if (rentedToReturn is not null)
                    System.Buffers.ArrayPool<Message>.Shared.Return(rentedToReturn, clearArray: true);
                if (rentedBytesToReturn is not null)
                    System.Buffers.ArrayPool<byte>.Shared.Return(rentedBytesToReturn);
                throw new ObjectDisposedException(nameof(LmdbMessageStore));
            }

            _pendingWriteOps.Add(op);
            Volatile.Write(ref _pendingWriteCount, _pendingWriteOps.Count);
            batchHandle = _currentWriteBatch;
            if (onCommitted is not null)
            {
                if (batchHandle.OnCommitted is null)
                    batchHandle.OnCommitted = onCommitted;
                else if (!ReferenceEquals(batchHandle.OnCommitted, onCommitted))
                    batchHandle.OnCommitted += onCommitted;
            }
            asyncTask = batchHandle.GetOrCreateAsyncTask();

            if (!_writeBatchScheduled)
            {
                _writeBatchScheduled = true;
                batchHandle.Owner = this;
                shouldQueueLeader = true;
            }
            else
            {
                shouldQueueLeader = false;
            }
        }

        if (shouldQueueLeader)
        {
            // Leader executes the entire LMDB write txn synchronously on ONE ThreadPool worker thread;
            // no LMDB transaction ever crosses an await or thread boundary.
            ThreadPool.UnsafeQueueUserWorkItem(static b => b.Owner!.RunScheduledAsyncFlush(b), batchHandle, preferLocal: false);
        }

        // Fast zero-allocation path: return the batch's shared Task directly as a ValueTask
        // (ZERO async state machine box per caller, ZERO per-caller Interlocked decrements!).
        if (rentedToReturn is null && rentedBytesToReturn is null)
            return new ValueTask(asyncTask);

        return AwaitAndReturnRentedAsync(asyncTask, rentedToReturn, rentedBytesToReturn);
    }

    private static async ValueTask AwaitAndReturnRentedAsync(Task asyncTask, Message[]? rentedToReturn, byte[]? rentedBytesToReturn)
    {
        try
        {
            await asyncTask.ConfigureAwait(false);
        }
        finally
        {
            if (rentedToReturn is not null)
                System.Buffers.ArrayPool<Message>.Shared.Return(rentedToReturn, clearArray: true);
            if (rentedBytesToReturn is not null)
                System.Buffers.ArrayPool<byte>.Shared.Return(rentedBytesToReturn);
        }
    }

    private void RunScheduledAsyncFlush(GroupCommitBatch batchHandle)
    {
        var completed = false;
        try
        {
            FlushCoalescedWriteBatchUnderLock(batchHandle, ref completed);
        }
        catch (Exception ex)
        {
            batchHandle.Error = ex;
        }
        finally
        {
            if (!completed)
                batchHandle.Complete();
            ReleaseGroupCommitBatch(batchHandle);
        }
    }

    private void FlushCoalescedWriteBatchUnderLock(GroupCommitBatch batchHandle, ref bool completed)
    {
        EnterWrite();
        try
        {
            List<PendingWriteOp> opsToCommit;
            List<RawV2FrameSlice> framesToCommit;
            List<ReadOnlyMemory<byte>> memBatchesToCommit;
            lock (_writeQueueLock)
            {
                if (_disposed)
                {
                    _pendingWriteOps.Clear();
                    _pendingFrames.Clear();
                    _pendingMemoryBatches.Clear();
                    Volatile.Write(ref _pendingWriteCount, 0);
                    _writeBatchScheduled = false;
                    throw new ObjectDisposedException(nameof(LmdbMessageStore));
                }

                opsToCommit = _pendingWriteOps;
                _pendingWriteOps = _sparePendingWriteOps;
                _pendingWriteOps.Clear();
                _sparePendingWriteOps = opsToCommit;

                framesToCommit = _pendingFrames;
                _pendingFrames = _sparePendingFrames;
                _pendingFrames.Clear();
                _sparePendingFrames = framesToCommit;

                memBatchesToCommit = _pendingMemoryBatches;
                _pendingMemoryBatches = _sparePendingMemoryBatches;
                _pendingMemoryBatches.Clear();
                _sparePendingMemoryBatches = memBatchesToCommit;

                Volatile.Write(ref _pendingWriteCount, 0);
                _currentWriteBatch = RentGroupCommitBatch();
                _writeBatchScheduled = false;
            }

            var batchCount = opsToCommit.Count;
            var commitStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                CheckDisposed();
                ExecuteCoalescedWriteBatchOnLeaderThread(opsToCommit, framesToCommit, memBatchesToCommit, batchHandle);
            }
            finally
            {
                opsToCommit.Clear();
                framesToCommit.Clear();
                memBatchesToCommit.Clear();
            }
            var commitElapsedTicks = System.Diagnostics.Stopwatch.GetTimestamp() - commitStartTicks;

            // Adaptive durable group-commit handoff:
            // Only triggers on real-disk sync commits (commitElapsed >= 100us && !_isNoSync) when contention occurred.
            // Completes followers BEFORE releasing _writeLock and yields while woken producers actively re-enqueue
            // (stopping immediately after a 30us quiet window or at min(commitElapsed/2, 300us) cap), so 8..500+
            // concurrent sync/async producers coalesce into ONE fsync instead of fragmenting into tiny solo fsyncs.
            if (batchCount >= 2 && !_isNoSync)
            {
                batchHandle.Complete();
                completed = true;

                var minRealDiskTicks = System.Diagnostics.Stopwatch.Frequency / 10_000; // 100us
                if (commitElapsedTicks >= minRealDiskTicks)
                {
                    var quietWindowTicks = System.Diagnostics.Stopwatch.Frequency / 33_333; // 30us
                    var maxCapTicks = Math.Min(commitElapsedTicks / 2, System.Diagnostics.Stopwatch.Frequency / 3_333); // max 300us
                    var now = System.Diagnostics.Stopwatch.GetTimestamp();
                    var hardDeadline = now + maxCapTicks;
                    var lastCount = Volatile.Read(ref _pendingWriteCount);
                    var lastChangeTicks = now;

                    while (true)
                    {
                        Thread.Yield();
                        now = System.Diagnostics.Stopwatch.GetTimestamp();
                        var curCount = Volatile.Read(ref _pendingWriteCount);
                        if (curCount != lastCount)
                        {
                            lastCount = curCount;
                            lastChangeTicks = now;
                        }
                        else if (curCount > 0 && now - lastChangeTicks >= quietWindowTicks)
                        {
                            break;
                        }

                        if (now >= hardDeadline)
                            break;
                    }
                }
            }
        }
        finally
        {
            ExitWrite();
        }
    }

    private unsafe void EnqueueOrLeadCoalescedWrite(
        PendingWriteOp op,
        ReadOnlySpan<RawV2FrameSlice> frames = default,
        ReadOnlySpan<ReadOnlyMemory<byte>> idBatches = default)
    {
        GroupCommitBatch batchHandle;
        bool isLeader;
        int opIndex;

        lock (_writeQueueLock)
        {
            CheckDisposed();

            if (!frames.IsEmpty)
            {
                op.Offset = _pendingFrames.Count;
                op.Count = frames.Length;
                for (var i = 0; i < frames.Length; i++)
                    _pendingFrames.Add(frames[i]);
            }
            else if (!idBatches.IsEmpty)
            {
                op.Offset = _pendingMemoryBatches.Count;
                op.Count = idBatches.Length;
                for (var i = 0; i < idBatches.Length; i++)
                    _pendingMemoryBatches.Add(idBatches[i]);
            }

            opIndex = _pendingWriteOps.Count;
            _pendingWriteOps.Add(op);
            Volatile.Write(ref _pendingWriteCount, _pendingWriteOps.Count);
            batchHandle = _currentWriteBatch;

            if (!_writeBatchScheduled)
            {
                _writeBatchScheduled = true;
                isLeader = true;
            }
            else
            {
                batchHandle.RemainingReferences++;
                isLeader = false;
            }
        }

        if (!isLeader)
        {
            batchHandle.Event.Wait();
            var error = batchHandle.Error;
            if (error is null && batchHandle.PerOpErrors is not null)
                batchHandle.PerOpErrors.TryGetValue(opIndex, out error);
            ReleaseGroupCommitBatch(batchHandle);
            if (error is not null)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(error).Throw();
            return;
        }

        var completed = false;
        try
        {
            FlushCoalescedWriteBatchUnderLock(batchHandle, ref completed);
        }
        catch (Exception ex)
        {
            batchHandle.Error = ex;
            if (!completed)
            {
                batchHandle.Complete();
                completed = true;
            }
            ReleaseGroupCommitBatch(batchHandle);
            throw;
        }

        if (!completed)
            batchHandle.Complete();

        Exception? leaderError = batchHandle.Error;
        if (leaderError is null && batchHandle.PerOpErrors is not null)
            batchHandle.PerOpErrors.TryGetValue(opIndex, out leaderError);
        ReleaseGroupCommitBatch(batchHandle);
        if (leaderError is not null)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(leaderError).Throw();
    }

    private unsafe void ExecuteCoalescedWriteBatchOnLeaderThread(
        List<PendingWriteOp> ops,
        List<RawV2FrameSlice> frames,
        List<ReadOnlyMemory<byte>> memBatches,
        GroupCommitBatch batchHandle)
    {
        var count = ops.Count;
        if (count == 0)
            return;

        var touchedIncoming = false;
        var touchedOutgoing = false;
        for (var i = 0; i < count; i++)
        {
            var kind = ops[i].Kind;
            if (kind is PendingWriteKind.StoreOutgoingSingle or PendingWriteKind.StoreOutgoingBatch or PendingWriteKind.SuccessfullySentFlatIds or PendingWriteKind.SuccessfullySentFlatIdBatches)
                touchedOutgoing = true;
            else
                touchedIncoming = true;
        }

        var allowTruncate = count == 1;
        var canTruncateIncoming = allowTruncate && touchedIncoming
            && ops[0].Kind is PendingWriteKind.DeleteIncomingByStorageKeys or PendingWriteKind.DeleteIncomingByStorageKeysArray
            && ops[0].ExpectedGen >= 0 && ops[0].Count >= 32 && Volatile.Read(ref _writeGeneration) == ops[0].ExpectedGen;
        var canTruncateOutgoing = allowTruncate && touchedOutgoing && ops[0].ExpectedGen >= 0
            && Volatile.Read(ref _outgoingWriteGeneration) == ops[0].ExpectedGen;

        if (touchedIncoming)
            BumpWriteGeneration();
        if (touchedOutgoing)
            BumpOutgoingWriteGeneration();

        // Single synchronous LMDB write transaction on the leader thread for ALL coalesced ops (1 fsync!)
        using (var txn = _environment.BeginTransaction())
        {
            try
            {
                ExecuteOpsInSingleTxn(txn, ops, frames, memBatches, canTruncateIncoming, canTruncateOutgoing);
                ThrowIfError(txn.Commit());
                return;
            }
            catch (Exception) when (count > 1)
            {
                // Abort combined transaction via Dispose and isolate each op in its own mini-transaction so one bad op
                // (e.g., QueueDoesNotExistException) never fails unrelated healthy ops in the same batch.
            }
        }

        // Isolated per-op fallback (still strictly synchronous on leader thread under _writeLock)
        var opsSpan = CollectionsMarshal.AsSpan(ops);
        for (var i = 0; i < count; i++)
        {
            using var singleTxn = _environment.BeginTransaction();
            try
            {
                ExecuteSingleOpInTxn(singleTxn, in opsSpan[i], frames, memBatches, canTruncateIncoming: false, canTruncateOutgoing: false);
                ThrowIfError(singleTxn.Commit());
            }
            catch (Exception opEx)
            {
                if (opsSpan[i].IsAsync)
                    batchHandle.AsyncError ??= opEx;
                else
                {
                    batchHandle.PerOpErrors ??= new Dictionary<int, Exception>(2);
                    batchHandle.PerOpErrors[i] = opEx;
                }
            }
        }
    }

    private void ExecuteOpsInSingleTxn(
        LightningTransaction txn,
        List<PendingWriteOp> ops,
        List<RawV2FrameSlice> frames,
        List<ReadOnlyMemory<byte>> memBatches,
        bool canTruncateIncoming,
        bool canTruncateOutgoing)
    {
        var i = 0;
        var opsSpan = CollectionsMarshal.AsSpan(ops);
        var count = opsSpan.Length;
        while (i < count)
        {
            if (opsSpan[i].Kind == PendingWriteKind.StoreOutgoingSingle)
            {
                // Coalesce contiguous StoreOutgoingSingle ops into chunked V2 batch record(s) in one cursor!
                _leaderOutgoingScratch.Clear();
                while (i < count && opsSpan[i].Kind == PendingWriteKind.StoreOutgoingSingle)
                {
                    _leaderOutgoingScratch.Add(opsSpan[i].Message);
                    i++;
                }

                var cursor = txn.CreateValueCursor(_outgoingDb);
                try
                {
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingBatchSpanCursor(ref cursor, CollectionsMarshal.AsSpan(_leaderOutgoingScratch), ref mru);
                }
                finally
                {
                    cursor.Dispose();
                    _leaderOutgoingScratch.Clear();
                }
                continue;
            }

            ExecuteSingleOpInTxn(txn, in opsSpan[i], frames, memBatches, canTruncateIncoming, canTruncateOutgoing);
            i++;
        }
    }

    private unsafe void ExecuteSingleOpInTxn(
        LightningTransaction txn,
        in PendingWriteOp op,
        List<RawV2FrameSlice> frames,
        List<ReadOnlyMemory<byte>> memBatches,
        bool canTruncateIncoming,
        bool canTruncateOutgoing)
    {
        switch (op.Kind)
        {
            case PendingWriteKind.StoreOutgoingSingle:
            {
                var cursor = txn.CreateValueCursor(_outgoingDb);
                try
                {
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingCursor(ref cursor, in op.Message, ref mru);
                }
                finally
                {
                    cursor.Dispose();
                }
                break;
            }
            case PendingWriteKind.StoreOutgoingBatch:
            {
                var cursor = txn.CreateValueCursor(_outgoingDb);
                try
                {
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingBatchSpanCursor(ref cursor, op.MessagesArray.AsSpan(op.Offset, op.Count), ref mru);
                }
                finally
                {
                    cursor.Dispose();
                }
                break;
            }
            case PendingWriteKind.StoreIncomingSingle:
            {
                var cursor = txn.CreateValueCursor(op.Database!);
                try
                {
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingCursor(ref cursor, in op.Message, ref mru);
                }
                finally
                {
                    cursor.Dispose();
                }
                break;
            }
            case PendingWriteKind.SuccessfullySentFlatIds:
                ExecuteSuccessfullySentByFlatIdsInTxn(
                    txn,
                    new ReadOnlySpan<byte>((void*)op.Ptr, op.Count * 16),
                    op.Count,
                    canTruncateOutgoing && op.Count >= 32);
                break;
            case PendingWriteKind.SuccessfullySentFlatIdBatches:
                ExecuteSuccessfullySentByFlatIdBatchesInTxn(
                    txn,
                    CollectionsMarshal.AsSpan(memBatches).Slice(op.Offset, op.Count),
                    canTruncateOutgoing);
                break;
            case PendingWriteKind.StoreRawIncomingV2Frames:
                ExecuteStoreRawIncomingV2FramesInTxn(
                    txn,
                    CollectionsMarshal.AsSpan(frames).Slice(op.Offset, op.Count));
                break;
            case PendingWriteKind.DeleteIncomingByStorageKeys:
                ExecuteDeleteIncomingByStorageKeysInTxn(
                    txn,
                    op.Database!,
                    new ReadOnlySpan<byte>((void*)op.Ptr, op.Count * 16),
                    op.Count,
                    canTruncateIncoming);
                break;
            case PendingWriteKind.DeleteIncomingByStorageKeysArray:
                ExecuteDeleteIncomingByStorageKeysInTxn(
                    txn,
                    op.Database!,
                    op.KeysArray.AsSpan(0, op.Count * 16),
                    op.Count,
                    canTruncateIncoming);
                break;
            case PendingWriteKind.SuccessfullyReceivedSingle:
                DeleteSingleKey(txn, op.Database!, op.MessageId);
                break;
        }
    }

    public LmdbMessageStore(LightningEnvironment environment, IMessageSerializer serializer)
        : this(environment, serializer, null)
    {
    }

    public LmdbMessageStore(LightningEnvironment environment, IMessageSerializer serializer,
        LmdbStorageOptions? options)
    {
        _environment = environment;
        _serializer = serializer;
        _v2Serializer = serializer as V2MessageSerializer;
        _keyComparer = options?.KeyComparer;
        _useAppendData = options?.UseAppendData ?? false;
        _useReserveSpace = (options?.UseReserveSpace ?? true) && _v2Serializer is not null;
        _reserveSpaceThresholdBytes = options?.ReserveSpaceThresholdBytes ?? 0;
        _cachedDatabases = new ConcurrentDictionary<string, LightningDatabase>(StringComparer.Ordinal);
        var existedBeforeOpen = !string.IsNullOrEmpty(_environment.Path)
            && File.Exists(System.IO.Path.Combine(_environment.Path, "data.mdb"));
        if (!_environment.IsOpened)
        {
            var flags = options?.EnvironmentFlags ?? EnvironmentOpenFlags.NoThreadLocalStorage;
            _useManagedReadLock = flags.HasFlag(EnvironmentOpenFlags.NoLock);
            _isNoSync = flags.HasFlag(EnvironmentOpenFlags.NoSync);
            _environment.Open(flags);
        }
        else
        {
            // Environment already opened by caller; assume managed read lock for safety unless explicitly configured without NoLock
            _useManagedReadLock = options is null || options.EnvironmentFlags.HasFlag(EnvironmentOpenFlags.NoLock);
            _isNoSync = options is not null && options.EnvironmentFlags.HasFlag(EnvironmentOpenFlags.NoSync);
        }
        if (existedBeforeOpen && _v2Serializer is not null)
            _hasBatchRecords = true;
        if (_useManagedReadLock)
            _rwLock = new ReaderWriterLockSlim(LockRecursionPolicy.SupportsRecursion);

        CreateQueue(OutgoingQueue);
        _outgoingDb = GetCachedDatabase(OutgoingQueue);
    }

    private PooledReadSession RentReadSession()
    {
        if (!_useManagedReadLock && _readSessionPool.TryDequeue(out var pooled))
        {
            Interlocked.Decrement(ref _readSessionPoolCount);
            if (pooled.Txn!.Renew() == MDBResultCode.Success)
                return pooled;
            pooled.Dispose();
        }

        var txn = _environment.BeginTransaction(TransactionBeginFlags.ReadOnly);
        return new PooledReadSession(txn);
    }

    private void ReturnReadSession(PooledReadSession session)
    {
        if (!_useManagedReadLock && !_disposed && Volatile.Read(ref _readSessionPoolCount) < MaxPooledReadTransactions)
        {
            session.Txn!.Reset();
            _readSessionPool.Enqueue(session);
            Interlocked.Increment(ref _readSessionPoolCount);
            return;
        }

        session.Dispose();
    }

    private static MDBResultCode PutV2ReservedCursor(
        ref LightningValueCursor cursor,
        scoped ReadOnlySpan<byte> keyId16,
        in Message message,
        bool useAppendData,
        ref V2MessageSerializer.EncodeMruCache mru)
    {
        var flags = useAppendData ? CursorPutOptions.AppendData : CursorPutOptions.None;

        if (V2MessageSerializer.TryPrepareFastWrite(in message, ref mru, out var prepared))
        {
            var rc = cursor.Reserve(keyId16, prepared.TotalLength, out var reserved, flags);
            if (rc == MDBResultCode.KeyExist && useAppendData)
                rc = cursor.Reserve(keyId16, prepared.TotalLength, out reserved, CursorPutOptions.None);

            if (rc != MDBResultCode.Success)
                return rc;

            V2MessageSerializer.WritePreparedFast(reserved, in message, in prepared);
            return MDBResultCode.Success;
        }

        var exactSize = V2MessageSerializer.GetSerializedSize(in message);
        var slowRc = cursor.Reserve(keyId16, exactSize, out var slowReserved, flags);
        if (slowRc == MDBResultCode.KeyExist && useAppendData)
            slowRc = cursor.Reserve(keyId16, exactSize, out slowReserved, CursorPutOptions.None);

        if (slowRc != MDBResultCode.Success)
            return slowRc;

        V2MessageSerializer.WriteMessage(slowReserved, in message);
        return MDBResultCode.Success;
    }

    private static MDBResultCode PutCursor(ref LightningValueCursor cursor, scoped ReadOnlySpan<byte> keyId, scoped ReadOnlySpan<byte> data, bool useAppendData)
    {
        var flags = useAppendData ? CursorPutOptions.AppendData : CursorPutOptions.None;
        var rc = cursor.Put(keyId, data, flags);
        if (rc == MDBResultCode.KeyExist && useAppendData)
            rc = cursor.Put(keyId, data, CursorPutOptions.None);
        return rc;
    }

    private static void DeleteKeyWithPinnedCursor(ref LightningValueCursor cursor, scoped ReadOnlySpan<byte> id, bool isFirst)
    {
        if (!isFirst)
        {
            if (cursor.GetCurrent() == MDBResultCode.Success && cursor.CurrentKey.SequenceEqual(id))
            {
                ThrowIfError(cursor.Delete());
                return;
            }
        }

        var rc = cursor.Set(id);
        if (rc == MDBResultCode.Success)
        {
            ThrowIfError(cursor.Delete());
        }
        else if (rc != MDBResultCode.NotFound)
        {
            throw new StorageException("Error with LightningDB delete operation", rc);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private LightningDatabase GetCachedDatabaseFromUtf8Fast(ReadOnlySpan<byte> queueNameUtf8)
    {
        var slot = HashUtf8Bytes(queueNameUtf8) & Utf8DbCacheMask;
        var entry = _utf8DbCache[slot];
        if (entry is not null && queueNameUtf8.SequenceEqual(entry.Utf8Bytes))
            return entry.Database;

        return GetCachedDatabaseFromUtf8Slow(queueNameUtf8, slot);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private LightningDatabase GetCachedDatabaseFromUtf8Slow(ReadOnlySpan<byte> queueNameUtf8, int slot)
    {
        var db = GetCachedDatabaseFromUtf8(queueNameUtf8);
        _utf8DbCache[slot] = new Utf8DatabaseCacheEntry(queueNameUtf8.ToArray(), db);
        return db;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int HashUtf8Bytes(ReadOnlySpan<byte> bytes)
    {
        var len = bytes.Length;
        uint h = (uint)len * 2654435761u;
        if (len >= 4)
        {
            ref var r = ref MemoryMarshal.GetReference(bytes);
            h ^= Unsafe.ReadUnaligned<uint>(ref r);
            h = (h << 13) | (h >> 19);
            h ^= Unsafe.ReadUnaligned<uint>(ref Unsafe.Add(ref r, len - 4));
        }
        else
        {
            for (var i = 0; i < len; i++)
                h = (h * 31u) ^ bytes[i];
        }
        h ^= h >> 16;
        return (int)h;
    }

    private static MDBResultCode PutV2Reserved(LightningTransaction tx, LightningDatabase db, ReadOnlySpan<byte> keyId16, in Message message, bool useAppendData)
    {
        var exactSize = V2MessageSerializer.GetSerializedSize(in message);
        var flags = useAppendData ? PutOptions.AppendData : PutOptions.None;

        var rc = tx.Reserve(db, keyId16, exactSize, out var reserved, flags);
        if (rc == MDBResultCode.KeyExist && useAppendData)
            rc = tx.Reserve(db, keyId16, exactSize, out reserved, PutOptions.None);

        if (rc != MDBResultCode.Success)
            return rc;

        V2MessageSerializer.WriteMessage(reserved, in message);
        return MDBResultCode.Success;
    }

    private void EnterRead()
    {
        if (_useManagedReadLock)
        {
            _rwLock!.EnterReadLock();
        }
        else
        {
            Interlocked.Increment(ref _activeReaders);
            if (_disposed)
            {
                Interlocked.Decrement(ref _activeReaders);
                ObjectDisposedException.ThrowIf(true, this);
            }
        }
    }

    private void ExitRead()
    {
        if (_useManagedReadLock)
            _rwLock!.ExitReadLock();
        else
            Interlocked.Decrement(ref _activeReaders);
    }
    
    public string Path => _environment.Path;

    /// <summary>
    /// Gets whether AppendData optimization is enabled for incoming message storage.
    /// </summary>
    public bool UseAppendData => _useAppendData;

    public void StoreIncoming(params IEnumerable<Message> messages)
    {
        CheckDisposed();
        
        EnterWrite();
        try
        {
            BumpWriteGeneration();
            using var tx = _environment.BeginTransaction();
            StoreIncoming(tx, messages);
            ThrowIfError(tx.Commit());
        }
        finally
        {
            ExitWrite();
        }
    }
    
    private void CheckDisposed()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
    }

    public void StoreIncoming(LmdbTransaction transaction, params IEnumerable<Message> messages)
    {
        CheckDisposed();
        var tx = transaction.Transaction;
        StoreIncoming(tx, messages);
    }

    private void StoreIncoming(LightningTransaction tx, params IEnumerable<Message> messages)
    {
        ReadOnlyMemory<char> lastQueue = default;
        LightningDatabase? lastDb = null;

        foreach (var message in messages)
        {
            LightningDatabase db;
            if (lastDb is not null && message.Queue.Span.SequenceEqual(lastQueue.Span))
            {
                db = lastDb;
            }
            else
            {
                db = GetCachedDatabase(message.Queue.Span);
                lastQueue = message.Queue;
                lastDb = db;
            }
            StoreIncomingMessage(tx, db, message);
        }
    }

    private void StoreIncomingMessage(LightningTransaction tx, LightningDatabase db, in Message message)
    {
        try
        {
            Span<byte> id = stackalloc byte[16];
            message.Id.MessageIdentifier.TryWriteBytes(id);
            if (_useReserveSpace && message.Data.Length >= _reserveSpaceThresholdBytes)
            {
                ThrowIfError(PutV2Reserved(tx, db, id, in message, _useAppendData));
                return;
            }

            var serialized = _serializer.AsSpan(message);
            if (_useAppendData)
            {
                var result = tx.Put(db, id, serialized, PutOptions.AppendData);
                if (result == MDBResultCode.KeyExist)
                    result = tx.Put(db, id, serialized, PutOptions.None);
                ThrowIfError(result);
            }
            else
            {
                ThrowIfError(tx.Put(db, id, serialized));
            }
        }
        catch (StorageException ex)
        {
            if (ex.ResultCode == MDBResultCode.NotFound)
                throw new QueueDoesNotExistException(message.QueueString ?? "unknown", ex);
            throw;
        }
    }

    /// <summary>
    /// Zero-copy storage: stores raw wire-format bytes directly without re-serialization.
    /// This is significantly faster than StoreIncoming when bytes are already in wire format.
    /// </summary>
    /// <param name="messages">Pre-parsed message info from WireFormatSplitter</param>
    public void StoreRawIncoming(ReadOnlySpan<RawMessageInfo> messages)
    {
        CheckDisposed();

        EnterWrite();
        try
        {
            BumpWriteGeneration();
            using var tx = _environment.BeginTransaction();
            StoreRawIncoming(tx, messages);
            ThrowIfError(tx.Commit());
        }
        finally
        {
            ExitWrite();
        }
    }

    private void StoreRawIncoming(LightningTransaction tx, ReadOnlySpan<RawMessageInfo> messages)
    {
        foreach (var msg in messages)
        {
            var db = GetCachedDatabaseFromUtf8(msg.QueueNameBytes.Span);
            ThrowIfError(tx.Put(db, msg.MessageId.Span, msg.FullMessage.Span));
        }
    }

    /// <summary>
    /// Zero-copy storage implementing IMessageStore interface.
    /// Delegates to the optimized implementation, ignoring the serializer since
    /// we store raw bytes directly without deserialization.
    /// </summary>
    public void StoreRawIncoming(RawMessageInfo[] messages, int count, IMessageSerializer serializer)
    {
        // Delegate to optimized implementation - serializer not needed for zero-copy
        StoreRawIncoming(messages, count);
    }

    /// <summary>
    /// Zero-copy direct V2 frame storage: commits 1..K validated raw V2 wire frames in a SINGLE
    /// LMDB write transaction. When a frame targets a single queue with 2+ messages (the common case),
    /// stores contiguous chunks (up to 512 messages / 240 KB) as single V2 batch records via MDB_RESERVE,
    /// turning 512 B+tree puts and 512 later deletes into 1 put and 1 delete ("Wire Frame == Storage Record").
    /// </summary>
    public void StoreRawIncomingV2Frames(ReadOnlySpan<RawV2FrameSlice> frames, IMessageSerializer serializer)
    {
        CheckDisposed();
        if (frames.IsEmpty)
            return;

        if (!Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                BumpWriteGeneration();
                using var txn = _environment.BeginTransaction();
                ExecuteStoreRawIncomingV2FramesInTxn(txn, frames);
                ThrowIfError(txn.Commit());
            }
            finally
            {
                ExitWrite();
            }
            return;
        }

        EnqueueOrLeadCoalescedWrite(new PendingWriteOp { Kind = PendingWriteKind.StoreRawIncomingV2Frames }, frames: frames);
    }

    private void ExecuteStoreRawIncomingV2FramesInTxn(LightningTransaction txn, ReadOnlySpan<RawV2FrameSlice> frames)
    {
        LightningValueCursor currentCursor = default;
        LightningDatabase? currentDb = null;
        Span<byte> lastQueueBuf = stackalloc byte[128];
        var lastQueueLen = -1;
        var putFlags = _useAppendData ? CursorPutOptions.AppendData : CursorPutOptions.None;
        var canChunk = _v2Serializer is not null;

        try
        {
            for (var f = 0; f < frames.Length; f++)
            {
                var frame = frames[f];
                var msgCount = frame.MessageCount;
                var frameLength = frame.Length;
                if (msgCount <= 0)
                    continue;

                var frameSpan = frame.Buffer.AsSpan(frame.Offset, frameLength);

                if (canChunk && frame.AllSameQueue && msgCount >= 2)
                {
                    var queueLen = BitConverter.IsLittleEndian
                        ? Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref MemoryMarshal.GetReference(frameSpan), MessageFormatV2.OffsetQueueByteLen))
                        : System.Buffers.Binary.BinaryPrimitives.ReadUInt16LittleEndian(frameSpan.Slice(MessageFormatV2.OffsetQueueByteLen, 2));
                    var queueSpan = frameSpan.Slice(MessageFormatV2.HeaderSize, queueLen);

                    if (currentDb is null
                        || lastQueueLen != queueLen
                        || (queueLen <= lastQueueBuf.Length && !queueSpan.SequenceEqual(lastQueueBuf[..lastQueueLen])))
                    {
                        var db = GetCachedDatabaseFromUtf8Fast(queueSpan);
                        if (currentDb is null || !ReferenceEquals(db, currentDb))
                        {
                            if (currentDb is not null)
                                currentCursor.Dispose();
                            currentCursor = txn.CreateValueCursor(db);
                            currentDb = db;
                        }

                        if (queueLen <= lastQueueBuf.Length)
                        {
                            queueSpan.CopyTo(lastQueueBuf);
                            lastQueueLen = queueLen;
                        }
                        else
                        {
                            lastQueueLen = -1;
                        }
                    }

                    if (msgCount <= MaxStorageChunkMessages && frameLength <= MaxStorageChunkBytes)
                    {
                        // Whole wire frame becomes 1 single LMDB batch record via MDB_RESERVE!
                        StoreRawBatchChunk(ref currentCursor, frameSpan, msgCount, putFlags, _useAppendData);
                        _hasBatchRecords = true;
                    }
                    else
                    {
                        // Sub-chunk large frames cleanly on message boundaries (<= 512 msgs / <= 240 KB)
                        var pos = 0;
                        var remainingMsgs = msgCount;
                        ref var frameRef = ref MemoryMarshal.GetReference(frameSpan);
                        while (remainingMsgs > 0)
                        {
                            var chunkStart = pos;
                            var chunkMsgs = 0;
                            while (remainingMsgs > 0 && chunkMsgs < MaxStorageChunkMessages)
                            {
                                var msgLen = BitConverter.IsLittleEndian
                                    ? Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref frameRef, pos + MessageFormatV2.OffsetTotalLength))
                                    : System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(frameSpan.Slice(pos, 4));
                                if (chunkMsgs > 0 && (pos - chunkStart) + msgLen > MaxStorageChunkBytes)
                                    break;
                                pos += msgLen;
                                chunkMsgs++;
                                remainingMsgs--;
                            }

                            var chunkSpan = frameSpan.Slice(chunkStart, pos - chunkStart);
                            if (chunkMsgs == 1)
                            {
                                var msgKey = chunkSpan.Slice(MessageFormatV2.OffsetMessageIdentifier, 16);
                                var rc = currentCursor.Put(msgKey, chunkSpan, putFlags);
                                if (rc == MDBResultCode.KeyExist && _useAppendData)
                                    rc = currentCursor.Put(msgKey, chunkSpan, CursorPutOptions.None);
                                ThrowIfError(rc);
                            }
                            else
                            {
                                StoreRawBatchChunk(ref currentCursor, chunkSpan, chunkMsgs, putFlags, _useAppendData);
                                _hasBatchRecords = true;
                            }
                        }

                        if (pos != frameLength)
                            throw new FormatException($"Trailing bytes after V2 frame: expected {frameLength}, consumed {pos}");
                    }

                    continue;
                }

                var singlePos = 0;
                ref var singleBaseRef = ref MemoryMarshal.GetReference(frameSpan);
                for (var m = 0; m < msgCount; m++)
                {
                    var totalLen = BitConverter.IsLittleEndian
                        ? Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref singleBaseRef, singlePos + MessageFormatV2.OffsetTotalLength))
                        : System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(frameSpan.Slice(singlePos, 4));
                    var queueLen = BitConverter.IsLittleEndian
                        ? Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref singleBaseRef, singlePos + MessageFormatV2.OffsetQueueByteLen))
                        : System.Buffers.Binary.BinaryPrimitives.ReadUInt16LittleEndian(frameSpan.Slice(singlePos + MessageFormatV2.OffsetQueueByteLen, 2));

                    var msgSpan = frameSpan.Slice(singlePos, totalLen);
                    var queueSpan = msgSpan.Slice(MessageFormatV2.HeaderSize, queueLen);
                    if (currentDb is null
                        || lastQueueLen != queueLen
                        || (queueLen <= lastQueueBuf.Length && !queueSpan.SequenceEqual(lastQueueBuf[..lastQueueLen])))
                    {
                        var db = GetCachedDatabaseFromUtf8Fast(queueSpan);
                        if (currentDb is null || !ReferenceEquals(db, currentDb))
                        {
                            if (currentDb is not null)
                                currentCursor.Dispose();
                            currentCursor = txn.CreateValueCursor(db);
                            currentDb = db;
                        }

                        if (queueLen <= lastQueueBuf.Length)
                        {
                            queueSpan.CopyTo(lastQueueBuf);
                            lastQueueLen = queueLen;
                        }
                        else
                        {
                            lastQueueLen = -1;
                        }
                    }

                    var keySpan = msgSpan.Slice(MessageFormatV2.OffsetMessageIdentifier, 16);
                    var rc = currentCursor.Put(keySpan, msgSpan, putFlags);
                    if (rc == MDBResultCode.KeyExist && _useAppendData)
                        rc = currentCursor.Put(keySpan, msgSpan, CursorPutOptions.None);
                    ThrowIfError(rc);

                    singlePos += totalLen;
                }

                if (singlePos != frameLength)
                    throw new FormatException($"Trailing bytes after V2 frame: expected {frameLength}, consumed {singlePos}");
            }
        }
        finally
        {
            if (currentDb is not null)
                currentCursor.Dispose();
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void StoreRawBatchChunk(
        ref LightningValueCursor cursor,
        scoped ReadOnlySpan<byte> payload,
        int messageCount,
        CursorPutOptions reserveOptions,
        bool useAppendData)
    {
        // Use a fresh monotonic COMB key per incoming chunk rather than msg[0].MessageIdentifier.
        // At-least-once crash redelivery can re-send msg[0] bundled with different trailing messages;
        // a unique chunk key guarantees redeliveries never overwrite an existing chunk or get wiped out
        // by an in-flight consumer DeleteIncomingByStorageKeysFast referencing the older chunk.
        var totalRecordSize = MessageFormatV2.BatchRecordHeaderSize + payload.Length;
        var chunkKey = MessageId.GenerateGuidComb();
        Span<byte> keyBuf = stackalloc byte[16];
        ReadOnlySpan<byte> keyBytes = BitConverter.IsLittleEndian
            ? MemoryMarshal.AsBytes(MemoryMarshal.CreateReadOnlySpan(ref chunkKey, 1))
            : WriteGuidToSpan(chunkKey, keyBuf);

        var rc = cursor.Reserve(keyBytes, totalRecordSize, out var reserved, reserveOptions);
        if (rc == MDBResultCode.KeyExist && useAppendData)
            rc = cursor.Reserve(keyBytes, totalRecordSize, out reserved, CursorPutOptions.None);
        ThrowIfError(rc);

        MessageFormatV2.WriteBatchRecordHeader(reserved, messageCount, payload.Length);
        payload.CopyTo(reserved.Slice(MessageFormatV2.BatchRecordHeaderSize));
    }

    /// <summary>
    /// Splits a single V2 batch chunk record into its individual V2 message records inside a dedicated
    /// write transaction on the calling thread. Used lazily only when a consumer requests a batch size
    /// smaller than a stored chunk (e.g. Receive() or small ReceiveBatch).
    /// </summary>
    private void SplitChunkIntoIndividualMessages(LightningDatabase db, ReadOnlySpan<byte> chunkKey16)
    {
        EnterWrite();
        try
        {
            BumpWriteGeneration();
            using var txn = _environment.BeginTransaction();
            byte[]? copyBuf = null;
            try
            {
                using (var cursor = txn.CreateValueCursor(db))
                {
                    if (cursor.Set(chunkKey16) != MDBResultCode.Success)
                    {
                        ThrowIfError(txn.Commit());
                        return;
                    }

                    var span = cursor.CurrentValue;
                    if (!MessageFormatV2.IsBatchRecord(span))
                    {
                        ThrowIfError(txn.Commit());
                        return;
                    }

                    MessageFormatV2.ReadBatchRecordHeader(span, out var msgCount, out var payloadBytes);
                    copyBuf = System.Buffers.ArrayPool<byte>.Shared.Rent(payloadBytes);
                    span.Slice(MessageFormatV2.BatchRecordHeaderSize, payloadBytes).CopyTo(copyBuf);

                    // Delete the chunk record first, then insert each individual V2 message
                    ThrowIfError(cursor.Delete());

                    var copySpan = copyBuf.AsSpan(0, payloadBytes);
                    ref var copyRef = ref MemoryMarshal.GetReference(copySpan);
                    var pos = 0;
                    for (var i = 0; i < msgCount; i++)
                    {
                        var totalLen = BitConverter.IsLittleEndian
                            ? Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref copyRef, pos + MessageFormatV2.OffsetTotalLength))
                            : System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(copySpan.Slice(pos, 4));
                        var msgSpan = copySpan.Slice(pos, totalLen);
                        var msgKey = msgSpan.Slice(MessageFormatV2.OffsetMessageIdentifier, 16);
                        ThrowIfError(cursor.Put(msgKey, msgSpan, CursorPutOptions.None));
                        pos += totalLen;
                    }
                }

                ThrowIfError(txn.Commit());
            }
            finally
            {
                if (copyBuf is not null)
                    System.Buffers.ArrayPool<byte>.Shared.Return(copyBuf);
            }
        }
        finally
        {
            ExitWrite();
        }
    }

    /// <summary>
    /// Deletes a single individual message from an LMDB database inside an open write transaction,
    /// safely preserving sibling messages if the message lives inside a V2 batch chunk record
    /// (whether it is the chunk's first key or an interior message).
    /// </summary>
    private static bool DeleteIndividualMessage(
        LightningTransaction txn,
        LightningDatabase db,
        ReadOnlySpan<byte> targetId16,
        bool checkBatchRecords)
    {
        if (!checkBatchRecords)
        {
            var delRc = txn.Delete(db, targetId16);
            if (delRc == MDBResultCode.Success)
                return true;
            if (delRc == MDBResultCode.NotFound)
                return false;
            throw new StorageException("Error with LightningDB delete operation", delRc);
        }

        var cursor = txn.CreateValueCursor(db);
        try
        {
            var rc = cursor.Set(targetId16);
            if (rc == MDBResultCode.Success)
            {
                var span = cursor.CurrentValue;
                if (!MessageFormatV2.IsBatchRecord(span))
                {
                    ThrowIfError(cursor.Delete());
                    return true;
                }

                // Target is the first message (key) of a batch chunk: unpack siblings and drop target
                return TryUnpackChunkExcludingTarget(ref cursor, span, targetId16);
            }

            if (rc != MDBResultCode.NotFound)
                throw new StorageException("Error with LightningDB delete operation", rc);

            // Fast path for monotonic keys: check immediate preceding record (or Last if target > max key)
            rc = cursor.SetRange(targetId16);
            if (rc == MDBResultCode.Success)
                rc = cursor.Previous();
            else if (rc == MDBResultCode.NotFound)
                rc = cursor.Last();

            if (rc == MDBResultCode.Success)
            {
                var span = cursor.CurrentValue;
                if (MessageFormatV2.IsBatchRecord(span) && TryUnpackChunkExcludingTarget(ref cursor, span, targetId16))
                    return true;
            }

            // Fallback scan over any batch records (handles non-monotonic Guid.NewGuid() or interleaved multi-producer chunks)
            rc = cursor.First();
            while (rc == MDBResultCode.Success)
            {
                var span = cursor.CurrentValue;
                if (MessageFormatV2.IsBatchRecord(span) && TryUnpackChunkExcludingTarget(ref cursor, span, targetId16))
                    return true;
                rc = cursor.Next();
            }

            return false;
        }
        finally
        {
            cursor.Dispose();
        }
    }

    /// <summary>
    /// Locates any V2 batch chunk record containing <paramref name="targetId16"/> inside an open write
    /// transaction and unpacks all of its messages into individual records (without deleting the target).
    /// Used by FailedToSend so per-message retry/expiry updates work transparently on chunked records.
    /// </summary>
    private static bool TrySplitContainingBatchRecord(LightningTransaction txn, LightningDatabase db, ReadOnlySpan<byte> targetId16)
    {
        var cursor = txn.CreateValueCursor(db);
        try
        {
            var rc = cursor.SetRange(targetId16);
            if (rc == MDBResultCode.Success)
            {
                var span = cursor.CurrentValue;
                if (cursor.CurrentKey.SequenceEqual(targetId16)
                    && MessageFormatV2.IsBatchRecord(span)
                    && TryUnpackChunkExcludingTarget(ref cursor, span, ReadOnlySpan<byte>.Empty, requiredId16: targetId16))
                {
                    return true;
                }

                rc = cursor.Previous();
            }
            else if (rc == MDBResultCode.NotFound)
            {
                rc = cursor.Last();
            }

            if (rc == MDBResultCode.Success)
            {
                var span = cursor.CurrentValue;
                if (MessageFormatV2.IsBatchRecord(span)
                    && TryUnpackChunkExcludingTarget(ref cursor, span, ReadOnlySpan<byte>.Empty, requiredId16: targetId16))
                {
                    return true;
                }
            }

            // Fallback scan over any remaining batch records
            rc = cursor.First();
            while (rc == MDBResultCode.Success)
            {
                var span = cursor.CurrentValue;
                if (MessageFormatV2.IsBatchRecord(span)
                    && TryUnpackChunkExcludingTarget(ref cursor, span, ReadOnlySpan<byte>.Empty, requiredId16: targetId16))
                {
                    return true;
                }
                rc = cursor.Next();
            }

            return false;
        }
        finally
        {
            cursor.Dispose();
        }
    }

    private static bool TryUnpackChunkExcludingTarget(
        ref LightningValueCursor cursor,
        scoped ReadOnlySpan<byte> chunkSpan,
        scoped ReadOnlySpan<byte> excludeId16,
        scoped ReadOnlySpan<byte> requiredId16 = default)
    {
        var checkId = requiredId16.Length == 16 ? requiredId16 : excludeId16;
        MessageFormatV2.ReadBatchRecordHeader(chunkSpan, out var msgCount, out var payloadBytes);
        var payload = chunkSpan.Slice(MessageFormatV2.BatchRecordHeaderSize, payloadBytes);

        var found = false;
        var scanPos = 0;
        for (var i = 0; i < msgCount; i++)
        {
            var totalLen = BitConverter.IsLittleEndian
                ? Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref MemoryMarshal.GetReference(payload), scanPos))
                : System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(scanPos));
            if (payload.Slice(scanPos + MessageFormatV2.OffsetMessageIdentifier, 16).SequenceEqual(checkId))
            {
                found = true;
                break;
            }
            scanPos += totalLen;
        }

        if (!found)
            return false;

        var copyBuf = System.Buffers.ArrayPool<byte>.Shared.Rent(payloadBytes);
        try
        {
            payload.CopyTo(copyBuf);

            // Delete the batch record and re-insert each individual message (excluding excludeId16 if provided)
            ThrowIfError(cursor.Delete());

            var copySpan = copyBuf.AsSpan(0, payloadBytes);
            ref var copyRef = ref MemoryMarshal.GetReference(copySpan);
            var pos = 0;
            for (var i = 0; i < msgCount; i++)
            {
                var totalLen = BitConverter.IsLittleEndian
                    ? Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref copyRef, pos + MessageFormatV2.OffsetTotalLength))
                    : System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(copySpan.Slice(pos, 4));
                var msgSpan = copySpan.Slice(pos, totalLen);
                var idSpan = msgSpan.Slice(MessageFormatV2.OffsetMessageIdentifier, 16);
                if (excludeId16.IsEmpty || !idSpan.SequenceEqual(excludeId16))
                {
                    ThrowIfError(cursor.Put(idSpan, msgSpan, CursorPutOptions.None));
                }
                pos += totalLen;
            }

            return true;
        }
        finally
        {
            System.Buffers.ArrayPool<byte>.Shared.Return(copyBuf);
        }
    }

    /// <summary>
    /// Zero-copy storage from array with offset and length.
    /// Optimized to avoid string allocation when all messages go to same queue.
    /// Uses stack-allocated LightningValueCursor + AppendData optimization when configured in LmdbStorageOptions.
    /// </summary>
    public void StoreRawIncoming(RawMessageInfo[] messages, int count)
    {
        CheckDisposed();
        if (count == 0) return;

        EnterWrite();
        try
        {
            BumpWriteGeneration();
            using var txn = _environment.BeginTransaction();
            LightningValueCursor currentCursor = default;
            LightningDatabase? currentDb = null;

            try
            {
                // Check if all messages go to same queue (common case)
                var firstQueueBytes = messages[0].QueueNameBytes.Span;
                var allSameQueue = true;
                for (var i = 1; i < count && allSameQueue; i++)
                {
                    allSameQueue = messages[i].QueueNameBytes.Span.SequenceEqual(firstQueueBytes);
                }

                if (allSameQueue)
                {
                    currentDb = GetCachedDatabaseFromUtf8Fast(firstQueueBytes);
                    currentCursor = txn.CreateValueCursor(currentDb);
                    for (var i = 0; i < count; i++)
                    {
                        ThrowIfError(PutCursor(ref currentCursor, messages[i].MessageId.Span, messages[i].FullMessage.Span, _useAppendData));
                    }
                }
                else
                {
                    for (var i = 0; i < count; i++)
                    {
                        var db = GetCachedDatabaseFromUtf8Fast(messages[i].QueueNameBytes.Span);
                        if (currentDb is null || !ReferenceEquals(db, currentDb))
                        {
                            if (currentDb is not null)
                                currentCursor.Dispose();
                            currentCursor = txn.CreateValueCursor(db);
                            currentDb = db;
                        }
                        ThrowIfError(PutCursor(ref currentCursor, messages[i].MessageId.Span, messages[i].FullMessage.Span, _useAppendData));
                    }
                }

                if (currentDb is not null)
                {
                    currentCursor.Dispose();
                    currentDb = null;
                }

                ThrowIfError(txn.Commit());
            }
            finally
            {
                if (currentDb is not null)
                    currentCursor.Dispose();
            }
        }
        finally
        {
            ExitWrite();
        }
    }

    /// <summary>
    /// Ultra-fast zero-copy storage when queue name is known ahead of time.
    /// Eliminates string allocation, dictionary lookup, and queue name parsing.
    /// Uses AppendData optimization when configured in LmdbStorageOptions.
    /// </summary>
    public void StoreRawIncomingToQueue(string queueName, RawMessageInfo[] messages, int count)
    {
        CheckDisposed();
        if (count == 0) return;

        EnterWrite();
        try
        {
            BumpWriteGeneration();
            var db = GetCachedDatabase(queueName);
            using var tx = _environment.BeginTransaction();
            var putOptions = _useAppendData ? PutOptions.AppendData : PutOptions.None;
            for (var i = 0; i < count; i++)
            {
                tx.Put(db, messages[i].MessageId.Span, messages[i].FullMessage.Span, putOptions);
            }
            tx.Commit();
        }
        finally
        {
            ExitWrite();
        }
    }

    /// <summary>
    /// Maximum performance zero-copy storage with NO lock acquisition.
    /// ONLY use this when you guarantee single-threaded access (e.g., dedicated receiver thread).
    /// Provides the lowest possible latency by eliminating lock overhead.
    /// </summary>
    /// <remarks>
    /// WARNING: This method is NOT thread-safe. Using it from multiple threads concurrently
    /// will result in data corruption. Only use when you have exclusive access to the store.
    /// </remarks>
    public void StoreRawIncomingToQueueUnsafe(LightningDatabase db, RawMessageInfo[] messages, int count)
    {
        if (count == 0) return;

        using var tx = _environment.BeginTransaction();
        for (var i = 0; i < count; i++)
        {
            tx.Put(db, messages[i].MessageId.Span, messages[i].FullMessage.Span);
        }
        tx.Commit();
    }

    /// <summary>
    /// Maximum performance zero-copy storage with AppendData optimization.
    /// Requires keys to be inserted in strictly ascending order (COMB GUIDs with timestamp-first).
    /// Provides ~2x faster inserts by avoiding B+ tree rebalancing.
    /// </summary>
    /// <remarks>
    /// WARNING: This method is NOT thread-safe and requires strictly ascending keys.
    /// If keys are not in ascending order, LMDB will return an error.
    /// Use with fresh MessageId.GenerateRandom() keys which are timestamp-first COMBs.
    /// </remarks>
    public void StoreRawIncomingToQueueUnsafeAppend(LightningDatabase db, RawMessageInfo[] messages, int count)
    {
        if (count == 0) return;

        using var tx = _environment.BeginTransaction();
        for (var i = 0; i < count; i++)
        {
            tx.Put(db, messages[i].MessageId.Span, messages[i].FullMessage.Span, PutOptions.AppendData);
        }
        tx.Commit();
    }

    /// <summary>
    /// Gets a cached database handle for use with unsafe storage methods.
    /// The returned handle can be reused across multiple StoreRawIncomingToQueueUnsafe calls.
    /// </summary>
    public LightningDatabase GetDatabaseHandle(string queueName)
    {
        CheckDisposed();
        return GetCachedDatabase(queueName);
    }

    public void DeleteIncoming(IEnumerable<Message> messages)
    {
        CheckDisposed();
        
        EnterWrite();
        try
        {
            BumpWriteGeneration();
            using var tx = _environment.BeginTransaction();
            ReadOnlyMemory<char> lastQueue = default;
            LightningDatabase? lastDb = null;

            foreach (var message in messages)
            {
                LightningDatabase db;
                if (lastDb is not null && message.Queue.Span.SequenceEqual(lastQueue.Span))
                {
                    db = lastDb;
                }
                else
                {
                    db = GetCachedDatabase(message.Queue.Span);
                    lastQueue = message.Queue;
                    lastDb = db;
                }
                RemoveMessageFromStorage(tx, db, message);
            }
            ThrowIfError(tx.Commit());
        }
        finally
        {
            ExitWrite();
        }
    }

    public void DeleteIncomingByQueue(string queueName, ReadOnlySpan<Message> messages)
        => DeleteIncomingByQueueFast(queueName, messages, expectedWriteGeneration: -1);

    internal unsafe void DeleteIncomingByStorageKeysFast(
        string queueName,
        ReadOnlySpan<byte> flatStorageKeys,
        int keyCount,
        long expectedWriteGeneration)
    {
        CheckDisposed();
        if (keyCount <= 0)
            return;

        var db = GetCachedDatabase(queueName);
        if (!Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                var canTryTruncate = expectedWriteGeneration >= 0
                    && keyCount >= 32
                    && Volatile.Read(ref _writeGeneration) == expectedWriteGeneration;

                BumpWriteGeneration();

                using var txn = _environment.BeginTransaction();
                ExecuteDeleteIncomingByStorageKeysInTxn(txn, db, flatStorageKeys, keyCount, canTryTruncate);
                ThrowIfError(txn.Commit());
            }
            finally
            {
                ExitWrite();
            }
            return;
        }

        fixed (byte* keysPtr = flatStorageKeys)
        {
            EnqueueOrLeadCoalescedWrite(new PendingWriteOp
            {
                Kind = PendingWriteKind.DeleteIncomingByStorageKeys,
                Database = db,
                Ptr = (nint)keysPtr,
                Count = keyCount,
                ExpectedGen = expectedWriteGeneration
            });
        }
    }

    private static void ExecuteDeleteIncomingByStorageKeysInTxn(
        LightningTransaction txn,
        LightningDatabase db,
        ReadOnlySpan<byte> flatStorageKeys,
        int keyCount,
        bool canTryTruncate)
    {
        if (keyCount == 1)
        {
            // Single chunk key (representing up to 512 messages!): direct delete without cursor open/close!
            var rc = txn.Delete(db, flatStorageKeys.Slice(0, 16));
            if (rc != MDBResultCode.Success && rc != MDBResultCode.NotFound)
                throw new StorageException("Error with LightningDB delete operation", rc);
            return;
        }

        var cursor = txn.CreateValueCursor(db);
        var cursorOpen = true;
        try
        {
            if (canTryTruncate && txn.GetEntriesCount(db) == keyCount)
            {
                if (cursor.First() == MDBResultCode.Success
                    && cursor.CurrentKey.SequenceEqual(flatStorageKeys.Slice(0, 16))
                    && cursor.Last() == MDBResultCode.Success
                    && cursor.CurrentKey.SequenceEqual(flatStorageKeys.Slice((keyCount - 1) * 16, 16)))
                {
                    cursor.Dispose();
                    cursorOpen = false;
                    ThrowIfError(txn.TruncateDatabase(db));
                    return;
                }
            }

            for (var i = 0; i < keyCount; i++)
            {
                DeleteKeyWithPinnedCursor(ref cursor, flatStorageKeys.Slice(i * 16, 16), i == 0);
            }
        }
        finally
        {
            if (cursorOpen)
                cursor.Dispose();
        }
    }

    internal void DeleteIncomingByQueueFast(string queueName, ReadOnlySpan<Message> messages, long expectedWriteGeneration)
    {
        CheckDisposed();
        if (messages.IsEmpty)
            return;

        var db = GetCachedDatabase(queueName);
        EnterWrite();
        try
        {
            var canTryTruncate = expectedWriteGeneration >= 0
                && messages.Length >= 32
                && Volatile.Read(ref _writeGeneration) == expectedWriteGeneration;

            BumpWriteGeneration();

            using var txn = _environment.BeginTransaction();
            var cursor = txn.CreateValueCursor(db);
            var cursorOpen = true;
            try
            {
                if (canTryTruncate && txn.GetEntriesCount(db) == messages.Length)
                {
                    Span<byte> firstId = stackalloc byte[16];
                    Span<byte> lastId = stackalloc byte[16];
                    messages[0].Id.MessageIdentifier.TryWriteBytes(firstId);
                    messages[^1].Id.MessageIdentifier.TryWriteBytes(lastId);

                    if (cursor.First() == MDBResultCode.Success
                        && cursor.CurrentKey.SequenceEqual(firstId)
                        && cursor.Last() == MDBResultCode.Success
                        && cursor.CurrentKey.SequenceEqual(lastId))
                    {
                        cursor.Dispose();
                        cursorOpen = false;
                        ThrowIfError(txn.TruncateDatabase(db));
                        ThrowIfError(txn.Commit());
                        return;
                    }
                }

                Span<byte> id = stackalloc byte[16];
                for (var i = 0; i < messages.Length; i++)
                {
                    var guid = messages[i].Id.MessageIdentifier;
                    ReadOnlySpan<byte> idSpan = BitConverter.IsLittleEndian
                        ? MemoryMarshal.AsBytes(MemoryMarshal.CreateReadOnlySpan(ref guid, 1))
                        : WriteGuidToSpan(guid, id);

                    if (!TryDeleteKeyWithPinnedCursor(ref cursor, idSpan, i == 0, rejectBatchRecords: _v2Serializer is not null) && _v2Serializer is not null)
                    {
                        cursor.Dispose();
                        cursorOpen = false;
                        DeleteIndividualMessage(txn, db, idSpan, checkBatchRecords: true);
                        cursor = txn.CreateValueCursor(db);
                        cursorOpen = true;
                    }
                }

                if (cursorOpen)
                {
                    cursor.Dispose();
                    cursorOpen = false;
                }
                ThrowIfError(txn.Commit());
            }
            finally
            {
                if (cursorOpen)
                    cursor.Dispose();
            }
        }
        finally
        {
            ExitWrite();
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ReadOnlySpan<byte> WriteGuidToSpan(Guid guid, Span<byte> buffer)
    {
        guid.TryWriteBytes(buffer);
        return buffer;
    }

    private static bool TryDeleteKeyWithPinnedCursor(
        ref LightningValueCursor cursor,
        scoped ReadOnlySpan<byte> id,
        bool isFirst,
        bool rejectBatchRecords = false)
    {
        if (!isFirst)
        {
            if (cursor.GetCurrent() == MDBResultCode.Success && cursor.CurrentKey.SequenceEqual(id))
            {
                if (rejectBatchRecords && MessageFormatV2.IsBatchRecord(cursor.CurrentValue))
                    return false;
                ThrowIfError(cursor.Delete());
                return true;
            }
        }

        var rc = cursor.Set(id);
        if (rc == MDBResultCode.Success)
        {
            if (rejectBatchRecords && MessageFormatV2.IsBatchRecord(cursor.CurrentValue))
                return false;
            ThrowIfError(cursor.Delete());
            return true;
        }
        if (rc != MDBResultCode.NotFound)
        {
            throw new StorageException("Error with LightningDB delete operation", rc);
        }
        return false;
    }

    private LightningDatabase GetCachedDatabase(string queueName)
    {
        if (_cachedDatabases.TryGetValue(queueName, out var cachedDb))
            return cachedDb;
        
        throw new QueueDoesNotExistException(queueName);
    }

    private LightningDatabase GetCachedDatabase(ReadOnlySpan<char> queueName)
    {
        var lookup = _cachedDatabases.GetAlternateLookup<ReadOnlySpan<char>>();
        if (lookup.TryGetValue(queueName, out var cachedDb))
            return cachedDb;

        throw new QueueDoesNotExistException(queueName.ToString());
    }

    private LightningDatabase GetCachedDatabaseFromUtf8(ReadOnlySpan<byte> queueNameUtf8)
    {
        var maxChars = Encoding.UTF8.GetMaxCharCount(queueNameUtf8.Length);
        if (maxChars <= 256)
        {
            Span<char> charBuffer = stackalloc char[maxChars];
            var charCount = Encoding.UTF8.GetChars(queueNameUtf8, charBuffer);
            return GetCachedDatabase(charBuffer[..charCount]);
        }

        return GetCachedDatabase(Encoding.UTF8.GetString(queueNameUtf8));
    }

    public LmdbTransaction BeginTransaction()
    {
        CheckDisposed();
        
        EnterWrite();
        try
        {
            BumpWriteGeneration();
            BumpOutgoingWriteGeneration();
            // Note: When returning a transaction, caller is responsible for commit/rollback
            var tx = _environment.BeginTransaction();
            return _rwLock is not null
                ? new LmdbTransaction(tx, _rwLock)
                : new LmdbTransaction(tx, _writeLock);
        }
        catch
        {
            ExitWrite();
            throw;
        }
    }

    public void FailedToSend(bool shouldRemove = false, params IEnumerable<Message> messages)
    {
        CheckDisposed();
        
        EnterWrite();
        try
        {
            BumpOutgoingWriteGeneration();
            using var tx = _environment.BeginTransaction();
            foreach (var message in messages)
            {
                FailedToSend(tx, message);
            }
            ThrowIfError(tx.Commit());
        }
        finally
        {
            ExitWrite();
        }
    }

    public void SuccessfullySent(params IEnumerable<Message> messages)
    {
        CheckDisposed();

        EnterWrite();
        try
        {
            BumpOutgoingWriteGeneration();
            using var tx = _environment.BeginTransaction();
            SuccessfullySent(tx, messages);
            ThrowIfError(tx.Commit());
        }
        finally
        {
            ExitWrite();
        }
    }

    public void SuccessfullySentByIds(IEnumerable<ReadOnlyMemory<byte>> messageIds)
    {
        CheckDisposed();

        EnterWrite();
        try
        {
            BumpOutgoingWriteGeneration();
            var db = _outgoingDb;
            using var tx = _environment.BeginTransaction();
            foreach (var messageId in messageIds)
            {
                if (_v2Serializer is not null)
                {
                    DeleteIndividualMessage(tx, db, messageId.Span, checkBatchRecords: true);
                }
                else
                {
                    var result = tx.Delete(db, messageId.Span);
                    if (result != MDBResultCode.Success && result != MDBResultCode.NotFound)
                        throw new StorageException("Error with LightningDB delete operation", result);
                }
            }
            ThrowIfError(tx.Commit());
        }
        finally
        {
            ExitWrite();
        }
    }

    public void SuccessfullySentByFlatIds(ReadOnlySpan<byte> flatMessageIds, int count)
        => SuccessfullySentByFlatIdsFast(flatMessageIds, count, expectedOutgoingGeneration: -1);

    internal unsafe void SuccessfullySentByFlatIdsFast(ReadOnlySpan<byte> flatMessageIds, int count, long expectedOutgoingGeneration)
    {
        CheckDisposed();
        if (count <= 0)
            return;

        if (!Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                var canTryTruncate = expectedOutgoingGeneration >= 0
                    && count >= 32
                    && Volatile.Read(ref _outgoingWriteGeneration) == expectedOutgoingGeneration;

                BumpOutgoingWriteGeneration();

                using var txn = _environment.BeginTransaction();
                ExecuteSuccessfullySentByFlatIdsInTxn(txn, flatMessageIds, count, canTryTruncate);
                ThrowIfError(txn.Commit());
            }
            finally
            {
                ExitWrite();
            }
            return;
        }

        fixed (byte* idsPtr = flatMessageIds)
        {
            EnqueueOrLeadCoalescedWrite(new PendingWriteOp
            {
                Kind = PendingWriteKind.SuccessfullySentFlatIds,
                Ptr = (nint)idsPtr,
                Count = count,
                ExpectedGen = expectedOutgoingGeneration
            });
        }
    }

    private void ExecuteSuccessfullySentByFlatIdsInTxn(
        LightningTransaction txn,
        ReadOnlySpan<byte> flatMessageIds,
        int count,
        bool canTryTruncate)
    {
        if (count == 1)
        {
            var rc = txn.Delete(_outgoingDb, flatMessageIds.Slice(0, 16));
            if (rc != MDBResultCode.Success && rc != MDBResultCode.NotFound)
                throw new StorageException("Error with LightningDB delete operation", rc);
            return;
        }

        var cursor = txn.CreateValueCursor(_outgoingDb);
        var cursorOpen = true;
        try
        {
            if (canTryTruncate && txn.GetEntriesCount(_outgoingDb) == count)
            {
                if (cursor.First() == MDBResultCode.Success
                    && cursor.CurrentKey.SequenceEqual(flatMessageIds.Slice(0, 16))
                    && cursor.Last() == MDBResultCode.Success
                    && cursor.CurrentKey.SequenceEqual(flatMessageIds.Slice((count - 1) * 16, 16)))
                {
                    cursor.Dispose();
                    cursorOpen = false;
                    ThrowIfError(txn.TruncateDatabase(_outgoingDb));
                    return;
                }
            }

            for (var i = 0; i < count; i++)
            {
                DeleteKeyWithPinnedCursor(ref cursor, flatMessageIds.Slice(i * 16, 16), i == 0);
            }
        }
        finally
        {
            if (cursorOpen)
                cursor.Dispose();
        }
    }

    public void SuccessfullySentByFlatIdBatches(ReadOnlySpan<ReadOnlyMemory<byte>> flatIdBatches)
        => SuccessfullySentByFlatIdBatchesFast(flatIdBatches, expectedOutgoingGeneration: -1);

    internal void SuccessfullySentByFlatIdBatchesFast(ReadOnlySpan<ReadOnlyMemory<byte>> flatIdBatches, long expectedOutgoingGeneration)
    {
        CheckDisposed();
        if (flatIdBatches.IsEmpty)
            return;

        if (!Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                var canTryTruncate = expectedOutgoingGeneration >= 0
                    && Volatile.Read(ref _outgoingWriteGeneration) == expectedOutgoingGeneration;

                BumpOutgoingWriteGeneration();

                using var txn = _environment.BeginTransaction();
                ExecuteSuccessfullySentByFlatIdBatchesInTxn(txn, flatIdBatches, canTryTruncate);
                ThrowIfError(txn.Commit());
            }
            finally
            {
                ExitWrite();
            }
            return;
        }

        EnqueueOrLeadCoalescedWrite(new PendingWriteOp
        {
            Kind = PendingWriteKind.SuccessfullySentFlatIdBatches,
            ExpectedGen = expectedOutgoingGeneration
        }, idBatches: flatIdBatches);
    }

    private void ExecuteSuccessfullySentByFlatIdBatchesInTxn(
        LightningTransaction txn,
        ReadOnlySpan<ReadOnlyMemory<byte>> flatIdBatches,
        bool canTryTruncate)
    {
        var cursor = txn.CreateValueCursor(_outgoingDb);
        var cursorOpen = true;
        try
        {
            if (canTryTruncate)
            {
                var totalIds = 0;
                for (var b = 0; b < flatIdBatches.Length; b++)
                    totalIds += flatIdBatches[b].Length / 16;

                if (totalIds >= 32 && txn.GetEntriesCount(_outgoingDb) == totalIds)
                {
                    var firstBatchSpan = flatIdBatches[0].Span;
                    var lastBatchSpan = flatIdBatches[^1].Span;
                    if (firstBatchSpan.Length >= 16 && lastBatchSpan.Length >= 16)
                    {
                        if (cursor.First() == MDBResultCode.Success
                            && cursor.CurrentKey.SequenceEqual(firstBatchSpan.Slice(0, 16))
                            && cursor.Last() == MDBResultCode.Success
                            && cursor.CurrentKey.SequenceEqual(lastBatchSpan.Slice(lastBatchSpan.Length - 16, 16)))
                        {
                            cursor.Dispose();
                            cursorOpen = false;
                            ThrowIfError(txn.TruncateDatabase(_outgoingDb));
                            return;
                        }
                    }
                }
            }

            var isFirst = true;
            for (var b = 0; b < flatIdBatches.Length; b++)
            {
                var span = flatIdBatches[b].Span;
                var count = span.Length / 16;
                for (var i = 0; i < count; i++)
                {
                    DeleteKeyWithPinnedCursor(ref cursor, span.Slice(i * 16, 16), isFirst);
                    isFirst = false;
                }
            }
        }
        finally
        {
            if (cursorOpen)
                cursor.Dispose();
        }
    }

    public int ReadOutgoingGroups(
        List<PooledOutgoingGroup> groups,
        int maxMessages,
        int maxBytes,
        int frameHeaderOffset,
        ReadOnlySpan<byte> afterKey,
        Span<byte> lastKeyBuffer)
        => ReadOutgoingGroups(groups, maxMessages, maxBytes, frameHeaderOffset, afterKey, lastKeyBuffer, out _);

    public int ReadOutgoingGroups(
        List<PooledOutgoingGroup> groups,
        int maxMessages,
        int maxBytes,
        int frameHeaderOffset,
        ReadOnlySpan<byte> afterKey,
        Span<byte> lastKeyBuffer,
        out bool hasMore)
    {
        hasMore = false;
        CheckDisposed();
        if (maxMessages <= 0)
            return 0;

        EnterRead();
        PooledReadSession? session = null;
        try
        {
            session = RentReadSession();
            var cursor = session.GetOrRenewCursor(_outgoingDb);

            MDBResultCode rc;
            ReadOnlySpan<byte> keySpan;
            ReadOnlySpan<byte> valueSpan;

            if (afterKey.Length == 16)
            {
                rc = cursor.SetRange(afterKey, out keySpan, out valueSpan);
                if (rc != MDBResultCode.Success)
                    return 0;

                if (keySpan.SequenceEqual(afterKey))
                {
                    (rc, var nextKey, var nextVal) = cursor.Next();
                    keySpan = nextKey.AsSpan();
                    valueSpan = nextVal.AsSpan();
                }
            }
            else
            {
                (rc, var firstKey, var firstVal) = cursor.First();
                keySpan = firstKey.AsSpan();
                valueSpan = firstVal.AsSpan();
            }

            var total = 0;
            var totalBytes = 0;
            PooledOutgoingGroup? lastGroup = null;
            ReadOnlySpan<byte> lastKeySpan = default;
            var isV2 = _v2Serializer is not null;

            while (rc == MDBResultCode.Success)
            {
                if (isV2 && MessageFormatV2.IsBatchRecord(valueSpan))
                {
                    MessageFormatV2.ReadBatchRecordHeader(valueSpan, out var chunkMsgCount, out var chunkPayloadBytes);
                    if (total > 0 && (total + chunkMsgCount > maxMessages || frameHeaderOffset + totalBytes + chunkPayloadBytes > maxBytes))
                    {
                        hasMore = true;
                        break;
                    }

                    var payloadSpan = valueSpan.Slice(MessageFormatV2.BatchRecordHeaderSize, chunkPayloadBytes);
                    if (MessageFormatV2.TryReadRoutingSpans(payloadSpan, out _, out var chunkQueueUtf8, out var chunkDestUtf8))
                    {
                        var target = FindOrRentOutgoingGroup(groups, ref lastGroup, chunkDestUtf8, chunkQueueUtf8, frameHeaderOffset, maxBytes, maxMessages);
                        target.AppendRawBatch(keySpan, payloadSpan, chunkMsgCount);
                        lastKeySpan = keySpan;

                        total += chunkMsgCount;
                        totalBytes += chunkPayloadBytes;
                        if (total >= maxMessages)
                        {
                            hasMore = cursor.Next().resultCode == MDBResultCode.Success;
                            break;
                        }
                    }

                    (rc, var nk, var nv) = cursor.Next();
                    keySpan = nk.AsSpan();
                    valueSpan = nv.AsSpan();
                    continue;
                }

                // Stay strictly within maxBytes (e.g. 256 KB L2-friendly cap) once at least 1 message is added
                if (total > 0 && frameHeaderOffset + totalBytes + valueSpan.Length > maxBytes)
                {
                    hasMore = true;
                    break;
                }

                var hasRouting = isV2
                    ? MessageFormatV2.TryReadRoutingSpans(valueSpan, out var msgId, out var queueUtf8, out var destUtf8)
                    : _serializer.TryReadRoutingSpans(valueSpan, out msgId, out queueUtf8, out destUtf8);

                if (hasRouting)
                {
                    var target = FindOrRentOutgoingGroup(groups, ref lastGroup, destUtf8, queueUtf8, frameHeaderOffset, maxBytes, maxMessages);

                    target.AppendRawMessage(msgId, valueSpan);
                    lastKeySpan = keySpan;

                    total++;
                    totalBytes += valueSpan.Length;
                    if (total >= maxMessages)
                    {
                        // Peek whether at least one more message exists so pipelining only starts when needed
                        hasMore = cursor.Next().resultCode == MDBResultCode.Success;
                        break;
                    }
                }

                (rc, var nextK, var nextV) = cursor.Next();
                keySpan = nextK.AsSpan();
                valueSpan = nextV.AsSpan();
            }

            if (total > 0 && lastKeyBuffer.Length >= 16 && lastKeySpan.Length >= 16)
            {
                lastKeySpan[..16].CopyTo(lastKeyBuffer);
            }

            return total;
        }
        finally
        {
            if (session is not null)
                ReturnReadSession(session);
            ExitRead();
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static PooledOutgoingGroup FindOrRentOutgoingGroup(
        List<PooledOutgoingGroup> groups,
        ref PooledOutgoingGroup? lastGroup,
        ReadOnlySpan<byte> destUtf8,
        ReadOnlySpan<byte> queueUtf8,
        int frameHeaderOffset,
        int maxBytes,
        int maxMessages)
    {
        if (lastGroup is not null && lastGroup.MatchesRoute(destUtf8, queueUtf8))
            return lastGroup;

        for (var i = 0; i < groups.Count; i++)
        {
            if (groups[i].MatchesRoute(destUtf8, queueUtf8))
            {
                lastGroup = groups[i];
                return lastGroup;
            }
        }

        var created = PooledOutgoingGroup.Rent(destUtf8, queueUtf8, frameHeaderOffset,
            initialBufferCapacity: Math.Min(Math.Max(maxBytes / 4, 65536), 262144),
            initialMessageCapacity: Math.Min(Math.Max(maxMessages, 256), 2048));
        groups.Add(created);
        lastGroup = created;
        return created;
    }

    public Message? GetMessage(string queueName, MessageId messageId)
    {
        CheckDisposed();
        Span<byte> id = stackalloc byte[16];
        messageId.MessageIdentifier.TryWriteBytes(id);
        
        EnterRead();
        try
        {
            using var tx = _environment.BeginTransaction(TransactionBeginFlags.ReadOnly);
            var db = GetCachedDatabase(queueName);
            var getRc = tx.Get(db, id, out var messageBuffer);
            ThrowIfReadError(getRc);
            if (getRc == MDBResultCode.Success)
            {
                if (_v2Serializer is not null && MessageFormatV2.IsBatchRecord(messageBuffer))
                {
                    if (TryFindMessageInBatchRecord(messageBuffer, id, out var foundSpan))
                        return _v2Serializer.ToMessage(foundSpan);
                    return null;
                }
                return _serializer.ToMessage(messageBuffer);
            }

            if (_v2Serializer is not null)
            {
                using var cursor = tx.CreateValueCursor(db);
                var setRc = cursor.SetRange(id);
                MDBResultCode candRc;
                if (setRc == MDBResultCode.Success)
                    candRc = cursor.Previous();
                else if (setRc == MDBResultCode.NotFound)
                    candRc = cursor.Last();
                else
                    return null;

                if (candRc == MDBResultCode.Success)
                {
                    var candSpan = cursor.CurrentValue;
                    if (MessageFormatV2.IsBatchRecord(candSpan) && TryFindMessageInBatchRecord(candSpan, id, out var foundSpan))
                        return _v2Serializer.ToMessage(foundSpan);
                }

                // Fallback scan over any batch records (handles non-monotonic or interleaved multi-producer chunks)
                if (_hasBatchRecords && cursor.TryMoveFirst())
                {
                    do
                    {
                        var scanSpan = cursor.CurrentValue;
                        if (MessageFormatV2.IsBatchRecord(scanSpan) && TryFindMessageInBatchRecord(scanSpan, id, out var foundSpan))
                            return _v2Serializer.ToMessage(foundSpan);
                    } while (cursor.TryMoveNext());
                }
            }

            return null;
        }
        finally
        {
            ExitRead();
        }
    }

    private static bool TryFindMessageInBatchRecord(ReadOnlySpan<byte> batchRecord, ReadOnlySpan<byte> targetId16, out ReadOnlySpan<byte> messageSpan)
    {
        MessageFormatV2.ReadBatchRecordHeader(batchRecord, out var msgCount, out var payloadBytes);
        var payload = batchRecord.Slice(MessageFormatV2.BatchRecordHeaderSize, payloadBytes);
        var pos = 0;
        for (var i = 0; i < msgCount; i++)
        {
            var totalLen = BitConverter.IsLittleEndian
                ? Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref MemoryMarshal.GetReference(payload), pos))
                : System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(pos));
            if (payload.Slice(pos + MessageFormatV2.OffsetMessageIdentifier, 16).SequenceEqual(targetId16))
            {
                messageSpan = payload.Slice(pos, totalLen);
                return true;
            }
            pos += totalLen;
        }
        messageSpan = default;
        return false;
    }

    public string[] GetAllQueues()
    {
        CheckDisposed();
        // Filter out the outgoing queue
        return GetAllQueuesImpl()
            .Where(queueName => queueName != OutgoingQueue)
            .ToArray();
    }

    public void ClearAllStorage()
    {
        CheckDisposed();
        var queueNames = GetAllQueuesImpl();
        
        EnterWrite();
        try
        {
            BumpWriteGeneration();
            BumpOutgoingWriteGeneration();
            using var tx = _environment.BeginTransaction();
            foreach (var queueName in queueNames)
            {
                var db = GetCachedDatabase(queueName);
                ThrowIfError(tx.TruncateDatabase(db));
            }

            ThrowIfError(tx.Commit());
        }
        finally
        {
            ExitWrite();
        }
    }

    private List<string> GetAllQueuesImpl()
    {
        // Pre-allocate with a reasonable size to avoid resizing
        List<string> list = [with(10)];
        
        EnterRead();
        try
        {
            using var tx = _environment.BeginTransaction(TransactionBeginFlags.ReadOnly);
            using var db = tx.OpenDatabase();
            using var cursor = tx.CreateValueCursor(db);

            // LMDB 1.0 stores named database keys NUL-terminated; filter via IsDatabase and trim trailing NUL bytes
            if (cursor.TryMoveFirst())
            {
                do
                {
                    if (cursor.IsDatabase)
                    {
                        var keyBytes = cursor.CurrentKey.TrimEnd((byte)0);
                        var queueName = Encoding.UTF8.GetString(keyBytes);
                        list.Add(queueName);
                    }
                } while (cursor.TryMoveNext());
            }
        }
        finally
        {
            ExitRead();
        }
        return list;
    }

    private void SuccessfullySent(LightningTransaction tx, params IEnumerable<Message> messages)
    {
        RemoveMessagesFromStorage(tx, OutgoingQueue, messages);
    }

    private delegate T ValueDecoder<out T>(ReadOnlySpan<byte> valueSpan);

    // Streaming enumeration that yields decoded values one at a time for better memory efficiency
    private sealed class LmdbCursorEnumerable<T>(LmdbMessageStore store, string queueName, ValueDecoder<T> decoder) : IEnumerable<T>
    {
        public IEnumerator<T> GetEnumerator() => new LmdbCursorEnumerator<T>(store, queueName, decoder);
        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
    }

    private sealed class LmdbCursorEnumerator<T> : IEnumerator<T>
    {
        private readonly LmdbMessageStore _store;
        private readonly string _queueName;
        private readonly ValueDecoder<T> _decoder;
        private LightningTransaction? _transaction;
        private LightningDatabase? _database;
        private LightningCursor? _cursor;
        private IEnumerator<(MDBValue key, MDBValue value)>? _cursorEnumerator;
        private MDBValue _currentBatchValue;
        private int _batchPos;
        private int _batchRemaining;
        private bool _disposed;

        public LmdbCursorEnumerator(LmdbMessageStore store, string queueName, ValueDecoder<T> decoder)
        {
            _store = store;
            _queueName = queueName;
            _decoder = decoder;
            Initialize();
        }

        private void Initialize()
        {
            _store.EnterRead();
            try
            {
                _transaction = _store._environment.BeginTransaction(TransactionBeginFlags.ReadOnly);
                _database = _store.GetCachedDatabase(_queueName);
                _cursor = _transaction.CreateCursor(_database);
                _cursorEnumerator = _cursor.AsEnumerable().GetEnumerator();
            }
            catch
            {
                Cleanup();
                throw;
            }
        }

        public T Current { get; private set; } = default!;

        object? System.Collections.IEnumerator.Current => Current;

        public bool MoveNext()
        {
            if (_disposed || _cursorEnumerator is null)
                return false;

            try
            {
                if (_batchRemaining > 0)
                {
                    var batchSpan = _currentBatchValue.AsSpan();
                    var totalLen = BitConverter.IsLittleEndian
                        ? Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref MemoryMarshal.GetReference(batchSpan), _batchPos))
                        : System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(batchSpan.Slice(_batchPos));
                    Current = _decoder(batchSpan.Slice(_batchPos, totalLen));
                    _batchPos += totalLen;
                    _batchRemaining--;
                    return true;
                }

                if (_cursorEnumerator.MoveNext())
                {
                    var (_, value) = _cursorEnumerator.Current;
                    var valSpan = value.AsSpan();
                    if (_store._v2Serializer is not null && MessageFormatV2.IsBatchRecord(valSpan))
                    {
                        MessageFormatV2.ReadBatchRecordHeader(valSpan, out var msgCount, out _);
                        _currentBatchValue = value;
                        _batchPos = MessageFormatV2.BatchRecordHeaderSize;
                        _batchRemaining = msgCount;

                        var totalLen = BitConverter.IsLittleEndian
                            ? Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref MemoryMarshal.GetReference(valSpan), _batchPos))
                            : System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(valSpan.Slice(_batchPos));
                        Current = _decoder(valSpan.Slice(_batchPos, totalLen));
                        _batchPos += totalLen;
                        _batchRemaining--;
                        return true;
                    }

                    Current = _decoder(valSpan);
                    return true;
                }
            }
            catch
            {
                return false;
            }

            return false;
        }

        public void Reset()
        {
            Cleanup();
            Initialize();
        }

        private void Cleanup()
        {
            try
            {
                _cursorEnumerator?.Dispose();
                _cursor?.Dispose();
                _transaction?.Dispose();
            }
            finally
            {
                _store.ExitRead();
                _cursorEnumerator = null;
                _cursor = null;
                _database = null;
                _transaction = null;
                _batchRemaining = 0;
                _batchPos = 0;
            }
        }

        public void Dispose()
        {
            if (!_disposed)
            {
                Cleanup();
                _disposed = true;
            }
        }
    }

    private RawOutgoingMessage DecodeRawOutgoing(ReadOnlySpan<byte> valueSpan)
    {
        // Copy bytes to array since MDBValue is only valid during enumeration step
        var valueArray = valueSpan.ToArray();
        return _serializer.ReadOutgoingRouting(valueArray);
    }

    public IEnumerable<Message> PersistedIncoming(string queueName)
    {
        CheckDisposed();
        return new LmdbCursorEnumerable<Message>(this, queueName, _serializer.ToMessage);
    }

    internal unsafe int TryProcessIncomingBatch(
        string queueName,
        MessageBatchContinueHandler handler,
        int maxBatchSize,
        ReadOnlySpan<byte> previousFirstKey,
        ReadOnlySpan<byte> previousLastKey,
        Span<byte> firstKeyBuffer,
        Span<byte> lastKeyBuffer,
        out bool hasMore,
        out bool keepRunning,
        out bool acknowledged)
    {
        hasMore = false;
        keepRunning = true;
        acknowledged = false;
        CheckDisposed();
        if (maxBatchSize <= 0)
            return 0;

        // V1 / non-V2 fallback: reuse ReadIncomingBatchWithKeys + pooled Message[]
        if (_v2Serializer is null)
        {
            var rented = System.Buffers.ArrayPool<Message>.Shared.Rent(maxBatchSize);
            var keysBuf = System.Buffers.ArrayPool<byte>.Shared.Rent(maxBatchSize * 16);
            try
            {
                var readWriteGen = CaptureWriteGeneration();
                byte[]? unusedSlab = null;
                var count = ReadIncomingBatchCore(
                    queueName,
                    rented.AsSpan(0, maxBatchSize),
                    previousFirstKey,
                    previousLastKey,
                    firstKeyBuffer,
                    lastKeyBuffer,
                    keysBuf.AsSpan(0, maxBatchSize * 16),
                    out var keyCount,
                    out hasMore,
                    usePooledSlab: false,
                    ref unusedSlab);
                if (count == 0)
                    return 0;

                var acked = false;
                var view = new MessageBatchView(rented.AsSpan(0, count), ref acked);
                keepRunning = handler(view);
                acknowledged = acked;
                if (acked && keyCount > 0)
                    DeleteIncomingByStorageKeysFast(queueName, keysBuf.AsSpan(0, keyCount * 16), keyCount, readWriteGen);
                return count;
            }
            finally
            {
                System.Buffers.ArrayPool<Message>.Shared.Return(rented, clearArray: true);
                System.Buffers.ArrayPool<byte>.Shared.Return(keysBuf);
            }
        }

        var db = GetCachedDatabase(queueName);
        Span<byte> chunkKeyToSplit = stackalloc byte[16];

        var storageKeys = _tlsStorageKeys;
        var neededKeyBytes = maxBatchSize * 16;
        if (storageKeys is null || storageKeys.Length < neededKeyBytes)
        {
            storageKeys = new byte[Math.Max(neededKeyBytes, 512 * 16)];
            _tlsStorageKeys = storageKeys;
        }

        for (var splitAttempt = 0; splitAttempt < 8; splitAttempt++)
        {
            var needSplit = false;
            var readWriteGen = CaptureWriteGeneration();
            var count = 0;
            var keyCount = 0;
            var acked = false;

            // STRICT LMDB THREAD AFFINITY:
            // Read transaction begins, handler executes synchronously over mmap pages, and read transaction
            // resets/closes in finally — all on this exact thread BEFORE any write tx or return.
            EnterRead();
            PooledReadSession? session = null;
            try
            {
                session = RentReadSession();
                var cursor = session.GetOrRenewCursor(db);

                var (rc, firstK, firstV) = cursor.First();
                if (rc != MDBResultCode.Success)
                    return 0;

                ReadOnlySpan<byte> keySpan = firstK.AsSpan();
                ReadOnlySpan<byte> valSpan = firstV.AsSpan();

                if (previousFirstKey.Length == 16
                    && previousLastKey.Length == 16
                    && keySpan.SequenceEqual(previousFirstKey))
                {
                    rc = cursor.SetRange(previousLastKey, out keySpan, out valSpan);
                    if (rc != MDBResultCode.Success)
                        return 0;

                    if (keySpan.SequenceEqual(previousLastKey))
                    {
                        (rc, var nextK, var nextV) = cursor.Next();
                        keySpan = nextK.AsSpan();
                        valSpan = nextV.AsSpan();
                    }
                }

                if (rc != MDBResultCode.Success)
                    return 0;

                var slices = _tlsReadSlices;
                if (slices is null || slices.Length < maxBatchSize)
                {
                    slices = new MdbSlice[Math.Max(maxBatchSize, 512)];
                    _tlsReadSlices = slices;
                }

                ReadOnlySpan<byte> lastKeySpan = default;
                var keysSpan = storageKeys.AsSpan();

                while (rc == MDBResultCode.Success && count < maxBatchSize)
                {
                    if (MessageFormatV2.IsBatchRecord(valSpan))
                    {
                        MessageFormatV2.ReadBatchRecordHeader(valSpan, out var chunkMsgCount, out _);
                        if (count == 0 && chunkMsgCount > maxBatchSize)
                        {
                            if (keySpan.Length >= 16)
                                keySpan[..16].CopyTo(chunkKeyToSplit);
                            needSplit = true;
                            break;
                        }

                        if (count > 0 && count + chunkMsgCount > maxBatchSize)
                        {
                            hasMore = true;
                            break;
                        }

                        if (count == 0 && firstKeyBuffer.Length >= 16 && keySpan.Length >= 16)
                            keySpan[..16].CopyTo(firstKeyBuffer);
                        lastKeySpan = keySpan;

                        if (keySpan.Length >= 16)
                        {
                            keySpan[..16].CopyTo(keysSpan.Slice(keyCount * 16, 16));
                            keyCount++;
                        }

                        var payloadPtr = (byte*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(valSpan)) + MessageFormatV2.BatchRecordHeaderSize;
                        var pos = 0;
                        for (var i = 0; i < chunkMsgCount; i++)
                        {
                            var msgPtr = payloadPtr + pos;
                            var msgLen = BitConverter.IsLittleEndian
                                ? Unsafe.ReadUnaligned<int>(msgPtr + MessageFormatV2.OffsetTotalLength)
                                : System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(new ReadOnlySpan<byte>(msgPtr, 4));
                            slices[count++] = new MdbSlice((nint)msgPtr, msgLen);
                            pos += msgLen;
                        }
                    }
                    else
                    {
                        if (count == 0 && firstKeyBuffer.Length >= 16 && keySpan.Length >= 16)
                            keySpan[..16].CopyTo(firstKeyBuffer);
                        lastKeySpan = keySpan;

                        if (keySpan.Length >= 16)
                        {
                            keySpan[..16].CopyTo(keysSpan.Slice(keyCount * 16, 16));
                            keyCount++;
                        }

                        slices[count++] = new MdbSlice((nint)Unsafe.AsPointer(ref MemoryMarshal.GetReference(valSpan)), valSpan.Length);
                    }

                    if (count < maxBatchSize)
                    {
                        (rc, var nk, var nv) = cursor.Next();
                        keySpan = nk.AsSpan();
                        valSpan = nv.AsSpan();
                    }
                    else
                    {
                        hasMore = cursor.Next().resultCode == MDBResultCode.Success;
                    }
                }

                if (!needSplit && count > 0)
                {
                    if (lastKeyBuffer.Length >= 16 && lastKeySpan.Length >= 16)
                        lastKeySpan[..16].CopyTo(lastKeyBuffer);

                    var batchView = new MessageBatchView(slices.AsSpan(0, count), _v2Serializer, ref acked);
                    keepRunning = handler(batchView);
                }
            }
            finally
            {
                if (session is not null)
                    ReturnReadSession(session);
                ExitRead();
            }

            if (needSplit)
            {
                SplitChunkIntoIndividualMessages(db, chunkKeyToSplit);
                continue;
            }

            acknowledged = acked;
            if (acked && keyCount > 0)
            {
                // Read tx is already closed above; now delete acknowledged storage keys synchronously on this same thread
                DeleteIncomingByStorageKeysFast(queueName, storageKeys.AsSpan(0, keyCount * 16), keyCount, readWriteGen);
            }

            return count;
        }

        return 0;
    }

    public int ReadIncomingBatch(
        string queueName,
        Span<Message> destination,
        ReadOnlySpan<byte> previousFirstKey,
        ReadOnlySpan<byte> previousLastKey,
        Span<byte> firstKeyBuffer,
        Span<byte> lastKeyBuffer)
    {
        byte[]? unusedSlab = null;
        return ReadIncomingBatchCore(
            queueName, destination, previousFirstKey, previousLastKey,
            firstKeyBuffer, lastKeyBuffer, Span<byte>.Empty, out _, out _,
            usePooledSlab: false, ref unusedSlab);
    }

    public int ReadIncomingBatch(
        string queueName,
        Span<Message> destination,
        ReadOnlySpan<byte> previousFirstKey,
        ReadOnlySpan<byte> previousLastKey,
        Span<byte> firstKeyBuffer,
        Span<byte> lastKeyBuffer,
        ref byte[]? pooledPayloadSlab)
        => ReadIncomingBatchCore(
            queueName, destination, previousFirstKey, previousLastKey,
            firstKeyBuffer, lastKeyBuffer, Span<byte>.Empty, out _, out _,
            usePooledSlab: true, ref pooledPayloadSlab);

    internal int ReadIncomingBatchWithKeys(
        string queueName,
        Span<Message> destination,
        ReadOnlySpan<byte> previousFirstKey,
        ReadOnlySpan<byte> previousLastKey,
        Span<byte> firstKeyBuffer,
        Span<byte> lastKeyBuffer,
        Span<byte> storageKeysBuffer,
        out int storageKeyCount,
        out bool hasMore,
        bool usePooledSlab,
        ref byte[]? pooledPayloadSlab)
        => ReadIncomingBatchCore(
            queueName, destination, previousFirstKey, previousLastKey,
            firstKeyBuffer, lastKeyBuffer, storageKeysBuffer, out storageKeyCount, out hasMore,
            usePooledSlab, ref pooledPayloadSlab);

    private unsafe int ReadIncomingBatchCore(
        string queueName,
        Span<Message> destination,
        ReadOnlySpan<byte> previousFirstKey,
        ReadOnlySpan<byte> previousLastKey,
        Span<byte> firstKeyBuffer,
        Span<byte> lastKeyBuffer,
        Span<byte> storageKeysBuffer,
        out int storageKeyCount,
        out bool hasMore,
        bool usePooledSlab,
        ref byte[]? pooledPayloadSlab)
    {
        storageKeyCount = 0;
        hasMore = false;
        CheckDisposed();
        var maxCount = destination.Length;
        if (maxCount <= 0)
            return 0;

        var db = GetCachedDatabase(queueName);
        Span<byte> chunkKeyToSplit = stackalloc byte[16];

        for (var splitAttempt = 0; splitAttempt < 8; splitAttempt++)
        {
            var needSplit = false;
            EnterRead();
            PooledReadSession? session = null;
            try
            {
                session = RentReadSession();
                var cursor = session.GetOrRenewCursor(db);

                var (rc, firstK, firstV) = cursor.First();
                if (rc != MDBResultCode.Success)
                    return 0;

                ReadOnlySpan<byte> keySpan = firstK.AsSpan();
                ReadOnlySpan<byte> valSpan = firstV.AsSpan();

                if (previousFirstKey.Length == 16
                    && previousLastKey.Length == 16
                    && keySpan.SequenceEqual(previousFirstKey))
                {
                    rc = cursor.SetRange(previousLastKey, out keySpan, out valSpan);
                    if (rc != MDBResultCode.Success)
                        return 0;

                    if (keySpan.SequenceEqual(previousLastKey))
                    {
                        (rc, var nextK, var nextV) = cursor.Next();
                        keySpan = nextK.AsSpan();
                        valSpan = nextV.AsSpan();
                    }
                }

                if (rc != MDBResultCode.Success)
                    return 0;

                // V2 single-pass mmap-pointer fast path (supports both chunked V2 batch records and individual V2 records):
                // LMDB read-only MVCC pointers stay valid for the entire read transaction.
                if (_v2Serializer is not null)
                {
                    var slices = _tlsReadSlices;
                    if (slices is null || slices.Length < maxCount)
                    {
                        slices = new MdbSlice[Math.Max(maxCount, 512)];
                        _tlsReadSlices = slices;
                    }

                    var recordStorageKeys = storageKeysBuffer.Length >= 16;
                    var maxStorageKeys = storageKeysBuffer.Length / 16;
                    var count = 0;
                    var keyCount = 0;
                    long totalPayloadBytes = 0;
                    ReadOnlySpan<byte> lastKeySpan = default;

                    while (rc == MDBResultCode.Success && count < maxCount)
                    {
                        if (MessageFormatV2.IsBatchRecord(valSpan))
                        {
                            MessageFormatV2.ReadBatchRecordHeader(valSpan, out var chunkMsgCount, out _);
                            if (count == 0 && chunkMsgCount > maxCount)
                            {
                                // Consumer requested fewer messages than this chunk holds (e.g. Receive() or small maxBatchSize).
                                // Release read tx cleanly, split chunk into individual records synchronously on this thread, and retry.
                                if (keySpan.Length >= 16)
                                    keySpan[..16].CopyTo(chunkKeyToSplit);
                                needSplit = true;
                                break;
                            }

                            if (count > 0 && count + chunkMsgCount > maxCount)
                            {
                                // Do not split mid-batch; next call will consume this chunk whole!
                                hasMore = true;
                                break;
                            }

                            if (count == 0 && firstKeyBuffer.Length >= 16 && keySpan.Length >= 16)
                                keySpan[..16].CopyTo(firstKeyBuffer);
                            lastKeySpan = keySpan;

                            if (recordStorageKeys && keyCount < maxStorageKeys && keySpan.Length >= 16)
                            {
                                keySpan[..16].CopyTo(storageKeysBuffer.Slice(keyCount * 16, 16));
                                keyCount++;
                            }

                            var payloadPtr = (byte*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(valSpan)) + MessageFormatV2.BatchRecordHeaderSize;
                            var pos = 0;
                            for (var i = 0; i < chunkMsgCount; i++)
                            {
                                var msgPtr = payloadPtr + pos;
                                var msgLen = BitConverter.IsLittleEndian
                                    ? Unsafe.ReadUnaligned<int>(msgPtr + MessageFormatV2.OffsetTotalLength)
                                    : System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(new ReadOnlySpan<byte>(msgPtr, 4));
                                var dataLen = BitConverter.IsLittleEndian
                                    ? Unsafe.ReadUnaligned<int>(msgPtr + MessageFormatV2.OffsetDataLength)
                                    : System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(new ReadOnlySpan<byte>(msgPtr + MessageFormatV2.OffsetDataLength, 4));
                                slices[count++] = new MdbSlice((nint)msgPtr, msgLen);
                                totalPayloadBytes += dataLen;
                                pos += msgLen;
                            }
                        }
                        else
                        {
                            if (count == 0 && firstKeyBuffer.Length >= 16 && keySpan.Length >= 16)
                                keySpan[..16].CopyTo(firstKeyBuffer);
                            lastKeySpan = keySpan;

                            if (recordStorageKeys && keyCount < maxStorageKeys && keySpan.Length >= 16)
                            {
                                keySpan[..16].CopyTo(storageKeysBuffer.Slice(keyCount * 16, 16));
                                keyCount++;
                            }

                            slices[count++] = new MdbSlice((nint)Unsafe.AsPointer(ref MemoryMarshal.GetReference(valSpan)), valSpan.Length);
                            totalPayloadBytes += MessageFormatV2.ReadDataLength(valSpan);
                        }

                        if (count < maxCount)
                        {
                            (rc, var nk, var nv) = cursor.Next();
                            keySpan = nk.AsSpan();
                            valSpan = nv.AsSpan();
                        }
                        else
                        {
                            hasMore = cursor.Next().resultCode == MDBResultCode.Success;
                        }
                    }

                    if (!needSplit)
                    {
                        storageKeyCount = keyCount;
                        if (count > 0 && lastKeyBuffer.Length >= 16 && lastKeySpan.Length >= 16)
                            lastKeySpan[..16].CopyTo(lastKeyBuffer);

                        if (count == 0)
                            return 0;

                        V2MessageSerializer.DecodeMruCache decodeMru = default;
                        if (usePooledSlab && totalPayloadBytes is > 0 and <= 16 * 1024 * 1024)
                        {
                            EnsurePooledSlab(ref pooledPayloadSlab, (int)totalPayloadBytes);
                            var slabOffset = 0;
                            var slab = pooledPayloadSlab!;
                            for (var i = 0; i < count; i++)
                            {
                                var rawSpan = new ReadOnlySpan<byte>((void*)slices[i].Ptr, slices[i].Length);
                                _v2Serializer.ToMessageDirect(rawSpan, slab, ref slabOffset, ref decodeMru, out destination[i]);
                            }
                            return count;
                        }

                        if (count == 1)
                        {
                            var dummyOff = 0;
                            _v2Serializer.ToMessageDirect(new ReadOnlySpan<byte>((void*)slices[0].Ptr, slices[0].Length), null, ref dummyOff, ref decodeMru, out destination[0]);
                            return 1;
                        }

                        // Allocate GC-safe Gen0 payload slab(s) strictly below the 85 KB LOH threshold (64 KB chunks),
                        // eliminating Large Object Heap pressure and Gen2 GCs on 1KB+ batched reads.
                        const int maxGen0SlabBytes = 65536;
                        if (totalPayloadBytes <= maxGen0SlabBytes)
                        {
                            var payloadSlab = totalPayloadBytes > 0
                                ? GC.AllocateUninitializedArray<byte>((int)totalPayloadBytes)
                                : null;
                            var slabOffset = 0;

                            for (var i = 0; i < count; i++)
                            {
                                var rawSpan = new ReadOnlySpan<byte>((void*)slices[i].Ptr, slices[i].Length);
                                _v2Serializer.ToMessageDirect(rawSpan, payloadSlab, ref slabOffset, ref decodeMru, out destination[i]);
                            }
                        }
                        else
                        {
                            byte[]? currentSlab = null;
                            var slabOffset = 0;
                            var remainingPayload = totalPayloadBytes;

                            for (var i = 0; i < count; i++)
                            {
                                var rawSpan = new ReadOnlySpan<byte>((void*)slices[i].Ptr, slices[i].Length);
                                var dataLen = MessageFormatV2.ReadDataLength(rawSpan);
                                if (dataLen > 0 && dataLen <= maxGen0SlabBytes)
                                {
                                    if (currentSlab is null || slabOffset + dataLen > currentSlab.Length)
                                    {
                                        var allocSize = (int)Math.Min(remainingPayload, maxGen0SlabBytes);
                                        if (allocSize < dataLen)
                                            allocSize = dataLen;
                                        currentSlab = GC.AllocateUninitializedArray<byte>(allocSize);
                                        slabOffset = 0;
                                    }

                                    _v2Serializer.ToMessageDirect(rawSpan, currentSlab, ref slabOffset, ref decodeMru, out destination[i]);
                                }
                                else
                                {
                                    var dummyOff = 0;
                                    _v2Serializer.ToMessageDirect(rawSpan, null, ref dummyOff, ref decodeMru, out destination[i]);
                                }

                                remainingPayload -= dataLen;
                            }
                        }

                        return count;
                    }
                }
                else
                {
                    // V1 / generic serializer path
                    var recordStorageKeys = storageKeysBuffer.Length >= 16;
                    var maxStorageKeys = storageKeysBuffer.Length / 16;
                    var genericCount = 0;
                    var genericKeyCount = 0;
                    ReadOnlySpan<byte> lastGenericKeySpan = default;
                    while (rc == MDBResultCode.Success && genericCount < maxCount)
                    {
                        destination[genericCount] = _serializer.ToMessage(valSpan);
                        if (genericCount == 0 && firstKeyBuffer.Length >= 16 && keySpan.Length >= 16)
                            keySpan[..16].CopyTo(firstKeyBuffer);
                        if (recordStorageKeys && genericKeyCount < maxStorageKeys && keySpan.Length >= 16)
                        {
                            keySpan[..16].CopyTo(storageKeysBuffer.Slice(genericKeyCount * 16, 16));
                            genericKeyCount++;
                        }
                        lastGenericKeySpan = keySpan;
                        genericCount++;
                        if (genericCount < maxCount)
                        {
                            (rc, var nk, var nv) = cursor.Next();
                            keySpan = nk.AsSpan();
                            valSpan = nv.AsSpan();
                        }
                        else
                        {
                            hasMore = cursor.Next().resultCode == MDBResultCode.Success;
                        }
                    }

                    storageKeyCount = genericKeyCount;
                    if (genericCount > 0 && lastKeyBuffer.Length >= 16 && lastGenericKeySpan.Length >= 16)
                        lastGenericKeySpan[..16].CopyTo(lastKeyBuffer);

                    return genericCount;
                }
            }
            finally
            {
                if (session is not null)
                    ReturnReadSession(session);
                ExitRead();
            }

            if (needSplit)
            {
                // Strictly on the same thread with NO read transaction held: split the oversized chunk and retry
                SplitChunkIntoIndividualMessages(db, chunkKeyToSplit);
            }
        }

        return 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void EnsurePooledSlab(ref byte[]? slab, int neededBytes)
    {
        if (slab is not null && slab.Length >= neededBytes)
            return;

        if (slab is not null)
            System.Buffers.ArrayPool<byte>.Shared.Return(slab);

        slab = System.Buffers.ArrayPool<byte>.Shared.Rent(neededBytes);
    }

    public int ReadIncomingBatch(
        string queueName,
        List<Message> destination,
        int maxCount,
        ReadOnlySpan<byte> previousFirstKey,
        ReadOnlySpan<byte> previousLastKey,
        Span<byte> firstKeyBuffer,
        Span<byte> lastKeyBuffer)
    {
        if (maxCount <= 0)
            return 0;
        var rented = System.Buffers.ArrayPool<Message>.Shared.Rent(maxCount);
        try
        {
            var count = ReadIncomingBatch(queueName, rented.AsSpan(0, maxCount), previousFirstKey, previousLastKey, firstKeyBuffer, lastKeyBuffer);
            for (var i = 0; i < count; i++)
                destination.Add(rented[i]);
            return count;
        }
        finally
        {
            System.Buffers.ArrayPool<Message>.Shared.Return(rented, clearArray: true);
        }
    }

    public IEnumerable<Message> PersistedOutgoing()
    {
        CheckDisposed();
        return new LmdbCursorEnumerable<Message>(this, OutgoingQueue, _serializer.ToMessage);
    }

    public IEnumerable<RawOutgoingMessage> PersistedOutgoingRaw()
    {
        CheckDisposed();
        return new LmdbCursorEnumerable<RawOutgoingMessage>(this, OutgoingQueue, DecodeRawOutgoing);
    }

    public void MoveToQueue(LmdbTransaction transaction, string queueName, Message message)
    {
        CheckDisposed();
        var tx = transaction.Transaction;
        MoveToQueue(tx, queueName, message);
    }

    public void SuccessfullyReceived(LmdbTransaction transaction, Message message)
    {
        CheckDisposed();
        var tx = transaction.Transaction;
        SuccessfullyReceived(tx, message);
    }

    public void SuccessfullyReceived(Message message)
    {
        CheckDisposed();
        var db = GetCachedDatabase(message.Queue.Span);
        SuccessfullyReceivedByDb(db, message.Id.MessageIdentifier);
    }

    internal void SuccessfullyReceivedByDb(LightningDatabase db, Guid messageId)
    {
        CheckDisposed();

        // Uncontended zero-overhead fast path (avoid barging ahead of a queued coalesced batch leader)
        if (!Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                BumpWriteGeneration();
                using var txn = _environment.BeginTransaction();
                DeleteSingleKey(txn, db, messageId);
                ThrowIfError(txn.Commit());
            }
            finally
            {
                ExitWrite();
            }
            return;
        }

        EnqueueOrLeadCoalescedWrite(new PendingWriteOp
        {
            Kind = PendingWriteKind.SuccessfullyReceivedSingle,
            Database = db,
            MessageId = messageId
        });
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void DeleteSingleKey(LightningTransaction txn, LightningDatabase db, Guid messageId)
    {
        Span<byte> idBuf = stackalloc byte[16];
        ReadOnlySpan<byte> idSpan = BitConverter.IsLittleEndian
            ? MemoryMarshal.AsBytes(MemoryMarshal.CreateReadOnlySpan(ref messageId, 1))
            : WriteGuidToSpan(messageId, idBuf);
        DeleteIndividualMessage(txn, db, idSpan, checkBatchRecords: _v2Serializer is not null);
    }

    private void SuccessfullyReceived(LightningTransaction tx, Message message)
    {
        var db = GetCachedDatabase(message.Queue.Span);
        RemoveMessageFromStorage(tx, db, message);
    }

    private void RemoveMessagesFromStorage(LightningTransaction tx, string queueName, params IEnumerable<Message> messages)
    {
        var db = GetCachedDatabase(queueName);
        foreach (var message in messages)
        {
            RemoveMessageFromStorage(tx, db, message);
        }
    }

    private void RemoveMessageFromStorage(LightningTransaction tx, LightningDatabase db, Message message)
    {
        Span<byte> id = stackalloc byte[16];
        message.Id.MessageIdentifier.TryWriteBytes(id);
        if (_v2Serializer is not null)
        {
            DeleteIndividualMessage(tx, db, id, checkBatchRecords: true);
            return;
        }
        var result = tx.Delete(db, id);
        if (result != MDBResultCode.Success && result != MDBResultCode.NotFound)
            throw new StorageException("Error with LightningDB operation", result);
    }

    public void StoreOutgoing(LmdbTransaction transaction, Message message)
    {
        CheckDisposed();
        var tx = transaction.Transaction;
        StoreOutgoing(tx, _outgoingDb, message);
    }

    public void StoreOutgoing(Message message)
    {
        CheckDisposed();

        // Fast path: uncontended single-message write acquires the write lock immediately with zero coalescing overhead,
        // unless a coalesced write leader is already waiting (prevents lock barging from splitting durable fsync batches).
        if (!Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                BumpOutgoingWriteGeneration();
                using var txn = _environment.BeginTransaction();
                var cursor = txn.CreateValueCursor(_outgoingDb);
                try
                {
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingCursor(ref cursor, in message, ref mru);
                }
                finally
                {
                    cursor.Dispose();
                }
                ThrowIfError(txn.Commit());
            }
            finally
            {
                ExitWrite();
            }
            return;
        }

        EnqueueOrLeadCoalescedWrite(new PendingWriteOp
        {
            Kind = PendingWriteKind.StoreOutgoingSingle,
            Message = message
        });
    }

    public void StoreOutgoing(IEnumerable<Message> messages)
    {
        if (messages is Message[] arr)
        {
            StoreOutgoing(arr.AsSpan());
            return;
        }
        if (messages is List<Message> list)
        {
            StoreOutgoing(CollectionsMarshal.AsSpan(list));
            return;
        }

        CheckDisposed();
        
        EnterWrite();
        try
        {
            BumpOutgoingWriteGeneration();
            using var txn = _environment.BeginTransaction();
            var cursor = txn.CreateValueCursor(_outgoingDb);
            try
            {
                V2MessageSerializer.EncodeMruCache mru = default;
                foreach (var message in messages)
                {
                    StoreOutgoingCursor(ref cursor, in message, ref mru);
                }
            }
            finally
            {
                cursor.Dispose();
            }
            ThrowIfError(txn.Commit());
        }
        finally
        {
            ExitWrite();
        }
    }

    internal ValueTask DeleteIncomingByStorageKeysAsync(
        string queueName,
        ReadOnlySpan<byte> flatStorageKeys,
        int keyCount,
        long expectedWriteGeneration,
        CancellationToken cancellationToken = default)
    {
        CheckDisposed();
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled(cancellationToken);
        if (keyCount <= 0)
            return ValueTask.CompletedTask;

        if (_isNoSync && !Volatile.Read(ref _writeBatchScheduled))
        {
            DeleteIncomingByStorageKeysFast(queueName, flatStorageKeys, keyCount, expectedWriteGeneration);
            return ValueTask.CompletedTask;
        }

        var db = GetCachedDatabase(queueName);
        var byteCount = keyCount * 16;
        var rented = System.Buffers.ArrayPool<byte>.Shared.Rent(byteCount);
        flatStorageKeys.Slice(0, byteCount).CopyTo(rented);

        return EnqueueAsyncCoalescedWrite(
            new PendingWriteOp
            {
                Kind = PendingWriteKind.DeleteIncomingByStorageKeysArray,
                Database = db,
                KeysArray = rented,
                Count = keyCount,
                ExpectedGen = expectedWriteGeneration
            },
            rentedBytesToReturn: rented,
            cancellationToken: cancellationToken);
    }

    public ValueTask StoreIncomingAsync(Message message, CancellationToken cancellationToken = default)
        => StoreIncomingAsync(message, onCommitted: null, cancellationToken);

    internal ValueTask StoreIncomingAsync(Message message, Action? onCommitted, CancellationToken cancellationToken = default)
    {
        CheckDisposed();
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled(cancellationToken);

        var queueName = message.QueueString
            ?? throw new ArgumentException("Message must specify a queue name.", nameof(message));
        var db = GetCachedDatabase(queueName);

        if (_isNoSync && !Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                BumpWriteGeneration();
                using var txn = _environment.BeginTransaction();
                var cursor = txn.CreateValueCursor(db);
                try
                {
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingCursor(ref cursor, in message, ref mru);
                }
                finally
                {
                    cursor.Dispose();
                }
                ThrowIfError(txn.Commit());
            }
            finally
            {
                ExitWrite();
            }
            onCommitted?.Invoke();
            return ValueTask.CompletedTask;
        }

        return EnqueueAsyncCoalescedWrite(
            new PendingWriteOp
            {
                Kind = PendingWriteKind.StoreIncomingSingle,
                Database = db,
                Message = message
            },
            onCommitted: onCommitted,
            cancellationToken: cancellationToken);
    }

    /// <summary>
    /// O(1) check for whether any outgoing messages are persisted, using LMDB <c>mdb_stat</c> with zero deserialization.
    /// </summary>
    public bool HasPendingOutgoing()
    {
        CheckDisposed();
        return HasEntriesByDb(_outgoingDb);
    }

    /// <summary>
    /// O(1) check for whether any incoming messages are persisted in <paramref name="queueName"/>, using LMDB <c>mdb_stat</c>.
    /// </summary>
    public bool HasPendingIncoming(string queueName)
    {
        CheckDisposed();
        return HasEntriesByDb(GetCachedDatabase(queueName));
    }

    /// <summary>
    /// Returns the exact count of persisted outgoing messages without deserializing payloads.
    /// </summary>
    public long GetPendingOutgoingCount()
    {
        CheckDisposed();
        return CountMessagesByDb(_outgoingDb);
    }

    /// <summary>
    /// Returns the exact count of persisted incoming messages in <paramref name="queueName"/> without deserializing payloads.
    /// </summary>
    public long GetPendingIncomingCount(string queueName)
    {
        CheckDisposed();
        return CountMessagesByDb(GetCachedDatabase(queueName));
    }

    private bool HasEntriesByDb(LightningDatabase db)
    {
        var readEntered = false;
        PooledReadSession? session = null;
        try
        {
            if (_useManagedReadLock)
            {
                _rwLock!.EnterReadLock();
                readEntered = true;
            }
            else
            {
                Interlocked.Increment(ref _activeReaders);
                readEntered = true;
                CheckDisposed();
            }

            session = RentReadSession();
            return session.Txn!.GetEntriesCount(db) > 0;
        }
        finally
        {
            if (session is not null)
                ReturnReadSession(session);
            if (readEntered)
            {
                if (_useManagedReadLock) _rwLock!.ExitReadLock();
                else Interlocked.Decrement(ref _activeReaders);
            }
        }
    }

    private long CountMessagesByDb(LightningDatabase db)
    {
        var readEntered = false;
        PooledReadSession? session = null;
        try
        {
            if (_useManagedReadLock)
            {
                _rwLock!.EnterReadLock();
                readEntered = true;
            }
            else
            {
                Interlocked.Increment(ref _activeReaders);
                readEntered = true;
                CheckDisposed();
            }

            session = RentReadSession();
            var entries = session.Txn!.GetEntriesCount(db);
            if (entries == 0)
                return 0;

            if (!_hasBatchRecords)
                return entries;

            var cursor = session.GetOrRenewCursor(db);
            var (rc, _, value) = cursor.First();
            long total = 0;
            while (rc == MDBResultCode.Success)
            {
                var span = value.AsSpan();
                if (MessageFormatV2.IsBatchRecord(span))
                {
                    MessageFormatV2.ReadBatchRecordHeader(span, out var chunkCount, out _);
                    total += chunkCount;
                }
                else
                {
                    total++;
                }
                (rc, _, value) = cursor.Next();
            }
            return total;
        }
        finally
        {
            if (session is not null)
                ReturnReadSession(session);
            if (readEntered)
            {
                if (_useManagedReadLock) _rwLock!.ExitReadLock();
                else Interlocked.Decrement(ref _activeReaders);
            }
        }
    }

    internal ValueTask SuccessfullyReceivedByDbAsync(LightningDatabase db, Guid messageId, CancellationToken cancellationToken = default)
    {
        CheckDisposed();
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled(cancellationToken);

        if (_isNoSync && !Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                BumpWriteGeneration();
                using var txn = _environment.BeginTransaction();
                DeleteSingleKey(txn, db, messageId);
                ThrowIfError(txn.Commit());
            }
            finally
            {
                ExitWrite();
            }
            return ValueTask.CompletedTask;
        }

        return EnqueueAsyncCoalescedWrite(new PendingWriteOp
        {
            Kind = PendingWriteKind.SuccessfullyReceivedSingle,
            Database = db,
            MessageId = messageId
        }, cancellationToken: cancellationToken);
    }

    public ValueTask StoreOutgoingAsync(Message message, CancellationToken cancellationToken = default)
        => StoreOutgoingAsync(message, onCommitted: null, cancellationToken);

    internal ValueTask StoreOutgoingAsync(Message message, Action? onCommitted, CancellationToken cancellationToken = default)
    {
        CheckDisposed();
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled(cancellationToken);

        if (_isNoSync && !Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                BumpOutgoingWriteGeneration();
                using var txn = _environment.BeginTransaction();
                var cursor = txn.CreateValueCursor(_outgoingDb);
                try
                {
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingCursor(ref cursor, in message, ref mru);
                }
                finally
                {
                    cursor.Dispose();
                }
                ThrowIfError(txn.Commit());
            }
            finally
            {
                ExitWrite();
            }
            onCommitted?.Invoke();
            return ValueTask.CompletedTask;
        }

        return EnqueueAsyncCoalescedWrite(new PendingWriteOp
        {
            Kind = PendingWriteKind.StoreOutgoingSingle,
            Message = message
        }, onCommitted: onCommitted, cancellationToken: cancellationToken);
    }

    public ValueTask StoreOutgoingAsync(ReadOnlyMemory<Message> messages, CancellationToken cancellationToken = default)
        => StoreOutgoingAsync(messages, onCommitted: null, cancellationToken);

    internal ValueTask StoreOutgoingAsync(ReadOnlyMemory<Message> messages, Action? onCommitted, CancellationToken cancellationToken = default)
    {
        CheckDisposed();
        if (messages.IsEmpty)
            return ValueTask.CompletedTask;
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled(cancellationToken);

        if (_isNoSync && !Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                BumpOutgoingWriteGeneration();
                using var txn = _environment.BeginTransaction();
                var cursor = txn.CreateValueCursor(_outgoingDb);
                try
                {
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingBatchSpanCursor(ref cursor, messages.Span, ref mru);
                }
                finally
                {
                    cursor.Dispose();
                }
                ThrowIfError(txn.Commit());
            }
            finally
            {
                ExitWrite();
            }
            onCommitted?.Invoke();
            return ValueTask.CompletedTask;
        }

        if (MemoryMarshal.TryGetArray(messages, out var seg) && seg.Array is not null)
        {
            return EnqueueAsyncCoalescedWrite(new PendingWriteOp
            {
                Kind = PendingWriteKind.StoreOutgoingBatch,
                MessagesArray = seg.Array,
                Offset = seg.Offset,
                Count = seg.Count
            }, onCommitted: onCommitted, cancellationToken: cancellationToken);
        }

        var rented = System.Buffers.ArrayPool<Message>.Shared.Rent(messages.Length);
        messages.Span.CopyTo(rented);
        return EnqueueAsyncCoalescedWrite(new PendingWriteOp
        {
            Kind = PendingWriteKind.StoreOutgoingBatch,
            MessagesArray = rented,
            Offset = 0,
            Count = messages.Length
        }, onCommitted: onCommitted, rentedToReturn: rented, cancellationToken: cancellationToken);
    }

    public void StoreOutgoing(ReadOnlySpan<Message> messages)
    {
        CheckDisposed();
        if (messages.IsEmpty)
            return;

        if (!Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                BumpOutgoingWriteGeneration();
                using var txn = _environment.BeginTransaction();
                var cursor = txn.CreateValueCursor(_outgoingDb);
                try
                {
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingBatchSpanCursor(ref cursor, messages, ref mru);
                }
                finally
                {
                    cursor.Dispose();
                }
                ThrowIfError(txn.Commit());
            }
            finally
            {
                ExitWrite();
            }
            return;
        }

        var rented = System.Buffers.ArrayPool<Message>.Shared.Rent(messages.Length);
        try
        {
            messages.CopyTo(rented);
            EnqueueOrLeadCoalescedWrite(new PendingWriteOp
            {
                Kind = PendingWriteKind.StoreOutgoingBatch,
                MessagesArray = rented,
                Offset = 0,
                Count = messages.Length
            });
        }
        finally
        {
            System.Buffers.ArrayPool<Message>.Shared.Return(rented, clearArray: true);
        }
    }

    private void StoreOutgoingBatchSpanCursor(
        ref LightningValueCursor cursor,
        scoped ReadOnlySpan<Message> messages,
        ref V2MessageSerializer.EncodeMruCache mru)
    {
        if (!_useReserveSpace || _v2Serializer is null || messages.Length < 2)
        {
            for (var i = 0; i < messages.Length; i++)
                StoreOutgoingCursor(ref cursor, in messages[i], ref mru);
            return;
        }

        var iIdx = 0;
        while (iIdx < messages.Length)
        {
            var runStart = iIdx;
            ref readonly var first = ref messages[runStart];
            var firstQueue = first.Queue.Span;
            var firstDest = first.DestinationUri.Span;
            var estBytes = MessageFormatV2.HeaderSize + (firstQueue.Length + firstDest.Length) * 2 + first.Data.Length;
            var runEnd = runStart + 1;

            while (runEnd < messages.Length && (runEnd - runStart) < MaxStorageChunkMessages)
            {
                ref readonly var cur = ref messages[runEnd];
                if (!cur.Queue.Span.SequenceEqual(firstQueue) || !cur.DestinationUri.Span.SequenceEqual(firstDest))
                    break;

                var curEst = MessageFormatV2.HeaderSize + (cur.Queue.Length + cur.DestinationUri.Length) * 2 + cur.Data.Length;
                if (estBytes + curEst > MaxStorageChunkBytes)
                    break;

                estBytes += curEst;
                runEnd++;
            }

            var runLen = runEnd - runStart;
            if (runLen >= 2)
            {
                PutV2BatchChunkReservedCursor(ref cursor, messages.Slice(runStart, runLen), ref mru);
            }
            else
            {
                StoreOutgoingCursor(ref cursor, in messages[runStart], ref mru);
            }

            iIdx = runEnd;
        }
    }

    private void PutV2BatchChunkReservedCursor(
        ref LightningValueCursor cursor,
        scoped ReadOnlySpan<Message> chunk,
        ref V2MessageSerializer.EncodeMruCache mru)
    {
        var payloadBytes = V2MessageSerializer.GetBatchChunkPayloadSize(
            chunk, ref mru, out var canUseTemplate, out var qUtf8, out var dUtf8);
        var totalRecordSize = MessageFormatV2.BatchRecordHeaderSize + payloadBytes;

        var guid = chunk[0].Id.MessageIdentifier;
        var flags = _useAppendData ? CursorPutOptions.AppendData : CursorPutOptions.None;

        Span<byte> idBuf = stackalloc byte[16];
        ReadOnlySpan<byte> keyBytes = BitConverter.IsLittleEndian
            ? MemoryMarshal.AsBytes(MemoryMarshal.CreateReadOnlySpan(ref guid, 1))
            : WriteGuidToSpan(guid, idBuf);

        var rc = cursor.Reserve(keyBytes, totalRecordSize, out var reserved, flags);
        if (rc == MDBResultCode.KeyExist && _useAppendData)
            rc = cursor.Reserve(keyBytes, totalRecordSize, out reserved, CursorPutOptions.None);
        ThrowIfError(rc);

        V2MessageSerializer.WriteBatchChunkToReservedSpan(
            reserved, chunk, payloadBytes, canUseTemplate, qUtf8, dUtf8);
        _hasBatchRecords = true;
    }

    private void StoreOutgoing(LightningTransaction tx, LightningDatabase db, in Message message)
    {
        Span<byte> id = stackalloc byte[16];
        message.Id.MessageIdentifier.TryWriteBytes(id);
        if (_useReserveSpace && message.Data.Length >= _reserveSpaceThresholdBytes)
        {
            ThrowIfError(PutV2Reserved(tx, db, id, in message, _useAppendData));
            return;
        }

        var serialized = _serializer.AsSpan(message);
        if (_useAppendData)
        {
            var result = tx.Put(db, id, serialized, PutOptions.AppendData);
            if (result == MDBResultCode.KeyExist)
                result = tx.Put(db, id, serialized, PutOptions.None);
            ThrowIfError(result);
        }
        else
        {
            ThrowIfError(tx.Put(db, id, serialized));
        }
    }

    private void StoreOutgoingCursor(ref LightningValueCursor cursor, in Message message, ref V2MessageSerializer.EncodeMruCache mru)
    {
        var guid = message.Id.MessageIdentifier;
        Span<byte> idBuf = stackalloc byte[16];
        ReadOnlySpan<byte> id = BitConverter.IsLittleEndian
            ? MemoryMarshal.AsBytes(MemoryMarshal.CreateReadOnlySpan(ref guid, 1))
            : WriteGuidToSpan(guid, idBuf);

        if (_useReserveSpace && message.Data.Length >= _reserveSpaceThresholdBytes)
        {
            ThrowIfError(PutV2ReservedCursor(ref cursor, id, in message, _useAppendData, ref mru));
            return;
        }

        var serialized = _serializer.AsSpan(message);
        ThrowIfError(PutCursor(ref cursor, id, serialized, _useAppendData));
    }

    private static void ThrowIfError(MDBResultCode resultCode)
    {
        if (resultCode != MDBResultCode.Success)
            throw new StorageException("Error with LightningDB operation", resultCode);
    }

    private static void ThrowIfReadError(MDBResultCode resultCode)
    {
        if (resultCode != MDBResultCode.Success && resultCode != MDBResultCode.NotFound)
            throw new StorageException("Error with LightningDB read operation", resultCode);
    }

    private void FailedToSend(LightningTransaction tx, Message message)
    {
        Span<byte> id = stackalloc byte[16];
        message.Id.MessageIdentifier.TryWriteBytes(id);
        var db = _outgoingDb;
        var rc = tx.Get(db, id, out var valueBuffer);
        if (_v2Serializer is not null && (rc == MDBResultCode.NotFound
            || (rc == MDBResultCode.Success && MessageFormatV2.IsBatchRecord(valueBuffer))))
        {
            if (!TrySplitContainingBatchRecord(tx, db, id))
                return;
            rc = tx.Get(db, id, out valueBuffer);
        }

        if (rc == MDBResultCode.NotFound)
            return;
        ThrowIfError(rc);
        var msg = _serializer.ToMessage(valueBuffer);
        var attempts = message.SentAttempts;
        if (attempts >= message.MaxAttempts)
        {
            RemoveMessageFromStorage(tx, db, msg);
        }
        else if (msg.DeliverBy.HasValue)
        {
            var expire = msg.DeliverBy.Value;
            if (expire != DateTime.MinValue && DateTime.Now >= expire)
            {
                RemoveMessageFromStorage(tx, db, msg);
            }
        }
        else
        {
            ThrowIfError(tx.Put(db, id, _serializer.AsSpan(msg)));
        }
    }

    private void MoveToQueue(LightningTransaction tx, string queueName, Message message)
    {
        try
        {
            Span<byte> id = stackalloc byte[16];
            message.Id.MessageIdentifier.TryWriteBytes(id);
            var original = GetCachedDatabase(message.Queue.Span);
            var newDb = GetCachedDatabase(queueName);
            if (_v2Serializer is not null)
            {
                if (!DeleteIndividualMessage(tx, original, id, checkBatchRecords: true))
                    ThrowIfError(MDBResultCode.NotFound);
            }
            else
            {
                ThrowIfError(tx.Delete(original, id));
            }
            
            var updatedMessage = message.WithQueue(queueName.AsMemory());
            ThrowIfError(tx.Put(newDb, id, _serializer.AsSpan(updatedMessage)));
        }
        catch (LightningException ex)
        {
            tx.Dispose();
            if (ex.StatusCode == (int)MDBResultCode.NotFound)
                throw new QueueDoesNotExistException(queueName, ex);
            throw;
        }
    }

    public void CreateQueue(string queueName)
    {
        CheckDisposed();

        EnterWrite();
        try
        {
            using var tx = _environment.BeginTransaction();
            var config = new DatabaseConfiguration { Flags = DatabaseOpenFlags.Create };
            if (_keyComparer != null)
                config.CompareWith(_keyComparer);
            var db = tx.OpenDatabase(queueName, config);
            ThrowIfError(tx.Commit());

            // Cache the database handle
            _cachedDatabases.TryAdd(queueName, db);
        }
        finally
        {
            ExitWrite();
        }
    }



    public void Dispose()
    {
        GC.SuppressFinalize(this);
        Dispose(true);
    }

    ~LmdbMessageStore()
    {
        Dispose(false);
    }

    private void Dispose(bool disposing)
    {
        if (_disposed)
            return;
            
        // First mark as disposed to prevent new operations
        _disposed = true;
        
        if (disposing)
        {
            // Use write lock to ensure we don't dispose while another write operation is in progress
            EnterWrite();
            try
            {
                // Wait briefly for any lock-free MVCC readers to finish before closing the environment
                if (!_useManagedReadLock)
                {
                    var spin = new SpinWait();
                    var deadline = Environment.TickCount64 + 5000;
                    while (Volatile.Read(ref _activeReaders) > 0 && Environment.TickCount64 < deadline)
                    {
                        spin.SpinOnce();
                    }
                }

                try
                {
                    while (_readSessionPool.TryDequeue(out var pooledSession))
                    {
                        Interlocked.Decrement(ref _readSessionPoolCount);
                        pooledSession.Dispose();
                    }

                    bool disposeCurrentBatchEvent;
                    lock (_writeQueueLock)
                    {
                        _disposed = true;
                        disposeCurrentBatchEvent = !_writeBatchScheduled;
                    }

                    while (_groupBatchPool.TryDequeue(out var pooledGroupBatch))
                    {
                        Interlocked.Decrement(ref _groupBatchPoolCount);
                        pooledGroupBatch.Event.Dispose();
                    }

                    if (disposeCurrentBatchEvent)
                    {
                        _currentWriteBatch.Event.Dispose();
                    }

                    Array.Clear(_utf8DbCache);
                    _cachedDatabases.Clear();
                    
                    //Flush due to async setup for more optimal performance
                    _environment.Flush(true);
                    // Dispose the environment in a controlled manner
                    _environment.Dispose();
                }
                catch (Exception)
                {
                    // Swallow exceptions during disposal to prevent disruption
                    // We're already tearing down, so not much we can do about failures
                }
            }
            finally
            {
                ExitWrite();
                
                // Dispose the lock itself if managed read-write lock was used
                _rwLock?.Dispose();
            }
        }
    }
}