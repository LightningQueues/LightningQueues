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
using LightningDB.Native;
using LightningQueues.Serialization;
using LightningQueues.Serialization.V2;

namespace LightningQueues.Storage.LMDB;

public class LmdbMessageStore : IMessageStore
{
    private const string OutgoingQueue = "outgoing";
    private const int MaxPooledReadTransactions = 8;
    private const int Utf8DbiCacheSize = 64;
    private const int Utf8DbiCacheMask = Utf8DbiCacheSize - 1;
    private const int MaxStorageChunkMessages = 512;
    private const int MaxStorageChunkBytes = 240 * 1024;

    private readonly ReaderWriterLockSlim? _rwLock;
    private readonly Lock _writeLock = new();
    private readonly LightningEnvironment _environment;
    private readonly IntPtr _envHandle;
    private readonly uint _outgoingDbi;
    private readonly IMessageSerializer _serializer;
    private readonly V2MessageSerializer? _v2Serializer;
    private readonly ConcurrentDictionary<string, LightningDatabase> _cachedDatabases;
    private readonly Utf8DbiCacheEntry?[] _utf8DbiCache = new Utf8DbiCacheEntry?[Utf8DbiCacheSize];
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

    internal bool TryGetQueueDbi(string queueName, out uint dbi)
    {
        if (_cachedDatabases.TryGetValue(queueName, out var cachedDb))
        {
            dbi = GetDatabaseHandle(cachedDb);
            return true;
        }
        dbi = 0;
        return false;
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

    private sealed class Utf8DbiCacheEntry(byte[] utf8Bytes, uint dbi)
    {
        public readonly byte[] Utf8Bytes = utf8Bytes;
        public readonly uint Dbi = dbi;
    }

    private sealed class PooledReadSession(IntPtr txnHandle) : IDisposable
    {
        public IntPtr TxnHandle = txnHandle;
        public uint LastDbi;
        public IntPtr LastCursor;
        public Dictionary<uint, IntPtr>? ExtraCursors;

        public IntPtr GetOrRenewCursor(uint dbi)
        {
            if (LastCursor != IntPtr.Zero && LastDbi == dbi)
            {
                if (Lmdb.mdb_cursor_renew(TxnHandle, LastCursor) == MDBResultCode.Success)
                    return LastCursor;
                Lmdb.mdb_cursor_close(LastCursor);
                LastCursor = IntPtr.Zero;
            }

            if (LastCursor == IntPtr.Zero)
            {
                ThrowIfError(Lmdb.mdb_cursor_open(TxnHandle, dbi, out var cursor));
                LastDbi = dbi;
                LastCursor = cursor;
                return cursor;
            }

            ExtraCursors ??= new Dictionary<uint, IntPtr>(4);
            if (ExtraCursors.TryGetValue(dbi, out var existing))
            {
                if (Lmdb.mdb_cursor_renew(TxnHandle, existing) == MDBResultCode.Success)
                    return existing;
                Lmdb.mdb_cursor_close(existing);
                ExtraCursors.Remove(dbi);
            }

            ThrowIfError(Lmdb.mdb_cursor_open(TxnHandle, dbi, out var newCursor));
            ExtraCursors[dbi] = newCursor;
            return newCursor;
        }

        public void Dispose()
        {
            if (LastCursor != IntPtr.Zero)
            {
                Lmdb.mdb_cursor_close(LastCursor);
                LastCursor = IntPtr.Zero;
            }

            if (ExtraCursors is not null)
            {
                foreach (var kvp in ExtraCursors)
                    Lmdb.mdb_cursor_close(kvp.Value);
                ExtraCursors.Clear();
            }

            if (TxnHandle != IntPtr.Zero)
            {
                Lmdb.mdb_txn_abort(TxnHandle);
                TxnHandle = IntPtr.Zero;
            }
        }
    }

    // Zero-overhead accessors for LMDB native handles to enable direct native hot paths and MDB_RESERVE
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_handle")]
    private static extern ref IntPtr GetEnvironmentHandle(LightningEnvironment env);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_handle")]
    private static extern ref IntPtr GetTransactionHandle(LightningTransaction tx);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_handle")]
    private static extern ref uint GetDatabaseHandle(LightningDatabase db);

    [UnsafeAccessor(UnsafeAccessorKind.Constructor)]
    private static extern unsafe MDBValue CreateMdbValue(int size, byte* buffer);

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
        public uint Dbi;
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
        ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
        var txnFinalized = false;
        try
        {
            ExecuteOpsInSingleTxn(txn, ops, frames, memBatches, canTruncateIncoming, canTruncateOutgoing);
            txnFinalized = true;
            ThrowIfError(Lmdb.mdb_txn_commit(txn));
            return;
        }
        catch (Exception) when (count > 1)
        {
            // Abort combined transaction and isolate each op in its own mini-transaction so one bad op
            // (e.g., QueueDoesNotExistException) never fails unrelated healthy ops in the same batch.
            if (!txnFinalized)
            {
                Lmdb.mdb_txn_abort(txn);
                txnFinalized = true;
            }
        }
        finally
        {
            if (!txnFinalized)
                Lmdb.mdb_txn_abort(txn);
        }

        // Isolated per-op fallback (still strictly synchronous on leader thread under _writeLock)
        var opsSpan = CollectionsMarshal.AsSpan(ops);
        for (var i = 0; i < count; i++)
        {
            ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var singleTxn));
            var singleFinalized = false;
            try
            {
                ExecuteSingleOpInTxn(singleTxn, in opsSpan[i], frames, memBatches, canTruncateIncoming: false, canTruncateOutgoing: false);
                singleFinalized = true;
                ThrowIfError(Lmdb.mdb_txn_commit(singleTxn));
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
            finally
            {
                if (!singleFinalized)
                    Lmdb.mdb_txn_abort(singleTxn);
            }
        }
    }

    private unsafe void ExecuteOpsInSingleTxn(
        IntPtr txn,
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

                var cursor = IntPtr.Zero;
                try
                {
                    ThrowIfError(Lmdb.mdb_cursor_open(txn, _outgoingDbi, out cursor));
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingBatchSpanNativeCursor(cursor, CollectionsMarshal.AsSpan(_leaderOutgoingScratch), ref mru);
                }
                finally
                {
                    if (cursor != IntPtr.Zero)
                        Lmdb.mdb_cursor_close(cursor);
                    _leaderOutgoingScratch.Clear();
                }
                continue;
            }

            ExecuteSingleOpInTxn(txn, in opsSpan[i], frames, memBatches, canTruncateIncoming, canTruncateOutgoing);
            i++;
        }
    }

    private unsafe void ExecuteSingleOpInTxn(
        IntPtr txn,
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
                var cursor = IntPtr.Zero;
                try
                {
                    ThrowIfError(Lmdb.mdb_cursor_open(txn, _outgoingDbi, out cursor));
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingNativeCursor(cursor, in op.Message, ref mru);
                }
                finally
                {
                    if (cursor != IntPtr.Zero)
                        Lmdb.mdb_cursor_close(cursor);
                }
                break;
            }
            case PendingWriteKind.StoreOutgoingBatch:
            {
                var cursor = IntPtr.Zero;
                try
                {
                    ThrowIfError(Lmdb.mdb_cursor_open(txn, _outgoingDbi, out cursor));
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingBatchSpanNativeCursor(cursor, op.MessagesArray.AsSpan(op.Offset, op.Count), ref mru);
                }
                finally
                {
                    if (cursor != IntPtr.Zero)
                        Lmdb.mdb_cursor_close(cursor);
                }
                break;
            }
            case PendingWriteKind.StoreIncomingSingle:
            {
                var cursor = IntPtr.Zero;
                try
                {
                    ThrowIfError(Lmdb.mdb_cursor_open(txn, op.Dbi, out cursor));
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingNativeCursor(cursor, in op.Message, ref mru);
                }
                finally
                {
                    if (cursor != IntPtr.Zero)
                        Lmdb.mdb_cursor_close(cursor);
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
                    op.Dbi,
                    new ReadOnlySpan<byte>((void*)op.Ptr, op.Count * 16),
                    op.Count,
                    canTruncateIncoming);
                break;
            case PendingWriteKind.DeleteIncomingByStorageKeysArray:
                ExecuteDeleteIncomingByStorageKeysInTxn(
                    txn,
                    op.Dbi,
                    op.KeysArray.AsSpan(0, op.Count * 16),
                    op.Count,
                    canTruncateIncoming);
                break;
            case PendingWriteKind.SuccessfullyReceivedSingle:
                DeleteSingleKeyNative(txn, op.Dbi, op.MessageId);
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

        _envHandle = GetEnvironmentHandle(_environment);
        CreateQueue(OutgoingQueue);
        _outgoingDbi = GetDatabaseHandle(GetCachedDatabase(OutgoingQueue));
    }

    private PooledReadSession RentReadSession()
    {
        if (!_useManagedReadLock && _readSessionPool.TryDequeue(out var pooled))
        {
            Interlocked.Decrement(ref _readSessionPoolCount);
            if (Lmdb.mdb_txn_renew(pooled.TxnHandle) == MDBResultCode.Success)
                return pooled;
            pooled.Dispose();
        }

        ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.ReadOnly, out var txn));
        return new PooledReadSession(txn);
    }

    private void ReturnReadSession(PooledReadSession session)
    {
        if (!_useManagedReadLock && !_disposed && Volatile.Read(ref _readSessionPoolCount) < MaxPooledReadTransactions)
        {
            Lmdb.mdb_txn_reset(session.TxnHandle);
            _readSessionPool.Enqueue(session);
            Interlocked.Increment(ref _readSessionPoolCount);
            return;
        }

        session.Dispose();
    }

    private static unsafe MDBResultCode PutV2ReservedNativeCursor(
        IntPtr cursorHandle,
        ReadOnlySpan<byte> keyId16,
        in Message message,
        bool useAppendData,
        ref V2MessageSerializer.EncodeMruCache mru)
    {
        if (V2MessageSerializer.TryPrepareFastWrite(in message, ref mru, out var prepared))
        {
            fixed (byte* keyPtr = keyId16)
            {
                var keyVal = CreateMdbValue(keyId16.Length, keyPtr);
                var dataVal = CreateMdbValue(prepared.TotalLength, null);
                var flags = useAppendData
                    ? CursorPutOptions.ReserveSpace | CursorPutOptions.AppendData
                    : CursorPutOptions.ReserveSpace;

                var rc = Lmdb.mdb_cursor_put(cursorHandle, ref keyVal, ref dataVal, flags);
                if (rc == MDBResultCode.KeyExist && useAppendData)
                {
                    dataVal = CreateMdbValue(prepared.TotalLength, null);
                    rc = Lmdb.mdb_cursor_put(cursorHandle, ref keyVal, ref dataVal, CursorPutOptions.ReserveSpace);
                }

                if (rc != MDBResultCode.Success)
                    return rc;

                V2MessageSerializer.WritePreparedFast(dataVal.AsWritableSpan(), in message, in prepared);
                return MDBResultCode.Success;
            }
        }

        var exactSize = V2MessageSerializer.GetSerializedSize(in message);

        fixed (byte* keyPtr = keyId16)
        {
            var keyVal = CreateMdbValue(keyId16.Length, keyPtr);
            var dataVal = CreateMdbValue(exactSize, null);
            var flags = useAppendData
                ? CursorPutOptions.ReserveSpace | CursorPutOptions.AppendData
                : CursorPutOptions.ReserveSpace;

            var rc = Lmdb.mdb_cursor_put(cursorHandle, ref keyVal, ref dataVal, flags);
            if (rc == MDBResultCode.KeyExist && useAppendData)
            {
                dataVal = CreateMdbValue(exactSize, null);
                rc = Lmdb.mdb_cursor_put(cursorHandle, ref keyVal, ref dataVal, CursorPutOptions.ReserveSpace);
            }

            if (rc != MDBResultCode.Success)
                return rc;

            V2MessageSerializer.WriteMessage(dataVal.AsWritableSpan(), in message);
            return MDBResultCode.Success;
        }
    }

    private static unsafe MDBResultCode PutNativeCursor(IntPtr cursorHandle, ReadOnlySpan<byte> keyId, ReadOnlySpan<byte> data, bool useAppendData)
    {
        fixed (byte* keyPtr = keyId)
        fixed (byte* dataPtr = data)
        {
            var keyVal = CreateMdbValue(keyId.Length, keyPtr);
            var dataVal = CreateMdbValue(data.Length, dataPtr);
            var flags = useAppendData ? CursorPutOptions.AppendData : CursorPutOptions.None;
            var rc = Lmdb.mdb_cursor_put(cursorHandle, ref keyVal, ref dataVal, flags);
            if (rc == MDBResultCode.KeyExist && useAppendData)
                rc = Lmdb.mdb_cursor_put(cursorHandle, ref keyVal, ref dataVal, CursorPutOptions.None);
            return rc;
        }
    }

    private static unsafe void DeleteKeyWithNativePinnedCursor(IntPtr cursorHandle, ReadOnlySpan<byte> id, bool isFirst)
    {
        MDBValue keyVal = default;
        MDBValue dataVal = default;
        if (!isFirst)
        {
            if (Lmdb.mdb_cursor_get(cursorHandle, ref keyVal, ref dataVal, CursorOperation.GetCurrent) == MDBResultCode.Success
                && keyVal.AsSpan().SequenceEqual(id))
            {
                ThrowIfError(Lmdb.mdb_cursor_del(cursorHandle, CursorDeleteOption.None));
                return;
            }
        }

        fixed (byte* keyPtr = id)
        {
            keyVal = CreateMdbValue(id.Length, keyPtr);
            var rc = Lmdb.mdb_cursor_get(cursorHandle, ref keyVal, ref dataVal, CursorOperation.Set);
            if (rc == MDBResultCode.Success)
            {
                ThrowIfError(Lmdb.mdb_cursor_del(cursorHandle, CursorDeleteOption.None));
            }
            else if (rc != MDBResultCode.NotFound)
            {
                throw new StorageException("Error with LightningDB delete operation", rc);
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private uint GetCachedDbiFromUtf8(ReadOnlySpan<byte> queueNameUtf8)
    {
        var slot = HashUtf8Bytes(queueNameUtf8) & Utf8DbiCacheMask;
        var entry = _utf8DbiCache[slot];
        if (entry is not null && queueNameUtf8.SequenceEqual(entry.Utf8Bytes))
            return entry.Dbi;

        return GetCachedDbiFromUtf8Slow(queueNameUtf8, slot);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private uint GetCachedDbiFromUtf8Slow(ReadOnlySpan<byte> queueNameUtf8, int slot)
    {
        var db = GetCachedDatabaseFromUtf8(queueNameUtf8);
        var dbi = GetDatabaseHandle(db);
        _utf8DbiCache[slot] = new Utf8DbiCacheEntry(queueNameUtf8.ToArray(), dbi);
        return dbi;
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

    private static unsafe MDBResultCode PutV2Reserved(LightningTransaction tx, LightningDatabase db, ReadOnlySpan<byte> keyId16, in Message message, bool useAppendData)
    {
        var exactSize = V2MessageSerializer.GetSerializedSize(in message);
        var txHandle = GetTransactionHandle(tx);
        var dbHandle = GetDatabaseHandle(db);

        fixed (byte* keyPtr = keyId16)
        {
            var keyVal = CreateMdbValue(keyId16.Length, keyPtr);
            var dataVal = CreateMdbValue(exactSize, null);
            var flags = useAppendData
                ? PutOptions.ReserveSpace | PutOptions.AppendData
                : PutOptions.ReserveSpace;

            var rc = Lmdb.mdb_put(txHandle, dbHandle, ref keyVal, ref dataVal, flags);
            if (rc == MDBResultCode.KeyExist && useAppendData)
            {
                dataVal = CreateMdbValue(exactSize, null);
                rc = Lmdb.mdb_put(txHandle, dbHandle, ref keyVal, ref dataVal, PutOptions.ReserveSpace);
            }

            if (rc != MDBResultCode.Success)
                return rc;

            V2MessageSerializer.WriteMessage(dataVal.AsWritableSpan(), in message);
            return MDBResultCode.Success;
        }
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
    public unsafe void StoreRawIncomingV2Frames(ReadOnlySpan<RawV2FrameSlice> frames, IMessageSerializer serializer)
    {
        CheckDisposed();
        if (frames.IsEmpty)
            return;

        if (!Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                BumpWriteGeneration();
                ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
                var txnFinalized = false;
                try
                {
                    ExecuteStoreRawIncomingV2FramesInTxn(txn, frames);
                    txnFinalized = true;
                    ThrowIfError(Lmdb.mdb_txn_commit(txn));
                }
                finally
                {
                    if (!txnFinalized)
                        Lmdb.mdb_txn_abort(txn);
                }
            }
            finally
            {
                ExitWrite();
            }
            return;
        }

        EnqueueOrLeadCoalescedWrite(new PendingWriteOp { Kind = PendingWriteKind.StoreRawIncomingV2Frames }, frames: frames);
    }

    private unsafe void ExecuteStoreRawIncomingV2FramesInTxn(IntPtr txn, ReadOnlySpan<RawV2FrameSlice> frames)
    {
        var currentCursor = IntPtr.Zero;
        uint currentDbi = 0;
        Span<byte> lastQueueBuf = stackalloc byte[128];
        var lastQueueLen = -1;
        var putFlags = _useAppendData ? CursorPutOptions.AppendData : CursorPutOptions.None;
        var reserveFlags = _useAppendData ? CursorPutOptions.ReserveSpace | CursorPutOptions.AppendData : CursorPutOptions.ReserveSpace;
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

                fixed (byte* basePtr = &frame.Buffer[frame.Offset])
                {
                    if (canChunk && frame.AllSameQueue && msgCount >= 2)
                    {
                        var queueLen = BitConverter.IsLittleEndian
                            ? Unsafe.ReadUnaligned<ushort>(basePtr + MessageFormatV2.OffsetQueueByteLen)
                            : System.Buffers.Binary.BinaryPrimitives.ReadUInt16LittleEndian(new ReadOnlySpan<byte>(basePtr + MessageFormatV2.OffsetQueueByteLen, 2));
                        var queueSpan = new ReadOnlySpan<byte>(basePtr + MessageFormatV2.HeaderSize, queueLen);

                        if (currentCursor == IntPtr.Zero
                            || lastQueueLen != queueLen
                            || (queueLen <= lastQueueBuf.Length && !queueSpan.SequenceEqual(lastQueueBuf[..lastQueueLen])))
                        {
                            var dbi = GetCachedDbiFromUtf8(queueSpan);
                            if (currentCursor == IntPtr.Zero || dbi != currentDbi)
                            {
                                if (currentCursor != IntPtr.Zero)
                                {
                                    Lmdb.mdb_cursor_close(currentCursor);
                                    currentCursor = IntPtr.Zero;
                                }
                                ThrowIfError(Lmdb.mdb_cursor_open(txn, dbi, out currentCursor));
                                currentDbi = dbi;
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
                            StoreRawBatchChunkNative(currentCursor, basePtr, frameLength, msgCount, reserveFlags, _useAppendData);
                            _hasBatchRecords = true;
                        }
                        else
                        {
                            // Sub-chunk large frames cleanly on message boundaries (<= 512 msgs / <= 240 KB)
                            var pos = 0;
                            var remainingMsgs = msgCount;
                            while (remainingMsgs > 0)
                            {
                                var chunkStart = pos;
                                var chunkMsgs = 0;
                                while (remainingMsgs > 0 && chunkMsgs < MaxStorageChunkMessages)
                                {
                                    var msgLen = BitConverter.IsLittleEndian
                                        ? Unsafe.ReadUnaligned<int>(basePtr + pos + MessageFormatV2.OffsetTotalLength)
                                        : System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(new ReadOnlySpan<byte>(basePtr + pos, 4));
                                    if (chunkMsgs > 0 && (pos - chunkStart) + msgLen > MaxStorageChunkBytes)
                                        break;
                                    pos += msgLen;
                                    chunkMsgs++;
                                    remainingMsgs--;
                                }

                                var chunkBytes = pos - chunkStart;
                                if (chunkMsgs == 1)
                                {
                                    var msgPtr = basePtr + chunkStart;
                                    var keyVal = CreateMdbValue(16, msgPtr + MessageFormatV2.OffsetMessageIdentifier);
                                    var dataVal = CreateMdbValue(chunkBytes, msgPtr);
                                    var rc = Lmdb.mdb_cursor_put(currentCursor, ref keyVal, ref dataVal, putFlags);
                                    if (rc == MDBResultCode.KeyExist && _useAppendData)
                                        rc = Lmdb.mdb_cursor_put(currentCursor, ref keyVal, ref dataVal, CursorPutOptions.None);
                                    ThrowIfError(rc);
                                }
                                else
                                {
                                    StoreRawBatchChunkNative(currentCursor, basePtr + chunkStart, chunkBytes, chunkMsgs, reserveFlags, _useAppendData);
                                    _hasBatchRecords = true;
                                }
                            }

                            if (pos != frameLength)
                                throw new FormatException($"Trailing bytes after V2 frame: expected {frameLength}, consumed {pos}");
                        }

                        continue;
                    }

                    var singlePos = 0;
                    for (var m = 0; m < msgCount; m++)
                    {
                        var msgPtr = basePtr + singlePos;
                        var totalLen = BitConverter.IsLittleEndian
                            ? Unsafe.ReadUnaligned<int>(msgPtr + MessageFormatV2.OffsetTotalLength)
                            : System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(new ReadOnlySpan<byte>(msgPtr, 4));
                        var queueLen = BitConverter.IsLittleEndian
                            ? Unsafe.ReadUnaligned<ushort>(msgPtr + MessageFormatV2.OffsetQueueByteLen)
                            : System.Buffers.Binary.BinaryPrimitives.ReadUInt16LittleEndian(new ReadOnlySpan<byte>(msgPtr + MessageFormatV2.OffsetQueueByteLen, 2));

                        var queueSpan = new ReadOnlySpan<byte>(msgPtr + MessageFormatV2.HeaderSize, queueLen);
                        if (currentCursor == IntPtr.Zero
                            || lastQueueLen != queueLen
                            || (queueLen <= lastQueueBuf.Length && !queueSpan.SequenceEqual(lastQueueBuf[..lastQueueLen])))
                        {
                            var dbi = GetCachedDbiFromUtf8(queueSpan);
                            if (currentCursor == IntPtr.Zero || dbi != currentDbi)
                            {
                                if (currentCursor != IntPtr.Zero)
                                {
                                    Lmdb.mdb_cursor_close(currentCursor);
                                    currentCursor = IntPtr.Zero;
                                }
                                ThrowIfError(Lmdb.mdb_cursor_open(txn, dbi, out currentCursor));
                                currentDbi = dbi;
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

                        var keyVal = CreateMdbValue(16, msgPtr + MessageFormatV2.OffsetMessageIdentifier);
                        var dataVal = CreateMdbValue(totalLen, msgPtr);
                        var rc = Lmdb.mdb_cursor_put(currentCursor, ref keyVal, ref dataVal, putFlags);
                        if (rc == MDBResultCode.KeyExist && _useAppendData)
                            rc = Lmdb.mdb_cursor_put(currentCursor, ref keyVal, ref dataVal, CursorPutOptions.None);
                        ThrowIfError(rc);

                        singlePos += totalLen;
                    }

                    if (singlePos != frameLength)
                        throw new FormatException($"Trailing bytes after V2 frame: expected {frameLength}, consumed {singlePos}");
                }
            }
        }
        finally
        {
            if (currentCursor != IntPtr.Zero)
                Lmdb.mdb_cursor_close(currentCursor);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static unsafe void StoreRawBatchChunkNative(
        IntPtr cursorHandle,
        byte* payloadPtr,
        int payloadBytes,
        int messageCount,
        CursorPutOptions reserveFlags,
        bool useAppendData)
    {
        // Use a fresh monotonic COMB key per incoming chunk rather than msg[0].MessageIdentifier.
        // At-least-once crash redelivery can re-send msg[0] bundled with different trailing messages;
        // a unique chunk key guarantees redeliveries never overwrite an existing chunk or get wiped out
        // by an in-flight consumer DeleteIncomingByStorageKeysFast referencing the older chunk.
        var totalRecordSize = MessageFormatV2.BatchRecordHeaderSize + payloadBytes;
        var chunkKey = MessageId.GenerateGuidComb();
        var dataVal = CreateMdbValue(totalRecordSize, null);
        MDBResultCode rc;

        if (BitConverter.IsLittleEndian)
        {
            var keyVal = CreateMdbValue(16, (byte*)&chunkKey);
            rc = Lmdb.mdb_cursor_put(cursorHandle, ref keyVal, ref dataVal, reserveFlags);
            if (rc == MDBResultCode.KeyExist && useAppendData)
            {
                dataVal = CreateMdbValue(totalRecordSize, null);
                rc = Lmdb.mdb_cursor_put(cursorHandle, ref keyVal, ref dataVal, CursorPutOptions.ReserveSpace);
            }
        }
        else
        {
            Span<byte> keyBytes = stackalloc byte[16];
            chunkKey.TryWriteBytes(keyBytes);
            fixed (byte* keyPtr = keyBytes)
            {
                var keyVal = CreateMdbValue(16, keyPtr);
                rc = Lmdb.mdb_cursor_put(cursorHandle, ref keyVal, ref dataVal, reserveFlags);
                if (rc == MDBResultCode.KeyExist && useAppendData)
                {
                    dataVal = CreateMdbValue(totalRecordSize, null);
                    rc = Lmdb.mdb_cursor_put(cursorHandle, ref keyVal, ref dataVal, CursorPutOptions.ReserveSpace);
                }
            }
        }
        ThrowIfError(rc);

        var reserved = dataVal.AsWritableSpan();
        MessageFormatV2.WriteBatchRecordHeader(reserved, messageCount, payloadBytes);
        Unsafe.CopyBlockUnaligned(
            ref Unsafe.Add(ref MemoryMarshal.GetReference(reserved), MessageFormatV2.BatchRecordHeaderSize),
            ref *payloadPtr,
            (uint)payloadBytes);
    }

    /// <summary>
    /// Splits a single V2 batch chunk record into its individual V2 message records inside a dedicated
    /// write transaction on the calling thread. Used lazily only when a consumer requests a batch size
    /// smaller than a stored chunk (e.g. Receive() or small ReceiveBatch).
    /// </summary>
    private unsafe void SplitChunkIntoIndividualMessages(uint dbi, ReadOnlySpan<byte> chunkKey16)
    {
        EnterWrite();
        try
        {
            BumpWriteGeneration();
            ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
            var txnFinalized = false;
            var cursor = IntPtr.Zero;
            byte[]? copyBuf = null;
            try
            {
                ThrowIfError(Lmdb.mdb_cursor_open(txn, dbi, out cursor));
                MDBValue keyVal;
                MDBValue dataVal = default;
                fixed (byte* keyPtr = chunkKey16)
                {
                    keyVal = CreateMdbValue(16, keyPtr);
                    if (Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Set) != MDBResultCode.Success)
                    {
                        Lmdb.mdb_cursor_close(cursor);
                        cursor = IntPtr.Zero;
                        txnFinalized = true;
                        ThrowIfError(Lmdb.mdb_txn_commit(txn));
                        return;
                    }
                }

                var span = dataVal.AsSpan();
                if (!MessageFormatV2.IsBatchRecord(span))
                {
                    Lmdb.mdb_cursor_close(cursor);
                    cursor = IntPtr.Zero;
                    txnFinalized = true;
                    ThrowIfError(Lmdb.mdb_txn_commit(txn));
                    return;
                }

                MessageFormatV2.ReadBatchRecordHeader(span, out var msgCount, out var payloadBytes);
                copyBuf = System.Buffers.ArrayPool<byte>.Shared.Rent(payloadBytes);
                span.Slice(MessageFormatV2.BatchRecordHeaderSize, payloadBytes).CopyTo(copyBuf);

                // Delete the chunk record first, then insert each individual V2 message
                ThrowIfError(Lmdb.mdb_cursor_del(cursor, CursorDeleteOption.None));

                fixed (byte* basePtr = copyBuf)
                {
                    var pos = 0;
                    for (var i = 0; i < msgCount; i++)
                    {
                        var msgPtr = basePtr + pos;
                        var totalLen = BitConverter.IsLittleEndian
                            ? Unsafe.ReadUnaligned<int>(msgPtr + MessageFormatV2.OffsetTotalLength)
                            : System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(new ReadOnlySpan<byte>(msgPtr, 4));
                        var msgKey = CreateMdbValue(16, msgPtr + MessageFormatV2.OffsetMessageIdentifier);
                        var msgData = CreateMdbValue(totalLen, msgPtr);
                        ThrowIfError(Lmdb.mdb_cursor_put(cursor, ref msgKey, ref msgData, CursorPutOptions.None));
                        pos += totalLen;
                    }
                }

                Lmdb.mdb_cursor_close(cursor);
                cursor = IntPtr.Zero;
                txnFinalized = true;
                ThrowIfError(Lmdb.mdb_txn_commit(txn));
            }
            finally
            {
                if (copyBuf is not null)
                    System.Buffers.ArrayPool<byte>.Shared.Return(copyBuf);
                if (cursor != IntPtr.Zero)
                    Lmdb.mdb_cursor_close(cursor);
                if (!txnFinalized)
                    Lmdb.mdb_txn_abort(txn);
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
    private static unsafe bool DeleteIndividualMessageNative(
        IntPtr txn,
        uint dbi,
        ReadOnlySpan<byte> targetId16,
        bool checkBatchRecords)
    {
        if (!checkBatchRecords)
        {
            fixed (byte* idPtr = targetId16)
            {
                var keyVal = CreateMdbValue(16, idPtr);
                var delRc = Lmdb.mdb_del(txn, dbi, ref keyVal, IntPtr.Zero);
                if (delRc == MDBResultCode.Success)
                    return true;
                if (delRc == MDBResultCode.NotFound)
                    return false;
                throw new StorageException("Error with LightningDB delete operation", delRc);
            }
        }

        var cursor = IntPtr.Zero;
        try
        {
            ThrowIfError(Lmdb.mdb_cursor_open(txn, dbi, out cursor));
            MDBValue keyVal;
            MDBValue dataVal = default;
            MDBResultCode rc;

            fixed (byte* idPtr = targetId16)
            {
                keyVal = CreateMdbValue(16, idPtr);
                rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Set);
            }

            if (rc == MDBResultCode.Success)
            {
                var span = dataVal.AsSpan();
                if (!MessageFormatV2.IsBatchRecord(span))
                {
                    ThrowIfError(Lmdb.mdb_cursor_del(cursor, CursorDeleteOption.None));
                    return true;
                }

                // Target is the first message (key) of a batch chunk: unpack siblings and drop target
                return TryUnpackChunkExcludingTargetNative(cursor, span, targetId16);
            }

            if (rc != MDBResultCode.NotFound)
                throw new StorageException("Error with LightningDB delete operation", rc);

            // Fast path for monotonic keys: check immediate preceding record (or Last if target > max key)
            fixed (byte* idPtr = targetId16)
            {
                keyVal = CreateMdbValue(16, idPtr);
                rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.SetRange);
            }

            if (rc == MDBResultCode.Success)
                rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Previous);
            else if (rc == MDBResultCode.NotFound)
                rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Last);

            if (rc == MDBResultCode.Success)
            {
                var span = dataVal.AsSpan();
                if (MessageFormatV2.IsBatchRecord(span) && TryUnpackChunkExcludingTargetNative(cursor, span, targetId16))
                    return true;
            }

            // Fallback scan over any batch records (handles non-monotonic Guid.NewGuid() or interleaved multi-producer chunks)
            rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.First);
            while (rc == MDBResultCode.Success)
            {
                var span = dataVal.AsSpan();
                if (MessageFormatV2.IsBatchRecord(span) && TryUnpackChunkExcludingTargetNative(cursor, span, targetId16))
                    return true;
                rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next);
            }

            return false;
        }
        finally
        {
            if (cursor != IntPtr.Zero)
                Lmdb.mdb_cursor_close(cursor);
        }
    }

    /// <summary>
    /// Locates any V2 batch chunk record containing <paramref name="targetId16"/> inside an open write
    /// transaction and unpacks all of its messages into individual records (without deleting the target).
    /// Used by FailedToSend so per-message retry/expiry updates work transparently on chunked records.
    /// </summary>
    private static unsafe bool TrySplitContainingBatchRecordNative(IntPtr txn, uint dbi, ReadOnlySpan<byte> targetId16)
    {
        var cursor = IntPtr.Zero;
        try
        {
            ThrowIfError(Lmdb.mdb_cursor_open(txn, dbi, out cursor));
            MDBValue keyVal;
            MDBValue dataVal = default;
            MDBResultCode rc;

            fixed (byte* idPtr = targetId16)
            {
                keyVal = CreateMdbValue(16, idPtr);
                rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.SetRange);
            }

            if (rc == MDBResultCode.Success)
            {
                var span = dataVal.AsSpan();
                if (keyVal.AsSpan().SequenceEqual(targetId16)
                    && MessageFormatV2.IsBatchRecord(span)
                    && TryUnpackChunkExcludingTargetNative(cursor, span, ReadOnlySpan<byte>.Empty, requiredId16: targetId16))
                {
                    return true;
                }

                rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Previous);
            }
            else if (rc == MDBResultCode.NotFound)
            {
                rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Last);
            }

            if (rc == MDBResultCode.Success)
            {
                var span = dataVal.AsSpan();
                if (MessageFormatV2.IsBatchRecord(span)
                    && TryUnpackChunkExcludingTargetNative(cursor, span, ReadOnlySpan<byte>.Empty, requiredId16: targetId16))
                {
                    return true;
                }
            }

            // Fallback scan over any remaining batch records
            rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.First);
            while (rc == MDBResultCode.Success)
            {
                var span = dataVal.AsSpan();
                if (MessageFormatV2.IsBatchRecord(span)
                    && TryUnpackChunkExcludingTargetNative(cursor, span, ReadOnlySpan<byte>.Empty, requiredId16: targetId16))
                {
                    return true;
                }
                rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next);
            }

            return false;
        }
        finally
        {
            if (cursor != IntPtr.Zero)
                Lmdb.mdb_cursor_close(cursor);
        }
    }

    private static unsafe bool TryUnpackChunkExcludingTargetNative(
        IntPtr cursor,
        ReadOnlySpan<byte> chunkSpan,
        ReadOnlySpan<byte> excludeId16,
        ReadOnlySpan<byte> requiredId16 = default)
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
            ThrowIfError(Lmdb.mdb_cursor_del(cursor, CursorDeleteOption.None));

            fixed (byte* basePtr = copyBuf)
            {
                var pos = 0;
                for (var i = 0; i < msgCount; i++)
                {
                    var msgPtr = basePtr + pos;
                    var totalLen = BitConverter.IsLittleEndian
                        ? Unsafe.ReadUnaligned<int>(msgPtr + MessageFormatV2.OffsetTotalLength)
                        : System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(new ReadOnlySpan<byte>(msgPtr, 4));
                    var idSpan = new ReadOnlySpan<byte>(msgPtr + MessageFormatV2.OffsetMessageIdentifier, 16);
                    if (excludeId16.IsEmpty || !idSpan.SequenceEqual(excludeId16))
                    {
                        var msgKey = CreateMdbValue(16, msgPtr + MessageFormatV2.OffsetMessageIdentifier);
                        var msgData = CreateMdbValue(totalLen, msgPtr);
                        ThrowIfError(Lmdb.mdb_cursor_put(cursor, ref msgKey, ref msgData, CursorPutOptions.None));
                    }
                    pos += totalLen;
                }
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
    /// Uses native LMDB cursor + AppendData optimization when configured in LmdbStorageOptions.
    /// </summary>
    public unsafe void StoreRawIncoming(RawMessageInfo[] messages, int count)
    {
        CheckDisposed();
        if (count == 0) return;

        EnterWrite();
        try
        {
            BumpWriteGeneration();
            ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
            var txnFinalized = false;
            var currentCursor = IntPtr.Zero;
            uint currentDbi = 0;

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
                    currentDbi = GetCachedDbiFromUtf8(firstQueueBytes);
                    ThrowIfError(Lmdb.mdb_cursor_open(txn, currentDbi, out currentCursor));
                    for (var i = 0; i < count; i++)
                    {
                        ThrowIfError(PutNativeCursor(currentCursor, messages[i].MessageId.Span, messages[i].FullMessage.Span, _useAppendData));
                    }
                }
                else
                {
                    for (var i = 0; i < count; i++)
                    {
                        var dbi = GetCachedDbiFromUtf8(messages[i].QueueNameBytes.Span);
                        if (currentCursor == IntPtr.Zero || dbi != currentDbi)
                        {
                            if (currentCursor != IntPtr.Zero)
                            {
                                Lmdb.mdb_cursor_close(currentCursor);
                                currentCursor = IntPtr.Zero;
                            }
                            ThrowIfError(Lmdb.mdb_cursor_open(txn, dbi, out currentCursor));
                            currentDbi = dbi;
                        }
                        ThrowIfError(PutNativeCursor(currentCursor, messages[i].MessageId.Span, messages[i].FullMessage.Span, _useAppendData));
                    }
                }

                if (currentCursor != IntPtr.Zero)
                {
                    Lmdb.mdb_cursor_close(currentCursor);
                    currentCursor = IntPtr.Zero;
                }

                txnFinalized = true;
                ThrowIfError(Lmdb.mdb_txn_commit(txn));
            }
            finally
            {
                if (currentCursor != IntPtr.Zero)
                    Lmdb.mdb_cursor_close(currentCursor);
                if (!txnFinalized)
                    Lmdb.mdb_txn_abort(txn);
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

        var dbi = GetDatabaseHandle(GetCachedDatabase(queueName));
        if (!Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                var canTryTruncate = expectedWriteGeneration >= 0
                    && keyCount >= 32
                    && Volatile.Read(ref _writeGeneration) == expectedWriteGeneration;

                BumpWriteGeneration();

                ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
                var txnFinalized = false;
                try
                {
                    ExecuteDeleteIncomingByStorageKeysInTxn(txn, dbi, flatStorageKeys, keyCount, canTryTruncate);
                    txnFinalized = true;
                    ThrowIfError(Lmdb.mdb_txn_commit(txn));
                }
                finally
                {
                    if (!txnFinalized)
                        Lmdb.mdb_txn_abort(txn);
                }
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
                Dbi = dbi,
                Ptr = (nint)keysPtr,
                Count = keyCount,
                ExpectedGen = expectedWriteGeneration
            });
        }
    }

    private static unsafe void ExecuteDeleteIncomingByStorageKeysInTxn(
        IntPtr txn,
        uint dbi,
        ReadOnlySpan<byte> flatStorageKeys,
        int keyCount,
        bool canTryTruncate)
    {
        if (keyCount == 1)
        {
            // Single chunk key (representing up to 512 messages!): direct mdb_del without cursor open/close!
            fixed (byte* keyPtr = flatStorageKeys)
            {
                var kv = CreateMdbValue(16, keyPtr);
                var rc = Lmdb.mdb_del(txn, dbi, ref kv, IntPtr.Zero);
                if (rc != MDBResultCode.Success && rc != MDBResultCode.NotFound)
                    throw new StorageException("Error with LightningDB delete operation", rc);
            }
            return;
        }

        var cursor = IntPtr.Zero;
        try
        {
            if (canTryTruncate
                && Lmdb.mdb_stat(txn, dbi, out var stat) == MDBResultCode.Success
                && (long)stat.ms_entries == keyCount)
            {
                ThrowIfError(Lmdb.mdb_cursor_open(txn, dbi, out cursor));
                MDBValue k = default;
                MDBValue v = default;
                if (Lmdb.mdb_cursor_get(cursor, ref k, ref v, CursorOperation.First) == MDBResultCode.Success
                    && k.AsSpan().SequenceEqual(flatStorageKeys.Slice(0, 16))
                    && Lmdb.mdb_cursor_get(cursor, ref k, ref v, CursorOperation.Last) == MDBResultCode.Success
                    && k.AsSpan().SequenceEqual(flatStorageKeys.Slice((keyCount - 1) * 16, 16)))
                {
                    Lmdb.mdb_cursor_close(cursor);
                    cursor = IntPtr.Zero;
                    ThrowIfError(Lmdb.mdb_drop(txn, dbi, false));
                    return;
                }
            }
            else
            {
                ThrowIfError(Lmdb.mdb_cursor_open(txn, dbi, out cursor));
            }

            for (var i = 0; i < keyCount; i++)
            {
                DeleteKeyWithNativePinnedCursor(cursor, flatStorageKeys.Slice(i * 16, 16), i == 0);
            }
        }
        finally
        {
            if (cursor != IntPtr.Zero)
                Lmdb.mdb_cursor_close(cursor);
        }
    }

    internal unsafe void DeleteIncomingByQueueFast(string queueName, ReadOnlySpan<Message> messages, long expectedWriteGeneration)
    {
        CheckDisposed();
        if (messages.IsEmpty)
            return;

        var dbi = GetDatabaseHandle(GetCachedDatabase(queueName));
        EnterWrite();
        try
        {
            var canTryTruncate = expectedWriteGeneration >= 0
                && messages.Length >= 32
                && Volatile.Read(ref _writeGeneration) == expectedWriteGeneration;

            BumpWriteGeneration();

            ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
            var txnFinalized = false;
            var cursor = IntPtr.Zero;
            try
            {
                if (canTryTruncate
                    && Lmdb.mdb_stat(txn, dbi, out var stat) == MDBResultCode.Success
                    && (long)stat.ms_entries == messages.Length)
                {
                    ThrowIfError(Lmdb.mdb_cursor_open(txn, dbi, out cursor));
                    MDBValue k = default;
                    MDBValue v = default;
                    Span<byte> firstId = stackalloc byte[16];
                    Span<byte> lastId = stackalloc byte[16];
                    messages[0].Id.MessageIdentifier.TryWriteBytes(firstId);
                    messages[^1].Id.MessageIdentifier.TryWriteBytes(lastId);

                    if (Lmdb.mdb_cursor_get(cursor, ref k, ref v, CursorOperation.First) == MDBResultCode.Success
                        && k.AsSpan().SequenceEqual(firstId)
                        && Lmdb.mdb_cursor_get(cursor, ref k, ref v, CursorOperation.Last) == MDBResultCode.Success
                        && k.AsSpan().SequenceEqual(lastId))
                    {
                        Lmdb.mdb_cursor_close(cursor);
                        cursor = IntPtr.Zero;
                        ThrowIfError(Lmdb.mdb_drop(txn, dbi, false));
                        txnFinalized = true;
                        ThrowIfError(Lmdb.mdb_txn_commit(txn));
                        return;
                    }
                }
                else
                {
                    ThrowIfError(Lmdb.mdb_cursor_open(txn, dbi, out cursor));
                }

                Span<byte> id = stackalloc byte[16];
                for (var i = 0; i < messages.Length; i++)
                {
                    var guid = messages[i].Id.MessageIdentifier;
                    ReadOnlySpan<byte> idSpan = BitConverter.IsLittleEndian
                        ? new ReadOnlySpan<byte>(&guid, 16)
                        : WriteGuidToSpan(guid, id);

                    if (!TryDeleteKeyWithNativePinnedCursor(cursor, idSpan, i == 0, rejectBatchRecords: _v2Serializer is not null) && _v2Serializer is not null)
                    {
                        Lmdb.mdb_cursor_close(cursor);
                        cursor = IntPtr.Zero;
                        DeleteIndividualMessageNative(txn, dbi, idSpan, checkBatchRecords: true);
                        ThrowIfError(Lmdb.mdb_cursor_open(txn, dbi, out cursor));
                    }
                }

                Lmdb.mdb_cursor_close(cursor);
                cursor = IntPtr.Zero;
                txnFinalized = true;
                ThrowIfError(Lmdb.mdb_txn_commit(txn));
            }
            finally
            {
                if (cursor != IntPtr.Zero)
                    Lmdb.mdb_cursor_close(cursor);
                if (!txnFinalized)
                    Lmdb.mdb_txn_abort(txn);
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

    private static unsafe bool TryDeleteKeyWithNativePinnedCursor(
        IntPtr cursorHandle,
        ReadOnlySpan<byte> id,
        bool isFirst,
        bool rejectBatchRecords = false)
    {
        MDBValue keyVal = default;
        MDBValue dataVal = default;
        if (!isFirst)
        {
            if (Lmdb.mdb_cursor_get(cursorHandle, ref keyVal, ref dataVal, CursorOperation.GetCurrent) == MDBResultCode.Success
                && keyVal.AsSpan().SequenceEqual(id))
            {
                if (rejectBatchRecords && MessageFormatV2.IsBatchRecord(dataVal.AsSpan()))
                    return false;
                ThrowIfError(Lmdb.mdb_cursor_del(cursorHandle, CursorDeleteOption.None));
                return true;
            }
        }

        fixed (byte* keyPtr = id)
        {
            keyVal = CreateMdbValue(id.Length, keyPtr);
            var rc = Lmdb.mdb_cursor_get(cursorHandle, ref keyVal, ref dataVal, CursorOperation.Set);
            if (rc == MDBResultCode.Success)
            {
                if (rejectBatchRecords && MessageFormatV2.IsBatchRecord(dataVal.AsSpan()))
                    return false;
                ThrowIfError(Lmdb.mdb_cursor_del(cursorHandle, CursorDeleteOption.None));
                return true;
            }
            if (rc != MDBResultCode.NotFound)
            {
                throw new StorageException("Error with LightningDB delete operation", rc);
            }
            return false;
        }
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
            var db = GetCachedDatabase(OutgoingQueue);
            using var tx = _environment.BeginTransaction();
            foreach (var messageId in messageIds)
            {
                if (_v2Serializer is not null)
                {
                    DeleteIndividualMessageNative(GetTransactionHandle(tx), GetDatabaseHandle(db), messageId.Span, checkBatchRecords: true);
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

                ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
                var txnFinalized = false;
                try
                {
                    ExecuteSuccessfullySentByFlatIdsInTxn(txn, flatMessageIds, count, canTryTruncate);
                    txnFinalized = true;
                    ThrowIfError(Lmdb.mdb_txn_commit(txn));
                }
                finally
                {
                    if (!txnFinalized)
                        Lmdb.mdb_txn_abort(txn);
                }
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

    private unsafe void ExecuteSuccessfullySentByFlatIdsInTxn(
        IntPtr txn,
        ReadOnlySpan<byte> flatMessageIds,
        int count,
        bool canTryTruncate)
    {
        if (count == 1)
        {
            fixed (byte* keyPtr = flatMessageIds)
            {
                var kv = CreateMdbValue(16, keyPtr);
                var rc = Lmdb.mdb_del(txn, _outgoingDbi, ref kv, IntPtr.Zero);
                if (rc != MDBResultCode.Success && rc != MDBResultCode.NotFound)
                    throw new StorageException("Error with LightningDB delete operation", rc);
            }
            return;
        }

        var cursor = IntPtr.Zero;
        try
        {
            if (canTryTruncate
                && Lmdb.mdb_stat(txn, _outgoingDbi, out var stat) == MDBResultCode.Success
                && (long)stat.ms_entries == count)
            {
                ThrowIfError(Lmdb.mdb_cursor_open(txn, _outgoingDbi, out cursor));
                MDBValue k = default;
                MDBValue v = default;
                if (Lmdb.mdb_cursor_get(cursor, ref k, ref v, CursorOperation.First) == MDBResultCode.Success
                    && k.AsSpan().SequenceEqual(flatMessageIds.Slice(0, 16))
                    && Lmdb.mdb_cursor_get(cursor, ref k, ref v, CursorOperation.Last) == MDBResultCode.Success
                    && k.AsSpan().SequenceEqual(flatMessageIds.Slice((count - 1) * 16, 16)))
                {
                    Lmdb.mdb_cursor_close(cursor);
                    cursor = IntPtr.Zero;
                    ThrowIfError(Lmdb.mdb_drop(txn, _outgoingDbi, false));
                    return;
                }
            }
            else
            {
                ThrowIfError(Lmdb.mdb_cursor_open(txn, _outgoingDbi, out cursor));
            }

            for (var i = 0; i < count; i++)
            {
                DeleteKeyWithNativePinnedCursor(cursor, flatMessageIds.Slice(i * 16, 16), i == 0);
            }
        }
        finally
        {
            if (cursor != IntPtr.Zero)
                Lmdb.mdb_cursor_close(cursor);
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

                ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
                var txnFinalized = false;
                try
                {
                    ExecuteSuccessfullySentByFlatIdBatchesInTxn(txn, flatIdBatches, canTryTruncate);
                    txnFinalized = true;
                    ThrowIfError(Lmdb.mdb_txn_commit(txn));
                }
                finally
                {
                    if (!txnFinalized)
                        Lmdb.mdb_txn_abort(txn);
                }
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
        IntPtr txn,
        ReadOnlySpan<ReadOnlyMemory<byte>> flatIdBatches,
        bool canTryTruncate)
    {
        var cursor = IntPtr.Zero;
        try
        {
            if (canTryTruncate)
            {
                var totalIds = 0;
                for (var b = 0; b < flatIdBatches.Length; b++)
                    totalIds += flatIdBatches[b].Length / 16;

                if (totalIds >= 32
                    && Lmdb.mdb_stat(txn, _outgoingDbi, out var stat) == MDBResultCode.Success
                    && (long)stat.ms_entries == totalIds)
                {
                    var firstBatchSpan = flatIdBatches[0].Span;
                    var lastBatchSpan = flatIdBatches[^1].Span;
                    if (firstBatchSpan.Length >= 16 && lastBatchSpan.Length >= 16)
                    {
                        ThrowIfError(Lmdb.mdb_cursor_open(txn, _outgoingDbi, out cursor));
                        MDBValue k = default;
                        MDBValue v = default;
                        if (Lmdb.mdb_cursor_get(cursor, ref k, ref v, CursorOperation.First) == MDBResultCode.Success
                            && k.AsSpan().SequenceEqual(firstBatchSpan.Slice(0, 16))
                            && Lmdb.mdb_cursor_get(cursor, ref k, ref v, CursorOperation.Last) == MDBResultCode.Success
                            && k.AsSpan().SequenceEqual(lastBatchSpan.Slice(lastBatchSpan.Length - 16, 16)))
                        {
                            Lmdb.mdb_cursor_close(cursor);
                            cursor = IntPtr.Zero;
                            ThrowIfError(Lmdb.mdb_drop(txn, _outgoingDbi, false));
                            return;
                        }
                    }
                }
            }

            if (cursor == IntPtr.Zero)
                ThrowIfError(Lmdb.mdb_cursor_open(txn, _outgoingDbi, out cursor));

            var isFirst = true;
            for (var b = 0; b < flatIdBatches.Length; b++)
            {
                var span = flatIdBatches[b].Span;
                var count = span.Length / 16;
                for (var i = 0; i < count; i++)
                {
                    DeleteKeyWithNativePinnedCursor(cursor, span.Slice(i * 16, 16), isFirst);
                    isFirst = false;
                }
            }
        }
        finally
        {
            if (cursor != IntPtr.Zero)
                Lmdb.mdb_cursor_close(cursor);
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

    public unsafe int ReadOutgoingGroups(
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
            var cursor = session.GetOrRenewCursor(_outgoingDbi);

            MDBValue keyVal = default;
            MDBValue dataVal = default;
            MDBResultCode rc;

            if (afterKey.Length == 16)
            {
                fixed (byte* afterPtr = afterKey)
                {
                    keyVal = CreateMdbValue(16, afterPtr);
                    rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.SetRange);
                }

                if (rc != MDBResultCode.Success)
                    return 0;

                if (keyVal.AsSpan().SequenceEqual(afterKey))
                {
                    rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next);
                }
            }
            else
            {
                rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.First);
            }

            var total = 0;
            var totalBytes = 0;
            PooledOutgoingGroup? lastGroup = null;
            MDBValue lastKeyVal = default;
            var isV2 = _v2Serializer is not null;

            while (rc == MDBResultCode.Success)
            {
                var valueSpan = dataVal.AsSpan();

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
                        target.AppendRawBatch(keyVal.AsSpan(), payloadSpan, chunkMsgCount);
                        lastKeyVal = keyVal;

                        total += chunkMsgCount;
                        totalBytes += chunkPayloadBytes;
                        if (total >= maxMessages)
                        {
                            hasMore = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next) == MDBResultCode.Success;
                            break;
                        }
                    }

                    rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next);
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
                    lastKeyVal = keyVal;

                    total++;
                    totalBytes += valueSpan.Length;
                    if (total >= maxMessages)
                    {
                        // Peek whether at least one more message exists so pipelining only starts when needed
                        hasMore = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next) == MDBResultCode.Success;
                        break;
                    }
                }

                rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next);
            }

            if (total > 0 && lastKeyBuffer.Length >= 16)
            {
                var lkSpan = lastKeyVal.AsSpan();
                if (lkSpan.Length >= 16)
                    lkSpan[..16].CopyTo(lastKeyBuffer);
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
            var result = tx.Get(db, id);
            ThrowIfReadError(result.resultCode);
            if (result.resultCode == MDBResultCode.Success)
            {
                var messageBuffer = result.value.AsSpan();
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
                using var cursor = tx.CreateCursor(db);
                var setRc = cursor.SetRange(id);
                (MDBResultCode resultCode, MDBValue key, MDBValue value) candidate;
                if (setRc == MDBResultCode.Success)
                    candidate = cursor.Previous();
                else if (setRc == MDBResultCode.NotFound)
                    candidate = cursor.Last();
                else
                    return null;

                if (candidate.resultCode == MDBResultCode.Success)
                {
                    var candSpan = candidate.value.AsSpan();
                    if (MessageFormatV2.IsBatchRecord(candSpan) && TryFindMessageInBatchRecord(candSpan, id, out var foundSpan))
                        return _v2Serializer.ToMessage(foundSpan);
                }

                // Fallback scan over any batch records (handles non-monotonic or interleaved multi-producer chunks)
                if (_hasBatchRecords)
                {
                    var scan = cursor.First();
                    while (scan.resultCode == MDBResultCode.Success)
                    {
                        var scanSpan = scan.value.AsSpan();
                        if (MessageFormatV2.IsBatchRecord(scanSpan) && TryFindMessageInBatchRecord(scanSpan, id, out var foundSpan))
                            return _v2Serializer.ToMessage(foundSpan);
                        scan = cursor.Next();
                    }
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
            using var cursor = tx.CreateCursor(db);
            
            // LMDB 1.0 stores named database keys NUL-terminated; trim trailing NUL bytes
            foreach (var (key, _) in cursor.AsEnumerable())
            {
                var keyBytes = key.AsSpan().TrimEnd((byte)0);
                var queueName = Encoding.UTF8.GetString(keyBytes);
                list.Add(queueName);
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

        var dbi = GetDatabaseHandle(GetCachedDatabase(queueName));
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
                var cursor = session.GetOrRenewCursor(dbi);

                MDBValue keyVal = default;
                MDBValue dataVal = default;
                var rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.First);
                if (rc != MDBResultCode.Success)
                    return 0;

                if (previousFirstKey.Length == 16
                    && previousLastKey.Length == 16
                    && keyVal.AsSpan().SequenceEqual(previousFirstKey))
                {
                    fixed (byte* prevLastPtr = previousLastKey)
                    {
                        keyVal = CreateMdbValue(16, prevLastPtr);
                        rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.SetRange);
                    }

                    if (rc != MDBResultCode.Success)
                        return 0;

                    if (keyVal.AsSpan().SequenceEqual(previousLastKey))
                    {
                        rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next);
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

                MDBValue lastKeyVal = default;
                var keysSpan = storageKeys.AsSpan();

                while (rc == MDBResultCode.Success && count < maxBatchSize)
                {
                    var valSpan = dataVal.AsSpan();
                    if (MessageFormatV2.IsBatchRecord(valSpan))
                    {
                        MessageFormatV2.ReadBatchRecordHeader(valSpan, out var chunkMsgCount, out _);
                        if (count == 0 && chunkMsgCount > maxBatchSize)
                        {
                            var ks = keyVal.AsSpan();
                            if (ks.Length >= 16)
                                ks[..16].CopyTo(chunkKeyToSplit);
                            needSplit = true;
                            break;
                        }

                        if (count > 0 && count + chunkMsgCount > maxBatchSize)
                        {
                            hasMore = true;
                            break;
                        }

                        var chunkKeySpan = keyVal.AsSpan();
                        if (count == 0 && firstKeyBuffer.Length >= 16 && chunkKeySpan.Length >= 16)
                            chunkKeySpan[..16].CopyTo(firstKeyBuffer);
                        lastKeyVal = keyVal;

                        if (chunkKeySpan.Length >= 16)
                        {
                            chunkKeySpan[..16].CopyTo(keysSpan.Slice(keyCount * 16, 16));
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
                        var ks = keyVal.AsSpan();
                        if (count == 0 && firstKeyBuffer.Length >= 16 && ks.Length >= 16)
                            ks[..16].CopyTo(firstKeyBuffer);
                        lastKeyVal = keyVal;

                        if (ks.Length >= 16)
                        {
                            ks[..16].CopyTo(keysSpan.Slice(keyCount * 16, 16));
                            keyCount++;
                        }

                        slices[count++] = new MdbSlice((nint)Unsafe.AsPointer(ref MemoryMarshal.GetReference(valSpan)), valSpan.Length);
                    }

                    if (count < maxBatchSize)
                        rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next);
                    else
                        hasMore = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next) == MDBResultCode.Success;
                }

                if (!needSplit && count > 0)
                {
                    if (lastKeyBuffer.Length >= 16)
                    {
                        var lkSpan = lastKeyVal.AsSpan();
                        if (lkSpan.Length >= 16)
                            lkSpan[..16].CopyTo(lastKeyBuffer);
                    }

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
                SplitChunkIntoIndividualMessages(dbi, chunkKeyToSplit);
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

        var dbi = GetDatabaseHandle(GetCachedDatabase(queueName));
        Span<byte> chunkKeyToSplit = stackalloc byte[16];

        for (var splitAttempt = 0; splitAttempt < 8; splitAttempt++)
        {
            var needSplit = false;
            EnterRead();
            PooledReadSession? session = null;
            try
            {
                session = RentReadSession();
                var cursor = session.GetOrRenewCursor(dbi);

                MDBValue keyVal = default;
                MDBValue dataVal = default;
                var rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.First);
                if (rc != MDBResultCode.Success)
                    return 0;

                if (previousFirstKey.Length == 16
                    && previousLastKey.Length == 16
                    && keyVal.AsSpan().SequenceEqual(previousFirstKey))
                {
                    fixed (byte* prevLastPtr = previousLastKey)
                    {
                        keyVal = CreateMdbValue(16, prevLastPtr);
                        rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.SetRange);
                    }

                    if (rc != MDBResultCode.Success)
                        return 0;

                    if (keyVal.AsSpan().SequenceEqual(previousLastKey))
                    {
                        rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next);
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
                    MDBValue lastKeyVal = default;

                    while (rc == MDBResultCode.Success && count < maxCount)
                    {
                        var valSpan = dataVal.AsSpan();
                        if (MessageFormatV2.IsBatchRecord(valSpan))
                        {
                            MessageFormatV2.ReadBatchRecordHeader(valSpan, out var chunkMsgCount, out _);
                            if (count == 0 && chunkMsgCount > maxCount)
                            {
                                // Consumer requested fewer messages than this chunk holds (e.g. Receive() or small maxBatchSize).
                                // Release read tx cleanly, split chunk into individual records synchronously on this thread, and retry.
                                var ks = keyVal.AsSpan();
                                if (ks.Length >= 16)
                                    ks[..16].CopyTo(chunkKeyToSplit);
                                needSplit = true;
                                break;
                            }

                            if (count > 0 && count + chunkMsgCount > maxCount)
                            {
                                // Do not split mid-batch; next call will consume this chunk whole!
                                hasMore = true;
                                break;
                            }

                            var chunkKeySpan = keyVal.AsSpan();
                            if (count == 0 && firstKeyBuffer.Length >= 16 && chunkKeySpan.Length >= 16)
                                chunkKeySpan[..16].CopyTo(firstKeyBuffer);
                            lastKeyVal = keyVal;

                            if (recordStorageKeys && keyCount < maxStorageKeys && chunkKeySpan.Length >= 16)
                            {
                                chunkKeySpan[..16].CopyTo(storageKeysBuffer.Slice(keyCount * 16, 16));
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
                            var ks = keyVal.AsSpan();
                            if (count == 0 && firstKeyBuffer.Length >= 16 && ks.Length >= 16)
                                ks[..16].CopyTo(firstKeyBuffer);
                            lastKeyVal = keyVal;

                            if (recordStorageKeys && keyCount < maxStorageKeys && ks.Length >= 16)
                            {
                                ks[..16].CopyTo(storageKeysBuffer.Slice(keyCount * 16, 16));
                                keyCount++;
                            }

                            slices[count++] = new MdbSlice((nint)Unsafe.AsPointer(ref MemoryMarshal.GetReference(valSpan)), valSpan.Length);
                            totalPayloadBytes += MessageFormatV2.ReadDataLength(valSpan);
                        }

                        if (count < maxCount)
                            rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next);
                        else
                            hasMore = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next) == MDBResultCode.Success;
                    }

                    if (!needSplit)
                    {
                        storageKeyCount = keyCount;
                        if (count > 0 && lastKeyBuffer.Length >= 16)
                        {
                            var lkSpan = lastKeyVal.AsSpan();
                            if (lkSpan.Length >= 16)
                                lkSpan[..16].CopyTo(lastKeyBuffer);
                        }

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
                    MDBValue lastGenericKey = default;
                    while (rc == MDBResultCode.Success && genericCount < maxCount)
                    {
                        destination[genericCount] = _serializer.ToMessage(dataVal.AsSpan());
                        var ks = keyVal.AsSpan();
                        if (genericCount == 0 && firstKeyBuffer.Length >= 16 && ks.Length >= 16)
                            ks[..16].CopyTo(firstKeyBuffer);
                        if (recordStorageKeys && genericKeyCount < maxStorageKeys && ks.Length >= 16)
                        {
                            ks[..16].CopyTo(storageKeysBuffer.Slice(genericKeyCount * 16, 16));
                            genericKeyCount++;
                        }
                        lastGenericKey = keyVal;
                        genericCount++;
                        if (genericCount < maxCount)
                            rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next);
                        else
                            hasMore = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next) == MDBResultCode.Success;
                    }

                    storageKeyCount = genericKeyCount;
                    if (genericCount > 0 && lastKeyBuffer.Length >= 16)
                    {
                        var ks = lastGenericKey.AsSpan();
                        if (ks.Length >= 16)
                            ks[..16].CopyTo(lastKeyBuffer);
                    }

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
                SplitChunkIntoIndividualMessages(dbi, chunkKeyToSplit);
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
        var dbi = GetDatabaseHandle(GetCachedDatabase(message.Queue.Span));
        SuccessfullyReceivedByDbi(dbi, message.Id.MessageIdentifier);
    }

    internal unsafe void SuccessfullyReceivedByDbi(uint dbi, Guid messageId)
    {
        CheckDisposed();

        // Uncontended zero-overhead fast path (avoid barging ahead of a queued coalesced batch leader)
        if (!Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                BumpWriteGeneration();
                ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
                var txnFinalized = false;
                try
                {
                    DeleteSingleKeyNative(txn, dbi, messageId);
                    txnFinalized = true;
                    ThrowIfError(Lmdb.mdb_txn_commit(txn));
                }
                finally
                {
                    if (!txnFinalized)
                        Lmdb.mdb_txn_abort(txn);
                }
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
            Dbi = dbi,
            MessageId = messageId
        });
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private unsafe void DeleteSingleKeyNative(IntPtr txn, uint dbi, Guid messageId)
    {
        if (BitConverter.IsLittleEndian)
        {
            var idSpan = new ReadOnlySpan<byte>((byte*)&messageId, 16);
            DeleteIndividualMessageNative(txn, dbi, idSpan, checkBatchRecords: _v2Serializer is not null);
        }
        else
        {
            Span<byte> id = stackalloc byte[16];
            messageId.TryWriteBytes(id);
            DeleteIndividualMessageNative(txn, dbi, id, checkBatchRecords: _v2Serializer is not null);
        }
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
            DeleteIndividualMessageNative(GetTransactionHandle(tx), GetDatabaseHandle(db), id, checkBatchRecords: true);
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
        var db = GetCachedDatabase(OutgoingQueue);
        StoreOutgoing(tx, db, message);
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
                ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
                var txnFinalized = false;
                var cursor = IntPtr.Zero;
                try
                {
                    ThrowIfError(Lmdb.mdb_cursor_open(txn, _outgoingDbi, out cursor));
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingNativeCursor(cursor, in message, ref mru);
                    Lmdb.mdb_cursor_close(cursor);
                    cursor = IntPtr.Zero;
                    txnFinalized = true;
                    ThrowIfError(Lmdb.mdb_txn_commit(txn));
                }
                finally
                {
                    if (cursor != IntPtr.Zero)
                        Lmdb.mdb_cursor_close(cursor);
                    if (!txnFinalized)
                        Lmdb.mdb_txn_abort(txn);
                }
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
            ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
            var txnFinalized = false;
            var cursor = IntPtr.Zero;
            try
            {
                ThrowIfError(Lmdb.mdb_cursor_open(txn, _outgoingDbi, out cursor));
                V2MessageSerializer.EncodeMruCache mru = default;
                foreach (var message in messages)
                {
                    StoreOutgoingNativeCursor(cursor, in message, ref mru);
                }
                Lmdb.mdb_cursor_close(cursor);
                cursor = IntPtr.Zero;
                txnFinalized = true;
                ThrowIfError(Lmdb.mdb_txn_commit(txn));
            }
            finally
            {
                if (cursor != IntPtr.Zero)
                    Lmdb.mdb_cursor_close(cursor);
                if (!txnFinalized)
                    Lmdb.mdb_txn_abort(txn);
            }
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

        var dbi = GetDatabaseHandle(GetCachedDatabase(queueName));
        var byteCount = keyCount * 16;
        var rented = System.Buffers.ArrayPool<byte>.Shared.Rent(byteCount);
        flatStorageKeys.Slice(0, byteCount).CopyTo(rented);

        return EnqueueAsyncCoalescedWrite(
            new PendingWriteOp
            {
                Kind = PendingWriteKind.DeleteIncomingByStorageKeysArray,
                Dbi = dbi,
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
        var dbi = GetDatabaseHandle(GetCachedDatabase(queueName));

        if (_isNoSync && !Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                BumpWriteGeneration();
                ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
                var txnFinalized = false;
                var cursor = IntPtr.Zero;
                try
                {
                    ThrowIfError(Lmdb.mdb_cursor_open(txn, dbi, out cursor));
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingNativeCursor(cursor, in message, ref mru);
                    Lmdb.mdb_cursor_close(cursor);
                    cursor = IntPtr.Zero;
                    txnFinalized = true;
                    ThrowIfError(Lmdb.mdb_txn_commit(txn));
                }
                finally
                {
                    if (cursor != IntPtr.Zero)
                        Lmdb.mdb_cursor_close(cursor);
                    if (!txnFinalized)
                        Lmdb.mdb_txn_abort(txn);
                }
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
                Dbi = dbi,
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
        return HasEntriesByDbi(_outgoingDbi);
    }

    /// <summary>
    /// O(1) check for whether any incoming messages are persisted in <paramref name="queueName"/>, using LMDB <c>mdb_stat</c>.
    /// </summary>
    public bool HasPendingIncoming(string queueName)
    {
        CheckDisposed();
        var dbi = GetDatabaseHandle(GetCachedDatabase(queueName));
        return HasEntriesByDbi(dbi);
    }

    /// <summary>
    /// Returns the exact count of persisted outgoing messages without deserializing payloads.
    /// </summary>
    public long GetPendingOutgoingCount()
    {
        CheckDisposed();
        return CountMessagesByDbi(_outgoingDbi);
    }

    /// <summary>
    /// Returns the exact count of persisted incoming messages in <paramref name="queueName"/> without deserializing payloads.
    /// </summary>
    public long GetPendingIncomingCount(string queueName)
    {
        CheckDisposed();
        var dbi = GetDatabaseHandle(GetCachedDatabase(queueName));
        return CountMessagesByDbi(dbi);
    }

    private bool HasEntriesByDbi(uint dbi)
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
            return Lmdb.mdb_stat(session.TxnHandle, dbi, out var stat) == MDBResultCode.Success
                && stat.ms_entries > 0;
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

    private long CountMessagesByDbi(uint dbi)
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
            if (Lmdb.mdb_stat(session.TxnHandle, dbi, out var stat) != MDBResultCode.Success || stat.ms_entries == 0)
                return 0;

            if (!_hasBatchRecords)
                return (long)stat.ms_entries;

            var cursor = session.GetOrRenewCursor(dbi);
            MDBValue key = default;
            MDBValue value = default;
            var rc = Lmdb.mdb_cursor_get(cursor, ref key, ref value, CursorOperation.First);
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
                rc = Lmdb.mdb_cursor_get(cursor, ref key, ref value, CursorOperation.Next);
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

    internal ValueTask SuccessfullyReceivedByDbiAsync(uint dbi, Guid messageId, CancellationToken cancellationToken = default)
    {
        CheckDisposed();
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled(cancellationToken);

        if (_isNoSync && !Volatile.Read(ref _writeBatchScheduled) && TryEnterWrite())
        {
            try
            {
                BumpWriteGeneration();
                ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
                var txnFinalized = false;
                try
                {
                    DeleteSingleKeyNative(txn, dbi, messageId);
                    txnFinalized = true;
                    ThrowIfError(Lmdb.mdb_txn_commit(txn));
                }
                finally
                {
                    if (!txnFinalized)
                        Lmdb.mdb_txn_abort(txn);
                }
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
            Dbi = dbi,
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
                ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
                var txnFinalized = false;
                var cursor = IntPtr.Zero;
                try
                {
                    ThrowIfError(Lmdb.mdb_cursor_open(txn, _outgoingDbi, out cursor));
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingNativeCursor(cursor, in message, ref mru);
                    Lmdb.mdb_cursor_close(cursor);
                    cursor = IntPtr.Zero;
                    txnFinalized = true;
                    ThrowIfError(Lmdb.mdb_txn_commit(txn));
                }
                finally
                {
                    if (cursor != IntPtr.Zero)
                        Lmdb.mdb_cursor_close(cursor);
                    if (!txnFinalized)
                        Lmdb.mdb_txn_abort(txn);
                }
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
                ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
                var txnFinalized = false;
                var cursor = IntPtr.Zero;
                try
                {
                    ThrowIfError(Lmdb.mdb_cursor_open(txn, _outgoingDbi, out cursor));
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingBatchSpanNativeCursor(cursor, messages.Span, ref mru);
                    Lmdb.mdb_cursor_close(cursor);
                    cursor = IntPtr.Zero;
                    txnFinalized = true;
                    ThrowIfError(Lmdb.mdb_txn_commit(txn));
                }
                finally
                {
                    if (cursor != IntPtr.Zero)
                        Lmdb.mdb_cursor_close(cursor);
                    if (!txnFinalized)
                        Lmdb.mdb_txn_abort(txn);
                }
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
                ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
                var txnFinalized = false;
                var cursor = IntPtr.Zero;
                try
                {
                    ThrowIfError(Lmdb.mdb_cursor_open(txn, _outgoingDbi, out cursor));
                    V2MessageSerializer.EncodeMruCache mru = default;
                    StoreOutgoingBatchSpanNativeCursor(cursor, messages, ref mru);
                    Lmdb.mdb_cursor_close(cursor);
                    cursor = IntPtr.Zero;
                    txnFinalized = true;
                    ThrowIfError(Lmdb.mdb_txn_commit(txn));
                }
                finally
                {
                    if (cursor != IntPtr.Zero)
                        Lmdb.mdb_cursor_close(cursor);
                    if (!txnFinalized)
                        Lmdb.mdb_txn_abort(txn);
                }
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

    private void StoreOutgoingBatchSpanNativeCursor(
        IntPtr cursorHandle,
        ReadOnlySpan<Message> messages,
        ref V2MessageSerializer.EncodeMruCache mru)
    {
        if (!_useReserveSpace || _v2Serializer is null || messages.Length < 2)
        {
            for (var i = 0; i < messages.Length; i++)
                StoreOutgoingNativeCursor(cursorHandle, in messages[i], ref mru);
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
                PutV2BatchChunkReservedNativeCursor(cursorHandle, messages.Slice(runStart, runLen), ref mru);
            }
            else
            {
                StoreOutgoingNativeCursor(cursorHandle, in messages[runStart], ref mru);
            }

            iIdx = runEnd;
        }
    }

    private unsafe void PutV2BatchChunkReservedNativeCursor(
        IntPtr cursorHandle,
        ReadOnlySpan<Message> chunk,
        ref V2MessageSerializer.EncodeMruCache mru)
    {
        var payloadBytes = V2MessageSerializer.GetBatchChunkPayloadSize(
            chunk, ref mru, out var canUseTemplate, out var qUtf8, out var dUtf8);
        var totalRecordSize = MessageFormatV2.BatchRecordHeaderSize + payloadBytes;

        var guid = chunk[0].Id.MessageIdentifier;
        var flags = _useAppendData
            ? CursorPutOptions.ReserveSpace | CursorPutOptions.AppendData
            : CursorPutOptions.ReserveSpace;

        MDBValue dataVal;
        if (BitConverter.IsLittleEndian)
        {
            var keyVal = CreateMdbValue(16, (byte*)&guid);
            dataVal = CreateMdbValue(totalRecordSize, null);
            var rc = Lmdb.mdb_cursor_put(cursorHandle, ref keyVal, ref dataVal, flags);
            if (rc == MDBResultCode.KeyExist && _useAppendData)
            {
                dataVal = CreateMdbValue(totalRecordSize, null);
                rc = Lmdb.mdb_cursor_put(cursorHandle, ref keyVal, ref dataVal, CursorPutOptions.ReserveSpace);
            }
            ThrowIfError(rc);
        }
        else
        {
            Span<byte> id = stackalloc byte[16];
            guid.TryWriteBytes(id);
            fixed (byte* keyPtr = id)
            {
                var keyVal = CreateMdbValue(16, keyPtr);
                dataVal = CreateMdbValue(totalRecordSize, null);
                var rc = Lmdb.mdb_cursor_put(cursorHandle, ref keyVal, ref dataVal, flags);
                if (rc == MDBResultCode.KeyExist && _useAppendData)
                {
                    dataVal = CreateMdbValue(totalRecordSize, null);
                    rc = Lmdb.mdb_cursor_put(cursorHandle, ref keyVal, ref dataVal, CursorPutOptions.ReserveSpace);
                }
                ThrowIfError(rc);
            }
        }

        V2MessageSerializer.WriteBatchChunkToReservedSpan(
            dataVal.AsWritableSpan(), chunk, payloadBytes, canUseTemplate, qUtf8, dUtf8);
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

    private unsafe void StoreOutgoingNativeCursor(IntPtr cursorHandle, in Message message, ref V2MessageSerializer.EncodeMruCache mru)
    {
        var guid = message.Id.MessageIdentifier;
        if (BitConverter.IsLittleEndian)
        {
            var id = new ReadOnlySpan<byte>(&guid, 16);
            if (_useReserveSpace && message.Data.Length >= _reserveSpaceThresholdBytes)
            {
                ThrowIfError(PutV2ReservedNativeCursor(cursorHandle, id, in message, _useAppendData, ref mru));
                return;
            }

            var serialized = _serializer.AsSpan(message);
            ThrowIfError(PutNativeCursor(cursorHandle, id, serialized, _useAppendData));
        }
        else
        {
            Span<byte> id = stackalloc byte[16];
            guid.TryWriteBytes(id);
            if (_useReserveSpace && message.Data.Length >= _reserveSpaceThresholdBytes)
            {
                ThrowIfError(PutV2ReservedNativeCursor(cursorHandle, id, in message, _useAppendData, ref mru));
                return;
            }

            var serialized = _serializer.AsSpan(message);
            ThrowIfError(PutNativeCursor(cursorHandle, id, serialized, _useAppendData));
        }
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
        var db = GetCachedDatabase(OutgoingQueue);
        var value = tx.Get(db, id);
        if (_v2Serializer is not null && (value.resultCode == MDBResultCode.NotFound
            || (value.resultCode == MDBResultCode.Success && MessageFormatV2.IsBatchRecord(value.value.AsSpan()))))
        {
            if (!TrySplitContainingBatchRecordNative(GetTransactionHandle(tx), GetDatabaseHandle(db), id))
                return;
            value = tx.Get(db, id);
        }

        if (value.resultCode == MDBResultCode.NotFound)
            return;
        var valueBuffer = value.value.AsSpan();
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
                if (!DeleteIndividualMessageNative(GetTransactionHandle(tx), GetDatabaseHandle(original), id, checkBatchRecords: true))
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

                    Array.Clear(_utf8DbiCache);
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