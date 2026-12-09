using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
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
    private readonly ConcurrentQueue<PooledReadSession> _readSessionPool = new();
    private int _readSessionPoolCount;
    private int _activeReaders;
    private long _writeGeneration;
    private long _outgoingWriteGeneration;
    private bool _disposed;

    internal long CaptureWriteGeneration() => Volatile.Read(ref _writeGeneration);
    internal long CaptureOutgoingWriteGeneration() => Volatile.Read(ref _outgoingWriteGeneration);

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

    private readonly struct MdbSlice(nint ptr, int length)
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

    // Adaptive group-commit state for contended single-message StoreOutgoing calls
    private readonly Lock _groupCommitLock = new();
    private readonly ConcurrentQueue<GroupCommitBatch> _groupBatchPool = new();
    private int _groupBatchPoolCount;
    private List<Message> _pendingOutgoing = new(32);
    private List<Message> _sparePendingOutgoing = new(32);
    private GroupCommitBatch _currentGroupBatch = new();
    private bool _groupFlushScheduled;

    // Adaptive group-commit state for contended single-message SuccessfullyReceived calls
    private readonly Lock _ackGroupLock = new();
    private List<PendingAck> _pendingAcks = new(32);
    private List<PendingAck> _sparePendingAcks = new(32);
    private GroupCommitBatch _currentAckGroupBatch = new();
    private bool _ackFlushScheduled;

    private readonly struct PendingAck(uint dbi, Guid messageId)
    {
        public readonly uint Dbi = dbi;
        public readonly Guid MessageId = messageId;
    }

    private sealed class GroupCommitBatch
    {
        public readonly ManualResetEventSlim Event = new(false);
        public Exception? Error;
        public int RemainingReferences = 1; // 1 for leader; incremented for each follower under _groupCommitLock
    }

    private GroupCommitBatch RentGroupCommitBatch()
    {
        if (_groupBatchPool.TryDequeue(out var pooled))
        {
            Interlocked.Decrement(ref _groupBatchPoolCount);
            pooled.Error = null;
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
            _groupBatchPool.Enqueue(batch);
            Interlocked.Increment(ref _groupBatchPoolCount);
            return;
        }

        batch.Event.Dispose();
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
        if (!_environment.IsOpened)
        {
            var flags = options?.EnvironmentFlags ?? EnvironmentOpenFlags.NoThreadLocalStorage;
            _useManagedReadLock = flags.HasFlag(EnvironmentOpenFlags.NoLock);
            _environment.Open(flags);
        }
        else
        {
            // Environment already opened by caller; assume managed read lock for safety unless explicitly configured without NoLock
            _useManagedReadLock = options is null || options.EnvironmentFlags.HasFlag(EnvironmentOpenFlags.NoLock);
        }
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
    /// LMDB write transaction with ZERO RawMessageInfo[] allocations, ZERO LightningTransaction/Cursor
    /// managed wrappers, and O(1) UTF-8 queue->dbi caching.
    /// </summary>
    public unsafe void StoreRawIncomingV2Frames(ReadOnlySpan<RawV2FrameSlice> frames, IMessageSerializer serializer)
    {
        CheckDisposed();
        if (frames.IsEmpty)
            return;

        EnterWrite();
        try
        {
            BumpWriteGeneration();
            ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
            var txnFinalized = false;
            var currentCursor = IntPtr.Zero;
            uint currentDbi = 0;
            Span<byte> lastQueueBuf = stackalloc byte[128];
            var lastQueueLen = -1;
            var putFlags = _useAppendData ? CursorPutOptions.AppendData : CursorPutOptions.None;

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
                        var pos = 0;
                        for (var m = 0; m < msgCount; m++)
                        {
                            var msgPtr = basePtr + pos;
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

                            pos += totalLen;
                        }

                        if (pos != frameLength)
                            throw new FormatException($"Trailing bytes after V2 frame: expected {frameLength}, consumed {pos}");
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
                    if (BitConverter.IsLittleEndian)
                    {
                        DeleteKeyWithNativePinnedCursor(cursor, new ReadOnlySpan<byte>(&guid, 16), i == 0);
                    }
                    else
                    {
                        guid.TryWriteBytes(id);
                        DeleteKeyWithNativePinnedCursor(cursor, id, i == 0);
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
                var result = tx.Delete(db, messageId.Span);
                if (result != MDBResultCode.Success && result != MDBResultCode.NotFound)
                    throw new StorageException("Error with LightningDB delete operation", result);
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

    internal void SuccessfullySentByFlatIdsFast(ReadOnlySpan<byte> flatMessageIds, int count, long expectedOutgoingGeneration)
    {
        CheckDisposed();
        if (count <= 0)
            return;

        EnterWrite();
        try
        {
            var canTryTruncate = expectedOutgoingGeneration >= 0
                && count >= 32
                && Volatile.Read(ref _outgoingWriteGeneration) == expectedOutgoingGeneration;

            BumpOutgoingWriteGeneration();

            ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
            var txnFinalized = false;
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
                        txnFinalized = true;
                        ThrowIfError(Lmdb.mdb_txn_commit(txn));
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

    public void SuccessfullySentByFlatIdBatches(ReadOnlySpan<ReadOnlyMemory<byte>> flatIdBatches)
        => SuccessfullySentByFlatIdBatchesFast(flatIdBatches, expectedOutgoingGeneration: -1);

    internal void SuccessfullySentByFlatIdBatchesFast(ReadOnlySpan<ReadOnlyMemory<byte>> flatIdBatches, long expectedOutgoingGeneration)
    {
        CheckDisposed();
        if (flatIdBatches.IsEmpty)
            return;

        EnterWrite();
        try
        {
            var canTryTruncate = expectedOutgoingGeneration >= 0
                && Volatile.Read(ref _outgoingWriteGeneration) == expectedOutgoingGeneration;

            BumpOutgoingWriteGeneration();

            ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
            var txnFinalized = false;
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
                                txnFinalized = true;
                                ThrowIfError(Lmdb.mdb_txn_commit(txn));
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

                // Stay strictly within maxBytes (e.g. 1 MB ArrayPool TLS bucket) once at least 1 message is added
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
                    PooledOutgoingGroup? target;
                    if (lastGroup is not null && lastGroup.MatchesRoute(destUtf8, queueUtf8))
                    {
                        target = lastGroup;
                    }
                    else
                    {
                        target = null;
                        for (var i = 0; i < groups.Count; i++)
                        {
                            if (groups[i].MatchesRoute(destUtf8, queueUtf8))
                            {
                                target = groups[i];
                                break;
                            }
                        }

                        if (target is null)
                        {
                            target = PooledOutgoingGroup.Rent(destUtf8, queueUtf8, frameHeaderOffset,
                                initialBufferCapacity: Math.Min(Math.Max(maxBytes / 4, 65536), 262144),
                                initialMessageCapacity: Math.Min(Math.Max(maxMessages, 256), 2048));
                            groups.Add(target);
                        }
                        lastGroup = target;
                    }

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
            if (result.resultCode == MDBResultCode.NotFound)
                return null;
            var messageBuffer = result.value.AsSpan();
            return _serializer.ToMessage(messageBuffer);
        }
        finally
        {
            ExitRead();
        }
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
                if (_cursorEnumerator.MoveNext())
                {
                    var (_, value) = _cursorEnumerator.Current;
                    Current = _decoder(value.AsSpan());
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

    public int ReadIncomingBatch(
        string queueName,
        Span<Message> destination,
        ReadOnlySpan<byte> previousFirstKey,
        ReadOnlySpan<byte> previousLastKey,
        Span<byte> firstKeyBuffer,
        Span<byte> lastKeyBuffer)
    {
        byte[]? unusedSlab = null;
        return ReadIncomingBatchCore(queueName, destination, previousFirstKey, previousLastKey, firstKeyBuffer, lastKeyBuffer, usePooledSlab: false, ref unusedSlab);
    }

    public int ReadIncomingBatch(
        string queueName,
        Span<Message> destination,
        ReadOnlySpan<byte> previousFirstKey,
        ReadOnlySpan<byte> previousLastKey,
        Span<byte> firstKeyBuffer,
        Span<byte> lastKeyBuffer,
        ref byte[]? pooledPayloadSlab)
        => ReadIncomingBatchCore(queueName, destination, previousFirstKey, previousLastKey, firstKeyBuffer, lastKeyBuffer, usePooledSlab: true, ref pooledPayloadSlab);

    private unsafe int ReadIncomingBatchCore(
        string queueName,
        Span<Message> destination,
        ReadOnlySpan<byte> previousFirstKey,
        ReadOnlySpan<byte> previousLastKey,
        Span<byte> firstKeyBuffer,
        Span<byte> lastKeyBuffer,
        bool usePooledSlab,
        ref byte[]? pooledPayloadSlab)
    {
        CheckDisposed();
        var maxCount = destination.Length;
        if (maxCount <= 0)
            return 0;

        var dbi = GetDatabaseHandle(GetCachedDatabase(queueName));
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

            // V2 single-pass mmap-pointer fast path:
            // LMDB read-only MVCC pointers stay valid for the entire read transaction.
            // We walk the cursor ONCE, record (ptr, len) and sum payload sizes, then decode straight
            // from mmap with ZERO 2nd cursor walk!
            if (_v2Serializer is not null)
            {
                var firstKeySpan = keyVal.AsSpan();
                if (firstKeySpan.Length >= 16 && firstKeyBuffer.Length >= 16)
                    firstKeySpan[..16].CopyTo(firstKeyBuffer);

                if (maxCount == 1)
                {
                    if (firstKeySpan.Length >= 16 && lastKeyBuffer.Length >= 16)
                        firstKeySpan[..16].CopyTo(lastKeyBuffer);
                    var singleSpan = dataVal.AsSpan();
                    if (usePooledSlab)
                    {
                        var singlePayloadLen = MessageFormatV2.ReadDataLength(singleSpan);
                        if (singlePayloadLen > 0)
                        {
                            EnsurePooledSlab(ref pooledPayloadSlab, singlePayloadLen);
                            var off = 0;
                            destination[0] = _v2Serializer.ToMessage(singleSpan, pooledPayloadSlab!, ref off);
                            return 1;
                        }
                    }
                    destination[0] = _v2Serializer.ToMessage(singleSpan);
                    return 1;
                }

                var slices = _tlsReadSlices;
                if (slices is null || slices.Length < maxCount)
                {
                    slices = new MdbSlice[Math.Max(maxCount, 512)];
                    _tlsReadSlices = slices;
                }

                var firstSpan = dataVal.AsSpan();
                slices[0] = new MdbSlice((nint)Unsafe.AsPointer(ref MemoryMarshal.GetReference(firstSpan)), firstSpan.Length);
                long totalPayloadBytes = MessageFormatV2.ReadDataLength(firstSpan);
                var count = 1;
                var lastKeyVal = keyVal;

                while (count < maxCount)
                {
                    rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next);
                    if (rc != MDBResultCode.Success)
                        break;

                    var valSpan = dataVal.AsSpan();
                    slices[count] = new MdbSlice((nint)Unsafe.AsPointer(ref MemoryMarshal.GetReference(valSpan)), valSpan.Length);
                    totalPayloadBytes += MessageFormatV2.ReadDataLength(valSpan);
                    lastKeyVal = keyVal;
                    count++;
                }

                if (lastKeyBuffer.Length >= 16)
                {
                    var lkSpan = lastKeyVal.AsSpan();
                    if (lkSpan.Length >= 16)
                        lkSpan[..16].CopyTo(lastKeyBuffer);
                }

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

            // V1 / generic serializer path
            var genericCount = 0;
            MDBValue lastGenericKey = default;
            while (rc == MDBResultCode.Success && genericCount < maxCount)
            {
                destination[genericCount] = _serializer.ToMessage(dataVal.AsSpan());
                if (genericCount == 0 && firstKeyBuffer.Length >= 16)
                {
                    var ks = keyVal.AsSpan();
                    if (ks.Length >= 16)
                        ks[..16].CopyTo(firstKeyBuffer);
                }
                lastGenericKey = keyVal;
                genericCount++;
                if (genericCount < maxCount)
                    rc = Lmdb.mdb_cursor_get(cursor, ref keyVal, ref dataVal, CursorOperation.Next);
            }

            if (genericCount > 0 && lastKeyBuffer.Length >= 16)
            {
                var ks = lastGenericKey.AsSpan();
                if (ks.Length >= 16)
                    ks[..16].CopyTo(lastKeyBuffer);
            }

            return genericCount;
        }
        finally
        {
            if (session is not null)
                ReturnReadSession(session);
            ExitRead();
        }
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

        // Uncontended zero-overhead fast path (avoid barging ahead of a queued group-commit leader)
        if (!Volatile.Read(ref _ackFlushScheduled) && TryEnterWrite())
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

        // Contended path: adaptive group commit coalesces concurrent Receive() acks into ONE LMDB tx + ONE fsync
        GroupCommitBatch batchHandle;
        bool isLeader;
        lock (_ackGroupLock)
        {
            _pendingAcks.Add(new PendingAck(dbi, messageId));
            batchHandle = _currentAckGroupBatch;
            if (!_ackFlushScheduled)
            {
                _ackFlushScheduled = true;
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
            ReleaseGroupCommitBatch(batchHandle);
            if (error is not null)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(error).Throw();
            return;
        }

        try
        {
            EnterWrite();
            try
            {
                List<PendingAck> batchToCommit;
                lock (_ackGroupLock)
                {
                    batchToCommit = _pendingAcks;
                    _pendingAcks = _sparePendingAcks;
                    _pendingAcks.Clear();
                    _sparePendingAcks = batchToCommit;
                    _currentAckGroupBatch = RentGroupCommitBatch();
                    _ackFlushScheduled = false;
                }

                CheckDisposed();
                BumpWriteGeneration();
                try
                {
                    ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
                    var txnFinalized = false;
                    try
                    {
                        for (var i = 0; i < batchToCommit.Count; i++)
                        {
                            var ack = batchToCommit[i];
                            DeleteSingleKeyNative(txn, ack.Dbi, ack.MessageId);
                        }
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
                    batchToCommit.Clear();
                }
            }
            finally
            {
                ExitWrite();
            }
        }
        catch (Exception ex)
        {
            batchHandle.Error = ex;
            batchHandle.Event.Set();
            ReleaseGroupCommitBatch(batchHandle);
            throw;
        }

        batchHandle.Event.Set();
        ReleaseGroupCommitBatch(batchHandle);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static unsafe void DeleteSingleKeyNative(IntPtr txn, uint dbi, Guid messageId)
    {
        MDBResultCode result;
        if (BitConverter.IsLittleEndian)
        {
            var keyVal = CreateMdbValue(16, (byte*)&messageId);
            result = Lmdb.mdb_del(txn, dbi, ref keyVal, IntPtr.Zero);
        }
        else
        {
            Span<byte> id = stackalloc byte[16];
            messageId.TryWriteBytes(id);
            fixed (byte* keyPtr = id)
            {
                var keyVal = CreateMdbValue(16, keyPtr);
                result = Lmdb.mdb_del(txn, dbi, ref keyVal, IntPtr.Zero);
            }
        }

        if (result != MDBResultCode.Success && result != MDBResultCode.NotFound)
            throw new StorageException("Error with LightningDB operation", result);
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

    private static void RemoveMessageFromStorage(LightningTransaction tx, LightningDatabase db, Message message)
    {
        Span<byte> id = stackalloc byte[16];
        message.Id.MessageIdentifier.TryWriteBytes(id);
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
        // unless a group-commit leader is already waiting (prevents lock barging from splitting durable fsync batches).
        if (!Volatile.Read(ref _groupFlushScheduled) && TryEnterWrite())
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

        // Contended path (group commit): coalesce concurrent writers into a single LMDB transaction + single fsync
        GroupCommitBatch batchHandle;
        bool isLeader;
        lock (_groupCommitLock)
        {
            _pendingOutgoing.Add(message);
            batchHandle = _currentGroupBatch;
            if (!_groupFlushScheduled)
            {
                _groupFlushScheduled = true;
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
            ReleaseGroupCommitBatch(batchHandle);
            if (error is not null)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(error).Throw();
            return;
        }

        try
        {
            EnterWrite();
            try
            {
                List<Message> batchToCommit;
                lock (_groupCommitLock)
                {
                    batchToCommit = _pendingOutgoing;
                    _pendingOutgoing = _sparePendingOutgoing;
                    _pendingOutgoing.Clear();
                    _sparePendingOutgoing = batchToCommit;
                    _currentGroupBatch = RentGroupCommitBatch();
                    _groupFlushScheduled = false;
                }

                CheckDisposed();
                BumpOutgoingWriteGeneration();
                try
                {
                    ThrowIfError(Lmdb.mdb_txn_begin(_envHandle, IntPtr.Zero, TransactionBeginFlags.None, out var txn));
                    var txnFinalized = false;
                    var cursor = IntPtr.Zero;
                    try
                    {
                        ThrowIfError(Lmdb.mdb_cursor_open(txn, _outgoingDbi, out cursor));
                        V2MessageSerializer.EncodeMruCache mru = default;
                        for (var i = 0; i < batchToCommit.Count; i++)
                        {
                            var msg = batchToCommit[i];
                            StoreOutgoingNativeCursor(cursor, in msg, ref mru);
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
                    batchToCommit.Clear();
                }
            }
            finally
            {
                ExitWrite();
            }
        }
        catch (Exception ex)
        {
            batchHandle.Error = ex;
            batchHandle.Event.Set();
            ReleaseGroupCommitBatch(batchHandle);
            throw;
        }

        batchHandle.Event.Set();
        ReleaseGroupCommitBatch(batchHandle);
    }

    public void StoreOutgoing(IEnumerable<Message> messages)
    {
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

    public void StoreOutgoing(ReadOnlySpan<Message> messages)
    {
        CheckDisposed();
        if (messages.IsEmpty)
            return;
        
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
                for (var i = 0; i < messages.Length; i++)
                {
                    StoreOutgoingNativeCursor(cursor, in messages[i], ref mru);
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
            ThrowIfError(tx.Delete(original, id));
            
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

                    while (_groupBatchPool.TryDequeue(out var pooledGroupBatch))
                    {
                        Interlocked.Decrement(ref _groupBatchPoolCount);
                        pooledGroupBatch.Event.Dispose();
                    }
                    _currentGroupBatch.Event.Dispose();
                    _currentAckGroupBatch.Event.Dispose();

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