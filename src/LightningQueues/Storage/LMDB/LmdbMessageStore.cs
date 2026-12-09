using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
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

    private readonly ReaderWriterLockSlim _lock;
    private readonly LightningEnvironment _environment;
    private readonly IMessageSerializer _serializer;
    private readonly V2MessageSerializer? _v2Serializer;
    private readonly ConcurrentDictionary<string, LightningDatabase> _cachedDatabases;
    private readonly IComparer<MDBValue>? _keyComparer;
    private readonly bool _useAppendData;
    private readonly bool _useReserveSpace;
    private readonly int _reserveSpaceThresholdBytes;
    private readonly bool _useManagedReadLock;
    private readonly ConcurrentQueue<LightningTransaction> _readTxPool = new();
    private int _readTxPoolCount;
    private int _activeReaders;
    private bool _disposed;

    // Zero-overhead accessors for LMDB native handles to enable MDB_RESERVE direct-to-page serialization
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_handle")]
    private static extern ref IntPtr GetTransactionHandle(LightningTransaction tx);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_handle")]
    private static extern ref uint GetDatabaseHandle(LightningDatabase db);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_handle")]
    private static extern ref IntPtr GetCursorHandle(LightningCursor cursor);

    [UnsafeAccessor(UnsafeAccessorKind.Constructor)]
    private static extern unsafe MDBValue CreateMdbValue(int size, byte* buffer);

    // Adaptive group-commit state for contended single-message StoreOutgoing calls
    private readonly Lock _groupCommitLock = new();
    private List<Message> _pendingOutgoing = new(32);
    private List<Message> _sparePendingOutgoing = new(32);
    private GroupCommitBatch _currentGroupBatch = new();
    private bool _groupFlushScheduled;

    private sealed class GroupCommitBatch
    {
        public readonly ManualResetEventSlim Event = new(false);
        public Exception? Error;
    }

    public LmdbMessageStore(LightningEnvironment environment, IMessageSerializer serializer)
        : this(environment, serializer, null)
    {
    }

    public LmdbMessageStore(LightningEnvironment environment, IMessageSerializer serializer,
        LmdbStorageOptions? options)
    {
        _lock = new ReaderWriterLockSlim(LockRecursionPolicy.SupportsRecursion);
        _environment = environment;
        _serializer = serializer;
        _v2Serializer = serializer as V2MessageSerializer;
        _keyComparer = options?.KeyComparer;
        _useAppendData = options?.UseAppendData ?? false;
        _useReserveSpace = (options?.UseReserveSpace ?? true) && _v2Serializer is not null;
        _reserveSpaceThresholdBytes = options?.ReserveSpaceThresholdBytes ?? 4096;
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
        CreateQueue(OutgoingQueue);
    }

    private LightningTransaction RentReadTransaction()
    {
        if (!_useManagedReadLock && _readTxPool.TryDequeue(out var pooled))
        {
            Interlocked.Decrement(ref _readTxPoolCount);
            if (pooled.Renew() == MDBResultCode.Success)
                return pooled;
            pooled.Dispose();
        }
        return _environment.BeginTransaction(TransactionBeginFlags.ReadOnly);
    }

    private void ReturnReadTransaction(LightningTransaction tx)
    {
        if (!_useManagedReadLock && !_disposed && Volatile.Read(ref _readTxPoolCount) < MaxPooledReadTransactions)
        {
            tx.Reset();
            _readTxPool.Enqueue(tx);
            Interlocked.Increment(ref _readTxPoolCount);
            return;
        }
        tx.Dispose();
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

    private static unsafe MDBResultCode PutV2ReservedCursor(LightningCursor cursor, ReadOnlySpan<byte> keyId16, in Message message, bool useAppendData)
    {
        var exactSize = V2MessageSerializer.GetSerializedSize(in message);
        var cursorHandle = GetCursorHandle(cursor);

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

    private void EnterRead()
    {
        if (_useManagedReadLock)
        {
            _lock.EnterReadLock();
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
            _lock.ExitReadLock();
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
        
        _lock.EnterWriteLock();
        try
        {
            using var tx = _environment.BeginTransaction();
            StoreIncoming(tx, messages);
            ThrowIfError(tx.Commit());
        }
        finally
        {
            _lock.ExitWriteLock();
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

        _lock.EnterWriteLock();
        try
        {
            using var tx = _environment.BeginTransaction();
            StoreRawIncoming(tx, messages);
            ThrowIfError(tx.Commit());
        }
        finally
        {
            _lock.ExitWriteLock();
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
    /// Zero-copy storage from array with offset and length.
    /// Optimized to avoid string allocation when all messages go to same queue.
    /// Uses AppendData optimization when configured in LmdbStorageOptions.
    /// </summary>
    public void StoreRawIncoming(RawMessageInfo[] messages, int count)
    {
        CheckDisposed();
        if (count == 0) return;

        _lock.EnterWriteLock();
        try
        {
            using var tx = _environment.BeginTransaction();
            var putOptions = _useAppendData ? PutOptions.AppendData : PutOptions.None;

            // Optimization: Check if all messages go to same queue (common case)
            // by comparing queue name bytes directly without string allocation
            var firstQueueBytes = messages[0].QueueNameBytes.Span;
            var allSameQueue = true;
            for (var i = 1; i < count && allSameQueue; i++)
            {
                allSameQueue = messages[i].QueueNameBytes.Span.SequenceEqual(firstQueueBytes);
            }

            if (allSameQueue)
            {
                // All messages go to same queue - single zero-alloc database lookup + cursor pinned at rightmost leaf
                var db = GetCachedDatabaseFromUtf8(firstQueueBytes);
                using var cursor = tx.CreateCursor(db);
                var cursorPutOptions = _useAppendData ? CursorPutOptions.AppendData : CursorPutOptions.None;
                for (var i = 0; i < count; i++)
                {
                    var res = cursor.Put(messages[i].MessageId.Span, messages[i].FullMessage.Span, cursorPutOptions);
                    if (res == MDBResultCode.KeyExist && _useAppendData)
                        res = cursor.Put(messages[i].MessageId.Span, messages[i].FullMessage.Span, CursorPutOptions.None);
                    ThrowIfError(res);
                }
            }
            else
            {
                // Mixed queues - fall back to per-message lookup
                for (var i = 0; i < count; i++)
                {
                    var msg = messages[i];
                    var db = GetCachedDatabaseFromUtf8(msg.QueueNameBytes.Span);
                    var res = tx.Put(db, msg.MessageId.Span, msg.FullMessage.Span, putOptions);
                    if (res == MDBResultCode.KeyExist && _useAppendData)
                        res = tx.Put(db, msg.MessageId.Span, msg.FullMessage.Span, PutOptions.None);
                    ThrowIfError(res);
                }
            }
            ThrowIfError(tx.Commit());
        }
        finally
        {
            _lock.ExitWriteLock();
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

        _lock.EnterWriteLock();
        try
        {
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
            _lock.ExitWriteLock();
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
        
        _lock.EnterWriteLock();
        try
        {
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
            _lock.ExitWriteLock();
        }
    }

    public void DeleteIncomingByQueue(string queueName, ReadOnlySpan<Message> messages)
    {
        CheckDisposed();
        if (messages.IsEmpty)
            return;

        _lock.EnterWriteLock();
        try
        {
            var db = GetCachedDatabase(queueName);
            using var tx = _environment.BeginTransaction();
            using var cursor = tx.CreateCursor(db);
            Span<byte> id = stackalloc byte[16];
            for (var i = 0; i < messages.Length; i++)
            {
                messages[i].Id.MessageIdentifier.TryWriteBytes(id);
                DeleteKeyWithPinnedCursor(cursor, id, i == 0);
            }
            ThrowIfError(tx.Commit());
        }
        finally
        {
            _lock.ExitWriteLock();
        }
    }

    private static void DeleteKeyWithPinnedCursor(LightningCursor cursor, ReadOnlySpan<byte> id, bool isFirst)
    {
        if (!isFirst)
        {
            // After cursor.Delete(), LMDB typically leaves the cursor positioned right at the next sequential key
            var current = cursor.GetCurrent();
            if (current.resultCode == MDBResultCode.Success && current.key.AsSpan().SequenceEqual(id))
            {
                ThrowIfError(cursor.Delete());
                return;
            }
        }

        var setResult = cursor.Set(id);
        if (setResult == MDBResultCode.Success)
        {
            ThrowIfError(cursor.Delete());
        }
        else if (setResult != MDBResultCode.NotFound)
        {
            throw new StorageException("Error with LightningDB delete operation", setResult);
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
        
        _lock.EnterWriteLock();
        try
        {
            // Note: When returning a transaction, caller is responsible for commit/rollback
            return new LmdbTransaction(_environment.BeginTransaction(), _lock);
        }
        catch
        {
            _lock.ExitWriteLock();
            throw;
        }
    }

    public void FailedToSend(bool shouldRemove = false, params IEnumerable<Message> messages)
    {
        CheckDisposed();
        
        _lock.EnterWriteLock();
        try
        {
            using var tx = _environment.BeginTransaction();
            foreach (var message in messages)
            {
                FailedToSend(tx, message);
            }
            ThrowIfError(tx.Commit());
        }
        finally
        {
            _lock.ExitWriteLock();
        }
    }

    public void SuccessfullySent(params IEnumerable<Message> messages)
    {
        CheckDisposed();

        _lock.EnterWriteLock();
        try
        {
            using var tx = _environment.BeginTransaction();
            SuccessfullySent(tx, messages);
            ThrowIfError(tx.Commit());
        }
        finally
        {
            _lock.ExitWriteLock();
        }
    }

    public void SuccessfullySentByIds(IEnumerable<ReadOnlyMemory<byte>> messageIds)
    {
        CheckDisposed();

        _lock.EnterWriteLock();
        try
        {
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
            _lock.ExitWriteLock();
        }
    }

    public void SuccessfullySentByFlatIds(ReadOnlySpan<byte> flatMessageIds, int count)
    {
        CheckDisposed();
        if (count <= 0)
            return;

        _lock.EnterWriteLock();
        try
        {
            var db = GetCachedDatabase(OutgoingQueue);
            using var tx = _environment.BeginTransaction();
            using var cursor = tx.CreateCursor(db);
            for (var i = 0; i < count; i++)
            {
                DeleteKeyWithPinnedCursor(cursor, flatMessageIds.Slice(i * 16, 16), i == 0);
            }
            ThrowIfError(tx.Commit());
        }
        finally
        {
            _lock.ExitWriteLock();
        }
    }

    public int ReadOutgoingGroups(
        List<PooledOutgoingGroup> groups,
        int maxMessages,
        int maxBytes,
        int frameHeaderOffset,
        ReadOnlySpan<byte> afterKey,
        Span<byte> lastKeyBuffer)
    {
        CheckDisposed();
        if (maxMessages <= 0)
            return 0;

        EnterRead();
        LightningTransaction? tx = null;
        try
        {
            tx = RentReadTransaction();
            var db = GetCachedDatabase(OutgoingQueue);
            using var cursor = tx.CreateCursor(db);

            (MDBResultCode resultCode, MDBValue key, MDBValue value) current;
            if (afterKey.Length == 16)
            {
                var setResult = cursor.SetRange(afterKey);
                if (setResult != MDBResultCode.Success)
                    return 0;

                current = cursor.GetCurrent();
                if (current.resultCode == MDBResultCode.Success && current.key.AsSpan().SequenceEqual(afterKey))
                {
                    current = cursor.Next();
                }
            }
            else
            {
                current = cursor.First();
            }

            var total = 0;
            var totalBytes = 0;
            PooledOutgoingGroup? lastGroup = null;

            while (current.resultCode == MDBResultCode.Success)
            {
                var valueSpan = current.value.AsSpan();
                var keySpan = current.key.AsSpan();

                if (_serializer.TryReadRoutingSpans(valueSpan, out var msgId, out var queueUtf8, out var destUtf8))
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
                            target = new PooledOutgoingGroup(destUtf8, queueUtf8, frameHeaderOffset);
                            groups.Add(target);
                        }
                        lastGroup = target;
                    }

                    target.AppendRawMessage(msgId, valueSpan);
                    if (lastKeyBuffer.Length >= 16 && keySpan.Length >= 16)
                        keySpan[..16].CopyTo(lastKeyBuffer);

                    total++;
                    totalBytes += valueSpan.Length;
                    if (total >= maxMessages || totalBytes >= maxBytes)
                        break;
                }

                current = cursor.Next();
            }

            return total;
        }
        finally
        {
            if (tx is not null)
                ReturnReadTransaction(tx);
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
        
        _lock.EnterWriteLock();
        try
        {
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
            _lock.ExitWriteLock();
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
        CheckDisposed();
        var maxCount = destination.Length;
        if (maxCount <= 0)
            return 0;

        EnterRead();
        LightningTransaction? tx = null;
        try
        {
            tx = RentReadTransaction();
            var db = GetCachedDatabase(queueName);
            using var cursor = tx.CreateCursor(db);

            var current = cursor.First();
            if (current.resultCode != MDBResultCode.Success)
                return 0;

            if (previousFirstKey.Length == 16
                && previousLastKey.Length == 16
                && current.key.AsSpan().SequenceEqual(previousFirstKey))
            {
                var setResult = cursor.SetRange(previousLastKey);
                if (setResult != MDBResultCode.Success)
                    return 0;

                current = cursor.GetCurrent();
                if (current.resultCode == MDBResultCode.Success && current.key.AsSpan().SequenceEqual(previousLastKey))
                {
                    current = cursor.Next();
                }
            }

            if (current.resultCode != MDBResultCode.Success)
                return 0;

            // V2 slab fast path: sum payload bytes in pass 1, allocate ONE contiguous byte[] slab,
            // then decode all messages slicing into that slab (eliminating N separate byte[] allocations!).
            if (_v2Serializer is not null)
            {
                Span<byte> startKey = stackalloc byte[16];
                var firstKeySpan = current.key.AsSpan();
                var hasStartKey = firstKeySpan.Length >= 16;
                if (hasStartKey)
                {
                    firstKeySpan[..16].CopyTo(startKey);
                    if (firstKeyBuffer.Length >= 16)
                        startKey.CopyTo(firstKeyBuffer);
                }

                // Single-message fast path: skip 2-pass overhead when only 1 message is requested or available
                var nextCheck = maxCount > 1 ? cursor.Next() : default;
                if (maxCount == 1 || nextCheck.resultCode != MDBResultCode.Success)
                {
                    if (hasStartKey && lastKeyBuffer.Length >= 16)
                        startKey.CopyTo(lastKeyBuffer);
                    // Re-read first if we moved
                    if (maxCount > 1 && hasStartKey)
                    {
                        cursor.Set(startKey);
                        current = cursor.GetCurrent();
                    }
                    destination[0] = _v2Serializer.ToMessage(current.value.AsSpan());
                    return 1;
                }

                // Pass 1: we already have item 0 (current) and item 1 (nextCheck)
                long totalPayloadBytes = MessageFormatV2.ReadDataLength(current.value.AsSpan());
                var count = 1;
                var scan = nextCheck;
                while (scan.resultCode == MDBResultCode.Success && count < maxCount)
                {
                    totalPayloadBytes += MessageFormatV2.ReadDataLength(scan.value.AsSpan());
                    var ks = scan.key.AsSpan();
                    if (ks.Length >= 16 && lastKeyBuffer.Length >= 16)
                        ks[..16].CopyTo(lastKeyBuffer);
                    count++;
                    if (count < maxCount)
                        scan = cursor.Next();
                }

                // Allocate ONE contiguous GC-safe slab for all payloads in the batch (capped at 4 MB to avoid huge slabs)
                const int maxSlabBytes = 4 * 1024 * 1024;
                var payloadSlab = totalPayloadBytes is > 0 and <= maxSlabBytes
                    ? GC.AllocateUninitializedArray<byte>((int)totalPayloadBytes)
                    : null;
                var slabOffset = 0;

                // Pass 2: seek back to startKey and decode all count messages directly into destination span
                if (hasStartKey)
                {
                    cursor.Set(startKey);
                    current = cursor.GetCurrent();
                }
                else
                {
                    current = cursor.First();
                }

                for (var i = 0; i < count && current.resultCode == MDBResultCode.Success; i++)
                {
                    destination[i] = payloadSlab is not null
                        ? _v2Serializer.ToMessage(current.value.AsSpan(), payloadSlab, ref slabOffset)
                        : _v2Serializer.ToMessage(current.value.AsSpan());
                    if (i + 1 < count)
                        current = cursor.Next();
                }

                return count;
            }

            // V1 / generic serializer path
            var genericCount = 0;
            while (current.resultCode == MDBResultCode.Success && genericCount < maxCount)
            {
                destination[genericCount] = _serializer.ToMessage(current.value.AsSpan());
                var keySpan = current.key.AsSpan();
                if (keySpan.Length >= 16)
                {
                    if (genericCount == 0 && firstKeyBuffer.Length >= 16)
                        keySpan[..16].CopyTo(firstKeyBuffer);
                    if (lastKeyBuffer.Length >= 16)
                        keySpan[..16].CopyTo(lastKeyBuffer);
                }
                genericCount++;
                if (genericCount < maxCount)
                    current = cursor.Next();
            }

            return genericCount;
        }
        finally
        {
            if (tx is not null)
                ReturnReadTransaction(tx);
            ExitRead();
        }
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

        _lock.EnterWriteLock();
        try
        {
            using var tx = _environment.BeginTransaction();
            SuccessfullyReceived(tx, message);
            ThrowIfError(tx.Commit());
        }
        finally
        {
            _lock.ExitWriteLock();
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

        // Fast path: uncontended single-message write acquires the write lock immediately with zero coalescing overhead
        if (_lock.TryEnterWriteLock(0))
        {
            try
            {
                using var tx = _environment.BeginTransaction();
                var db = GetCachedDatabase(OutgoingQueue);
                StoreOutgoing(tx, db, message);
                ThrowIfError(tx.Commit());
            }
            finally
            {
                _lock.ExitWriteLock();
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
                isLeader = false;
            }
        }

        if (!isLeader)
        {
            batchHandle.Event.Wait();
            if (batchHandle.Error is not null)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(batchHandle.Error).Throw();
            return;
        }

        try
        {
            _lock.EnterWriteLock();
            try
            {
                List<Message> batchToCommit;
                lock (_groupCommitLock)
                {
                    batchToCommit = _pendingOutgoing;
                    _pendingOutgoing = _sparePendingOutgoing;
                    _pendingOutgoing.Clear();
                    _sparePendingOutgoing = batchToCommit;
                    _currentGroupBatch = new GroupCommitBatch();
                    _groupFlushScheduled = false;
                }

                CheckDisposed();
                try
                {
                    using var tx = _environment.BeginTransaction();
                    var db = GetCachedDatabase(OutgoingQueue);
                    using var cursor = tx.CreateCursor(db);
                    for (var i = 0; i < batchToCommit.Count; i++)
                    {
                        var msg = batchToCommit[i];
                        StoreOutgoingCursor(cursor, in msg);
                    }
                    ThrowIfError(tx.Commit());
                }
                finally
                {
                    batchToCommit.Clear();
                }
            }
            finally
            {
                _lock.ExitWriteLock();
            }
        }
        catch (Exception ex)
        {
            batchHandle.Error = ex;
            batchHandle.Event.Set();
            throw;
        }

        batchHandle.Event.Set();
    }

    public void StoreOutgoing(IEnumerable<Message> messages)
    {
        CheckDisposed();
        
        _lock.EnterWriteLock();
        try
        {
            using var tx = _environment.BeginTransaction();
            var db = GetCachedDatabase(OutgoingQueue);
            using var cursor = tx.CreateCursor(db);
            foreach (var message in messages)
            {
                StoreOutgoingCursor(cursor, in message);
            }
            ThrowIfError(tx.Commit());
        }
        finally
        {
            _lock.ExitWriteLock();
        }
    }

    public void StoreOutgoing(ReadOnlySpan<Message> messages)
    {
        CheckDisposed();
        if (messages.IsEmpty)
            return;
        
        _lock.EnterWriteLock();
        try
        {
            using var tx = _environment.BeginTransaction();
            var db = GetCachedDatabase(OutgoingQueue);
            using var cursor = tx.CreateCursor(db);
            for (var i = 0; i < messages.Length; i++)
            {
                StoreOutgoingCursor(cursor, in messages[i]);
            }
            ThrowIfError(tx.Commit());
        }
        finally
        {
            _lock.ExitWriteLock();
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

    private void StoreOutgoingCursor(LightningCursor cursor, in Message message)
    {
        Span<byte> id = stackalloc byte[16];
        message.Id.MessageIdentifier.TryWriteBytes(id);
        if (_useReserveSpace && message.Data.Length >= _reserveSpaceThresholdBytes)
        {
            ThrowIfError(PutV2ReservedCursor(cursor, id, in message, _useAppendData));
            return;
        }

        var serialized = _serializer.AsSpan(message);
        if (_useAppendData)
        {
            var result = cursor.Put(id, serialized, CursorPutOptions.AppendData);
            if (result == MDBResultCode.KeyExist)
                result = cursor.Put(id, serialized, CursorPutOptions.None);
            ThrowIfError(result);
        }
        else
        {
            ThrowIfError(cursor.Put(id, serialized, CursorPutOptions.None));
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

        _lock.EnterWriteLock();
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
            _lock.ExitWriteLock();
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
            _lock.EnterWriteLock();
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
                    while (_readTxPool.TryDequeue(out var pooledTx))
                    {
                        Interlocked.Decrement(ref _readTxPoolCount);
                        pooledTx.Dispose();
                    }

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
                _lock.ExitWriteLock();
                
                // Dispose the lock itself
                _lock.Dispose();
            }
        }
    }
}