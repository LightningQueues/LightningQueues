using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using LightningDB;
using LightningQueues.Serialization;

namespace LightningQueues.Storage.LMDB;

public class LmdbMessageStore : IMessageStore
{
    private const string OutgoingQueue = "outgoing";
    private readonly ReaderWriterLockSlim _lock;
    private readonly LightningEnvironment _environment;
    private readonly IMessageSerializer _serializer;
    private readonly ConcurrentDictionary<string, LightningDatabase> _cachedDatabases;
    private readonly IComparer<MDBValue>? _keyComparer;
    private readonly bool _useAppendData;
    private bool _disposed;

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
        _keyComparer = options?.KeyComparer;
        _useAppendData = options?.UseAppendData ?? false;
        _cachedDatabases = new ConcurrentDictionary<string, LightningDatabase>(StringComparer.Ordinal);
        if(!_environment.IsOpened)
        {
            var flags = options?.EnvironmentFlags ??
                (EnvironmentOpenFlags.NoLock | EnvironmentOpenFlags.MapAsync);
            _environment.Open(flags);
        }
        CreateQueue(OutgoingQueue);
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

    private void StoreIncomingMessage(LightningTransaction tx, LightningDatabase db, Message message)
    {
        try
        {
            Span<byte> id = stackalloc byte[16];
            message.Id.MessageIdentifier.TryWriteBytes(id);
            ThrowIfError(tx.Put(db, id, _serializer.AsSpan(message)));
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
                // All messages go to same queue - single zero-alloc database lookup
                var db = GetCachedDatabaseFromUtf8(firstQueueBytes);
                for (var i = 0; i < count; i++)
                {
                    ThrowIfError(tx.Put(db, messages[i].MessageId.Span, messages[i].FullMessage.Span, putOptions));
                }
            }
            else
            {
                // Mixed queues - fall back to per-message lookup
                // Note: AppendData requires per-queue ascending order, which may not hold across queues
                for (var i = 0; i < count; i++)
                {
                    var msg = messages[i];
                    var db = GetCachedDatabaseFromUtf8(msg.QueueNameBytes.Span);
                    ThrowIfError(tx.Put(db, msg.MessageId.Span, msg.FullMessage.Span, putOptions));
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

    public Message? GetMessage(string queueName, MessageId messageId)
    {
        CheckDisposed();
        Span<byte> id = stackalloc byte[16];
        messageId.MessageIdentifier.TryWriteBytes(id);
        
        _lock.EnterReadLock();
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
            _lock.ExitReadLock();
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
        
        _lock.EnterReadLock();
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
            _lock.ExitReadLock();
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
            _store._lock.EnterReadLock();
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
                _store._lock.ExitReadLock();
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

    private static RawOutgoingMessage DecodeRawOutgoing(ReadOnlySpan<byte> valueSpan)
    {
        // Copy bytes to array since MDBValue is only valid during enumeration step
        var valueArray = valueSpan.ToArray();
        return WireFormatReader.ReadOutgoingMessage(valueArray, 0, valueArray.Length);
    }

    public IEnumerable<Message> PersistedIncoming(string queueName)
    {
        CheckDisposed();
        return new LmdbCursorEnumerable<Message>(this, queueName, _serializer.ToMessage);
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
        
        _lock.EnterWriteLock();
        try
        {
            using var tx = _environment.BeginTransaction();
            var db = GetCachedDatabase(OutgoingQueue);
            StoreOutgoing(tx, db, message);
            tx.Commit();
        }
        finally
        {
            _lock.ExitWriteLock();
        }
    }

    public void StoreOutgoing(IEnumerable<Message> messages)
    {
        CheckDisposed();
        
        _lock.EnterWriteLock();
        try
        {
            using var tx = _environment.BeginTransaction();
            var db = GetCachedDatabase(OutgoingQueue);
            foreach (var message in messages)
            {
                StoreOutgoing(tx, db, message);
            }
            tx.Commit();
        }
        finally
        {
            _lock.ExitWriteLock();
        }
    }

    public void StoreOutgoing(ReadOnlySpan<Message> messages)
    {
        CheckDisposed();
        
        _lock.EnterWriteLock();
        try
        {
            using var tx = _environment.BeginTransaction();
            var db = GetCachedDatabase(OutgoingQueue);
            foreach (var message in messages)
            {
                StoreOutgoing(tx, db, message);
            }
            tx.Commit();
        }
        finally
        {
            _lock.ExitWriteLock();
        }
    }

    private void StoreOutgoing(LightningTransaction tx, LightningDatabase db, Message message)
    {
        Span<byte> id = stackalloc byte[16];
        message.Id.MessageIdentifier.TryWriteBytes(id);
        ThrowIfError(tx.Put(db, id, _serializer.AsSpan(message)));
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
            // Use write lock to ensure we don't dispose while another operation is in progress
            _lock.EnterWriteLock();
            try
            {
                try
                {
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