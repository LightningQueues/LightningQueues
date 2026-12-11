using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using LightningQueues.Net;
using LightningQueues.Net.Tcp;
using LightningQueues.Storage;
using LightningQueues.Storage.LMDB;

namespace LightningQueues;

/// <summary>
/// Represents a message queue that can send and receive messages across the network.
/// Queue handles the core messaging operations including message sending, receiving,
/// storage, and routing.
/// </summary>
public class Queue : IDisposable, IAsyncDisposable
{
    private readonly Sender _sender;
    private readonly Action _notifyOutgoingAction;
    private readonly Receiver _receiver;
    private readonly CancellationTokenSource _cancelOnDispose;
    private readonly ILogger _logger;
    private readonly TimeProvider _timeProvider;
    private readonly ConcurrentDictionary<string, AsyncSignal> _incomingSignals = new(StringComparer.Ordinal);
    private readonly int _senderBatchSize;
    private long _outOfOrderEpoch;
    private Task? _sendingTask;
    private Task? _receivingTask;

    /// <summary>
    /// Initializes a new instance of the <see cref="Queue"/> class.
    /// </summary>
    /// <param name="receiver">The component responsible for receiving messages from the network.</param>
    /// <param name="sender">The component responsible for sending messages over the network.</param>
    /// <param name="messageStore">The storage system for persisting messages.</param>
    /// <param name="logger">The logger for recording queue operations.</param>
    /// <param name="senderBatchSize">Maximum number of outgoing messages sent per batch.</param>
    /// <param name="timeProvider">Optional time provider for scheduling and retries; defaults to <see cref="TimeProvider.System"/>.</param>
    public Queue(Receiver receiver, Sender sender, IMessageStore messageStore, ILogger logger, int senderBatchSize = 500, TimeProvider? timeProvider = null)
    {
        _receiver = receiver;
        _sender = sender;
        _notifyOutgoingAction = sender.NotifyOutgoing;
        _cancelOnDispose = new CancellationTokenSource();
        Store = messageStore;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _senderBatchSize = senderBatchSize > 0 ? senderBatchSize : 500;
    }

    /// <summary>
    /// Gets the network endpoint where this queue is listening for incoming messages.
    /// </summary>
    public IPEndPoint Endpoint => _receiver.Endpoint;

    /// <summary>
    /// Gets an array of all queue names available in this queue instance.
    /// </summary>
    public string[] Queues => Store.GetAllQueues();

    /// <summary>
    /// Gets the message store used by this queue for persistence.
    /// </summary>
    public IMessageStore Store { get; }

    /// <summary>
    /// Returns <c>true</c> if one or more outgoing messages are currently persisted and awaiting delivery (O(1) on LMDB).
    /// </summary>
    public bool HasPendingOutgoing => Store.HasPendingOutgoing();

    /// <summary>
    /// Returns the exact count of persisted outgoing messages awaiting delivery.
    /// </summary>
    public long GetPendingOutgoingCount() => Store.GetPendingOutgoingCount();

    /// <summary>
    /// Returns the exact count of persisted incoming messages in <paramref name="queueName"/>.
    /// </summary>
    public long GetPendingIncomingCount(string queueName) => Store.GetPendingIncomingCount(queueName);

    /// <summary>
    /// Asynchronously waits until all currently persisted outgoing messages have been transmitted and removed from storage.
    /// Useful for graceful host shutdown before calling <see cref="DisposeAsync"/>.
    /// </summary>
    public async Task DrainOutgoingAsync(CancellationToken cancellationToken = default)
    {
        if (!Store.HasPendingOutgoing())
            return;

        using var linked = cancellationToken != CancellationToken.None
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _cancelOnDispose.Token)
            : null;
        var effectiveToken = linked?.Token ?? _cancelOnDispose.Token;

        _sender.NotifyOutgoing();
        while (Store.HasPendingOutgoing())
        {
            await Task.Delay(TimeSpan.FromMilliseconds(10), _timeProvider, effectiveToken).ConfigureAwait(false);
        }
    }

    internal void NotifyOutgoing() => _sender.NotifyOutgoing();

    internal void NotifyIncoming(string queueName, bool outOfOrder = false)
    {
        if (outOfOrder)
            Interlocked.Increment(ref _outOfOrderEpoch);

        if (_incomingSignals.TryGetValue(queueName, out var signal))
            signal.Signal();
    }

    private AsyncSignal GetOrCreateIncomingSignal(string queueName)
        => _incomingSignals.GetOrAdd(queueName, static _ => new AsyncSignal());

    /// <summary>
    /// Creates a new queue with the specified name.
    /// </summary>
    /// <param name="queueName">The name of the queue to create.</param>
    public void CreateQueue(string queueName)
    {
        Store.CreateQueue(queueName);
    }

    /// <summary>
    /// Starts the queue's processing operations.
    /// </summary>
    public void Start()
    {
        try
        {
            // Ensure the listening socket is bound and accepting connections before Start() returns
            _receiver.StartListening();
            _sendingTask = StartSendingAsync(_cancelOnDispose.Token);
            _receivingTask = StartReceivingAsync(_cancelOnDispose.Token);
        }
        catch (Exception ex)
        {
            _logger.QueueStartError(ex);
        }
    }

    private async Task StartReceivingAsync(CancellationToken token)
    {
        await _receiver.StartReceivingAsync(queueName => NotifyIncoming(queueName), token).ConfigureAwait(false);
    }

    private async Task StartSendingAsync(CancellationToken token)
    {
        _logger.QueueStarting();
        var errorPolicy = new SendingErrorPolicy(_logger, Store, _sender.FailedToSend(), _timeProvider);
        var errorTask = errorPolicy.StartRetries(token);

        // Task to handle retry messages by putting them back into outgoing storage
        var retryTask = Task.Run(async () =>
        {
            await foreach (var retryMessage in errorPolicy.Retries.ReadAllAsync(token).ConfigureAwait(false))
            {
                if (token.IsCancellationRequested)
                    break;
                try
                {
                    Store.StoreOutgoing(retryMessage);
                    _sender.NotifyOutgoing();
                }
                catch (Exception ex)
                {
                    _logger.QueueOutgoingError(ex);
                }
            }
        }, token);

        var sendingTask = _sender.StartSendingAsync(Store, _senderBatchSize, TimeSpan.FromMilliseconds(200), token).AsTask();

        await Task.WhenAll(sendingTask, errorTask.AsTask(), retryTask).ConfigureAwait(false);
    }

    /// <summary>
    /// Receives messages from the specified queue as an asynchronous stream.
    /// </summary>
    /// <param name="queueName">The name of the queue to receive messages from.</param>
    /// <param name="pollIntervalInMilliseconds">Fallback poll interval if no wake signal arrives.</param>
    /// <param name="cancellationToken">A token to cancel the receive operation.</param>
    /// <returns>An asynchronous stream of <see cref="MessageContext"/> objects.</returns>
    public async IAsyncEnumerable<MessageContext> Receive(string queueName, int pollIntervalInMilliseconds = 200, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        using var linkedSource = cancellationToken != CancellationToken.None
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _cancelOnDispose.Token)
            : null;
        var effectiveToken = linkedSource?.Token ?? _cancelOnDispose.Token;

        var lmdbStore = Store as LmdbMessageStore;
        LightningDB.LightningDatabase? cachedQueueDb = null;
        var pollInterval = TimeSpan.FromMilliseconds(pollIntervalInMilliseconds);
        var signal = GetOrCreateIncomingSignal(queueName);
        const int receiveBatchSize = 256;
        var batchBuffer = ArrayPool<Message>.Shared.Rent(receiveBatchSize);
        var prevFirstKey = new byte[16];
        var prevLastKey = new byte[16];
        var nextFirstKey = new byte[16];
        var nextLastKey = new byte[16];
        var hasPrevBatch = false;
        var observedEpoch = Volatile.Read(ref _outOfOrderEpoch);

        _logger.QueueStartReceiving(queueName);

        try
        {
            while (!effectiveToken.IsCancellationRequested)
            {
                signal.Reset();

                var currentEpoch = Volatile.Read(ref _outOfOrderEpoch);
                if (currentEpoch != observedEpoch)
                {
                    hasPrevBatch = false;
                    observedEpoch = currentEpoch;
                }

                // Read a bounded batch into pooled Message[] and release the read tx IMMEDIATELY before yielding
                byte[]? unusedSlab = null;
                var hasMore = false;
                var readCount = lmdbStore is not null
                    ? lmdbStore.ReadIncomingBatchWithKeys(
                        queueName,
                        batchBuffer.AsSpan(0, receiveBatchSize),
                        hasPrevBatch ? prevFirstKey : ReadOnlySpan<byte>.Empty,
                        hasPrevBatch ? prevLastKey : ReadOnlySpan<byte>.Empty,
                        nextFirstKey,
                        nextLastKey,
                        Span<byte>.Empty,
                        out _,
                        out hasMore,
                        usePooledSlab: false,
                        ref unusedSlab)
                    : Store.ReadIncomingBatch(
                        queueName,
                        batchBuffer.AsSpan(0, receiveBatchSize),
                        hasPrevBatch ? prevFirstKey : ReadOnlySpan<byte>.Empty,
                        hasPrevBatch ? prevLastKey : ReadOnlySpan<byte>.Empty,
                        nextFirstKey,
                        nextLastKey);

                if (readCount > 0)
                {
                    if (cachedQueueDb is null && lmdbStore is not null)
                        lmdbStore.TryGetQueueDatabase(queueName, out cachedQueueDb);

                    var allDeleted = true;
                    for (var i = 0; i < readCount; i++)
                    {
                        if (effectiveToken.IsCancellationRequested)
                            yield break;

                        var ctx = new MessageContext(in batchBuffer[i], this, cachedQueueDb);
                        yield return ctx;
                        if (!ctx.WasDeleteCommitted)
                            allDeleted = false;
                    }

                    if (allDeleted)
                    {
                        hasPrevBatch = false;
                    }
                    else
                    {
                        Buffer.BlockCopy(nextFirstKey, 0, prevFirstKey, 0, 16);
                        Buffer.BlockCopy(nextLastKey, 0, prevLastKey, 0, 16);
                        hasPrevBatch = true;
                    }

                    if (hasMore || readCount == receiveBatchSize)
                        continue;
                }

                try
                {
                    await signal.WaitAsync(pollInterval, effectiveToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    yield break;
                }
            }
        }
        finally
        {
            ArrayPool<Message>.Shared.Return(batchBuffer, clearArray: true);
        }
    }

    /// <summary>
    /// Receives messages from the specified queue in batches, allowing the consumer to
    /// acknowledge an entire batch in a single LMDB write transaction for maximum throughput.
    /// Uses pooled Message[] buffers to avoid Large Object Heap allocations.
    /// </summary>
    /// <param name="queueName">The name of the queue to receive messages from.</param>
    /// <param name="maxBatchSize">Maximum number of messages per yielded batch.</param>
    /// <param name="pollIntervalInMilliseconds">Fallback poll interval if no wake signal arrives.</param>
    /// <param name="poolPayloads">
    /// When <c>false</c> (default), message payloads live in GC-managed slabs so individual <see cref="Message"/>
    /// values may safely outlive the current batch iteration.
    /// When <c>true</c>, message payloads are sliced from a reusable <see cref="ArrayPool{T}"/> slab for
    /// near-zero-allocation consumption; consumers must finish reading <see cref="Message.Data"/> before
    /// advancing to the next batch.
    /// </param>
    /// <param name="cancellationToken">A token to cancel the receive operation.</param>
    public async IAsyncEnumerable<MessageBatchContext> ReceiveBatch(
        string queueName,
        int maxBatchSize = 256,
        int pollIntervalInMilliseconds = 200,
        bool poolPayloads = false,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxBatchSize, 1);

        using var linkedSource = cancellationToken != CancellationToken.None
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _cancelOnDispose.Token)
            : null;
        var effectiveToken = linkedSource?.Token ?? _cancelOnDispose.Token;

        var lmdbStore = Store as LmdbMessageStore;
        var pollInterval = TimeSpan.FromMilliseconds(pollIntervalInMilliseconds);
        var signal = GetOrCreateIncomingSignal(queueName);
        var batchBuffer = ArrayPool<Message>.Shared.Rent(maxBatchSize);
        var storageKeysBuffer = lmdbStore is not null ? ArrayPool<byte>.Shared.Rent(maxBatchSize * 16) : null;
        var batchContext = new MessageBatchContext(this, queueName, batchBuffer, 0);
        byte[]? pooledPayloadSlab = null;
        var prevFirstKey = new byte[16];
        var prevLastKey = new byte[16];
        var nextFirstKey = new byte[16];
        var nextLastKey = new byte[16];
        var hasPrevBatch = false;
        var observedEpoch = Volatile.Read(ref _outOfOrderEpoch);

        _logger.QueueStartReceiving(queueName);

        try
        {
            while (!effectiveToken.IsCancellationRequested)
            {
                signal.Reset();

                var currentEpoch = Volatile.Read(ref _outOfOrderEpoch);
                if (currentEpoch != observedEpoch)
                {
                    hasPrevBatch = false;
                    observedEpoch = currentEpoch;
                }

                var readWriteGen = lmdbStore is not null ? lmdbStore.CaptureWriteGeneration() : -1;
                var storageKeyCount = 0;
                var hasMore = false;
                var readCount = lmdbStore is not null
                    ? lmdbStore.ReadIncomingBatchWithKeys(
                        queueName,
                        batchBuffer.AsSpan(0, maxBatchSize),
                        hasPrevBatch ? prevFirstKey : ReadOnlySpan<byte>.Empty,
                        hasPrevBatch ? prevLastKey : ReadOnlySpan<byte>.Empty,
                        nextFirstKey,
                        nextLastKey,
                        storageKeysBuffer.AsSpan(0, maxBatchSize * 16),
                        out storageKeyCount,
                        out hasMore,
                        poolPayloads,
                        ref pooledPayloadSlab)
                    : poolPayloads
                        ? Store.ReadIncomingBatch(
                            queueName,
                            batchBuffer.AsSpan(0, maxBatchSize),
                            hasPrevBatch ? prevFirstKey : ReadOnlySpan<byte>.Empty,
                            hasPrevBatch ? prevLastKey : ReadOnlySpan<byte>.Empty,
                            nextFirstKey,
                            nextLastKey,
                            ref pooledPayloadSlab)
                        : Store.ReadIncomingBatch(
                            queueName,
                            batchBuffer.AsSpan(0, maxBatchSize),
                            hasPrevBatch ? prevFirstKey : ReadOnlySpan<byte>.Empty,
                            hasPrevBatch ? prevLastKey : ReadOnlySpan<byte>.Empty,
                            nextFirstKey,
                            nextLastKey);

                if (readCount > 0)
                {
                    batchContext.Reset(batchBuffer, readCount, readWriteGen, storageKeysBuffer, storageKeyCount);
                    yield return batchContext;

                    if (batchContext.WasAllCommitted)
                    {
                        hasPrevBatch = false;
                    }
                    else
                    {
                        Buffer.BlockCopy(nextFirstKey, 0, prevFirstKey, 0, 16);
                        Buffer.BlockCopy(nextLastKey, 0, prevLastKey, 0, 16);
                        hasPrevBatch = true;
                    }

                    if (hasMore || readCount == maxBatchSize)
                        continue;
                }

                try
                {
                    await signal.WaitAsync(pollInterval, effectiveToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    yield break;
                }
            }
        }
        finally
        {
            ArrayPool<Message>.Shared.Return(batchBuffer, clearArray: true);
            if (storageKeysBuffer is not null)
                ArrayPool<byte>.Shared.Return(storageKeysBuffer);
            if (pooledPayloadSlab is not null)
                ArrayPool<byte>.Shared.Return(pooledPayloadSlab);
        }
    }

    /// <summary>
    /// Synchronously processes up to <paramref name="maxBatchSize"/> messages from <paramref name="queueName"/>
    /// with zero-copy access directly over LMDB's memory-mapped pages (V2 storage).
    /// The LMDB read transaction begins, invokes <paramref name="handler"/>, and closes synchronously
    /// on the calling thread before any acknowledgement write transaction executes.
    /// </summary>
    /// <returns>The number of messages processed (0 if the queue is empty).</returns>
    public int TryProcessBatch(
        string queueName,
        MessageBatchHandler handler,
        int maxBatchSize = 4096)
    {
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxBatchSize, 1);

        if (Store is LmdbMessageStore lmdbStore)
        {
            return lmdbStore.TryProcessIncomingBatch(
                queueName,
                batch =>
                {
                    handler(batch);
                    return true;
                },
                maxBatchSize,
                ReadOnlySpan<byte>.Empty,
                ReadOnlySpan<byte>.Empty,
                Span<byte>.Empty,
                Span<byte>.Empty,
                out _,
                out _,
                out _);
        }

        var rented = ArrayPool<Message>.Shared.Rent(maxBatchSize);
        try
        {
            var count = Store.ReadIncomingBatch(
                queueName,
                rented.AsSpan(0, maxBatchSize),
                ReadOnlySpan<byte>.Empty,
                ReadOnlySpan<byte>.Empty,
                Span<byte>.Empty,
                Span<byte>.Empty);
            if (count == 0)
                return 0;

            var acked = false;
            var view = new MessageBatchView(rented.AsSpan(0, count), ref acked);
            handler(view);
            if (acked)
                Store.DeleteIncomingByQueue(queueName, rented.AsSpan(0, count));
            return count;
        }
        finally
        {
            ArrayPool<Message>.Shared.Return(rented, clearArray: true);
        }
    }

    /// <summary>
    /// Continuously processes batches of messages from <paramref name="queueName"/> with zero-copy
    /// direct mmap views (<see cref="MessageBatchView"/>) until <paramref name="cancellationToken"/> is canceled.
    /// </summary>
    public Task ProcessBatchesAsync(
        string queueName,
        MessageBatchHandler handler,
        int maxBatchSize = 4096,
        int pollIntervalInMilliseconds = 200,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(handler);
        return ProcessBatchesAsync(
            queueName,
            batch =>
            {
                handler(batch);
                return true;
            },
            maxBatchSize,
            pollIntervalInMilliseconds,
            cancellationToken);
    }

    /// <summary>
    /// Continuously processes batches of messages from <paramref name="queueName"/> with zero-copy
    /// direct mmap views (<see cref="MessageBatchView"/>). Each batch callback runs synchronously
    /// on a single thread while the LMDB MVCC read snapshot is open; the read transaction is guaranteed
    /// closed before acknowledging or awaiting new messages so no LMDB transaction ever crosses thread
    /// or await boundaries.
    /// Return <c>true</c> from <paramref name="handler"/> to continue processing, or <c>false</c> to stop.
    /// </summary>
    public async Task ProcessBatchesAsync(
        string queueName,
        MessageBatchContinueHandler handler,
        int maxBatchSize = 4096,
        int pollIntervalInMilliseconds = 200,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxBatchSize, 1);

        using var linkedSource = cancellationToken != CancellationToken.None
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _cancelOnDispose.Token)
            : null;
        var effectiveToken = linkedSource?.Token ?? _cancelOnDispose.Token;

        var lmdbStore = Store as LmdbMessageStore;
        var pollInterval = TimeSpan.FromMilliseconds(pollIntervalInMilliseconds);
        var signal = GetOrCreateIncomingSignal(queueName);
        var prevFirstKey = new byte[16];
        var prevLastKey = new byte[16];
        var nextFirstKey = new byte[16];
        var nextLastKey = new byte[16];
        var hasPrevBatch = false;
        var observedEpoch = Volatile.Read(ref _outOfOrderEpoch);
        Message[]? fallbackBuffer = lmdbStore is null ? ArrayPool<Message>.Shared.Rent(maxBatchSize) : null;

        _logger.QueueStartReceiving(queueName);

        try
        {
            while (!effectiveToken.IsCancellationRequested)
            {
                signal.Reset();

                var currentEpoch = Volatile.Read(ref _outOfOrderEpoch);
                if (currentEpoch != observedEpoch)
                {
                    hasPrevBatch = false;
                    observedEpoch = currentEpoch;
                }

                int processedCount;
                bool hasMore;
                bool keepRunning;
                bool acknowledged;

                if (lmdbStore is not null)
                {
                    processedCount = lmdbStore.TryProcessIncomingBatch(
                        queueName,
                        handler,
                        maxBatchSize,
                        hasPrevBatch ? prevFirstKey : ReadOnlySpan<byte>.Empty,
                        hasPrevBatch ? prevLastKey : ReadOnlySpan<byte>.Empty,
                        nextFirstKey,
                        nextLastKey,
                        out hasMore,
                        out keepRunning,
                        out acknowledged);
                }
                else
                {
                    processedCount = Store.ReadIncomingBatch(
                        queueName,
                        fallbackBuffer.AsSpan(0, maxBatchSize),
                        hasPrevBatch ? prevFirstKey : ReadOnlySpan<byte>.Empty,
                        hasPrevBatch ? prevLastKey : ReadOnlySpan<byte>.Empty,
                        nextFirstKey,
                        nextLastKey);
                    hasMore = processedCount == maxBatchSize;
                    keepRunning = true;
                    acknowledged = false;
                    if (processedCount > 0)
                    {
                        var acked = false;
                        var view = new MessageBatchView(fallbackBuffer.AsSpan(0, processedCount), ref acked);
                        keepRunning = handler(view);
                        acknowledged = acked;
                        if (acked)
                            Store.DeleteIncomingByQueue(queueName, fallbackBuffer.AsSpan(0, processedCount));
                    }
                }

                if (!keepRunning)
                    return;

                if (processedCount > 0)
                {
                    if (acknowledged)
                    {
                        hasPrevBatch = false;
                    }
                    else
                    {
                        Buffer.BlockCopy(nextFirstKey, 0, prevFirstKey, 0, 16);
                        Buffer.BlockCopy(nextLastKey, 0, prevLastKey, 0, 16);
                        hasPrevBatch = true;
                    }

                    if (hasMore || processedCount == maxBatchSize)
                        continue;
                }

                try
                {
                    await signal.WaitAsync(pollInterval, effectiveToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
            }
        }
        finally
        {
            if (fallbackBuffer is not null)
                ArrayPool<Message>.Shared.Return(fallbackBuffer, clearArray: true);
        }
    }

    /// <summary>
    /// Moves a message from its current queue to another queue.
    /// </summary>
    public void MoveToQueue(string queueName, Message message)
    {
        _logger.QueueMoveMessage(message.Id, queueName);
        using var tx = Store.BeginTransaction();
        Store.MoveToQueue(tx, queueName, message);
        tx.Commit();
        NotifyIncoming(queueName, outOfOrder: true);
    }

    /// <summary>
    /// Adds a message directly to a queue for local processing.
    /// </summary>
    public void Enqueue(Message message)
    {
        if (_logger.IsEnabled(LogLevel.Debug))
            _logger.QueueEnqueue(message.Id, message.QueueString);
        Store.StoreIncoming(message);
        if (message.QueueString is { } queueName)
            NotifyIncoming(queueName, outOfOrder: true);
    }

    /// <summary>
    /// Durably adds a message directly to a local queue asynchronously without blocking a ThreadPool
    /// thread during real-disk <c>fsync</c>, coalescing concurrent writes on one LMDB writer thread.
    /// </summary>
    public ValueTask EnqueueAsync(Message message, CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled(cancellationToken);

        if (_logger.IsEnabled(LogLevel.Debug))
            _logger.QueueEnqueue(message.Id, message.QueueString);

        if (Store is LmdbMessageStore lmdbStore)
        {
            var queueName = message.QueueString;
            Action? notify = queueName is not null ? () => NotifyIncoming(queueName, outOfOrder: true) : null;
            return lmdbStore.StoreIncomingAsync(message, notify, cancellationToken);
        }

        Store.StoreIncoming(message);
        if (message.QueueString is { } fallbackQueue)
            NotifyIncoming(fallbackQueue, outOfOrder: true);
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Schedules a message to be available for processing after a specified delay.
    /// </summary>
    public void ReceiveLater(Message message, TimeSpan timeSpan)
    {
        _logger.QueueReceiveLater(message.Id, timeSpan);
        if (_cancelOnDispose.IsCancellationRequested)
            return;

        // Register the timer synchronously on _timeProvider before returning so deterministic
        // virtual clocks (and immediate shutdowns) never race with a background Task.Run startup.
        var delay = timeSpan < TimeSpan.Zero ? TimeSpan.Zero : timeSpan;
        var delayTask = delay == TimeSpan.Zero
            ? Task.CompletedTask
            : Task.Delay(delay, _timeProvider, _cancelOnDispose.Token);
        _ = CompleteReceiveLaterAsync(delayTask, message, timeSpan);
    }

    private async Task CompleteReceiveLaterAsync(Task delayTask, Message message, TimeSpan requestedDelay)
    {
        try
        {
            await delayTask.ConfigureAwait(false);
            if (_cancelOnDispose.IsCancellationRequested)
                return;
            Store.StoreIncoming(message);
            if (message.QueueString is { } queueName)
                NotifyIncoming(queueName, outOfOrder: true);
        }
        catch (OperationCanceledException)
        {
            // Expected when queue is disposed
        }
        catch (Exception ex)
        {
            _logger.QueueErrorReceiveLater(message.Id, requestedDelay, ex);
        }
    }

    /// <summary>
    /// Sends multiple messages to their respective destinations.
    /// Propagates storage exceptions if persistence fails.
    /// </summary>
    public void Send(params ReadOnlySpan<Message> messages)
    {
        _logger.QueueSendBatch(messages.Length);
        try
        {
            Store.StoreOutgoing(messages);
            _sender.NotifyOutgoing();
        }
        catch (Exception ex)
        {
            _logger.QueueOutgoingError(ex);
            throw;
        }
    }

    /// <summary>
    /// Sends a single message to its destination.
    /// Propagates storage exceptions if persistence fails.
    /// </summary>
    public void Send(Message message)
    {
        _logger.QueueSend(message.Id);
        try
        {
            Store.StoreOutgoing(message);
            _sender.NotifyOutgoing();
        }
        catch (Exception ex)
        {
            _logger.QueueSendError(message.Id, ex);
            throw;
        }
    }

    /// <summary>
    /// Sends a payload to a pre-configured <see cref="MessageDestination"/> with zero payload copy.
    /// </summary>
    public void Send(MessageDestination destination, ReadOnlyMemory<byte> data)
        => Send(destination.CreateMessage(data));

    /// <summary>
    /// Durably persists a payload addressed to a pre-configured <see cref="MessageDestination"/> asynchronously
    /// without blocking a ThreadPool thread during real-disk <c>fsync</c>.
    /// </summary>
    public ValueTask SendAsync(MessageDestination destination, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
        => SendAsync(destination.CreateMessage(data), cancellationToken);

    /// <summary>
    /// Durably persists a single outgoing message asynchronously without blocking a ThreadPool thread
    /// during real-disk <c>fsync</c>, allowing hundreds of concurrent async callers to coalesce into a
    /// single strict-ACID LMDB write transaction executed synchronously on one thread with near-zero allocation.
    /// </summary>
    public ValueTask SendAsync(Message message, CancellationToken cancellationToken = default)
    {
        if (_logger.IsEnabled(LogLevel.Debug))
            _logger.QueueSend(message.Id);
        if (Store is LmdbMessageStore lmdbStore)
            return lmdbStore.StoreOutgoingAsync(message, _notifyOutgoingAction, cancellationToken);

        return SendFallbackAsync(message, cancellationToken);
    }

    private ValueTask SendFallbackAsync(Message message, CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled(cancellationToken);
        try
        {
            Store.StoreOutgoing(message);
            _sender.NotifyOutgoing();
        }
        catch (Exception ex)
        {
            _logger.QueueSendError(message.Id, ex);
            throw;
        }
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Durably persists a batch of outgoing messages asynchronously without blocking a ThreadPool thread
    /// during real-disk <c>fsync</c>, coalescing with concurrent writes on a single LMDB writer thread.
    /// </summary>
    public ValueTask SendAsync(ReadOnlyMemory<Message> messages, CancellationToken cancellationToken = default)
    {
        if (messages.IsEmpty)
            return ValueTask.CompletedTask;
        if (_logger.IsEnabled(LogLevel.Debug))
            _logger.QueueSendBatch(messages.Length);
        if (Store is LmdbMessageStore lmdbStore)
            return lmdbStore.StoreOutgoingAsync(messages, _notifyOutgoingAction, cancellationToken);

        return SendBatchFallbackAsync(messages, cancellationToken);
    }

    private ValueTask SendBatchFallbackAsync(ReadOnlyMemory<Message> messages, CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled(cancellationToken);
        try
        {
            Store.StoreOutgoing(messages.Span);
            _sender.NotifyOutgoing();
        }
        catch (Exception ex)
        {
            _logger.QueueOutgoingError(ex);
            throw;
        }
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Schedules a message to be available for processing at a specific time.
    /// </summary>
    public void ReceiveLater(Message message, DateTimeOffset time)
    {
        ReceiveLater(message, time - _timeProvider.GetLocalNow());
    }

    /// <summary>
    /// Releases all resources used by the queue.
    /// </summary>
    public void Dispose()
    {
        _logger.QueueDispose();

        try
        {
            _cancelOnDispose.Cancel();

            try
            {
                if (_sendingTask != null && _receivingTask != null)
                {
                    var completedTask = Task.WhenAll(_sendingTask, _receivingTask).Wait(TimeSpan.FromSeconds(5));
                    if (!completedTask)
                    {
                        _logger.QueueTasksTimeout();
                    }
                }
            }
            catch (AggregateException ex) when (ex.Flatten().InnerExceptions.All(e => e is OperationCanceledException))
            {
                // TaskCanceledException is expected during disposal - don't log
            }
            catch (AggregateException ex)
            {
                _logger.QueueTasksDisposeException(ex);
            }

            _sender?.Dispose();
            _receiver?.Dispose();
            Store?.Dispose();
            _cancelOnDispose?.Dispose();
        }
        catch (Exception ex)
        {
            _logger.QueueDisposeError(ex);
        }
        GC.SuppressFinalize(this);
    }

    /// <summary>
    /// Asynchronously releases all resources used by the queue.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        _logger.QueueDispose();

        try
        {
            await _cancelOnDispose.CancelAsync().ConfigureAwait(false);

            if (_sendingTask != null && _receivingTask != null)
            {
                using var timeoutCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                try
                {
                    await Task.WhenAll(_sendingTask, _receivingTask)
                        .WaitAsync(timeoutCts.Token)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException ex) when (ex.CancellationToken == timeoutCts.Token)
                {
                    _logger.QueueTasksTimeout();
                }
                catch (OperationCanceledException)
                {
                    // Expected during disposal
                }
                catch (Exception ex)
                {
                    _logger.QueueTasksDisposeException(ex);
                }
            }

            _sender?.Dispose();
            _receiver?.Dispose();
            Store?.Dispose();
            _cancelOnDispose?.Dispose();
        }
        catch (Exception ex)
        {
            _logger.QueueDisposeError(ex);
        }
        GC.SuppressFinalize(this);
    }
}
