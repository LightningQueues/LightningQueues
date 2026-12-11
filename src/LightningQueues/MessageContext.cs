using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using LightningDB;
using LightningQueues.Storage.LMDB;

namespace LightningQueues;

/// <summary>
/// Represents a context for processing a message within a queue.
/// Implements <see cref="IQueueContext"/> explicitly so receiving a message allocates a single
/// object with a single copy of the <see cref="Message"/> struct.
/// </summary>
public class MessageContext : IQueueContext
{
    private readonly Queue _queue;
    private readonly Message _message;
    private readonly LightningDatabase? _queueDb;
    private bool _successfullyReceived;
    private bool _deleteCommitted;
    private List<QueueAction>? _queueActions;

    internal bool WasDeleteCommitted => _deleteCommitted;

    /// <summary>
    /// Initializes a new instance of the <see cref="MessageContext"/> class.
    /// </summary>
    /// <param name="message">The message being processed.</param>
    /// <param name="queue">The queue containing the message.</param>
    /// <param name="queueDb">Optional cached LMDB database handle to avoid per-message queue lookups.</param>
    internal MessageContext(in Message message, Queue queue, LightningDatabase? queueDb = null)
    {
        _message = message;
        _queue = queue;
        _queueDb = queueDb;
    }

    /// <summary>
    /// Gets the message being processed.
    /// </summary>
    public Message Message => _message;

    /// <summary>
    /// Gets the queue context for the message.
    /// </summary>
    public IQueueContext QueueContext => this;

    /// <summary>
    /// Durably acknowledges this message asynchronously without blocking a ThreadPool thread
    /// during real-disk <c>fsync</c>, coalescing concurrent acknowledgements into a single LMDB write
    /// transaction executed synchronously on one thread.
    /// </summary>
    public ValueTask SuccessfullyReceivedAsync(CancellationToken cancellationToken = default)
    {
        _successfullyReceived = true;
        if (_queueActions is null && _queueDb is not null && _queue.Store is LmdbMessageStore lmdbStore)
        {
            _deleteCommitted = true;
            return lmdbStore.SuccessfullyReceivedByDbAsync(_queueDb, _message.Id.MessageIdentifier, cancellationToken);
        }

        ((IQueueContext)this).CommitChanges();
        return ValueTask.CompletedTask;
    }

    void IQueueContext.CommitChanges()
    {
        // Zero-allocation fast path for the 99% common case: consumer only calls SuccessfullyReceived() + CommitChanges()
        var actions = _queueActions;
        if (actions is null)
        {
            if (_successfullyReceived)
            {
                if (_queueDb is not null && _queue.Store is LmdbMessageStore lmdbStore)
                    lmdbStore.SuccessfullyReceivedByDb(_queueDb, _message.Id.MessageIdentifier);
                else
                    _queue.Store.SuccessfullyReceived(_message);
                _deleteCommitted = true;
            }
            return;
        }

        var moved = false;
        using var transaction = _queue.Store.BeginTransaction();
        if (_successfullyReceived)
        {
            _queue.Store.SuccessfullyReceived(transaction, _message);
        }

        foreach (var action in actions)
        {
            switch (action)
            {
                case SendAction(var outgoing):
                    _queue.Store.StoreOutgoing(transaction, outgoing);
                    break;
                case EnqueueAction(var incoming):
                    _queue.Store.StoreIncoming(transaction, incoming);
                    break;
                case MoveAction(var queueName):
                    _queue.Store.MoveToQueue(transaction, queueName, _message);
                    moved = true;
                    break;
                case ReceiveLaterTimeSpanAction or ReceiveLaterDateTimeOffsetAction:
                    break;
            }
        }
        transaction.Commit();
        if (_successfullyReceived || moved)
            _deleteCommitted = true;

        var sentAny = false;
        foreach (var action in actions)
        {
            switch (action)
            {
                case SendAction:
                    sentAny = true;
                    break;
                case EnqueueAction(var incoming):
                    if (incoming.QueueString is { } incomingQueue)
                        _queue.NotifyIncoming(incomingQueue, outOfOrder: true);
                    break;
                case MoveAction(var queueName):
                    _queue.NotifyIncoming(queueName, outOfOrder: true);
                    break;
                case ReceiveLaterTimeSpanAction(var delay):
                    _queue.ReceiveLater(_message, delay);
                    break;
                case ReceiveLaterDateTimeOffsetAction(var time):
                    _queue.ReceiveLater(_message, time);
                    break;
            }
        }
        if (sentAny)
            _queue.NotifyOutgoing();
    }

    void IQueueContext.Send(Message outgoing) => (_queueActions ??= new List<QueueAction>(2)).Add(new SendAction(outgoing));

    void IQueueContext.ReceiveLater(TimeSpan timeSpan) => (_queueActions ??= new List<QueueAction>(2)).Add(new ReceiveLaterTimeSpanAction(timeSpan));

    void IQueueContext.ReceiveLater(DateTimeOffset time) => (_queueActions ??= new List<QueueAction>(2)).Add(new ReceiveLaterDateTimeOffsetAction(time));

    void IQueueContext.SuccessfullyReceived() => _successfullyReceived = true;

    void IQueueContext.MoveTo(string queueName) => (_queueActions ??= new List<QueueAction>(2)).Add(new MoveAction(queueName));

    void IQueueContext.Enqueue(Message incoming) => (_queueActions ??= new List<QueueAction>(2)).Add(new EnqueueAction(incoming));

    private readonly record struct SendAction(Message Message);
    private readonly record struct EnqueueAction(Message Message);
    private readonly record struct MoveAction(string QueueName);
    private readonly record struct ReceiveLaterTimeSpanAction(TimeSpan Delay);
    private readonly record struct ReceiveLaterDateTimeOffsetAction(DateTimeOffset Time);

    private union QueueAction(
        SendAction,
        EnqueueAction,
        MoveAction,
        ReceiveLaterTimeSpanAction,
        ReceiveLaterDateTimeOffsetAction);
}