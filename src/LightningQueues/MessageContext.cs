using System;
using System.Collections.Generic;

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
    private bool _successfullyReceived;
    private List<QueueAction>? _queueActions;

    /// <summary>
    /// Initializes a new instance of the <see cref="MessageContext"/> class.
    /// </summary>
    /// <param name="message">The message being processed.</param>
    /// <param name="queue">The queue containing the message.</param>
    internal MessageContext(in Message message, Queue queue)
    {
        _message = message;
        _queue = queue;
    }

    /// <summary>
    /// Gets the message being processed.
    /// </summary>
    public Message Message => _message;

    /// <summary>
    /// Gets the queue context for the message.
    /// </summary>
    public IQueueContext QueueContext => this;

    void IQueueContext.CommitChanges()
    {
        // Zero-allocation fast path for the 99% common case: consumer only calls SuccessfullyReceived() + CommitChanges()
        var actions = _queueActions;
        if (actions is null)
        {
            if (_successfullyReceived)
                _queue.Store.SuccessfullyReceived(_message);
            return;
        }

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
                    break;
                case ReceiveLaterTimeSpanAction or ReceiveLaterDateTimeOffsetAction:
                    break;
            }
        }
        transaction.Commit();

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