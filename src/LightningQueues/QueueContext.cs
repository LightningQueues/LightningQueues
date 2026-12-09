using System;
using System.Collections.Generic;

namespace LightningQueues;

internal sealed class QueueContext(Queue queue, Message message) : IQueueContext
{
    private bool _successfullyReceived;
    private List<QueueAction>? _queueActions;

    public void CommitChanges()
    {
        // Zero-allocation fast path for the 99% common case: consumer only calls SuccessfullyReceived() + CommitChanges()
        var actions = _queueActions;
        if (actions is null)
        {
            if (_successfullyReceived)
                queue.Store.SuccessfullyReceived(message);
            return;
        }

        using var transaction = queue.Store.BeginTransaction();
        if (_successfullyReceived)
        {
            queue.Store.SuccessfullyReceived(transaction, message);
        }

        foreach (var action in actions)
        {
            switch (action)
            {
                case SendAction(var outgoing):
                    queue.Store.StoreOutgoing(transaction, outgoing);
                    break;
                case EnqueueAction(var incoming):
                    queue.Store.StoreIncoming(transaction, incoming);
                    break;
                case MoveAction(var queueName):
                    queue.Store.MoveToQueue(transaction, queueName, message);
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
                        queue.NotifyIncoming(incomingQueue, outOfOrder: true);
                    break;
                case MoveAction(var queueName):
                    queue.NotifyIncoming(queueName, outOfOrder: true);
                    break;
                case ReceiveLaterTimeSpanAction(var delay):
                    queue.ReceiveLater(message, delay);
                    break;
                case ReceiveLaterDateTimeOffsetAction(var time):
                    queue.ReceiveLater(message, time);
                    break;
            }
        }
        if (sentAny)
            queue.NotifyOutgoing();
    }

    public void Send(Message outgoing) => (_queueActions ??= new List<QueueAction>(2)).Add(new SendAction(outgoing));

    public void ReceiveLater(TimeSpan timeSpan) => (_queueActions ??= new List<QueueAction>(2)).Add(new ReceiveLaterTimeSpanAction(timeSpan));

    public void ReceiveLater(DateTimeOffset time) => (_queueActions ??= new List<QueueAction>(2)).Add(new ReceiveLaterDateTimeOffsetAction(time));

    public void SuccessfullyReceived() => _successfullyReceived = true;

    public void MoveTo(string queueName) => (_queueActions ??= new List<QueueAction>(2)).Add(new MoveAction(queueName));

    public void Enqueue(Message incoming) => (_queueActions ??= new List<QueueAction>(2)).Add(new EnqueueAction(incoming));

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
