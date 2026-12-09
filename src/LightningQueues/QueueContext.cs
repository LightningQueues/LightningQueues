using System;
using System.Collections.Generic;

namespace LightningQueues;

internal sealed class QueueContext(Queue queue, Message message) : IQueueContext
{
    private readonly List<QueueAction> _queueActions = [];

    public void CommitChanges()
    {
        using var transaction = queue.Store.BeginTransaction();
        foreach (var action in _queueActions)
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
                case SuccessAction:
                    queue.Store.SuccessfullyReceived(transaction, message);
                    break;
                case ReceiveLaterTimeSpanAction or ReceiveLaterDateTimeOffsetAction:
                    break;
            }
        }
        transaction.Commit();

        foreach (var action in _queueActions)
        {
            switch (action)
            {
                case ReceiveLaterTimeSpanAction(var delay):
                    queue.ReceiveLater(message, delay);
                    break;
                case ReceiveLaterDateTimeOffsetAction(var time):
                    queue.ReceiveLater(message, time);
                    break;
                case SendAction or EnqueueAction or MoveAction or SuccessAction:
                    break;
            }
        }
    }

    public void Send(Message outgoing) => _queueActions.Add(new SendAction(outgoing));

    public void ReceiveLater(TimeSpan timeSpan) => _queueActions.Add(new ReceiveLaterTimeSpanAction(timeSpan));

    public void ReceiveLater(DateTimeOffset time) => _queueActions.Add(new ReceiveLaterDateTimeOffsetAction(time));

    public void SuccessfullyReceived() => _queueActions.Add(new SuccessAction());

    public void MoveTo(string queueName) => _queueActions.Add(new MoveAction(queueName));

    public void Enqueue(Message incoming) => _queueActions.Add(new EnqueueAction(incoming));

    private readonly record struct SendAction(Message Message);
    private readonly record struct EnqueueAction(Message Message);
    private readonly record struct MoveAction(string QueueName);
    private readonly record struct SuccessAction;
    private readonly record struct ReceiveLaterTimeSpanAction(TimeSpan Delay);
    private readonly record struct ReceiveLaterDateTimeOffsetAction(DateTimeOffset Time);

    private union QueueAction(
        SendAction,
        EnqueueAction,
        MoveAction,
        SuccessAction,
        ReceiveLaterTimeSpanAction,
        ReceiveLaterDateTimeOffsetAction);
}
