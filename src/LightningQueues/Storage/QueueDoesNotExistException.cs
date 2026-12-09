using System;

namespace LightningQueues.Storage;

public class QueueDoesNotExistException(string queueName, Exception? inner = null)
    : Exception($"Queue: {queueName} does not exist", inner)
{
    public string QueueName { get; } = queueName;
}
