using System;
using System.Net;
using Microsoft.Extensions.Logging;

namespace LightningQueues;

internal static partial class Logs
{
    // Sender
    [LoggerMessage(EventId = QueueEvents.Sender, Level = LogLevel.Debug,
        Message = "Writing message batch to destination")]
    public static partial void SenderWritingMessageBatch(this ILogger logger);

    [LoggerMessage(EventId = QueueEvents.Sender + 1, Level = LogLevel.Debug,
        Message = "Successfully wrote message batch to destination")]
    public static partial void SenderSuccessfullyWroteMessageBatch(this ILogger logger);

    [LoggerMessage(EventId = QueueEvents.Sender + 2, Level = LogLevel.Debug,
        Message = "Successfully read received message")]
    public static partial void SenderSuccessfullyReadReceived(this ILogger logger);

    [LoggerMessage(EventId = QueueEvents.Sender + 3, Level = LogLevel.Debug,
        Message = "Successfully wrote acknowledgement")]
    public static partial void SenderSuccessfullyWroteAcknowledgement(this ILogger logger);

    [LoggerMessage(EventId = QueueEvents.Sender + 4, Level = LogLevel.Debug,
        Message = "Stored that messages were successful")]
    public static partial void SenderStorageSuccessfullySent(this ILogger logger);

    [LoggerMessage(EventId = QueueEvents.Sender + 5, Level = LogLevel.Error,
        Message = "Queue does not exist at {Uri}")]
    public static partial void SenderQueueDoesNotExistError(this ILogger logger, Uri uri, Exception ex);

    [LoggerMessage(EventId = QueueEvents.Sender + 6, Level = LogLevel.Error,
        Message = "Failed to send messages to {Uri}")]
    public static partial void SenderSendingError(this ILogger logger, Uri uri, Exception ex);

    [LoggerMessage(EventId = QueueEvents.Sender + 7, Level = LogLevel.Error,
        Message = "Failed to send messages in message loop")]
    public static partial void SenderSendingLoopError(this ILogger logger, Exception ex);

    [LoggerMessage(EventId = QueueEvents.Sender + 8, Level = LogLevel.Debug,
        Message = "Disposing Sender")]
    public static partial void SenderDisposing(this ILogger logger);

    [LoggerMessage(EventId = QueueEvents.Sender + 9, Level = LogLevel.Debug,
        Message = "Error during sender disposal")]
    public static partial void SenderDisposalError(this ILogger logger, Exception ex);

    // Receiver
    [LoggerMessage(EventId = QueueEvents.Receiver, Level = LogLevel.Debug,
        Message = "Received length value of {Length}")]
    public static partial void ReceiverReceivedLength(this ILogger logger, int length);

    [LoggerMessage(EventId = QueueEvents.Receiver + 1, Level = LogLevel.Debug,
        Message = "Error reading messages from {Endpoint}")]
    public static partial void ReceiverErrorReadingMessages(this ILogger logger, EndPoint endpoint, Exception ex);

    [LoggerMessage(EventId = QueueEvents.Receiver + 2, Level = LogLevel.Debug,
        Message = "Receiver Disposing")]
    public static partial void ReceiverDisposing(this ILogger logger);

    [LoggerMessage(EventId = QueueEvents.Receiver + 3, Level = LogLevel.Error,
        Message = "Error accepting socket")]
    public static partial void ReceiverAcceptError(this ILogger logger, Exception ex);

    [LoggerMessage(EventId = QueueEvents.Receiver + 4, Level = LogLevel.Debug,
        Message = "Error stopping listener during disposal")]
    public static partial void ReceiverDisposalError(this ILogger logger, Exception ex);

    // Queue
    [LoggerMessage(EventId = QueueEvents.Queue, Level = LogLevel.Debug,
        Message = "Enqueueing message {MessageId} to {QueueName}")]
    public static partial void QueueEnqueue(this ILogger logger, MessageId messageId, string? queueName);

    [LoggerMessage(EventId = QueueEvents.Queue + 1, Level = LogLevel.Debug,
        Message = "Delaying message {MessageId} until {DelayTime}")]
    public static partial void QueueReceiveLater(this ILogger logger, MessageId messageId, TimeSpan delayTime);

    [LoggerMessage(EventId = QueueEvents.Queue + 2, Level = LogLevel.Error,
        Message = "Error delaying message {MessageId} until {DelayTime}")]
    public static partial void QueueErrorReceiveLater(this ILogger logger, MessageId messageId, TimeSpan delayTime, Exception ex);

    [LoggerMessage(EventId = QueueEvents.Queue + 3, Level = LogLevel.Debug,
        Message = "Sending {MessageCount} messages")]
    public static partial void QueueSendBatch(this ILogger logger, int messageCount);

    [LoggerMessage(EventId = QueueEvents.Queue + 4, Level = LogLevel.Debug,
        Message = "Sending {MessageId}")]
    public static partial void QueueSend(this ILogger logger, MessageId messageId);

    [LoggerMessage(EventId = QueueEvents.Queue + 5, Level = LogLevel.Error,
        Message = "Error sending {MessageId}")]
    public static partial void QueueSendError(this ILogger logger, MessageId messageId, Exception ex);

    [LoggerMessage(EventId = QueueEvents.Queue + 6, Level = LogLevel.Debug,
        Message = "Disposing queue")]
    public static partial void QueueDispose(this ILogger logger);

    [LoggerMessage(EventId = QueueEvents.Queue + 7, Level = LogLevel.Error,
        Message = "Error disposing queue")]
    public static partial void QueueDisposeError(this ILogger logger, Exception ex);

    [LoggerMessage(EventId = QueueEvents.Queue + 8, Level = LogLevel.Debug,
        Message = "Start receiving for {Queue}")]
    public static partial void QueueStartReceiving(this ILogger logger, string queue);

    [LoggerMessage(EventId = QueueEvents.Queue + 9, Level = LogLevel.Error,
        Message = "Error starting queue")]
    public static partial void QueueStartError(this ILogger logger, Exception ex);

    [LoggerMessage(EventId = QueueEvents.Queue + 10, Level = LogLevel.Debug,
        Message = "Starting LightningQueues")]
    public static partial void QueueStarting(this ILogger logger);

    [LoggerMessage(EventId = QueueEvents.Queue + 11, Level = LogLevel.Debug,
        Message = "Moving message {MessageIdentifier} to {QueueName}")]
    public static partial void QueueMoveMessage(this ILogger logger, MessageId messageIdentifier, string queueName);

    [LoggerMessage(EventId = QueueEvents.Queue + 12, Level = LogLevel.Error,
        Message = "Error sending queue outgoing messages")]
    public static partial void QueueOutgoingError(this ILogger logger, Exception ex);

    [LoggerMessage(EventId = QueueEvents.Queue + 13, Level = LogLevel.Warning,
        Message = "Tasks did not complete within timeout during disposal")]
    public static partial void QueueTasksTimeout(this ILogger logger);

    [LoggerMessage(EventId = QueueEvents.Queue + 14, Level = LogLevel.Debug,
        Message = "Exception waiting for tasks to complete during disposal")]
    public static partial void QueueTasksDisposeException(this ILogger logger, Exception ex);

    // SendingErrorPolicy
    [LoggerMessage(EventId = QueueEvents.Queue + 15, Level = LogLevel.Debug,
        Message = "Failed to send should retry with on: {AttemptCount}, out of {TotalAttempts}")]
    public static partial void PolicyShouldRetryAttempts(this ILogger logger, int attemptCount, int totalAttempts);

    [LoggerMessage(EventId = QueueEvents.Queue + 16, Level = LogLevel.Debug,
        Message = "Failed to send should retry with: {DeliverBy}, due to {CurrentTime}")]
    public static partial void PolicyShouldRetryTiming(this ILogger logger, DateTime? deliverBy, DateTime currentTime);

    [LoggerMessage(EventId = QueueEvents.Queue + 17, Level = LogLevel.Error,
        Message = "Failed to increment send failure")]
    public static partial void PolicyIncrementFailureError(this ILogger logger, Exception ex);

    // Protocol
    [LoggerMessage(EventId = QueueEvents.Protocol, Level = LogLevel.Error,
        Message = "Failed to read from client, possible disconnected client or malformed request")]
    public static partial void ProtocolReadError(this ILogger logger);

    [LoggerMessage(EventId = QueueEvents.Protocol + 1, Level = LogLevel.Error,
        Message = "Failed to read messages")]
    public static partial void ProtocolReadMessagesError(this ILogger logger, Exception ex);

    [LoggerMessage(EventId = QueueEvents.Protocol + 2, Level = LogLevel.Error,
        Message = "Failed to send queue not found")]
    public static partial void ProtocolQueueNotFoundError(this ILogger logger, Exception ex);

    [LoggerMessage(EventId = QueueEvents.Protocol + 3, Level = LogLevel.Error,
        Message = "Failed to send processing error")]
    public static partial void ProtocolProcessingError(this ILogger logger, Exception ex);

    [LoggerMessage(EventId = QueueEvents.Protocol + 4, Level = LogLevel.Error,
        Message = "Error reading from stream")]
    public static partial void ProtocolStreamError(this ILogger logger, Exception ex);
}
