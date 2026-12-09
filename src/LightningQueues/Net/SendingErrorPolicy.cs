using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using LightningQueues.Storage;

namespace LightningQueues.Net;

public class SendingErrorPolicy(
    ILogger logger,
    IMessageStore store,
    Channel<OutgoingMessageFailure> failedToConnect,
    TimeProvider? timeProvider = null)
{
    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;
    private readonly Channel<Message> _retries = Channel.CreateUnbounded<Message>();

    public ChannelReader<Message> Retries => _retries.Reader;

    public async ValueTask StartRetries(CancellationToken cancellationToken)
    {
        await foreach (var messageFailure in failedToConnect.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
        {
            if (cancellationToken.IsCancellationRequested)
                break;
            var incrementedMessages = IncrementSentAttempt(messageFailure.Messages).ToList();
            IncrementAttemptAndStoreForRecovery(!messageFailure.ShouldRetry, incrementedMessages);
            await HandleMessageRetries(messageFailure.ShouldRetry, cancellationToken, incrementedMessages).ConfigureAwait(false);
        }
    }

    private async Task HandleMessageRetries(bool shouldRetry, CancellationToken cancellationToken, params IEnumerable<Message> messages)
    {
        foreach (var message in messages)
        {
            if (!ShouldRetry(message, shouldRetry)) 
                continue;
            await Task.Delay(TimeSpan.FromSeconds(message.SentAttempts * message.SentAttempts), _timeProvider, cancellationToken).ConfigureAwait(false);
            await _retries.Writer.WriteAsync(message, cancellationToken).ConfigureAwait(false);
        }
    }

    public bool ShouldRetry(Message message, bool shouldRetryOverride = true)
    {
        if (!shouldRetryOverride)
            return false;
        var totalAttempts = message.MaxAttempts ?? 100;
        var now = _timeProvider.GetLocalNow().DateTime;
        logger.PolicyShouldRetryAttempts(message.SentAttempts, totalAttempts);
        if (message.DeliverBy.HasValue)
            logger.PolicyShouldRetryTiming(message.DeliverBy, now);
        return message.SentAttempts < totalAttempts
               &&
               (!message.DeliverBy.HasValue || now < message.DeliverBy);
    }

    private void IncrementAttemptAndStoreForRecovery(bool shouldRemove, params IEnumerable<Message> messages)
    {
        try
        {
            store.FailedToSend(shouldRemove, messages);
        }
        catch (Exception ex)
        {
            logger.PolicyIncrementFailureError(ex);
        }
    }

    private static IEnumerable<Message> IncrementSentAttempt(IEnumerable<Message> messages)
    {
        foreach (var message in messages)
        {
            yield return message.WithSentAttempts(message.SentAttempts + 1);
        }
    }
}