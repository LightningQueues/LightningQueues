using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using LightningQueues.Logging;
using LightningQueues.Net;
using LightningQueues.Serialization;
using LightningQueues.Storage;
using LightningQueues.Storage.LMDB;
using Shouldly;

namespace LightningQueues.Tests.Net;

public class SendingErrorPolicyTests : TestBase
{
    public void max_attempts_is_reached()
    {
        ErrorPolicyScenario((policy, _, _, _) =>
        {
            var message = Message.Create(maxAttempts: 3).WithSentAttempts(3);
            policy.ShouldRetry(message).ShouldBeFalse();
        });
    }

    public void max_attempts_is_not_reached()
    {
        ErrorPolicyScenario((policy, _, _, _) =>
        {
            var message = Message.Create(maxAttempts: 20).WithSentAttempts(5);
            policy.ShouldRetry(message).ShouldBeTrue();
        });
    }

    public void deliver_by_has_expired()
    {
        ErrorPolicyScenario((policy, _, _, clock) =>
        {
            var message = Message.Create(deliverBy: clock.GetLocalNow().DateTime.Subtract(TimeSpan.FromSeconds(1))).WithSentAttempts(5);
            policy.ShouldRetry(message).ShouldBeFalse();
        });
    }

    public void deliver_by_has_not_expired()
    {
        ErrorPolicyScenario((policy, _, _, clock) =>
        {
            var message = Message.Create(deliverBy: clock.GetLocalNow().DateTime.Add(TimeSpan.FromSeconds(1))).WithSentAttempts(5);
            policy.ShouldRetry(message).ShouldBeTrue();
        });
    }

    public void has_neither_deliver_by_nor_max_attempts()
    {
        ErrorPolicyScenario((policy, _, _, _) =>
        {
            var message = NewMessage().WithSentAttempts(5);
            policy.ShouldRetry(message).ShouldBeTrue();
        });
    }

    public Task message_is_observed_after_time()
    {
        return ErrorPolicyScenario(async (policy, store, failures, clock, cancellation) =>
        {
            var message = Message.Create(
                destinationUri: "lq.tcp://localhost:5150/blah",
                maxAttempts: 2
            );
            using (var tx = store.BeginTransaction())
            {
                store.StoreOutgoing(tx, message);
                tx.Commit();
            }

            var errorTask = policy.StartRetries(cancellation.Token).AsTask();
            var failure = new OutgoingMessageFailure
            {
                Messages = [message],
                ShouldRetry = true
            };
            var retryTask = policy.Retries.ReadAllAsync(cancellation.Token)
                .FirstAsync(cancellation.Token)
                .AsTask();

            failures.Writer.TryWrite(failure);
            await clock.WaitForTimersAsync(1, cancellationToken: cancellation.Token);
            retryTask.IsCompleted.ShouldBeFalse();

            clock.Advance(TimeSpan.FromSeconds(1));
            var retryMessage = await retryTask.WaitAsync(TimeSpan.FromSeconds(5), cancellation.Token);
            retryMessage.Id.ShouldBe(message.Id);

            await cancellation.CancelAsync();
            await Should.ThrowAsync<OperationCanceledException>(async () => await errorTask);
        });
    }

    public Task message_removed_from_storage_after_max()
    {
        return ErrorPolicyScenario(async (policy, store, failures, _, cancellation) =>
        {
            var message = Message.Create(
                destinationUri: "lq.tcp://localhost:5150/blah",
                maxAttempts: 1
            );
            using (var tx = store.BeginTransaction())
            {
                store.StoreOutgoing(tx, message);
                tx.Commit();
            }

            var failure = new OutgoingMessageFailure
            {
                Messages = [message]
            };
            var errorTask = policy.StartRetries(cancellation.Token).AsTask();
            var retryTask = policy.Retries.ReadAllAsync(cancellation.Token)
                .FirstAsync(cancellation.Token)
                .AsTask();

            failures.Writer.TryWrite(failure);
            var removed = await WaitUntilAsync(() => !store.PersistedOutgoing().Any(), TimeSpan.FromSeconds(5), cancellation.Token);
            removed.ShouldBeTrue();
            retryTask.IsCompleted.ShouldBeFalse();

            await cancellation.CancelAsync();
            await Should.ThrowAsync<OperationCanceledException>(async () => await errorTask);
        });
    }

    public Task time_increases_with_each_failure()
    {
        return ErrorPolicyScenario(async (policy, store, failures, clock, cancellation) =>
        {
            var message = Message.Create(
                destinationUri: "lq.tcp://localhost:5150/blah",
                maxAttempts: 5
            );
            using (var tx = store.BeginTransaction())
            {
                store.StoreOutgoing(tx, message);
                tx.Commit();
            }

            var errorTask = policy.StartRetries(cancellation.Token).AsTask();

            // Attempt 1 -> 1^2 = 1 second backoff
            failures.Writer.TryWrite(new OutgoingMessageFailure { Messages = [message], ShouldRetry = true });
            await clock.WaitForTimersAsync(1, cancellationToken: cancellation.Token);

            clock.Advance(TimeSpan.FromMilliseconds(999));
            policy.Retries.TryRead(out _).ShouldBeFalse("should not retry before 1s");

            clock.Advance(TimeSpan.FromMilliseconds(1));
            var firstRetry = await policy.Retries.ReadAsync(cancellation.Token).AsTask().WaitAsync(TimeSpan.FromSeconds(5), cancellation.Token);
            firstRetry.SentAttempts.ShouldBe(1);

            // Attempt 2 -> 2^2 = 4 seconds backoff
            failures.Writer.TryWrite(new OutgoingMessageFailure { Messages = [firstRetry], ShouldRetry = true });
            await clock.WaitForTimersAsync(1, cancellationToken: cancellation.Token);

            clock.Advance(TimeSpan.FromSeconds(3));
            policy.Retries.TryRead(out _).ShouldBeFalse("should not retry before 4s");

            clock.Advance(TimeSpan.FromSeconds(1));
            var secondRetry = await policy.Retries.ReadAsync(cancellation.Token).AsTask().WaitAsync(TimeSpan.FromSeconds(5), cancellation.Token);
            secondRetry.SentAttempts.ShouldBe(2);

            // Attempt 3 -> 3^2 = 9 seconds backoff
            failures.Writer.TryWrite(new OutgoingMessageFailure { Messages = [secondRetry], ShouldRetry = true });
            await clock.WaitForTimersAsync(1, cancellationToken: cancellation.Token);

            clock.Advance(TimeSpan.FromSeconds(8));
            policy.Retries.TryRead(out _).ShouldBeFalse("should not retry before 9s");

            clock.Advance(TimeSpan.FromSeconds(1));
            var thirdRetry = await policy.Retries.ReadAsync(cancellation.Token).AsTask().WaitAsync(TimeSpan.FromSeconds(5), cancellation.Token);
            thirdRetry.SentAttempts.ShouldBe(3);

            await cancellation.CancelAsync();
            await Should.ThrowAsync<OperationCanceledException>(async () => await errorTask);
        });
    }

    public async Task errors_in_storage_dont_end_stream()
    {
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var clock = new ManualTimeProvider();
        var failures = Channel.CreateUnbounded<OutgoingMessageFailure>();
        var message = NewMessage();
        var store = new StubMessageStore();
        var errorPolicy = new SendingErrorPolicy(new RecordingLogger(Console), store, failures, clock);
        var ended = false;
        var failure = new OutgoingMessageFailure
        {
            Messages = [message],
            ShouldRetry = true
        };

        var errorTask = errorPolicy.StartRetries(cancellation.Token).AsTask();
        var retryReadTask = Task.Run(async () =>
        {
            await foreach (var _ in errorPolicy.Retries.ReadAllAsync(cancellation.Token))
            {
            }
            ended = true;
        }, cancellation.Token);

        failures.Writer.TryWrite(failure);
        // Even though StubMessageStore.FailedToSend throws, the error policy logs and continues scheduling the retry
        await clock.WaitForTimersAsync(1, cancellationToken: cancellation.Token);
        ended.ShouldBeFalse();
        errorTask.IsCompleted.ShouldBeFalse();

        await cancellation.CancelAsync();
        await Should.ThrowAsync<OperationCanceledException>(async () => await errorTask);
        await Should.ThrowAsync<OperationCanceledException>(async () => await retryReadTask);
    }

    private void ErrorPolicyScenario(Action<SendingErrorPolicy, IMessageStore, Channel<OutgoingMessageFailure>, ManualTimeProvider> scenario)
    {
        var logger = new RecordingLogger(Console);
        var clock = new ManualTimeProvider();
        using var env = LightningEnvironment();
        using var store = new LmdbMessageStore(env, new MessageSerializer(), LmdbStorageOptions.HighPerformance());
        var failures = Channel.CreateUnbounded<OutgoingMessageFailure>();
        var errorPolicy = new SendingErrorPolicy(logger, store, failures, clock);
        scenario(errorPolicy, store, failures, clock);
    }

    private async Task ErrorPolicyScenario(
        Func<SendingErrorPolicy, IMessageStore, Channel<OutgoingMessageFailure>, ManualTimeProvider, CancellationTokenSource, Task> scenario)
    {
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var logger = new RecordingLogger(Console);
        var clock = new ManualTimeProvider();
        using var env = LightningEnvironment();
        using var store = new LmdbMessageStore(env, new MessageSerializer(), LmdbStorageOptions.HighPerformance());
        var failures = Channel.CreateUnbounded<OutgoingMessageFailure>();
        var errorPolicy = new SendingErrorPolicy(logger, store, failures, clock);
        await scenario(errorPolicy, store, failures, clock, cancellation);
        await cancellation.CancelAsync();
    }
}

public class StubMessageStore : IMessageStore
{
    public void Dispose()
    {
    }

    public LmdbTransaction BeginTransaction()
    {
        throw new NotImplementedException();
    }

    public void CreateQueue(string queueName)
    {
        throw new NotImplementedException();
    }

    public void StoreIncoming(params IEnumerable<Message> messages)
    {
        throw new NotImplementedException();
    }

    public void StoreIncoming(LmdbTransaction transaction, params IEnumerable<Message> messages)
    {
        throw new NotImplementedException();
    }

    public void DeleteIncoming(params IEnumerable<Message> messages)
    {
        throw new NotImplementedException();
    }

    public IEnumerable<Message> PersistedIncoming(string queueName)
    {
        throw new NotImplementedException();
    }

    public IEnumerable<Message> PersistedOutgoing()
    {
        throw new NotImplementedException();
    }

    public void MoveToQueue(LmdbTransaction transaction, string queueName, Message message)
    {
        throw new NotImplementedException();
    }

    public void SuccessfullyReceived(LmdbTransaction transaction, Message message)
    {
        throw new NotImplementedException();
    }

    public void StoreOutgoing(LmdbTransaction tx, Message message)
    {
        throw new NotImplementedException();
    }

    public void StoreOutgoing(Message message)
    {
        throw new NotImplementedException();
    }

    public void StoreOutgoing(params IEnumerable<Message> messages)
    {
        throw new NotImplementedException();
    }

    public void StoreOutgoing(ReadOnlySpan<Message> messages)
    {
        throw new NotImplementedException();
    }

    public void FailedToSend(bool shouldRemove = false, params IEnumerable<Message> message)
    {
        throw new NotImplementedException();
    }

    public void SuccessfullySent(params IEnumerable<Message> messages)
    {
        throw new NotImplementedException();
    }

    public Message? GetMessage(string queueName, MessageId messageId)
    {
        throw new NotImplementedException();
    }

    public string[] GetAllQueues()
    {
        throw new NotImplementedException();
    }

    public void ClearAllStorage()
    {
        throw new NotImplementedException();
    }
}