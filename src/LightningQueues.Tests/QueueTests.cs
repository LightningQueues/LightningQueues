using System;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using LightningQueues.Logging;
using LightningQueues.Serialization;
using LightningQueues.Storage.LMDB;
using Shouldly;

namespace LightningQueues.Tests;

public class QueueTests : TestBase
{
    public async Task receive_at_a_later_time()
    {
        var clock = new ManualTimeProvider();
        await QueueScenario(
            config => config.WithTimeProvider(clock),
            async (queue, token) =>
            {
                var expected = NewMessage("test");
                queue.ReceiveLater(expected, TimeSpan.FromSeconds(5));
                var receiveTask = queue.Receive("test", cancellationToken: token).FirstAsync(token).AsTask();

                clock.Advance(TimeSpan.FromSeconds(4));
                await Task.Yield();
                receiveTask.IsCompleted.ShouldBeFalse();

                clock.Advance(TimeSpan.FromSeconds(1));
                var received = await receiveTask.WaitAsync(TimeSpan.FromSeconds(5), token);
                received.Message.Id.ShouldBe(expected.Id);
            });
    }

    public async Task receive_at_a_specified_time()
    {
        var clock = new ManualTimeProvider();
        await QueueScenario(
            config => config.WithTimeProvider(clock),
            async (queue, token) =>
            {
                var expected = NewMessage("test");
                queue.ReceiveLater(expected, clock.GetLocalNow().AddSeconds(5));
                var receiveTask = queue.Receive("test", cancellationToken: token).FirstAsync(token).AsTask();

                clock.Advance(TimeSpan.FromSeconds(4));
                await Task.Yield();
                receiveTask.IsCompleted.ShouldBeFalse();

                clock.Advance(TimeSpan.FromSeconds(1));
                var received = await receiveTask.WaitAsync(TimeSpan.FromSeconds(5), token);
                received.Message.Id.ShouldBe(expected.Id);
            });
    }

    public async Task receive_later_with_past_time_delivers_immediately()
    {
        var clock = new ManualTimeProvider();
        await QueueScenario(
            config => config.WithTimeProvider(clock),
            async (queue, token) =>
            {
                var expected = NewMessage("test");
                queue.ReceiveLater(expected, clock.GetLocalNow().AddSeconds(-10));
                var received = await queue.Receive("test", cancellationToken: token).FirstAsync(token).AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(5), token);
                received.Message.Id.ShouldBe(expected.Id);
            });
    }

    public async Task automatic_endpoint_binds_port_zero_before_start_and_accepts_immediately()
    {
        using var queue = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .BuildQueue();
        queue.CreateQueue("test");
        queue.Endpoint.Port.ShouldBeGreaterThan(0);

        queue.Start();

        // Socket must already be listening immediately after Start() returns — no delay needed
        using var client = new TcpClient();
        await client.ConnectAsync(queue.Endpoint.Address, queue.Endpoint.Port);
        client.Connected.ShouldBeTrue();
    }

    public async Task enqueue_a_message()
    {
        await QueueScenario(async (queue, token) =>
        {
            var expected = NewMessage("test");
            var receiveTask = queue.Receive("test", cancellationToken: token).FirstAsync(token);
            queue.Enqueue(expected);
            var result = await receiveTask;
            result.Message.Id.ShouldBe(expected.Id);
            result.Message.QueueString.ShouldBe(expected.QueueString);
            result.Message.DataArray.ShouldBe(expected.DataArray);
        });
    }

    public async Task moving_queues()
    {
        await QueueScenario(async (queue, token) =>
        {
            queue.CreateQueue("another");
            var expected = NewMessage("test");
            queue.Enqueue(expected);
            var message = await queue.Receive("test", 50, cancellationToken: token).FirstAsync(token);
            queue.MoveToQueue("another", message.Message);

            message = await queue.Receive("another", 50, cancellationToken: token).FirstAsync(token);
            message.Message.QueueString.ShouldBe("another");
        });
    }

    public async Task send_message_to_self()
    {
        await QueueScenario(async (queue, token) =>
        {
            var message = Message.Create(
                data: "hello"u8.ToArray(),
                queue: "test",
                destinationUri: $"lq.tcp://localhost:{queue.Endpoint.Port}"
            );
            queue.Send(message);
            var received = await queue.Receive("test", cancellationToken: token).FirstAsync(token);
            received.ShouldNotBeNull();
            received.Message.Queue.ShouldBe(message.Queue);
            received.Message.Data.ShouldBe(message.Data);
        });
    }

    public async Task sending_to_bad_endpoint_no_retries_integration_test()
    {
        await QueueScenario(config =>
            {
                config.TimeoutNetworkBatchAfter(TimeSpan.FromSeconds(1));
            },
            async (queue, token) =>
            {
                var message = Message.Create(
                    data: "hello"u8.ToArray(),
                    queue: "test",
                    destinationUri: $"lq.tcp://boom:{queue.Endpoint.Port + 1}",
                    maxAttempts: 1
                );
                queue.Send(message);
                var store = (LmdbMessageStore)queue.Store;
                var drained = await WaitUntilAsync(() => !store.PersistedOutgoing().Any(), TimeSpan.FromSeconds(8), token);
                drained.ShouldBeTrue();
                store.PersistedOutgoing().Any().ShouldBeFalse();
            }, TimeSpan.FromSeconds(10));
    }

    public async Task can_start_two_instances_for_IIS_stop_and_start()
    {
        //This shows that the port doesn't have an exclusive lock, and that lmdb itself can have multiple instances
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var serializer = new MessageSerializer();
        using var env = LightningEnvironment();
        using var store = new LmdbMessageStore(env, serializer, LmdbStorageOptions.HighPerformance());
        var sharedPort = PortFinder.FindPort();
        var queueConfiguration = new QueueConfiguration();
        queueConfiguration.WithDefaults();
        queueConfiguration.LogWith(new RecordingLogger(Console));
        queueConfiguration.ReceiveMessagesAt(new IPEndPoint(IPAddress.Loopback, sharedPort));
        queueConfiguration.SerializeWith(serializer);
        queueConfiguration.StoreMessagesWith(() => store);
        using var queue = queueConfiguration.BuildQueue();
        using var queue2 = queueConfiguration.BuildQueue();
        queue.CreateQueue("test");
        queue.Start();
        queue2.CreateQueue("test");
        queue2.Start();
        queue.Endpoint.Port.ShouldBe(sharedPort);
        queue2.Endpoint.Port.ShouldBe(sharedPort);
        await cancellation.CancelAsync();
    }
    
    public async Task send_batch_of_messages()
    {
        await QueueScenario(async (queue, token) =>
        {
            // Create batch of messages for self
            var destination = $"lq.tcp://localhost:{queue.Endpoint.Port}";
            var message1 = Message.Create(
                data: "payload1"u8.ToArray(),
                queue: "test",
                destinationUri: destination
            );
            var message2 = Message.Create(
                data: "payload2"u8.ToArray(),
                queue: "test",
                destinationUri: destination
            );
            var message3 = Message.Create(
                data: "payload3"u8.ToArray(),
                queue: "test",
                destinationUri: destination
            );
            
            // Send all messages as a batch
            queue.Send(message1, message2, message3);
            
            // Receive all the messages (should be 3)
            var receivedMessages = await queue.Receive("test", cancellationToken: token)
                .Take(3)
                .ToListAsync(token);
            
            receivedMessages.Count.ShouldBe(3);
            
            // Verify we received each message
            var payloads = receivedMessages
                .Select(ctx => System.Text.Encoding.UTF8.GetString(ctx.Message.DataArray!))
                .ToList();
                
            payloads.ShouldContain("payload1");
            payloads.ShouldContain("payload2");
            payloads.ShouldContain("payload3");

            // Verify the message store shows they were all sent
            var store = (LmdbMessageStore)queue.Store;
            var drained = await WaitUntilAsync(() => !store.PersistedOutgoing().Any(), TimeSpan.FromSeconds(5), token);
            drained.ShouldBeTrue();
            store.PersistedOutgoing().Count().ShouldBe(0); // Should be 0 since they were processed
        }, TimeSpan.FromSeconds(10));
    }
    
    public async Task receive_from_multiple_queues_concurrently()
    {
        await QueueScenario(async (queue, token) =>
        {
            // Create multiple queues
            queue.CreateQueue("queue1");
            queue.CreateQueue("queue2");
            queue.CreateQueue("queue3");
            
            // Enqueue messages in different queues
            var message1 = NewMessage("queue1", "payload1");
            var message2 = NewMessage("queue2", "payload2");
            var message3 = NewMessage("queue3", "payload3");
            
            queue.Enqueue(message1);
            queue.Enqueue(message2);
            queue.Enqueue(message3);
            
            // Start receiving from all queues concurrently with fast polling
            var receiveQueue1Task = queue.Receive("queue1", pollIntervalInMilliseconds: 10, cancellationToken: token).FirstAsync(token);
            var receiveQueue2Task = queue.Receive("queue2", pollIntervalInMilliseconds: 10, cancellationToken: token).FirstAsync(token);
            var receiveQueue3Task = queue.Receive("queue3", pollIntervalInMilliseconds: 10, cancellationToken: token).FirstAsync(token);
            
            // Wait for all receives to complete and get results
            var received1 = await receiveQueue1Task;
            var received2 = await receiveQueue2Task;
            var received3 = await receiveQueue3Task;
            
            System.Text.Encoding.UTF8.GetString(received1.Message.DataArray!).ShouldBe("payload1");
            System.Text.Encoding.UTF8.GetString(received2.Message.DataArray!).ShouldBe("payload2");
            System.Text.Encoding.UTF8.GetString(received3.Message.DataArray!).ShouldBe("payload3");
            
            received1.Message.QueueString.ShouldBe("queue1");
            received2.Message.QueueString.ShouldBe("queue2");
            received3.Message.QueueString.ShouldBe("queue3");
        }, TimeSpan.FromSeconds(5));
    }
    
    public async Task get_all_queue_names()
    {
        await QueueScenario((queue, token) =>
        {
            // Create multiple queues
            queue.CreateQueue("queue1");
            queue.CreateQueue("queue2");
            queue.CreateQueue("queue3");
            
            // Get all queue names
            var queueNames = queue.Queues;
            
            // Verify all queues are listed (including the default "test" queue)
            queueNames.Length.ShouldBe(4); 
            queueNames.ShouldContain("test");
            queueNames.ShouldContain("queue1");
            queueNames.ShouldContain("queue2");
            queueNames.ShouldContain("queue3");
            
            return Task.CompletedTask;
        });
    }
}