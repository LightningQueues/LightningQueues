using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Shouldly;

namespace LightningQueues.Tests;

public class ConcurrencyAndBatchReceiveTests : TestBase
{
    public async Task commit_changes_inside_receive_loop_does_not_throw_lock_recursion()
    {
        await QueueScenario(async (queue, token) =>
        {
            var dest = $"lq.tcp://localhost:{queue.Endpoint.Port}";
            for (var i = 0; i < 20; i++)
            {
                queue.Send(Message.Create(data: BitConverter.GetBytes(i), queue: "test", destinationUri: dest));
            }

            var count = 0;
            await foreach (var ctx in queue.Receive("test", cancellationToken: token))
            {
                ctx.QueueContext.SuccessfullyReceived();
                ctx.QueueContext.CommitChanges();
                if (++count == 20)
                    break;
            }

            count.ShouldBe(20);
            queue.Store.PersistedIncoming("test").Any().ShouldBeFalse();
        }, TimeSpan.FromSeconds(5));
    }

    public async Task concurrent_producers_with_out_of_order_keys_deliver_all_messages()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        using var receiver = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .BuildAndStartQueue("receiver");

        using var sender = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .BuildAndStartQueue("sender");

        const int producers = 6;
        const int perProducer = 100;
        var total = producers * perProducer;
        var dest = $"lq.tcp://localhost:{receiver.Endpoint.Port}";

        var batches = new Message[producers][];
        var expectedIds = new HashSet<Guid>(total);
        for (var p = 0; p < producers; p++)
        {
            batches[p] = new Message[perProducer];
            for (var i = 0; i < perProducer; i++)
            {
                var msg = Message.Create(data: BitConverter.GetBytes(p * 1000 + i), queue: "receiver", destinationUri: dest);
                batches[p][i] = msg;
                expectedIds.Add(msg.Id.MessageIdentifier);
            }
        }

        // Deliberately start producers in reverse order so higher MessageIds arrive before lower MessageIds
        var producerTasks = Enumerable.Range(0, producers)
            .Reverse()
            .Select(p => Task.Run(() =>
            {
                foreach (var msg in batches[p])
                    sender.Send(msg);
            }, cts.Token))
            .ToArray();

        var receiveTask = Task.Run(async () =>
        {
            var remaining = total;
            await foreach (var batch in receiver.ReceiveBatch("receiver", maxBatchSize: 64, cancellationToken: cts.Token))
            {
                foreach (var msg in batch.Messages.Span)
                {
                    if (expectedIds.Remove(msg.Id.MessageIdentifier))
                        remaining--;
                }
                batch.SuccessfullyReceivedAll();
                batch.CommitChanges();
                if (remaining == 0)
                    break;
            }
        }, cts.Token);

        await Task.WhenAll(producerTasks);
        await receiveTask;

        expectedIds.Count.ShouldBe(0);
    }

    public async Task parallel_fanout_to_multiple_destinations()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var r1 = new QueueConfiguration().WithDefaultsForTest(Console).BuildAndStartQueue("q1");
        using var r2 = new QueueConfiguration().WithDefaultsForTest(Console).BuildAndStartQueue("q2");
        using var r3 = new QueueConfiguration().WithDefaultsForTest(Console).BuildAndStartQueue("q3");
        using var sender = new QueueConfiguration().WithDefaultsForTest(Console).BuildAndStartQueue("sender");

        const int perReceiver = 50;
        var messages = new List<Message>(perReceiver * 3);
        for (var i = 0; i < perReceiver; i++)
        {
            messages.Add(Message.Create(data: BitConverter.GetBytes(i), queue: "q1", destinationUri: $"lq.tcp://localhost:{r1.Endpoint.Port}"));
            messages.Add(Message.Create(data: BitConverter.GetBytes(i), queue: "q2", destinationUri: $"lq.tcp://localhost:{r2.Endpoint.Port}"));
            messages.Add(Message.Create(data: BitConverter.GetBytes(i), queue: "q3", destinationUri: $"lq.tcp://localhost:{r3.Endpoint.Port}"));
        }

        sender.Send(messages.ToArray().AsSpan());

        static async Task<int> DrainAsync(Queue q, string name, int expected, CancellationToken ct)
        {
            var count = 0;
            await foreach (var batch in q.ReceiveBatch(name, maxBatchSize: 64, cancellationToken: ct))
            {
                count += batch.Count;
                batch.SuccessfullyReceivedAll();
                batch.CommitChanges();
                if (count >= expected)
                    break;
            }
            return count;
        }

        var counts = await Task.WhenAll(
            DrainAsync(r1, "q1", perReceiver, cts.Token),
            DrainAsync(r2, "q2", perReceiver, cts.Token),
            DrainAsync(r3, "q3", perReceiver, cts.Token));

        counts.ShouldBe([perReceiver, perReceiver, perReceiver]);
    }

    public async Task receive_batch_with_pooled_payloads_and_large_1kb_multi_batch_preserves_data()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        using var receiver = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .BuildAndStartQueue("receiver");

        using var sender = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .WithSenderBatchSize(500, maxBytes: 256 * 1024) // Forces byte-capped multi-batch pipelining
            .WithMaxInFlightBatches(4)
            .BuildAndStartQueue("sender");

        const int totalMessages = 1200;
        var dest = $"lq.tcp://localhost:{receiver.Endpoint.Port}";
        var messages = new Message[totalMessages];
        var seenIndices = new bool[totalMessages];

        for (var i = 0; i < totalMessages; i++)
        {
            var payload = new byte[1024];
            BitConverter.TryWriteBytes(payload, i);
            BitConverter.TryWriteBytes(payload.AsSpan(1020), ~i);
            messages[i] = Message.Create(data: payload, queue: "receiver", destinationUri: dest);
        }

        sender.Send(messages.AsSpan());

        var received = 0;
        await foreach (var batch in receiver.ReceiveBatch("receiver", maxBatchSize: 200, poolPayloads: true, cancellationToken: cts.Token))
        {
            foreach (var msg in batch.Messages.Span)
            {
                msg.Data.Length.ShouldBe(1024);
                var span = msg.Data.Span;
                var idx = BitConverter.ToInt32(span);
                var check = BitConverter.ToInt32(span.Slice(1020));
                check.ShouldBe(~idx);
                seenIndices[idx].ShouldBeFalse();
                seenIndices[idx] = true;
                received++;
            }

            batch.SuccessfullyReceivedAll();
            batch.CommitChanges();

            if (received == totalMessages)
                break;
        }

        received.ShouldBe(totalMessages);
        seenIndices.ShouldAllBe(x => x);
    }
}
