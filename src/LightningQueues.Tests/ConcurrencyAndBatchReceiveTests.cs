using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using LightningQueues.Serialization.V2;
using LightningQueues.Storage;
using LightningQueues.Storage.LMDB;
using Shouldly;

namespace LightningQueues.Tests;

public class ConcurrencyAndBatchReceiveTests : TestBase
{
    private Queue NewQueue(string queueName) => new QueueConfiguration()
        .WithDefaultsForTest(Console)
        .BuildAndStartQueue(queueName);

    private Queue NewStrictAcidQueue(string queueName) => new QueueConfiguration()
        .WithStrictAcidDefaultsForTest(Console)
        .BuildAndStartQueue(queueName);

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

    public void mdb_reserve_single_lookup_roundtrips_all_message_shapes()
    {
        var serializer = new V2MessageSerializer();
        using var env = LightningEnvironment();
        var options = new LmdbStorageOptions { UseReserveSpace = true, ReserveSpaceThresholdBytes = 0, UseAppendData = true };
        using var store = new LmdbMessageStore(env, serializer, options);
        store.CreateQueue("q-ütf8");

        var deliverBy = DateTime.UtcNow.AddMinutes(5);
        var largePayload = new byte[16384];
        new Random(123).NextBytes(largePayload);

        var messages = new[]
        {
            Message.Create(data: [], queue: "q-ütf8", destinationUri: "lq.tcp://127.0.0.1:5050"),
            Message.Create(data: [1, 2, 3, 4], queue: "q-ütf8", subQueue: "sub-1", destinationUri: "lq.tcp://127.0.0.1:5050"),
            Message.Create(data: new byte[1024], queue: "q-ütf8", destinationUri: "lq.tcp://127.0.0.1:5050", deliverBy: deliverBy, maxAttempts: 7),
            Message.Create(data: largePayload, queue: "q-ütf8", destinationUri: "lq.tcp://127.0.0.1:5050"),
            Message.Create(data: [9, 8, 7], queue: "q-ütf8", destinationUri: "lq.tcp://127.0.0.1:5050", headers: new Dictionary<string, string> { ["k1"] = "v1", ["k2"] = "v2" })
        };

        store.StoreOutgoing(messages.AsSpan());

        var stored = store.PersistedOutgoing().ToList();
        stored.Count.ShouldBe(messages.Length);

        for (var i = 0; i < messages.Length; i++)
        {
            stored[i].Id.ShouldBe(messages[i].Id);
            stored[i].Queue.Span.SequenceEqual(messages[i].Queue.Span).ShouldBeTrue();
            stored[i].DestinationUri.Span.SequenceEqual(messages[i].DestinationUri.Span).ShouldBeTrue();
            stored[i].SubQueue.Span.SequenceEqual(messages[i].SubQueue.Span).ShouldBeTrue();
            stored[i].Data.Span.SequenceEqual(messages[i].Data.Span).ShouldBeTrue();
            stored[i].MaxAttempts.ShouldBe(messages[i].MaxAttempts);
        }

        stored[4].GetHeadersDictionary()["k1"].ShouldBe("v1");
        stored[4].GetHeadersDictionary()["k2"].ShouldBe("v2");
    }

    public async Task generation_guarded_truncate_clears_drained_queue_and_preserves_concurrent_arrivals()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var queue = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .BuildAndStartQueue("test");

        // Case 1: Draining full batch (>= 32 msgs) with no concurrent writes triggers O(1) truncate path cleanly
        var batch1 = Enumerable.Range(0, 64)
            .Select(i => Message.Create(data: BitConverter.GetBytes(i), queue: "test"))
            .ToArray();
        queue.Store.StoreIncoming(batch1);

        await foreach (var batch in queue.ReceiveBatch("test", maxBatchSize: 128, cancellationToken: cts.Token))
        {
            batch.Count.ShouldBe(64);
            batch.SuccessfullyReceivedAll();
            batch.CommitChanges();
            break;
        }
        queue.Store.PersistedIncoming("test").Any().ShouldBeFalse();

        // Case 2: A new message arrives AFTER ReadIncomingBatch and BEFORE CommitChanges;
        // write generation changes so truncate is skipped and the newly arrived message MUST be preserved!
        var batch2 = Enumerable.Range(100, 64)
            .Select(i => Message.Create(data: BitConverter.GetBytes(i), queue: "test"))
            .ToArray();
        queue.Store.StoreIncoming(batch2);

        var lateArrival = Message.Create(data: BitConverter.GetBytes(9999), queue: "test");
        await foreach (var batch in queue.ReceiveBatch("test", maxBatchSize: 128, cancellationToken: cts.Token))
        {
            batch.Count.ShouldBe(64);
            // Concurrent arrival while consumer is processing the batch
            queue.Enqueue(lateArrival);
            batch.SuccessfullyReceivedAll();
            batch.CommitChanges();
            break;
        }

        var remaining = queue.Store.PersistedIncoming("test").ToList();
        remaining.Count.ShouldBe(1);
        remaining[0].Id.ShouldBe(lateArrival.Id);
    }

    public async Task pooled_group_commit_handles_heavy_concurrent_single_sends()
    {
        var serializer = new V2MessageSerializer();
        using var env = LightningEnvironment();
        using var store = new LmdbMessageStore(env, serializer);

        const int threads = 8;
        const int perThread = 100;
        var tasks = Enumerable.Range(0, threads).Select(t => Task.Run(() =>
        {
            for (var i = 0; i < perThread; i++)
            {
                store.StoreOutgoing(Message.Create(
                    data: BitConverter.GetBytes(t * 1000 + i),
                    queue: "receiver",
                    destinationUri: "lq.tcp://127.0.0.1:5050"));
            }
        })).ToArray();

        await Task.WhenAll(tasks);

        store.PersistedOutgoing().Count().ShouldBe(threads * perThread);
    }

    public async Task concurrent_successfully_received_group_commit_deletes_all_messages()
    {
        var serializer = new V2MessageSerializer();
        using var env = LightningEnvironment();
        using var store = new LmdbMessageStore(env, serializer);
        store.CreateQueue("work");

        const int threads = 6;
        const int perThread = 80;
        var allMessages = Enumerable.Range(0, threads * perThread)
            .Select(i => Message.Create(data: BitConverter.GetBytes(i), queue: "work"))
            .ToArray();
        store.StoreIncoming(allMessages);

        var tasks = Enumerable.Range(0, threads).Select(t => Task.Run(() =>
        {
            var start = t * perThread;
            for (var i = 0; i < perThread; i++)
                store.SuccessfullyReceived(allMessages[start + i]);
        })).ToArray();

        await Task.WhenAll(tasks);

        store.PersistedIncoming("work").Any().ShouldBeFalse();
    }

    public void outgoing_generation_guarded_truncate_clears_and_preserves_concurrent_sends()
    {
        var serializer = new V2MessageSerializer();
        using var env = LightningEnvironment();
        using var store = new LmdbMessageStore(env, serializer);

        // Case 1: Clean drain with matching generation triggers O(1) mdb_drop
        var batch1 = Enumerable.Range(0, 64)
            .Select(i => Message.Create(data: BitConverter.GetBytes(i), queue: "r", destinationUri: "lq.tcp://127.0.0.1:5050"))
            .ToArray();
        store.StoreOutgoing(batch1.AsSpan());

        var gen1 = store.CaptureOutgoingWriteGeneration();
        var flatIds1 = new byte[batch1.Length * 16];
        for (var i = 0; i < batch1.Length; i++)
            batch1[i].Id.MessageIdentifier.TryWriteBytes(flatIds1.AsSpan(i * 16, 16));

        store.SuccessfullySentByFlatIdsFast(flatIds1, batch1.Length, gen1);
        store.PersistedOutgoing().Any().ShouldBeFalse();

        // Case 2: Concurrent StoreOutgoing bumps generation so newly sent message is preserved!
        var batch2 = Enumerable.Range(100, 64)
            .Select(i => Message.Create(data: BitConverter.GetBytes(i), queue: "r", destinationUri: "lq.tcp://127.0.0.1:5050"))
            .ToArray();
        store.StoreOutgoing(batch2.AsSpan());

        var gen2 = store.CaptureOutgoingWriteGeneration();
        var flatIds2 = new byte[batch2.Length * 16];
        for (var i = 0; i < batch2.Length; i++)
            batch2[i].Id.MessageIdentifier.TryWriteBytes(flatIds2.AsSpan(i * 16, 16));

        var lateSend = Message.Create(data: BitConverter.GetBytes(9999), queue: "r", destinationUri: "lq.tcp://127.0.0.1:5050");
        store.StoreOutgoing(lateSend);

        store.SuccessfullySentByFlatIdsFast(flatIds2, batch2.Length, gen2);
        var remaining = store.PersistedOutgoing().ToList();
        remaining.Count.ShouldBe(1);
        remaining[0].Id.ShouldBe(lateSend.Id);
    }

    public async Task message_id_generate_random_is_globally_unique_and_per_thread_ascending()
    {
        const int threads = 8;
        const int perThread = 5000;
        var results = new Guid[threads][];

        var tasks = Enumerable.Range(0, threads).Select(t => Task.Run(() =>
        {
            var ids = new Guid[perThread];
            Span<byte> prev = stackalloc byte[16];
            Span<byte> curr = stackalloc byte[16];
            for (var i = 0; i < perThread; i++)
            {
                var id = MessageId.GenerateRandom().MessageIdentifier;
                ids[i] = id;
                id.TryWriteBytes(curr);
                if (i > 0)
                {
                    // Timestamp-first COMB bytes must sort strictly ascending per thread for MDB_APPEND
                    curr.SequenceCompareTo(prev).ShouldBeGreaterThan(0);
                }
                curr.CopyTo(prev);
            }
            results[t] = ids;
        })).ToArray();

        await Task.WhenAll(tasks);

        var allUnique = new HashSet<Guid>(threads * perThread);
        foreach (var arr in results)
            foreach (var g in arr)
                allUnique.Add(g).ShouldBeTrue();

        allUnique.Count.ShouldBe(threads * perThread);
    }

    public async Task chunked_v2_storage_supports_get_move_partial_delete_and_small_batch_split()
    {
        using var sender = NewQueue("sender");
        using var receiver = NewQueue("receiver");
        receiver.CreateQueue("moved");

        const int total = 600;
        var messages = Enumerable.Range(0, total)
            .Select(i => Message.Create(
                data: BitConverter.GetBytes(i),
                queue: "receiver",
                destinationUri: $"lq.tcp://localhost:{receiver.Endpoint.Port}"))
            .ToArray();

        sender.Send(messages.AsSpan());

        // Wait until all 600 messages arrive on receiver (stored as V2 batch chunks)
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (receiver.Store.PersistedIncoming("receiver").Count() < total && DateTime.UtcNow < deadline)
            await Task.Delay(20);

        receiver.Store.PersistedIncoming("receiver").Count().ShouldBe(total);

        // 1. Point lookup (GetMessage) on first, interior, and last message inside chunks
        var firstLookup = receiver.Store.GetMessage("receiver", messages[0].Id);
        firstLookup.ShouldNotBeNull();
        BitConverter.ToInt32(firstLookup.Value.Data.Span).ShouldBe(0);

        var midLookup = receiver.Store.GetMessage("receiver", messages[250].Id);
        midLookup.ShouldNotBeNull();
        BitConverter.ToInt32(midLookup.Value.Data.Span).ShouldBe(250);

        var lastLookup = receiver.Store.GetMessage("receiver", messages[total - 1].Id);
        lastLookup.ShouldNotBeNull();
        BitConverter.ToInt32(lastLookup.Value.Data.Span).ShouldBe(total - 1);

        // 2. MoveToQueue on first message of chunk and an interior message without losing siblings
        receiver.MoveToQueue("moved", messages[0]);
        receiver.MoveToQueue("moved", messages[250]);
        receiver.Store.PersistedIncoming("moved").Count().ShouldBe(2);
        receiver.Store.PersistedIncoming("receiver").Count().ShouldBe(total - 2);

        // 3. ReceiveBatch with maxBatchSize smaller than 512-msg chunk triggers lazy split cleanly,
        //    and partial acknowledgement deletes ONLY the explicitly acked items!
        using var partialCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await foreach (var batch in receiver.ReceiveBatch("receiver", maxBatchSize: 64, pollIntervalInMilliseconds: 20, cancellationToken: partialCts.Token))
        {
            batch.Count.ShouldBe(64);
            batch.SuccessfullyReceived(0);
            batch.SuccessfullyReceived(5);
            batch.CommitChanges();
            break;
        }
        receiver.Store.PersistedIncoming("receiver").Count().ShouldBe(total - 4);

        // 4. Drain all remaining 596 messages via single-message Receive() (verifies split-on-demand + individual ack)
        var seen = new HashSet<int>();
        using var drainCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await foreach (var ctx in receiver.Receive("receiver", pollIntervalInMilliseconds: 20, cancellationToken: drainCts.Token))
        {
            seen.Add(BitConverter.ToInt32(ctx.Message.Data.Span)).ShouldBeTrue();
            ctx.QueueContext.SuccessfullyReceived();
            ctx.QueueContext.CommitChanges();
            if (seen.Count == total - 4)
                break;
        }

        seen.Count.ShouldBe(total - 4);
        receiver.Store.PersistedIncoming("receiver").Any().ShouldBeFalse();
        var outDrainDeadline = DateTime.UtcNow.AddSeconds(5);
        while (sender.Store.PersistedOutgoing().Any() && DateTime.UtcNow < outDrainDeadline)
            await Task.Delay(20);
        sender.Store.PersistedOutgoing().Any().ShouldBeFalse();
    }

    public void chunked_v2_outgoing_failed_to_send_splits_and_removes_expired_or_exhausted()
    {
        var serializer = new V2MessageSerializer();
        using var env = LightningEnvironment();
        using var store = new LmdbMessageStore(env, serializer);

        var messages = Enumerable.Range(0, 10)
            .Select(i => Message.Create(
                data: BitConverter.GetBytes(i),
                queue: "r",
                destinationUri: "lq.tcp://127.0.0.1:5050",
                maxAttempts: 2))
            .ToArray();

        store.StoreOutgoing(messages.AsSpan());
        store.PersistedOutgoing().Count().ShouldBe(10);

        // Fail the chunk's first message (index 0) and an interior message (index 5) past MaxAttempts
        var exhausted0 = messages[0].WithSentAttempts(2);
        var exhausted5 = messages[5].WithSentAttempts(2);
        store.FailedToSend(messages: [exhausted0, exhausted5]);

        var remaining = store.PersistedOutgoing().Select(m => BitConverter.ToInt32(m.Data.Span)).OrderBy(x => x).ToArray();
        remaining.ShouldBe([1, 2, 3, 4, 6, 7, 8, 9]);
    }

    public async Task zero_copy_try_process_batch_and_process_batches_async_verify_data_and_ack()
    {
        using var sender = NewQueue("zc_sender");
        using var receiver = NewQueue("zc_receiver");

        const int total = 2000;
        var messages = Enumerable.Range(0, total)
            .Select(i => Message.Create(
                data: BitConverter.GetBytes(i),
                queue: "zc_receiver",
                destinationUri: $"lq.tcp://localhost:{receiver.Endpoint.Port}"))
            .ToArray();

        sender.Send(messages.AsSpan());

        // Wait for at least one batch to arrive, inspect with TryProcessBatch WITHOUT acking first
        var deadline = DateTime.UtcNow.AddSeconds(10);
        var inspectedCount = 0;
        Message? materializedSample = null;
        while (inspectedCount == 0 && DateTime.UtcNow < deadline)
        {
            inspectedCount = receiver.TryProcessBatch("zc_receiver", batch =>
            {
                batch.Count.ShouldBeGreaterThan(0);
                var first = batch[0];
                System.Text.Encoding.UTF8.GetString(first.QueueUtf8).ShouldBe("zc_receiver");
                first.DataLength.ShouldBe(4);
                materializedSample = first.ToMessage();
                // Intentionally do NOT call SuccessfullyReceivedAll()
            }, maxBatchSize: 256);

            if (inspectedCount == 0)
                await Task.Delay(15);
        }

        inspectedCount.ShouldBeGreaterThan(0);
        materializedSample.ShouldNotBeNull();

        // Now consume all 2,000 messages via ProcessBatchesAsync with zero-copy MessageBatchView
        var receivedValues = new HashSet<int>(total);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await receiver.ProcessBatchesAsync("zc_receiver", batch =>
        {
            for (var i = 0; i < batch.Count; i++)
            {
                var view = batch[i];
                var val = BitConverter.ToInt32(view.Data);
                receivedValues.Add(val);
            }
            batch.SuccessfullyReceivedAll();
            return receivedValues.Count < total;
        }, maxBatchSize: 512, pollIntervalInMilliseconds: 10, cancellationToken: cts.Token);

        receivedValues.Count.ShouldBe(total);
        receiver.Store.PersistedIncoming("zc_receiver").Any().ShouldBeFalse();
        var outDrainDeadline = DateTime.UtcNow.AddSeconds(5);
        while (sender.Store.PersistedOutgoing().Any() && DateTime.UtcNow < outDrainDeadline)
            await Task.Delay(20);
        sender.Store.PersistedOutgoing().Any().ShouldBeFalse();
    }

    public async Task pipelined_multi_destination_fan_out_delivers_all_messages_concurrently()
    {
        using var sender = NewQueue("fanout_sender");
        using var r0 = NewQueue("fanout_receiver");
        using var r1 = NewQueue("fanout_receiver");
        using var r2 = NewQueue("fanout_receiver");
        using var r3 = NewQueue("fanout_receiver");
        var receivers = new[] { r0, r1, r2, r3 };

        const int perReceiver = 1500;
        const int burst = 250;
        var destUris = receivers.Select(r => $"lq.tcp://localhost:{r.Endpoint.Port}").ToArray();

        // Interleave 250-message bursts across all 4 destinations so outgoing queue contains mixed routes
        for (var round = 0; round < perReceiver / burst; round++)
        {
            for (var d = 0; d < receivers.Length; d++)
            {
                var batch = new Message[burst];
                for (var i = 0; i < burst; i++)
                {
                    var seq = round * burst + i;
                    batch[i] = Message.Create(
                        data: BitConverter.GetBytes(d * 100_000 + seq),
                        queue: "fanout_receiver",
                        destinationUri: destUris[d]);
                }
                sender.Send(batch.AsSpan());
            }
        }

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var receiveTasks = receivers.Select((rec, d) => Task.Run(async () =>
        {
            var seen = new HashSet<int>(perReceiver);
            await rec.ProcessBatchesAsync("fanout_receiver", batch =>
            {
                for (var i = 0; i < batch.Count; i++)
                    seen.Add(BitConverter.ToInt32(batch[i].Data));
                batch.SuccessfullyReceivedAll();
                return seen.Count < perReceiver;
            }, maxBatchSize: 512, pollIntervalInMilliseconds: 10, cancellationToken: cts.Token);
            seen.Count.ShouldBe(perReceiver);
            seen.All(v => v / 100_000 == d).ShouldBeTrue();
        }, cts.Token)).ToArray();

        await Task.WhenAll(receiveTasks);

        // Verify outgoing store drained completely
        var drainDeadline = DateTime.UtcNow.AddSeconds(5);
        while (sender.Store.PersistedOutgoing().Any() && DateTime.UtcNow < drainDeadline)
            await Task.Delay(20);
        sender.Store.PersistedOutgoing().Any().ShouldBeFalse();
    }

    public async Task unified_coalescer_handles_concurrent_mixed_writes_and_isolates_errors()
    {
        var serializer = new V2MessageSerializer();
        using var env = LightningEnvironment();
        using var store = new LmdbMessageStore(env, serializer);
        store.CreateQueue("good");

        // Pre-populate 100 messages to delete concurrently while new frames & outgoing messages are written
        var toDelete = Enumerable.Range(0, 100)
            .Select(i => Message.Create(data: BitConverter.GetBytes(i), queue: "good"))
            .ToArray();
        store.StoreIncoming(toDelete);

        // Build one valid V2 raw frame and one invalid V2 raw frame targeting a missing queue
        static RawV2FrameSlice MakeFrame(string queueName, int count, int startVal)
        {
            var msgs = Enumerable.Range(startVal, count)
                .Select(i => Message.Create(data: BitConverter.GetBytes(i), queue: queueName))
                .ToArray();
            var totalBytes = msgs.Sum(m => V2MessageSerializer.GetSerializedSize(in m));
            var buf = new byte[totalBytes];
            var pos = 0;
            for (var i = 0; i < msgs.Length; i++)
                pos += V2MessageSerializer.WriteMessage(buf.AsSpan(pos), in msgs[i]);
            return new RawV2FrameSlice(buf, 0, totalBytes, count, allSameQueue: true);
        }

        var goodFrames = Enumerable.Range(0, 8).Select(i => MakeFrame("good", 20, 1000 + i * 100)).ToArray();
        var badFrame = MakeFrame("does-not-exist", 2, 9999);
        var badThrew = 0;

        var tasks = new List<Task>();
        // Concurrent incoming frame writes (valid)
        for (var i = 0; i < goodFrames.Length; i++)
        {
            var frame = goodFrames[i];
            tasks.Add(Task.Run(() => store.StoreRawIncomingV2Frames([frame], serializer)));
        }
        // Concurrent incoming frame write targeting non-existent queue (must throw ONLY for itself!)
        tasks.Add(Task.Run(() =>
        {
            try
            {
                store.StoreRawIncomingV2Frames([badFrame], serializer);
            }
            catch (QueueDoesNotExistException)
            {
                Interlocked.Increment(ref badThrew);
            }
        }));
        // Concurrent individual deletes of pre-populated messages
        tasks.Add(Task.Run(() =>
        {
            for (var i = 0; i < toDelete.Length; i++)
                store.SuccessfullyReceived(toDelete[i]);
        }));
        // Concurrent outgoing single-message sends
        for (var t = 0; t < 4; t++)
        {
            var tid = t;
            tasks.Add(Task.Run(() =>
            {
                for (var i = 0; i < 25; i++)
                    store.StoreOutgoing(Message.Create(data: BitConverter.GetBytes(tid * 100 + i), queue: "good", destinationUri: "lq.tcp://127.0.0.1:5050"));
            }));
        }

        await Task.WhenAll(tasks);

        badThrew.ShouldBe(1);
        store.PersistedIncoming("good").Count().ShouldBe(goodFrames.Length * 20);
        store.PersistedOutgoing().Count().ShouldBe(100);
    }

    public async Task strict_acid_default_multi_producer_e2e_preserves_zero_message_loss()
    {
        using var sender = NewStrictAcidQueue("acid_sender");
        using var receiver = NewStrictAcidQueue("acid_receiver");

        const int producers = 12;
        const int perProducer = 50;
        const int total = producers * perProducer;
        var dest = $"lq.tcp://localhost:{receiver.Endpoint.Port}";

        var perP = new Message[producers][];
        var expected = new HashSet<Guid>(total);
        for (var p = 0; p < producers; p++)
        {
            perP[p] = new Message[perProducer];
            for (var i = 0; i < perProducer; i++)
            {
                perP[p][i] = Message.Create(
                    data: BitConverter.GetBytes(p * 1000 + i),
                    queue: "acid_receiver",
                    destinationUri: dest);
                expected.Add(perP[p][i].Id.MessageIdentifier);
            }
        }

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var recvTask = Task.Run(() => receiver.ProcessBatchesAsync("acid_receiver", batch =>
        {
            for (var i = 0; i < batch.Count; i++)
                expected.Remove(batch[i].Id.MessageIdentifier);
            batch.SuccessfullyReceivedAll();
            return expected.Count > 0;
        }, maxBatchSize: 512, pollIntervalInMilliseconds: 10, cancellationToken: cts.Token), cts.Token);

        using var barrier = new Barrier(producers);
        var threads = new Thread[producers];
        for (var p = 0; p < producers; p++)
        {
            var msgs = perP[p];
            threads[p] = new Thread(() =>
            {
                barrier.SignalAndWait();
                for (var i = 0; i < msgs.Length; i++)
                    sender.Send(msgs[i]);
            });
            threads[p].Start();
        }
        foreach (var t in threads) t.Join();

        await recvTask;
        expected.Count.ShouldBe(0);
        receiver.Store.PersistedIncoming("acid_receiver").Any().ShouldBeFalse();

        var dl = DateTime.UtcNow.AddSeconds(5);
        while (sender.Store.PersistedOutgoing().Any() && DateTime.UtcNow < dl)
            await Task.Delay(20);
        sender.Store.PersistedOutgoing().Any().ShouldBeFalse();
    }

    public async Task send_async_and_successfully_received_async_coalesce_concurrent_callers_with_zero_loss()
    {
        using var sender = NewStrictAcidQueue("async_sender");
        using var receiver = NewStrictAcidQueue("async_receiver");
        var dest = $"lq.tcp://localhost:{receiver.Endpoint.Port}";

        const int singleCallers = 200;
        const int msgsPerCaller = 10;
        const int batchCallers = 10;
        const int msgsPerBatch = 20;
        const int total = singleCallers * msgsPerCaller + batchCallers * msgsPerBatch;

        var expected = new System.Collections.Concurrent.ConcurrentDictionary<Guid, byte>();
        var singleSets = new Message[singleCallers][];
        for (var c = 0; c < singleCallers; c++)
        {
            singleSets[c] = new Message[msgsPerCaller];
            for (var i = 0; i < msgsPerCaller; i++)
            {
                var m = Message.Create(data: BitConverter.GetBytes(c * 100 + i), queue: "async_receiver", destinationUri: dest);
                singleSets[c][i] = m;
                expected.TryAdd(m.Id.MessageIdentifier, 0);
            }
        }

        var batchSets = new Message[batchCallers][];
        for (var b = 0; b < batchCallers; b++)
        {
            batchSets[b] = new Message[msgsPerBatch];
            for (var i = 0; i < msgsPerBatch; i++)
            {
                var m = Message.Create(data: BitConverter.GetBytes(100_000 + b * 100 + i), queue: "async_receiver", destinationUri: dest);
                batchSets[b][i] = m;
                expected.TryAdd(m.Id.MessageIdentifier, 0);
            }
        }

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        // Receive using single-message Receive() + async non-blocking SuccessfullyReceivedAsync()
        var receivedCount = 0;
        var ackTasks = new List<Task>(total);
        var recvTask = Task.Run(async () =>
        {
            await foreach (var ctx in receiver.Receive("async_receiver", pollIntervalInMilliseconds: 10, cancellationToken: cts.Token))
            {
                if (expected.TryRemove(ctx.Message.Id.MessageIdentifier, out _))
                {
                    ackTasks.Add(ctx.SuccessfullyReceivedAsync(cts.Token).AsTask());
                    if (Interlocked.Increment(ref receivedCount) == total)
                        break;
                }
            }
            await Task.WhenAll(ackTasks);
        }, cts.Token);

        // Fire 200 concurrent async single-send tasks + 10 concurrent async batch-send tasks simultaneously!
        var sendTasks = new List<Task>(singleCallers + batchCallers);
        for (var c = 0; c < singleCallers; c++)
        {
            var msgs = singleSets[c];
            sendTasks.Add(Task.Run(async () =>
            {
                for (var i = 0; i < msgs.Length; i++)
                    await sender.SendAsync(msgs[i], cts.Token);
            }, cts.Token));
        }
        for (var b = 0; b < batchCallers; b++)
        {
            var batch = batchSets[b];
            sendTasks.Add(sender.SendAsync(batch.AsMemory(), cts.Token).AsTask());
        }

        await Task.WhenAll(sendTasks);
        await recvTask;

        expected.IsEmpty.ShouldBeTrue();
        receiver.Store.PersistedIncoming("async_receiver").Any().ShouldBeFalse();
        var dl = DateTime.UtcNow.AddSeconds(5);
        while (sender.Store.PersistedOutgoing().Any() && DateTime.UtcNow < dl)
            await Task.Delay(20);
        sender.Store.PersistedOutgoing().Any().ShouldBeFalse();
    }

    public async Task store_outgoing_span_coalesces_safely_with_concurrent_writes()
    {
        var serializer = new V2MessageSerializer();
        using var env = LightningEnvironment();
        using var store = new LmdbMessageStore(env, serializer);

        var prePop = Enumerable.Range(0, 64)
            .Select(i => Message.Create(data: BitConverter.GetBytes(i), queue: "r", destinationUri: "lq.tcp://127.0.0.1:5050"))
            .ToArray();
        store.StoreOutgoing(prePop.AsSpan());
        var preKey = new byte[16];
        prePop[0].Id.MessageIdentifier.TryWriteBytes(preKey);

        var tasks = new List<Task>();
        // 8 concurrent batch StoreOutgoing(ReadOnlySpan<Message>) writers
        for (var t = 0; t < 8; t++)
        {
            var tid = t;
            tasks.Add(Task.Run(() =>
            {
                for (var b = 0; b < 5; b++)
                {
                    var batch = Enumerable.Range(0, 20)
                        .Select(i => Message.Create(data: BitConverter.GetBytes(tid * 1000 + b * 20 + i), queue: "r", destinationUri: "lq.tcp://127.0.0.1:5050"))
                        .ToArray();
                    store.StoreOutgoing(batch.AsSpan());
                }
            }));
        }
        // Concurrent single-message writers + delete of the pre-populated chunk
        tasks.Add(Task.Run(() =>
        {
            for (var i = 0; i < 40; i++)
                store.StoreOutgoing(Message.Create(data: BitConverter.GetBytes(90_000 + i), queue: "r", destinationUri: "lq.tcp://127.0.0.1:5050"));
        }));
        tasks.Add(Task.Run(() => store.SuccessfullySentByFlatIds(preKey, 1)));

        await Task.WhenAll(tasks);

        store.PersistedOutgoing().Count().ShouldBe(8 * 5 * 20 + 40);
    }

    public async Task dispose_during_concurrent_send_async_never_hangs_callers()
    {
        var serializer = new V2MessageSerializer();
        for (var round = 0; round < 10; round++)
        {
            using var env = LightningEnvironment();
            var store = new LmdbMessageStore(env, serializer);

            using var startGate = new ManualResetEventSlim(false);
            var tasks = new Task[64];
            for (var i = 0; i < tasks.Length; i++)
            {
                var idx = i;
                tasks[i] = Task.Run(async () =>
                {
                    startGate.Wait();
                    var msg = Message.Create(
                        data: BitConverter.GetBytes(idx),
                        queue: "r",
                        destinationUri: "lq.tcp://127.0.0.1:5050");
                    try
                    {
                        await store.StoreOutgoingAsync(msg);
                    }
                    catch (ObjectDisposedException)
                    {
                        // Expected when Dispose wins the race
                    }
                });
            }

            var disposeTask = Task.Run(() =>
            {
                startGate.Wait();
                Thread.Yield();
                store.Dispose();
            });

            startGate.Set();

            // Must complete promptly — never hang awaiting an orphaned TaskCompletionSource
            await Task.WhenAll(tasks.Append(disposeTask)).WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    public async Task receive_resets_cursor_after_full_ack_so_same_key_redelivery_is_not_skipped()
    {
        using var receiver = NewQueue("redeliver_recv");
        var lmdb = (LmdbMessageStore)receiver.Store;
        var serializer = new V2MessageSerializer();

        // Build a 2-message raw V2 frame keyed by K_A (m1.Id)
        var m1 = Message.Create(data: BitConverter.GetBytes(1), queue: "redeliver_recv", destinationUri: "lq.tcp://127.0.0.1:5050");
        var m2 = Message.Create(data: BitConverter.GetBytes(2), queue: "redeliver_recv", destinationUri: "lq.tcp://127.0.0.1:5050");
        var m3 = Message.Create(data: BitConverter.GetBytes(3), queue: "redeliver_recv", destinationUri: "lq.tcp://127.0.0.1:5050");

        static void StoreFrame(LmdbMessageStore store, V2MessageSerializer ser, params Message[] msgs)
        {
            var buf = new byte[4096];
            var pos = 0;
            foreach (var m in msgs)
                pos += V2MessageSerializer.WriteMessage(buf.AsSpan(pos), in m);
            var slice = new RawV2FrameSlice(buf, 0, pos, msgs.Length, allSameQueue: true);
            store.StoreRawIncomingV2Frames([slice], ser);
        }

        StoreFrame(lmdb, serializer, m1, m2);

        var received = new List<int>();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        await foreach (var ctx in receiver.Receive("redeliver_recv", pollIntervalInMilliseconds: 10, cancellationToken: cts.Token))
        {
            var val = BitConverter.ToInt32(ctx.Message.Data.Span);
            received.Add(val);
            ctx.QueueContext.SuccessfullyReceived();
            ctx.QueueContext.CommitChanges();

            if (received.Count == 2)
            {
                // Simulate crash redelivery: same head key K_A (m1) coalesced with new message m3 into one chunk!
                StoreFrame(lmdb, serializer, m1, m3);
                receiver.NotifyIncoming("redeliver_recv");
            }
            else if (received.Count == 4)
            {
                break;
            }
        }

        received.ShouldBe([1, 2, 1, 3]);
        receiver.Store.PersistedIncoming("redeliver_recv").Any().ShouldBeFalse();
    }
}
