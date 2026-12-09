using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using LightningQueues.Net.Protocol.V2;
using LightningQueues.Net.Security;
using LightningQueues.Serialization.V2;
using LightningQueues.Storage.LMDB;
using Shouldly;

namespace LightningQueues.Tests.Net.Protocol.V2;

public class ProtocolV2Tests : TestBase
{
    public async Task pipelined_multi_batch_delivery_over_v2()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var receiver = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .BuildAndStartQueue("receiver");

        using var sender = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .WithSenderBatchSize(100)
            .WithMaxInFlightBatches(4)
            .BuildAndStartQueue("sender");

        const int totalMessages = 600;
        var dest = $"lq.tcp://localhost:{receiver.Endpoint.Port}";
        var messages = new Message[totalMessages];
        var expectedIds = new HashSet<Guid>(totalMessages);

        for (var i = 0; i < totalMessages; i++)
        {
            messages[i] = Message.Create(
                data: BitConverter.GetBytes(i),
                queue: "receiver",
                destinationUri: dest
            );
            expectedIds.Add(messages[i].Id.MessageIdentifier);
        }

        sender.Send(messages.AsSpan());

        var received = 0;
        await foreach (var batch in receiver.ReceiveBatch("receiver", maxBatchSize: 128, cancellationToken: cts.Token))
        {
            foreach (var msg in batch.Messages.Span)
            {
                expectedIds.Remove(msg.Id.MessageIdentifier).ShouldBeTrue();
                received++;
            }
            batch.SuccessfullyReceivedAll();
            batch.CommitChanges();

            if (received == totalMessages)
                break;
        }

        expectedIds.Count.ShouldBe(0);
        await DeterministicDelay(100, cts.Token);
        sender.Store.PersistedOutgoing().Any().ShouldBeFalse();
    }

    public async Task large_single_batch_over_256_messages_succeeds()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var receiver = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .BuildAndStartQueue("receiver");

        using var sender = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .WithSenderBatchSize(500)
            .BuildAndStartQueue("sender");

        const int count = 400;
        var dest = $"lq.tcp://localhost:{receiver.Endpoint.Port}";
        var messages = Enumerable.Range(0, count)
            .Select(i => Message.Create(data: BitConverter.GetBytes(i), queue: "receiver", destinationUri: dest))
            .ToArray();

        sender.Send(messages.AsSpan());

        var receivedCount = 0;
        await foreach (var ctx in receiver.Receive("receiver", cancellationToken: cts.Token))
        {
            ctx.QueueContext.SuccessfullyReceived();
            ctx.QueueContext.CommitChanges();
            if (++receivedCount == count)
                break;
        }

        receivedCount.ShouldBe(count);
    }

    public async Task v2_rejects_invalid_frame_magic()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        var serializer = new V2MessageSerializer();
        using var env = LightningEnvironment();
        using var store = new LmdbMessageStore(env, serializer);
        store.CreateQueue("test");

        var protocol = new ReceivingProtocol(store, NoSecurity.Instance, serializer, new Uri("lq.tcp://localhost"), new Logging.RecordingLogger(Console));
        var badFrame = new byte[ConstantsV2.FrameHeaderSize];
        badFrame[0] = 0xDE;
        badFrame[1] = 0xAD;

        using var ms = new MemoryStream(badFrame);
        await Should.ThrowAsync<ProtocolViolationException>(async () =>
            await protocol.ReceiveMessagesAsync(ms, cts.Token));
    }

    public async Task v2_tls_persistent_multi_batch_delivery()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var queue = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .WithSelfSignedCertificateSecurity()
            .WithSenderBatchSize(50)
            .BuildAndStartQueue("test");

        const int count = 150;
        var dest = $"lq.tcp://localhost:{queue.Endpoint.Port}";
        var messages = Enumerable.Range(0, count)
            .Select(i => Message.Create(data: BitConverter.GetBytes(i), queue: "test", destinationUri: dest))
            .ToArray();

        queue.Send(messages.AsSpan());

        var receivedCount = 0;
        await foreach (var batch in queue.ReceiveBatch("test", maxBatchSize: 64, cancellationToken: cts.Token))
        {
            receivedCount += batch.Count;
            batch.SuccessfullyReceivedAll();
            batch.CommitChanges();
            if (receivedCount == count)
                break;
        }

        receivedCount.ShouldBe(count);
    }
}
