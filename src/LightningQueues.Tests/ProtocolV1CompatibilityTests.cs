using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Shouldly;

namespace LightningQueues.Tests;

public class ProtocolV1CompatibilityTests : TestBase
{
    public async Task v1_protocol_can_be_configured_explicitly_and_delivers_large_batches()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var receiver = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .UseProtocolV1()
            .BuildAndStartQueue("receiver");

        using var sender = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .UseProtocolV1()
            .WithSenderBatchSize(400)
            .BuildAndStartQueue("sender");

        const int count = 350; // > 256 to verify dynamic RawMessageInfo pooling in V1
        var dest = $"lq.tcp://localhost:{receiver.Endpoint.Port}";
        var messages = Enumerable.Range(0, count)
            .Select(i => Message.Create(data: BitConverter.GetBytes(i), queue: "receiver", destinationUri: dest))
            .ToArray();

        sender.Send(messages.AsSpan());

        var received = 0;
        await foreach (var ctx in receiver.Receive("receiver", cancellationToken: cts.Token))
        {
            ctx.QueueContext.SuccessfullyReceived();
            ctx.QueueContext.CommitChanges();
            if (++received == count)
                break;
        }

        received.ShouldBe(count);
    }

    public async Task v1_protocol_works_over_tls()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var queue = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .UseProtocolV1()
            .WithSelfSignedCertificateSecurity()
            .BuildAndStartQueue("test");

        var dest = $"lq.tcp://localhost:{queue.Endpoint.Port}";
        queue.Send(Message.Create(data: "v1-tls"u8.ToArray(), queue: "test", destinationUri: dest));

        var received = await queue.Receive("test", cancellationToken: cts.Token).FirstAsync(cts.Token);
        received.QueueContext.SuccessfullyReceived();
        received.QueueContext.CommitChanges();
        System.Text.Encoding.UTF8.GetString(received.Message.DataArray!).ShouldBe("v1-tls");
    }
}
