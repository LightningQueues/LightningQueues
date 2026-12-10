using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using LightningQueues.Serialization;
using LightningQueues.Serialization.V2;
using LightningQueues.Storage.LMDB;
using Shouldly;

namespace LightningQueues.Tests;

public class ApiErgonomicsAndReliabilityTests : TestBase
{
    public void fixed_headers_overflows_beyond_four_entries_and_preserves_sent_attempts_in_v1_and_v2()
    {
        var inputHeaders = new Dictionary<string, string>
        {
            ["h1"] = "v1",
            ["h2"] = "v2",
            ["h3"] = "v3",
            ["h4"] = "v4",
            ["h5"] = "v5",
            ["h6"] = "v6"
        };

        var payload = "overflow-payload"u8.ToArray().AsMemory();
        var msg = Message.Create(
            data: payload,
            queue: "orders",
            destinationUri: "lq.tcp://127.0.0.1:5050",
            maxAttempts: 3,
            headers: inputHeaders);

        msg.Headers.Count.ShouldBe(6);
        msg.TryGetHeader("h1", out var h1).ShouldBeTrue();
        h1.ShouldBe("v1");
        msg.TryGetHeader("h6", out var h6).ShouldBeTrue();
        h6.ShouldBe("v6");
        msg.TryGetHeader("missing", out _).ShouldBeFalse();

        // Increment SentAttempts even when 6 user headers already exist (previously silently dropped!)
        var retried = msg.WithSentAttempts(3).WithHeader("h7", "v7");
        retried.SentAttempts.ShouldBe(3);
        retried.TryGetHeader("h7", out var h7).ShouldBeTrue();
        h7.ShouldBe("v7");

        // Round-trip through V2 serializer
        var v2 = new V2MessageSerializer();
        var decodedV2 = v2.ToMessage(v2.AsSpan(retried));
        decodedV2.SentAttempts.ShouldBe(3);
        for (var i = 1; i <= 7; i++)
        {
            decodedV2.TryGetHeader($"h{i}", out var v).ShouldBeTrue();
            v.ShouldBe($"v{i}");
        }

        // Round-trip through V1 serializer
        var v1 = new MessageSerializer();
        var decodedV1 = v1.ToMessage(v1.AsSpan(retried));
        decodedV1.SentAttempts.ShouldBe(3);
        for (var i = 1; i <= 7; i++)
        {
            decodedV1.TryGetHeader($"h{i}", out var v).ShouldBeTrue();
            v.ShouldBe($"v{i}");
        }
    }

    public void queue_send_propagates_storage_exceptions_instead_of_swallowing()
    {
        var queue = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .BuildAndStart("orders");

        // Dispose the queue so underlying LMDB store throws ObjectDisposedException
        queue.Dispose();

        var msg = Message.Create("boom"u8.ToArray().AsMemory(), "orders", "lq.tcp://127.0.0.1:5050");
        Should.Throw<ObjectDisposedException>(() => queue.Send(msg));
        Should.Throw<ObjectDisposedException>(() => queue.Send([msg]));
    }

    public async Task message_view_exposes_headers_metadata_and_foreach_enumeration_with_void_process_batches()
    {
        using var queue = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .BuildAndStart("orders");

        var deliverBy = DateTime.UtcNow.AddMinutes(5);
        var headers = new Dictionary<string, string>
        {
            ["tenant"] = "acme",
            ["trace-id"] = "abc-123",
            ["h3"] = "v3",
            ["h4"] = "v4",
            ["h5"] = "overflow-value"
        };

        var msg = Message.Create(
            data: "hello-zero-copy"u8.ToArray().AsMemory(),
            queue: "orders",
            deliverBy: deliverBy,
            maxAttempts: 7,
            headers: headers);

        await queue.EnqueueAsync(msg);
        queue.GetPendingIncomingCount("orders").ShouldBe(1);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        string? observedTenant = null;
        string? observedOverflow = null;
        int? observedMaxAttempts = null;
        DateTime? observedDeliverBy = null;
        string? observedPayload = null;

        await queue.ProcessBatchesAsync("orders", batch =>
        {
            foreach (var view in batch)
            {
                observedPayload = Encoding.UTF8.GetString(view.Data);
                observedMaxAttempts = view.MaxAttempts;
                observedDeliverBy = view.DeliverBy;

                view.TryGetHeaderUtf8("tenant"u8, out var tenantUtf8).ShouldBeTrue();
                observedTenant = Encoding.UTF8.GetString(tenantUtf8);

                view.TryGetHeader("h5", out observedOverflow).ShouldBeTrue();
                view.TryGetHeader("non-existent", out _).ShouldBeFalse();
            }

            batch.SuccessfullyReceivedAll();
            cts.Cancel();
        }, cancellationToken: cts.Token);

        observedPayload.ShouldBe("hello-zero-copy");
        observedTenant.ShouldBe("acme");
        observedOverflow.ShouldBe("overflow-value");
        observedMaxAttempts.ShouldBe(7);
        observedDeliverBy.ShouldNotBeNull();
        queue.GetPendingIncomingCount("orders").ShouldBe(0);
    }

    public async Task message_destination_drain_outgoing_and_batch_commit_changes_async_work_end_to_end()
    {
        var senderDir = TempPath();
        var receiverDir = TempPath();

        // Uses simplified StoreWithLmdb(path, durability: ...) + BuildAndStart(params ...) without LightningDB using!
        using var receiver = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(receiverDir, mapSizeBytes: 1024L * 1024 * 32, maxDatabases: 16, durability: DurabilityMode.StrictAcid)
            .BuildAndStart("q1", "q2");

        using var sender = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(senderDir, mapSizeBytes: 1024L * 1024 * 32, maxDatabases: 16, durability: DurabilityMode.StrictAcid)
            .BuildAndStart("sender");

        var dest = new MessageDestination($"lq.tcp://127.0.0.1:{receiver.Endpoint.Port}", "q1");

        const int count = 120;
        var sendTasks = new Task[count];
        for (var i = 0; i < count; i++)
        {
            var payload = BitConverter.GetBytes(i).AsMemory();
            sendTasks[i] = sender.SendAsync(dest, payload).AsTask();
        }
        await Task.WhenAll(sendTasks);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        await sender.DrainOutgoingAsync(cts.Token);
        sender.HasPendingOutgoing.ShouldBeFalse();
        sender.GetPendingOutgoingCount().ShouldBe(0);

        // Receiver must have all 120 messages; consume using ReceiveBatch + SuccessfullyReceivedAllAsync!
        var seen = new HashSet<int>(count);
        await foreach (var batch in receiver.ReceiveBatch("q1", maxBatchSize: 64, pollIntervalInMilliseconds: 10, cancellationToken: cts.Token))
        {
            foreach (var m in batch.Messages.Span)
                seen.Add(BitConverter.ToInt32(m.Data.Span));

            await batch.SuccessfullyReceivedAllAsync(cts.Token);
            if (seen.Count == count)
                break;
        }

        seen.Count.ShouldBe(count);
        receiver.GetPendingIncomingCount("q1").ShouldBe(0);
    }

    public async Task simplified_tls_configuration_delivers_messages()
    {
        using var cert = CreateTestCert();
        using var queue = new QueueConfiguration()
            .WithDefaultsForTest(Console)
            .SecureTransportWithTls(cert, serverCertificateValidation: (_, _, _, _) => true)
            .BuildAndStart("secure");

        var dest = new MessageDestination($"lq.tcp://localhost:{queue.Endpoint.Port}", "secure");
        await queue.SendAsync(dest, "tls-modern"u8.ToArray().AsMemory());

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var received = await queue.Receive("secure", cancellationToken: cts.Token).FirstAsync(cts.Token);
        await received.SuccessfullyReceivedAsync(cts.Token);

        Encoding.UTF8.GetString(received.Message.Data.Span).ShouldBe("tls-modern");
        await queue.DrainOutgoingAsync(cts.Token);
        queue.HasPendingOutgoing.ShouldBeFalse();
    }

    private static X509Certificate2 CreateTestCert()
    {
        var sanBuilder = new SubjectAlternativeNameBuilder();
        sanBuilder.AddIpAddress(IPAddress.Loopback);
        sanBuilder.AddDnsName("localhost");
        using var rsa = RSA.Create(2048);
        var req = new CertificateRequest(new X500DistinguishedName("CN=LightningQueuesTest"), rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        req.CertificateExtensions.Add(sanBuilder.Build());
        using var raw = req.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(30));
        return X509CertificateLoader.LoadPkcs12(raw.Export(X509ContentType.Pfx, "pw"), "pw");
    }
}
