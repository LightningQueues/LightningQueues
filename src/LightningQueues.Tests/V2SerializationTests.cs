using System;
using System.Buffers;
using System.Collections.Generic;
using LightningQueues.Serialization;
using LightningQueues.Serialization.V2;
using Shouldly;

namespace LightningQueues.Tests;

public class V2SerializationTests : TestBase
{
    public void round_trip_basic_message()
    {
        var serializer = new V2MessageSerializer();
        var original = Message.Create(
            data: "hello v2 world"u8.ToArray(),
            queue: "orders",
            subQueue: "priority",
            destinationUri: "lq.tcp://127.0.0.1:5050",
            deliverBy: DateTime.Now.AddMinutes(5),
            maxAttempts: 7,
            headers: new Dictionary<string, string>
            {
                ["content-type"] = "application/json",
                ["correlation-id"] = "abc-123"
            }
        ).WithSentAttempts(3);

        var span = serializer.AsSpan(original);
        span.Length.ShouldBe(V2MessageSerializer.GetSerializedSize(in original));

        var decoded = serializer.ToMessage(span);
        decoded.Id.ShouldBe(original.Id);
        decoded.QueueString.ShouldBe("orders");
        decoded.SubQueueString.ShouldBe("priority");
        decoded.DestinationUri.ToString().ShouldBe("lq.tcp://127.0.0.1:5050");
        decoded.DataArray.ShouldBe(original.DataArray);
        decoded.SentAt.ShouldBe(original.SentAt);
        decoded.DeliverBy.ShouldBe(original.DeliverBy);
        decoded.MaxAttempts.ShouldBe(7);
        decoded.SentAttempts.ShouldBe(3);

        var headers = decoded.GetHeadersDictionary();
        headers["content-type"].ShouldBe("application/json");
        headers["correlation-id"].ShouldBe("abc-123");
        headers["sent-attempts"].ShouldBe("3");
    }

    public void o1_routing_extraction_from_span_matches_fields()
    {
        var serializer = new V2MessageSerializer();
        var payload = new byte[4096];
        new Random(99).NextBytes(payload);
        var msg = Message.Create(
            data: payload,
            queue: "invoices",
            destinationUri: "lq.tcp://remote-node:9090"
        );

        var bytes = serializer.AsSpan(msg).ToArray();
        MessageFormatV2.TryReadRoutingSpans(bytes, out var msgId, out var queueUtf8, out var destUtf8).ShouldBeTrue();

        Span<byte> expectedId = stackalloc byte[16];
        msg.Id.MessageIdentifier.TryWriteBytes(expectedId);
        msgId.SequenceEqual(expectedId).ShouldBeTrue();
        System.Text.Encoding.UTF8.GetString(queueUtf8).ShouldBe("invoices");
        System.Text.Encoding.UTF8.GetString(destUtf8).ShouldBe("lq.tcp://remote-node:9090");

        var raw = MessageFormatV2.ReadOutgoingMessage(bytes);
        WireFormatReader.GetQueueName(in raw).ShouldBe("invoices");
        WireFormatReader.GetDestinationUri(in raw).ShouldBe("lq.tcp://remote-node:9090");
        raw.FullMessage.Length.ShouldBe(bytes.Length);
    }

    public void o1_batch_splitting_handles_multiple_messages()
    {
        var serializer = new V2MessageSerializer();
        var batch = new List<Message>();
        for (var i = 0; i < 50; i++)
        {
            batch.Add(Message.Create(
                data: System.Text.Encoding.UTF8.GetBytes($"payload-{i}"),
                queue: i % 2 == 0 ? "queue-a" : "queue-b",
                destinationUri: "lq.tcp://localhost:1234"
            ));
        }

        var batchMemory = serializer.ToMemory(batch);
        var batchArray = batchMemory.ToArray();
        var rawInfos = new RawMessageInfo[batch.Count];

        var splitCount = MessageFormatV2.SplitBatch(batchArray, 0, batchArray.Length, rawInfos);
        splitCount.ShouldBe(batch.Count);

        for (var i = 0; i < batch.Count; i++)
        {
            var decoded = serializer.ToMessage(rawInfos[i].FullMessage.Span);
            decoded.Id.ShouldBe(batch[i].Id);
            decoded.QueueString.ShouldBe(batch[i].QueueString);
            decoded.DataArray.ShouldBe(batch[i].DataArray);
        }
    }

    public void sent_attempts_can_be_updated_in_place_without_reserializing()
    {
        var serializer = new V2MessageSerializer();
        var msg = Message.Create(data: "retry-me"u8.ToArray(), queue: "q", destinationUri: "lq.tcp://localhost:1234");
        var bytes = serializer.AsSpan(msg).ToArray();

        MessageFormatV2.ReadSentAttempts(bytes).ShouldBe((ushort)0);
        MessageFormatV2.WriteSentAttempts(bytes, 5);
        MessageFormatV2.ReadSentAttempts(bytes).ShouldBe((ushort)5);

        var decoded = serializer.ToMessage(bytes);
        decoded.SentAttempts.ShouldBe(5);
        decoded.DataArray.ShouldBe(msg.DataArray);
    }

    public void lmdb_mdb_reserve_round_trips_small_and_large_payloads()
    {
        var serializer = new V2MessageSerializer();
        using var env = LightningEnvironment();
        var options = new LightningQueues.Storage.LMDB.LmdbStorageOptions
        {
            UseAppendData = true,
            UseReserveSpace = true,
            ReserveSpaceThresholdBytes = 0
        };
        using var store = new LightningQueues.Storage.LMDB.LmdbMessageStore(env, serializer, options);
        store.CreateQueue("reserve-q");

        var largePayload = new byte[16384];
        new Random(7).NextBytes(largePayload);
        var msgSmall = Message.Create(data: "tiny"u8.ToArray(), queue: "reserve-q", destinationUri: "lq.tcp://localhost:5050");
        var msgLarge = Message.Create(
            data: largePayload,
            queue: "reserve-q",
            destinationUri: "lq.tcp://localhost:5050",
            headers: new Dictionary<string, string> { ["k"] = "v" });

        store.StoreOutgoing([msgSmall, msgLarge]);
        store.StoreIncoming(msgSmall, msgLarge);

        var out1 = store.GetMessage("outgoing", msgSmall.Id);
        var out2 = store.GetMessage("outgoing", msgLarge.Id);
        var in2 = store.GetMessage("reserve-q", msgLarge.Id);

        out1.ShouldNotBeNull();
        out1.Value.DataArray.ShouldBe(msgSmall.DataArray);
        out2.ShouldNotBeNull();
        out2.Value.DataArray.ShouldBe(largePayload);
        out2.Value.GetHeadersDictionary()["k"].ShouldBe("v");
        in2.ShouldNotBeNull();
        in2.Value.DataArray.ShouldBe(largePayload);
    }
}
