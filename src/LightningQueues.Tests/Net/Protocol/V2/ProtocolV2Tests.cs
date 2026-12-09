using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using LightningQueues.Net.Protocol.V2;
using LightningQueues.Net.Security;
using LightningQueues.Serialization;
using LightningQueues.Serialization.V2;
using LightningQueues.Storage;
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
        var drained = await WaitUntilAsync(() => !sender.Store.PersistedOutgoing().Any(), TimeSpan.FromSeconds(5), cts.Token);
        drained.ShouldBeTrue();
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

    public async Task coalesced_multi_frame_v2_with_missing_queue_returns_exact_per_frame_acks()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var serializer = new V2MessageSerializer();
        using var env = LightningEnvironment();
        using var store = new LmdbMessageStore(env, serializer);
        store.CreateQueue("valid");

        var protocol = new ReceivingProtocol(store, NoSecurity.Instance, serializer, new Uri("lq.tcp://localhost"), new Logging.RecordingLogger(Console));

        // Build 3 V2 frames concatenated into a single stream buffer so ReceivingProtocol coalesces all 3 in one read:
        // Frame 1 (seq=10): valid queue -> StatusReceived
        // Frame 2 (seq=11): missing queue -> StatusQueueDoesNotExist
        // Frame 3 (seq=12): valid queue -> StatusReceived
        var msg1 = Message.Create(data: [1, 2, 3], queue: "valid", destinationUri: "lq.tcp://localhost:5000");
        var msg2 = Message.Create(data: [4, 5, 6], queue: "does_not_exist", destinationUri: "lq.tcp://localhost:5000");
        var msg3 = Message.Create(data: [7, 8, 9], queue: "valid", destinationUri: "lq.tcp://localhost:5000");

        static byte[] BuildFrame(int seqId, V2MessageSerializer s, Message m)
        {
            var payload = s.AsSpan(m).ToArray();
            var frame = new byte[ConstantsV2.FrameHeaderSize + payload.Length];
            BinaryPrimitives.WriteUInt16LittleEndian(frame.AsSpan(ConstantsV2.OffsetMagic), ConstantsV2.FrameMagic);
            BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(ConstantsV2.OffsetSequenceId), seqId);
            BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(ConstantsV2.OffsetPayloadBytes), payload.Length);
            BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(ConstantsV2.OffsetMessageCount), 1);
            payload.CopyTo(frame.AsSpan(ConstantsV2.FrameHeaderSize));
            return frame;
        }

        var f1 = BuildFrame(10, serializer, msg1);
        var f2 = BuildFrame(11, serializer, msg2);
        var f3 = BuildFrame(12, serializer, msg3);
        var combined = new byte[f1.Length + f2.Length + f3.Length];
        f1.CopyTo(combined, 0);
        f2.CopyTo(combined, f1.Length);
        f3.CopyTo(combined, f1.Length + f2.Length);

        var acksOut = new MemoryStream();
        using var duplex = new DuplexMemoryStream(new MemoryStream(combined), acksOut);
        var notified = new List<string>();

        await protocol.ReceiveConnectionAsync(duplex, receivedChannel: null, q => notified.Add(q), cts.Token);

        var ackBytes = acksOut.ToArray();
        ackBytes.Length.ShouldBe(ConstantsV2.AckFrameSize * 3);

        BinaryPrimitives.ReadInt32LittleEndian(ackBytes.AsSpan(0)).ShouldBe(10);
        ackBytes[4].ShouldBe(ConstantsV2.StatusReceived);

        BinaryPrimitives.ReadInt32LittleEndian(ackBytes.AsSpan(5)).ShouldBe(11);
        ackBytes[9].ShouldBe(ConstantsV2.StatusQueueDoesNotExist);

        BinaryPrimitives.ReadInt32LittleEndian(ackBytes.AsSpan(10)).ShouldBe(12);
        ackBytes[14].ShouldBe(ConstantsV2.StatusReceived);

        var stored = store.PersistedIncoming("valid").ToList();
        stored.Count.ShouldBe(2);
        stored.Select(m => m.Id.MessageIdentifier).ShouldContain(msg1.Id.MessageIdentifier);
        stored.Select(m => m.Id.MessageIdentifier).ShouldContain(msg3.Id.MessageIdentifier);
        notified.ShouldAllBe(q => q == "valid");
    }

    public void pooled_outgoing_group_reuse_and_deserialize_v1_and_v2()
    {
        var v2 = new V2MessageSerializer();
        var v1 = new MessageSerializer();
        var msgA = Message.Create(data: [10, 20, 30], queue: "q1", destinationUri: "lq.tcp://127.0.0.1:5050");
        var msgB = Message.Create(data: [40, 50, 60, 70], queue: "q1", destinationUri: "lq.tcp://127.0.0.1:5050");

        // V2 path
        using (var group = PooledOutgoingGroup.Rent("lq.tcp://127.0.0.1:5050"u8, "q1"u8, ConstantsV2.FrameHeaderSize))
        {
            var rawA = v2.AsSpan(msgA).ToArray();
            var rawB = v2.AsSpan(msgB).ToArray();
            group.AppendRawMessage(msgA.Id.MessageIdentifier.ToByteArray(), rawA);
            group.AppendRawMessage(msgB.Id.MessageIdentifier.ToByteArray(), rawB);

            var decoded = group.DeserializeMessages(v2);
            decoded.Count.ShouldBe(2);
            decoded[0].Id.ShouldBe(msgA.Id);
            decoded[0].Data.ToArray().ShouldBe([10, 20, 30]);
            decoded[1].Id.ShouldBe(msgB.Id);
            decoded[1].Data.ToArray().ShouldBe([40, 50, 60, 70]);
        }

        // V1 path (also exercises reusing the pooled instance!)
        using (var group = PooledOutgoingGroup.Rent("lq.tcp://127.0.0.1:5050"u8, "q1"u8, 8))
        {
            var rawA = v1.AsSpan(msgA).ToArray();
            var rawB = v1.AsSpan(msgB).ToArray();
            group.AppendRawMessage(msgA.Id.MessageIdentifier.ToByteArray(), rawA);
            group.AppendRawMessage(msgB.Id.MessageIdentifier.ToByteArray(), rawB);

            var decoded = group.DeserializeMessages(v1);
            decoded.Count.ShouldBe(2);
            decoded[0].Id.ShouldBe(msgA.Id);
            decoded[0].Data.ToArray().ShouldBe([10, 20, 30]);
            decoded[1].Id.ShouldBe(msgB.Id);
            decoded[1].Data.ToArray().ShouldBe([40, 50, 60, 70]);
        }
    }

    public async Task v2_cancels_slow_client_cleanly()
    {
        using var cts = new CancellationTokenSource();
        var serializer = new V2MessageSerializer();
        using var env = LightningEnvironment();
        using var store = new LmdbMessageStore(env, serializer, LmdbStorageOptions.HighPerformance());
        store.CreateQueue("test");

        var protocol = new ReceivingProtocol(store, NoSecurity.Instance, serializer, new Uri("lq.tcp://localhost"), new Logging.RecordingLogger(Console));
        using var slowStream = new BlockingReadStream();
        var task = protocol.ReceiveConnectionAsync(slowStream, receivedChannel: null, onQueueReceived: null, cts.Token).AsTask();
        await slowStream.ReadStarted.WaitAsync(TimeSpan.FromSeconds(5));
        task.IsCompleted.ShouldBeFalse();

        await cts.CancelAsync();
        await Should.ThrowAsync<OperationCanceledException>(async () => await task);
    }

    private sealed class BlockingReadStream : Stream
    {
        private readonly TaskCompletionSource _readStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Task ReadStarted => _readStarted.Task;
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            _readStarted.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            return 0;
        }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    private sealed class DuplexMemoryStream(Stream input, Stream output) : Stream
    {
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() => output.Flush();
        public override int Read(byte[] buffer, int offset, int count) => input.Read(buffer, offset, count);
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) => input.ReadAsync(buffer, cancellationToken);
        public override void Write(byte[] buffer, int offset, int count) => output.Write(buffer, offset, count);
        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default) => output.WriteAsync(buffer, cancellationToken);
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
    }
}
