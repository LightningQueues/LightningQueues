using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Runtime.Serialization;
using System.Threading;
using System.Threading.Tasks;
using LightningQueues.Net.Security;
using LightningQueues.Serialization;
using LightningQueues.Serialization.V2;
using LightningQueues.Storage;
using LightningQueues.Storage.LMDB;
using Microsoft.Extensions.Logging;

namespace LightningQueues.Net.Protocol.V2;

/// <summary>
/// High-throughput V2 sending protocol.
/// Writes a 14-byte header directly into the reserved prefix of a <see cref="PooledOutgoingGroup"/>
/// copied straight from LMDB mmap, issues a single WriteAsync, reads a 5-byte binary ack,
/// and supports sliding-window pipelining across multiple in-flight batches per connection.
/// </summary>
public sealed class SendingProtocol(
    IMessageStore store,
    IStreamSecurity security,
    ILogger logger) : ProtocolBase(logger), ISendingProtocol
{
    public SendingProtocol(
        IMessageStore store,
        IStreamSecurity security,
        IMessageSerializer serializer,
        ILogger logger) : this(store, security, logger)
    {
        _ = serializer;
    }
    private int _sequenceCounter;

    public int FrameHeaderSize => ConstantsV2.FrameHeaderSize;

    public bool SupportsPipelining => true;

    public async ValueTask<Stream> SecureStreamAsync(Uri destination, Stream stream)
    {
        return await security.Apply(destination, stream).ConfigureAwait(false);
    }

    public async ValueTask SendAsync(Uri destination, Stream stream, List<Message> batch, CancellationToken token)
    {
        var secured = await security.Apply(destination, stream).ConfigureAwait(false);
        var payloadBytes = 0;
        for (var i = 0; i < batch.Count; i++)
        {
            var msg = batch[i];
            payloadBytes += V2MessageSerializer.GetMaxSerializedSize(in msg);
        }

        var frameBuf = ArrayPool<byte>.Shared.Rent(ConstantsV2.FrameHeaderSize + payloadBytes);
        try
        {
            var pos = ConstantsV2.FrameHeaderSize;
            for (var i = 0; i < batch.Count; i++)
            {
                var msg = batch[i];
                pos += V2MessageSerializer.WriteMessage(frameBuf.AsSpan(pos), in msg);
            }

            var actualPayload = pos - ConstantsV2.FrameHeaderSize;
            var seqId = Interlocked.Increment(ref _sequenceCounter);
            WriteFrameHeader(frameBuf, seqId, actualPayload, batch.Count);

            Logger.SenderWritingMessageBatch();
            await secured.WriteAsync(frameBuf.AsMemory(0, pos), token).ConfigureAwait(false);
            Logger.SenderSuccessfullyWroteMessageBatch();

            await ReadAndValidateAckAsync(secured, seqId, token).ConfigureAwait(false);
            Logger.SenderSuccessfullyReadReceived();

            store.SuccessfullySent(batch);
            Logger.SenderStorageSuccessfullySent();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(frameBuf);
        }
    }

    public async ValueTask SendRawAsync(Uri destination, Stream stream, List<RawOutgoingMessage> rawMessages, CancellationToken token)
    {
        var secured = await security.Apply(destination, stream).ConfigureAwait(false);
        await SendRawOnSecuredStreamAsync(destination, secured, rawMessages, token).ConfigureAwait(false);
    }

    public async ValueTask SendRawOnSecuredStreamAsync(Uri destination, Stream securedStream, List<RawOutgoingMessage> rawMessages, CancellationToken token)
    {
        var payloadBytes = 0;
        for (var i = 0; i < rawMessages.Count; i++)
            payloadBytes += rawMessages[i].FullMessage.Length;

        var totalFrame = ConstantsV2.FrameHeaderSize + payloadBytes;
        var frameBuf = ArrayPool<byte>.Shared.Rent(totalFrame);
        try
        {
            var seqId = Interlocked.Increment(ref _sequenceCounter);
            WriteFrameHeader(frameBuf, seqId, payloadBytes, rawMessages.Count);

            var pos = ConstantsV2.FrameHeaderSize;
            for (var i = 0; i < rawMessages.Count; i++)
            {
                var span = rawMessages[i].FullMessage.Span;
                span.CopyTo(frameBuf.AsSpan(pos));
                pos += span.Length;
            }

            Logger.SenderWritingMessageBatch();
            await securedStream.WriteAsync(frameBuf.AsMemory(0, totalFrame), token).ConfigureAwait(false);
            Logger.SenderSuccessfullyWroteMessageBatch();

            await ReadAndValidateAckAsync(securedStream, seqId, token).ConfigureAwait(false);
            Logger.SenderSuccessfullyReadReceived();

            store.SuccessfullySentByIds(rawMessages.Select(m => m.MessageId));
            Logger.SenderStorageSuccessfullySent();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(frameBuf);
        }
    }

    public async ValueTask SendPooledGroupAsync(Uri destination, Stream securedStream, PooledOutgoingGroup group, CancellationToken token)
    {
        var seqId = Interlocked.Increment(ref _sequenceCounter);
        WriteFrameHeader(group.FrameBuffer, seqId, group.PayloadBytes, group.MessageCount);

        Logger.SenderWritingMessageBatch();
        await securedStream.WriteAsync(group.FrameBuffer.AsMemory(0, group.TotalFrameBytes), token).ConfigureAwait(false);
        Logger.SenderSuccessfullyWroteMessageBatch();

        await ReadAndValidateAckAsync(securedStream, seqId, token).ConfigureAwait(false);
        Logger.SenderSuccessfullyReadReceived();

        if (group.OutgoingWriteGeneration >= 0 && store is LmdbMessageStore lmdbStore)
            lmdbStore.SuccessfullySentByFlatIdsFast(group.FlatMessageIds, group.StorageKeyCount, group.OutgoingWriteGeneration);
        else
            store.SuccessfullySentByFlatIds(group.FlatMessageIds, group.StorageKeyCount);
        Logger.SenderStorageSuccessfullySent();
    }

    /// <summary>
    /// Writes a single pipelined V2 frame to <paramref name="securedStream"/> without waiting for its ack.
    /// Returns the assigned sequence ID to match against <see cref="ReadPipelinedAckAsync"/>.
    /// </summary>
    public async ValueTask<int> WritePipelinedFrameAsync(Stream securedStream, PooledOutgoingGroup group, CancellationToken token)
    {
        var seqId = Interlocked.Increment(ref _sequenceCounter);
        WriteFrameHeader(group.FrameBuffer, seqId, group.PayloadBytes, group.MessageCount);
        await securedStream.WriteAsync(group.FrameBuffer.AsMemory(0, group.TotalFrameBytes), token).ConfigureAwait(false);
        return seqId;
    }

    /// <summary>
    /// Reads the next 5-byte binary ack from a pipelined V2 connection.
    /// </summary>
    public static async ValueTask<(int SeqId, byte Status)> ReadPipelinedAckAsync(Stream securedStream, byte[] ackBuffer, CancellationToken token)
    {
        try
        {
            await securedStream.ReadExactlyAsync(ackBuffer.AsMemory(0, ConstantsV2.AckFrameSize), token).ConfigureAwait(false);
        }
        catch (EndOfStreamException)
        {
            throw new ProtocolViolationException("Connection closed before V2 ack was received");
        }

        var seqId = BinaryPrimitives.ReadInt32LittleEndian(ackBuffer);
        var status = ackBuffer[4];
        return (seqId, status);
    }

    public static void ThrowIfAckError(byte status)
    {
        switch (status)
        {
            case ConstantsV2.StatusReceived:
                return;
            case ConstantsV2.StatusQueueDoesNotExist:
                throw new QueueDoesNotExistException("Destination queue does not exist.");
            case ConstantsV2.StatusSerializationFailure:
                throw new SerializationException("The destination returned serialization error");
            default:
                throw new ProtocolViolationException($"Unexpected V2 ack status code: {status}");
        }
    }

    private static void WriteFrameHeader(byte[] buffer, int seqId, int payloadBytes, int messageCount)
    {
        BinaryPrimitives.WriteUInt16LittleEndian(buffer.AsSpan(ConstantsV2.OffsetMagic), ConstantsV2.FrameMagic);
        BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(ConstantsV2.OffsetSequenceId), seqId);
        BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(ConstantsV2.OffsetPayloadBytes), payloadBytes);
        BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(ConstantsV2.OffsetMessageCount), messageCount);
    }

    private static async ValueTask ReadAndValidateAckAsync(Stream stream, int expectedSeqId, CancellationToken token)
    {
        var ackBuf = ArrayPool<byte>.Shared.Rent(ConstantsV2.AckFrameSize);
        try
        {
            var (seqId, status) = await ReadPipelinedAckAsync(stream, ackBuf, token).ConfigureAwait(false);
            if (seqId != expectedSeqId)
                throw new ProtocolViolationException($"V2 ack sequence mismatch: expected {expectedSeqId}, got {seqId}");

            ThrowIfAckError(status);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(ackBuf);
        }
    }
}
