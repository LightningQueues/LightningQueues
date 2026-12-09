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
using LightningQueues.Storage;
using Microsoft.Extensions.Logging;

namespace LightningQueues.Net.Protocol.V1;

public class SendingProtocol(IMessageStore store, IStreamSecurity security, IMessageSerializer serializer, ILogger logger)
    : ProtocolBase(logger), ISendingProtocol
{
    public async ValueTask<Stream> SecureStreamAsync(Uri destination, Stream stream)
    {
        return await security.Apply(destination, stream).ConfigureAwait(false);
    }

    public async ValueTask SendAsync(Uri destination, Stream stream, List<Message> batch, CancellationToken token)
    {
        var secured = await security.Apply(destination, stream).ConfigureAwait(false);
        var memory = serializer.ToMemory(batch);

        // Coalesce length prefix and payload into a single write
        var totalFrameLength = sizeof(int) + memory.Length;
        var sendBuffer = ArrayPool<byte>.Shared.Rent(totalFrameLength);
        try
        {
            BinaryPrimitives.WriteInt32LittleEndian(sendBuffer, memory.Length);
            memory.Span.CopyTo(sendBuffer.AsSpan(sizeof(int)));

            Logger.SenderWritingMessageBatch();
            await secured.WriteAsync(sendBuffer.AsMemory(0, totalFrameLength), token).ConfigureAwait(false);
            Logger.SenderSuccessfullyWroteMessageBatch();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(sendBuffer);
        }

        await ReadReceivedDirectAsync(secured, token).ConfigureAwait(false);
        Logger.SenderSuccessfullyReadReceived();
        await secured.WriteAsync(Constants.AcknowledgedMemory, token).ConfigureAwait(false);
        Logger.SenderSuccessfullyWroteAcknowledgement();
        store.SuccessfullySent(batch);
        Logger.SenderStorageSuccessfullySent();
    }

    public async ValueTask SendRawAsync(Uri destination, Stream stream, List<RawOutgoingMessage> rawMessages, CancellationToken token)
    {
        var secured = await security.Apply(destination, stream).ConfigureAwait(false);
        await SendRawOnSecuredStreamAsync(destination, secured, rawMessages, token).ConfigureAwait(false);
    }

    public async ValueTask SendRawOnSecuredStreamAsync(Uri destination, Stream securedStream, List<RawOutgoingMessage> rawMessages, CancellationToken token)
    {
        // Calculate total payload size: 4-byte count + sum of all message sizes
        var payloadSize = sizeof(int);
        for (var i = 0; i < rawMessages.Count; i++)
        {
            payloadSize += rawMessages[i].FullMessage.Length;
        }

        var totalFrameSize = sizeof(int) + payloadSize;
        var sendBuffer = ArrayPool<byte>.Shared.Rent(totalFrameSize);
        try
        {
            // Write [payloadSize][count][msg0][msg1]... into a single contiguous buffer
            BinaryPrimitives.WriteInt32LittleEndian(sendBuffer, payloadSize);
            BinaryPrimitives.WriteInt32LittleEndian(sendBuffer.AsSpan(sizeof(int)), rawMessages.Count);

            var offset = sizeof(int) * 2;
            for (var i = 0; i < rawMessages.Count; i++)
            {
                var span = rawMessages[i].FullMessage.Span;
                span.CopyTo(sendBuffer.AsSpan(offset));
                offset += span.Length;
            }

            Logger.SenderWritingMessageBatch();
            await securedStream.WriteAsync(sendBuffer.AsMemory(0, totalFrameSize), token).ConfigureAwait(false);
            Logger.SenderSuccessfullyWroteMessageBatch();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(sendBuffer);
        }

        await ReadReceivedDirectAsync(securedStream, token).ConfigureAwait(false);
        Logger.SenderSuccessfullyReadReceived();

        await securedStream.WriteAsync(Constants.AcknowledgedMemory, token).ConfigureAwait(false);
        Logger.SenderSuccessfullyWroteAcknowledgement();

        // Delete from storage using raw MessageIds
        store.SuccessfullySentByIds(rawMessages.Select(m => m.MessageId));
        Logger.SenderStorageSuccessfullySent();
    }

    public async ValueTask SendPooledGroupAsync(Uri destination, Stream securedStream, PooledOutgoingGroup group, CancellationToken token)
    {
        // V1 frame header: [payloadBytes + 4 (for count)][messageCount]
        var frameBuf = group.FrameBuffer;
        BinaryPrimitives.WriteInt32LittleEndian(frameBuf, group.PayloadBytes + sizeof(int));
        BinaryPrimitives.WriteInt32LittleEndian(frameBuf.AsSpan(sizeof(int)), group.MessageCount);

        Logger.SenderWritingMessageBatch();
        await securedStream.WriteAsync(frameBuf.AsMemory(0, group.TotalFrameBytes), token).ConfigureAwait(false);
        Logger.SenderSuccessfullyWroteMessageBatch();

        await ReadReceivedDirectAsync(securedStream, token).ConfigureAwait(false);
        Logger.SenderSuccessfullyReadReceived();

        await securedStream.WriteAsync(Constants.AcknowledgedMemory, token).ConfigureAwait(false);
        Logger.SenderSuccessfullyWroteAcknowledgement();

        store.SuccessfullySentByFlatIds(group.FlatMessageIds, group.StorageKeyCount);
        Logger.SenderStorageSuccessfullySent();
    }

    private static async ValueTask ReadReceivedDirectAsync(Stream stream, CancellationToken token)
    {
        var responseLength = Constants.ReceivedBuffer.Length;
        var responseBuffer = ArrayPool<byte>.Shared.Rent(responseLength);
        try
        {
            try
            {
                await stream.ReadExactlyAsync(responseBuffer.AsMemory(0, responseLength), token).ConfigureAwait(false);
            }
            catch (EndOfStreamException)
            {
                throw new ProtocolViolationException("Unexpected outcome from send operation");
            }

            var responseSpan = responseBuffer.AsSpan(0, responseLength);
            if (responseSpan.SequenceEqual(Constants.ReceivedBuffer))
                return;
            if (responseSpan.SequenceEqual(Constants.SerializationFailureBuffer))
                throw new SerializationException("The destination returned serialization error");
            if (responseSpan.SequenceEqual(Constants.QueueDoesNotExistBuffer))
                throw new QueueDoesNotExistException("Destination queue does not exist.");

            throw new ProtocolViolationException("Unexpected outcome from send operation");
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(responseBuffer);
        }
    }
}
