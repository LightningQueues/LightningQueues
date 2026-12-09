using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Text;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using LightningQueues.Net.Security;
using LightningQueues.Serialization;
using LightningQueues.Serialization.V2;
using LightningQueues.Storage;
using Microsoft.Extensions.Logging;

namespace LightningQueues.Net.Protocol.V2;

/// <summary>
/// High-throughput V2 receiving protocol.
/// Reads 14-byte framed batches of unified V2 messages, splits them in O(1) via fixed TotalMessageLength,
/// stores raw bytes directly into LMDB with zero deserialization, notifies Queue receivers immediately,
/// and replies with a 5-byte binary ack (supporting persistent & pipelined connections).
/// </summary>
public sealed class ReceivingProtocol(
    IMessageStore store,
    IStreamSecurity security,
    IMessageSerializer serializer,
    Uri receivingUri,
    ILogger logger) : ProtocolBase(logger), IReceivingProtocol
{
    public async ValueTask ReceiveConnectionAsync(
        Stream stream,
        ChannelWriter<Message>? receivedChannel,
        Action<string>? onQueueReceived,
        CancellationToken cancellationToken)
    {
        var securedStream = await security.Apply(receivingUri, stream).ConfigureAwait(false);
        var disposeSecured = !ReferenceEquals(securedStream, stream);
        try
        {
            var headerBuffer = ArrayPool<byte>.Shared.Rent(ConstantsV2.FrameHeaderSize);
            var ackBuffer = ArrayPool<byte>.Shared.Rent(ConstantsV2.AckFrameSize);
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    var gotHeader = await ReadExactOrEofAsync(
                        securedStream,
                        headerBuffer.AsMemory(0, ConstantsV2.FrameHeaderSize),
                        cancellationToken).ConfigureAwait(false);

                    if (!gotHeader)
                        break; // Clean EOF between frames

                    var magic = BinaryPrimitives.ReadUInt16LittleEndian(headerBuffer.AsSpan(ConstantsV2.OffsetMagic));
                    if (magic != ConstantsV2.FrameMagic)
                        throw new ProtocolViolationException($"Invalid V2 frame magic: 0x{magic:X4}");

                    var seqId = BinaryPrimitives.ReadInt32LittleEndian(headerBuffer.AsSpan(ConstantsV2.OffsetSequenceId));
                    var payloadBytes = BinaryPrimitives.ReadInt32LittleEndian(headerBuffer.AsSpan(ConstantsV2.OffsetPayloadBytes));
                    var messageCount = BinaryPrimitives.ReadInt32LittleEndian(headerBuffer.AsSpan(ConstantsV2.OffsetMessageCount));

                    Logger.ReceiverReceivedLength(payloadBytes);

                    if (payloadBytes <= 0 || messageCount <= 0 || messageCount > 100_000)
                        throw new ProtocolViolationException($"Invalid V2 frame dimensions: payload={payloadBytes}, count={messageCount}");

                    var payloadBuffer = ArrayPool<byte>.Shared.Rent(payloadBytes);
                    try
                    {
                        try
                        {
                            await securedStream.ReadExactlyAsync(payloadBuffer.AsMemory(0, payloadBytes), cancellationToken).ConfigureAwait(false);
                        }
                        catch (EndOfStreamException)
                        {
                            throw new ProtocolViolationException($"V2 stream ended prematurely: expected {payloadBytes} bytes");
                        }

                        var rawInfoBuffer = ArrayPool<RawMessageInfo>.Shared.Rent(messageCount);
                        try
                        {
                            int splitCount;
                            try
                            {
                                splitCount = MessageFormatV2.SplitRawMessages(payloadBuffer, 0, payloadBytes, messageCount, rawInfoBuffer);
                            }
                            catch (Exception ex)
                            {
                                Logger.ProtocolReadMessagesError(ex);
                                await WriteAckAsync(securedStream, ackBuffer, seqId, ConstantsV2.StatusSerializationFailure, cancellationToken).ConfigureAwait(false);
                                throw new ProtocolViolationException("Failed to parse V2 wire format: " + ex.Message);
                            }

                            try
                            {
                                store.StoreRawIncoming(rawInfoBuffer, splitCount, serializer);
                            }
                            catch (QueueDoesNotExistException)
                            {
                                await WriteAckAsync(securedStream, ackBuffer, seqId, ConstantsV2.StatusQueueDoesNotExist, cancellationToken).ConfigureAwait(false);
                                // Keep connection alive for subsequent valid frames in pipelined/reused sessions
                                continue;
                            }
                            catch (Exception ex)
                            {
                                Logger.ProtocolProcessingError(ex);
                                await WriteAckAsync(securedStream, ackBuffer, seqId, ConstantsV2.StatusProcessingFailure, cancellationToken).ConfigureAwait(false);
                                throw;
                            }

                            // Notify Queue receivers immediately (zero deserialization on network thread!)
                            if (onQueueReceived is not null)
                            {
                                NotifyQueues(rawInfoBuffer, splitCount, onQueueReceived);
                            }

                            // Send 5-byte binary ack immediately
                            if (!cancellationToken.IsCancellationRequested)
                            {
                                await WriteAckAsync(securedStream, ackBuffer, seqId, ConstantsV2.StatusReceived, cancellationToken).ConfigureAwait(false);
                            }

                            // Only deserialize if a caller explicitly passed a ChannelWriter<Message>
                            if (receivedChannel is not null)
                            {
                                for (var i = 0; i < splitCount; i++)
                                {
                                    var msg = serializer.ToMessage(rawInfoBuffer[i].FullMessage.Span);
                                    await receivedChannel.WriteAsync(msg, cancellationToken).ConfigureAwait(false);
                                }
                            }
                        }
                        finally
                        {
                            ArrayPool<RawMessageInfo>.Shared.Return(rawInfoBuffer, clearArray: true);
                        }
                    }
                    finally
                    {
                        ArrayPool<byte>.Shared.Return(payloadBuffer);
                    }
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(headerBuffer);
                ArrayPool<byte>.Shared.Return(ackBuffer);
            }
        }
        finally
        {
            if (disposeSecured)
                await securedStream.DisposeAsync().ConfigureAwait(false);
        }
    }

    public async Task<IList<Message>> ReceiveMessagesAsync(Stream stream, CancellationToken cancellationToken)
    {
        var results = new List<Message>();
        var channel = Channel.CreateUnbounded<Message>();
        await ReceiveConnectionAsync(stream, channel.Writer, onQueueReceived: null, cancellationToken).ConfigureAwait(false);
        channel.Writer.TryComplete();
        while (channel.Reader.TryRead(out var msg))
            results.Add(msg);
        return results;
    }

    private static async ValueTask WriteAckAsync(Stream stream, byte[] ackBuffer, int seqId, byte status, CancellationToken ct)
    {
        BinaryPrimitives.WriteInt32LittleEndian(ackBuffer, seqId);
        ackBuffer[4] = status;
        await stream.WriteAsync(ackBuffer.AsMemory(0, ConstantsV2.AckFrameSize), ct).ConfigureAwait(false);
    }

    private static void NotifyQueues(RawMessageInfo[] rawInfoBuffer, int messageCount, Action<string> onQueueReceived)
    {
        if (messageCount == 0)
            return;

        var firstQueue = rawInfoBuffer[0].QueueNameBytes.Span;
        onQueueReceived(Encoding.UTF8.GetString(firstQueue));

        for (var i = 1; i < messageCount; i++)
        {
            var queueSpan = rawInfoBuffer[i].QueueNameBytes.Span;
            if (!queueSpan.SequenceEqual(firstQueue))
            {
                onQueueReceived(Encoding.UTF8.GetString(queueSpan));
                firstQueue = queueSpan;
            }
        }
    }

    private static async ValueTask<bool> ReadExactOrEofAsync(Stream stream, Memory<byte> buffer, CancellationToken cancellationToken)
    {
        var totalRead = 0;
        while (totalRead < buffer.Length)
        {
            var read = await stream.ReadAsync(buffer[totalRead..], cancellationToken).ConfigureAwait(false);
            if (read == 0)
            {
                if (totalRead == 0)
                    return false;
                throw new ProtocolViolationException("V2 connection closed mid-header");
            }
            totalRead += read;
        }
        return true;
    }
}
