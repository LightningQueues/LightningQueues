using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.IO.Pipelines;
using System.Net;
using System.Text;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using LightningQueues.Net.Security;
using LightningQueues.Serialization;
using LightningQueues.Storage;

namespace LightningQueues.Net.Protocol.V1;

public class ReceivingProtocol(IMessageStore store, IStreamSecurity security, IMessageSerializer serializer, Uri receivingUri, ILogger logger)
    : ProtocolBase(logger), IReceivingProtocol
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
            var headerBuffer = ArrayPool<byte>.Shared.Rent(Math.Max(sizeof(int), Constants.AcknowledgedBuffer.Length));
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    // Read 4-byte length prefix; clean EOF before first byte ends the persistent connection
                    var gotLength = await ReadExactOrEofAsync(securedStream, headerBuffer.AsMemory(0, sizeof(int)), cancellationToken).ConfigureAwait(false);
                    if (!gotLength)
                        break;

                    var length = BinaryPrimitives.ReadInt32LittleEndian(headerBuffer);
                    Logger.ReceiverReceivedLength(length);
                    if (length <= 0 || cancellationToken.IsCancellationRequested)
                        break;

                    var payloadBuffer = ArrayPool<byte>.Shared.Rent(length);
                    try
                    {
                        try
                        {
                            await securedStream.ReadExactlyAsync(payloadBuffer.AsMemory(0, length), cancellationToken).ConfigureAwait(false);
                        }
                        catch (EndOfStreamException)
                        {
                            throw new ProtocolViolationException($"Protocol violation: expected {length} bytes, but stream ended prematurely");
                        }

                        if (length < sizeof(int))
                            throw new ProtocolViolationException("Payload too small to contain message count");

                        var declaredCount = BinaryPrimitives.ReadInt32LittleEndian(payloadBuffer);
                        if (declaredCount <= 0 || declaredCount > 100_000)
                            throw new ProtocolViolationException($"Invalid message count: {declaredCount}");

                        var rawInfoBuffer = ArrayPool<RawMessageInfo>.Shared.Rent(declaredCount);
                        try
                        {
                            int messageCount;
                            try
                            {
                                messageCount = WireFormatSplitter.SplitBatch(payloadBuffer, 0, length, rawInfoBuffer);
                            }
                            catch (Exception ex)
                            {
                                Logger.ProtocolReadMessagesError(ex);
                                throw new ProtocolViolationException("Failed to parse wire format: " + ex.Message);
                            }

                            if (messageCount == 0)
                                throw new ProtocolViolationException("No messages received");

                            try
                            {
                                store.StoreRawIncoming(rawInfoBuffer, messageCount, serializer);
                            }
                            catch (QueueDoesNotExistException)
                            {
                                await SendQueueNotFound(securedStream, cancellationToken).ConfigureAwait(false);
                                throw;
                            }
                            catch (Exception)
                            {
                                await SendProcessingError(securedStream, cancellationToken).ConfigureAwait(false);
                                throw;
                            }

                            // Notify Queue receivers immediately without deserializing on the network thread
                            if (onQueueReceived is not null)
                            {
                                NotifyQueues(rawInfoBuffer, messageCount, onQueueReceived);
                            }

                            // Only deserialize if a caller explicitly passed a ChannelWriter<Message>
                            IList<Message>? messages = null;
                            if (receivedChannel is not null)
                            {
                                try
                                {
                                    messages = serializer.ReadMessages(new ReadOnlySequence<byte>(payloadBuffer, 0, length));
                                }
                                catch (EndOfStreamException)
                                {
                                    Logger.ProtocolReadError();
                                    throw new ProtocolViolationException("Failed to read messages, possible disconnected client or malformed request");
                                }
                            }

                            if (cancellationToken.IsCancellationRequested)
                                break;

                            await SendReceived(securedStream, cancellationToken).ConfigureAwait(false);

                            if (cancellationToken.IsCancellationRequested)
                                break;

                            // Read "Acknowledged" directly without allocating a Pipe
                            var ackLen = Constants.AcknowledgedBuffer.Length;
                            try
                            {
                                await securedStream.ReadExactlyAsync(headerBuffer.AsMemory(0, ackLen), cancellationToken).ConfigureAwait(false);
                            }
                            catch (EndOfStreamException)
                            {
                                throw new ProtocolViolationException("Didn't receive expected acknowledgement");
                            }

                            if (!headerBuffer.AsSpan(0, ackLen).SequenceEqual(Constants.AcknowledgedBuffer))
                                throw new ProtocolViolationException("Didn't receive expected acknowledgement");

                            if (messages is not null && receivedChannel is not null)
                            {
                                foreach (var msg in messages)
                                {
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
            }
        }
        finally
        {
            if (disposeSecured)
                await securedStream.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static void NotifyQueues(RawMessageInfo[] rawInfoBuffer, int messageCount, Action<string> onQueueReceived)
    {
        if (messageCount == 0)
            return;

        // Fast path: all messages in the batch target the same queue (common case)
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
                    return false; // Clean EOF between batches
                throw new ProtocolViolationException("Connection closed mid-header");
            }
            totalRead += read;
        }
        return true;
    }

    public async Task<IList<Message>> ReceiveMessagesAsync(Stream stream, CancellationToken cancellationToken)
    {
        using var doneCancellation = new CancellationTokenSource();
        using var linkedCancel = CancellationTokenSource.CreateLinkedTokenSource(doneCancellation.Token, cancellationToken);
        try
        {
            return await ReceiveMessagesAsyncImpl(stream, linkedCancel.Token).ConfigureAwait(false);
        }
        catch (ArgumentOutOfRangeException)
        {
            throw new ProtocolViolationException("Unable to receive messages, malformed message received");
        }
        catch (OutOfMemoryException)
        {
            throw new ProtocolViolationException("Unable to receive messages, insufficient data available");
        }
        finally
        {
            await doneCancellation.CancelAsync().ConfigureAwait(false);
        }
    }

    private async Task<IList<Message>> ReceiveMessagesAsyncImpl(Stream stream, CancellationToken cancellationToken)
    {
        var pipe = new Pipe();
        stream = await security.Apply(receivingUri, stream).ConfigureAwait(false);
        var receivingTask = ReceiveIntoBuffer(pipe.Writer, stream, cancellationToken);
        if (cancellationToken.IsCancellationRequested)
            return [];

        // Read the message length (4 bytes, little-endian) using BCL primitives
        var lengthResult = await pipe.Reader.ReadAtLeastAsync(sizeof(int), cancellationToken).ConfigureAwait(false);
        if (lengthResult.Buffer.Length < sizeof(int))
            return [];
        var length = ReadInt32LittleEndian(lengthResult.Buffer);
        pipe.Reader.AdvanceTo(lengthResult.Buffer.GetPosition(sizeof(int)));

        Logger.ReceiverReceivedLength(length);
        if (length <= 0 || cancellationToken.IsCancellationRequested)
            return [];
        var result = await pipe.Reader.ReadAtLeastAsync(length, cancellationToken).ConfigureAwait(false);
        if (result.Buffer.Length != length)
            throw new ProtocolViolationException($"Protocol violation: received length of {length} bytes, but {result.Buffer.Length} bytes were available");
        if (cancellationToken.IsCancellationRequested)
            return [];

        var bufferArray = ArrayPool<byte>.Shared.Rent(length);
        IList<Message> messages;
        try
        {
            result.Buffer.CopyTo(bufferArray);
            var declaredCount = length >= sizeof(int) ? BinaryPrimitives.ReadInt32LittleEndian(bufferArray) : 0;
            var rentSize = Math.Clamp(declaredCount, 1, 100_000);
            var rawInfoBuffer = ArrayPool<RawMessageInfo>.Shared.Rent(rentSize);
            try
            {
                int messageCount;
                try
                {
                    messageCount = WireFormatSplitter.SplitBatch(bufferArray, 0, length, rawInfoBuffer);
                }
                catch (Exception ex)
                {
                    Logger.ProtocolReadMessagesError(ex);
                    throw new ProtocolViolationException("Failed to parse wire format: " + ex.Message);
                }

                if (messageCount == 0)
                    throw new ProtocolViolationException("No messages received");

                try
                {
                    store.StoreRawIncoming(rawInfoBuffer, messageCount, serializer);
                }
                catch (QueueDoesNotExistException)
                {
                    await SendQueueNotFound(stream, cancellationToken).ConfigureAwait(false);
                    throw;
                }
                catch (Exception)
                {
                    await SendProcessingError(stream, cancellationToken).ConfigureAwait(false);
                    throw;
                }

                try
                {
                    messages = serializer.ReadMessages(result.Buffer);
                }
                catch (EndOfStreamException)
                {
                    Logger.ProtocolReadError();
                    throw new ProtocolViolationException("Failed to read messages, possible disconnected client or malformed request");
                }
            }
            finally
            {
                ArrayPool<RawMessageInfo>.Shared.Return(rawInfoBuffer, clearArray: true);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(bufferArray);
        }

        if (!cancellationToken.IsCancellationRequested)
            await SendReceived(stream, cancellationToken).ConfigureAwait(false);
        if (cancellationToken.IsCancellationRequested)
            return [];
        var acknowledgeTask = ReadAcknowledged(pipe, cancellationToken);
        await Task.WhenAny(acknowledgeTask.AsTask(), receivingTask.AsTask()).ConfigureAwait(false);
        return messages;
    }

    private static int ReadInt32LittleEndian(ReadOnlySequence<byte> sequence)
    {
        if (sequence.FirstSpan.Length >= sizeof(int))
            return BinaryPrimitives.ReadInt32LittleEndian(sequence.FirstSpan);
        Span<byte> buf = stackalloc byte[sizeof(int)];
        sequence.Slice(0, sizeof(int)).CopyTo(buf);
        return BinaryPrimitives.ReadInt32LittleEndian(buf);
    }

    private static async ValueTask SendReceived(Stream stream, CancellationToken cancellationToken)
    {
        await stream.WriteAsync(Constants.ReceivedMemory, cancellationToken)
            .ConfigureAwait(false);
    }

    private async ValueTask SendQueueNotFound(Stream stream, CancellationToken cancellationToken)
    {
        try
        {
            await stream.WriteAsync(Constants.QueueDoesNotExistMemory, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            Logger.ProtocolQueueNotFoundError(ex);
        }
    }

    private async ValueTask SendProcessingError(Stream stream, CancellationToken cancellationToken)
    {
        try
        {
            await stream.WriteAsync(Constants.ProcessingFailureMemory, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            Logger.ProtocolProcessingError(ex);
        }
    }

    private static async ValueTask ReadAcknowledged(Pipe pipe, CancellationToken cancellationToken)
    {
        var ackLength = Constants.AcknowledgedBuffer.Length;
        var result = await pipe.Reader.ReadAtLeastAsync(ackLength, cancellationToken).ConfigureAwait(false);
        var sequence = result.Buffer;
        if (!SequenceEqual(ref sequence, Constants.AcknowledgedBuffer))
        {
            throw new ProtocolViolationException("Didn't receive expected acknowledgement");
        }
    }
}
