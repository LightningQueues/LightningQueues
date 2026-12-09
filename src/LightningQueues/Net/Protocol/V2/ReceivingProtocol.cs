using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using LightningQueues.Net.Security;
using LightningQueues.Serialization;
using LightningQueues.Serialization.V2;
using LightningQueues.Storage;
using LightningQueues.Storage.LMDB;
using Microsoft.Extensions.Logging;

namespace LightningQueues.Net.Protocol.V2;

/// <summary>
/// High-throughput buffered and multi-frame-coalescing V2 receiving protocol.
/// Reads into a single L2-cache-hot adaptive pooled buffer per connection (256 KB -> 2 MB for large frames),
/// coalesces all complete pipelined frames already in the buffer into a SINGLE LMDB write transaction
/// and a SINGLE coalesced ack WriteAsync without cross-core cache handoffs, validates frames in one pass
/// while tracking queue affinity, and notifies Queue receivers with zero-allocation UTF-8 interning.
/// </summary>
public sealed class ReceivingProtocol(
    IMessageStore store,
    IStreamSecurity security,
    IMessageSerializer serializer,
    Uri receivingUri,
    ILogger logger) : ProtocolBase(logger), IReceivingProtocol
{
    private const int InitialReadBufferSize = 512 * 1024;
    private const int LargeReadBufferSize = 4 * 1024 * 1024;
    private const int TlsCoalesceBufferSize = 2 * 1024 * 1024;
    private const int MaxCoalescedFrames = 32;

    private readonly V2MessageSerializer? _v2Serializer = serializer as V2MessageSerializer;
    private readonly bool _isDurableSync = store is not LmdbMessageStore lmdb || lmdb.IsDurableSync;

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
            var readBuf = ArrayPool<byte>.Shared.Rent(InitialReadBufferSize);
            var ackBuf = ArrayPool<byte>.Shared.Rent(ConstantsV2.AckFrameSize * MaxCoalescedFrames);
            var frames = new RawV2FrameSlice[MaxCoalescedFrames];
            var seqIds = new int[MaxCoalescedFrames];
            var buffered = 0;
            var consumed = 0;

            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    // 1. Ensure at least one 14-byte frame header is buffered
                    while (buffered - consumed < ConstantsV2.FrameHeaderSize)
                    {
                        CompactBuffer(readBuf, ref buffered, ref consumed);
                        var read = await securedStream.ReadAsync(
                            readBuf.AsMemory(buffered, readBuf.Length - buffered),
                            cancellationToken).ConfigureAwait(false);

                        if (read == 0)
                        {
                            if (buffered == 0)
                                return; // Clean EOF between frames
                            throw new ProtocolViolationException("V2 connection closed mid-header");
                        }

                        buffered += read;
                    }

                    // 2. Parse and validate first frame header
                    var magic = BinaryPrimitives.ReadUInt16LittleEndian(readBuf.AsSpan(consumed + ConstantsV2.OffsetMagic));
                    if (magic != ConstantsV2.FrameMagic)
                        throw new ProtocolViolationException($"Invalid V2 frame magic: 0x{magic:X4}");

                    var seqId = BinaryPrimitives.ReadInt32LittleEndian(readBuf.AsSpan(consumed + ConstantsV2.OffsetSequenceId));
                    var payloadBytes = BinaryPrimitives.ReadInt32LittleEndian(readBuf.AsSpan(consumed + ConstantsV2.OffsetPayloadBytes));
                    var messageCount = BinaryPrimitives.ReadInt32LittleEndian(readBuf.AsSpan(consumed + ConstantsV2.OffsetMessageCount));

                    Logger.ReceiverReceivedLength(payloadBytes);

                    if (payloadBytes <= 0 || messageCount <= 0 || messageCount > 100_000)
                        throw new ProtocolViolationException($"Invalid V2 frame dimensions: payload={payloadBytes}, count={messageCount}");

                    var totalNeeded = ConstantsV2.FrameHeaderSize + payloadBytes;
                    if (readBuf.Length < totalNeeded)
                    {
                        // Grow adaptively up to 2 MB so 1KB frames (~1 MB) can coalesce multiple frames per commit
                        var growTo = totalNeeded <= LargeReadBufferSize
                            ? Math.Max(totalNeeded, LargeReadBufferSize)
                            : totalNeeded;
                        var grown = ArrayPool<byte>.Shared.Rent(growTo);
                        var unread = buffered - consumed;
                        if (unread > 0)
                            Buffer.BlockCopy(readBuf, consumed, grown, 0, unread);
                        ArrayPool<byte>.Shared.Return(readBuf);
                        readBuf = grown;
                        buffered = unread;
                        consumed = 0;
                    }
                    else if (readBuf.Length - consumed < totalNeeded)
                    {
                        CompactBuffer(readBuf, ref buffered, ref consumed);
                    }

                    // 3. Read remaining bytes for frame 0 (any extra pipelined frames arrive in the same ReadAsync!)
                    while (buffered - consumed < totalNeeded)
                    {
                        var read = await securedStream.ReadAsync(
                            readBuf.AsMemory(buffered, readBuf.Length - buffered),
                            cancellationToken).ConfigureAwait(false);

                        if (read == 0)
                            throw new ProtocolViolationException($"V2 stream ended prematurely: expected {payloadBytes} bytes");

                        buffered += read;
                    }

                    // 3b. Durable-mode non-blocking kernel buffer drain:
                    // When LMDB commits synchronously (full fsync), pipelined frames accumulate in the TCP socket
                    // receive buffer during each fsync. Pulling all immediately-available bytes up to 4 MB without
                    // blocking lets Step 4 coalesce all waiting frames into ONE fsync and ONE coalesced ACK!
                    if (_isDurableSync)
                    {
                        if (securedStream is NetworkStream netStream)
                        {
                            var available = netStream.Socket.Available;
                            if (available > 0)
                            {
                                if (readBuf.Length < LargeReadBufferSize)
                                {
                                    var grown = ArrayPool<byte>.Shared.Rent(LargeReadBufferSize);
                                    var unread = buffered - consumed;
                                    if (unread > 0)
                                        Buffer.BlockCopy(readBuf, consumed, grown, 0, unread);
                                    ArrayPool<byte>.Shared.Return(readBuf);
                                    readBuf = grown;
                                    buffered = unread;
                                    consumed = 0;
                                }
                                else if (consumed > 0 && readBuf.Length - buffered < available)
                                {
                                    CompactBuffer(readBuf, ref buffered, ref consumed);
                                }

                                while (available > 0 && buffered < readBuf.Length)
                                {
                                    var toRead = Math.Min(available, readBuf.Length - buffered);
                                    var extra = netStream.Read(readBuf.AsSpan(buffered, toRead));
                                    if (extra <= 0)
                                        break;
                                    buffered += extra;
                                    available = netStream.Socket.Available;
                                }
                            }
                        }
                        else if (buffered == readBuf.Length && readBuf.Length < TlsCoalesceBufferSize)
                        {
                            // For SslStream / wrapped streams on durable stores, grow to 2 MB once readBuf saturates
                            // so subsequent ReadAsync calls pull and coalesce multiple pipelined frames per fsync.
                            var grown = ArrayPool<byte>.Shared.Rent(TlsCoalesceBufferSize);
                            var unread = buffered - consumed;
                            if (unread > 0)
                                Buffer.BlockCopy(readBuf, consumed, grown, 0, unread);
                            ArrayPool<byte>.Shared.Return(readBuf);
                            readBuf = grown;
                            buffered = unread;
                            consumed = 0;
                        }
                    }

                    var payloadOffset = consumed + ConstantsV2.FrameHeaderSize;
                    if (!TryValidateV2Frame(readBuf, payloadOffset, payloadBytes, messageCount, out var firstQueueLen, out var allSameQueue, out var validationError))
                    {
                        Logger.ProtocolReadMessagesError(new FormatException(validationError));
                        await WriteSingleAckAsync(securedStream, ackBuf, seqId, ConstantsV2.StatusSerializationFailure, cancellationToken).ConfigureAwait(false);
                        throw new ProtocolViolationException("Failed to parse V2 wire format: " + validationError);
                    }

                    var firstQueueOffset = payloadOffset + MessageFormatV2.HeaderSize;
                    frames[0] = new RawV2FrameSlice(readBuf, payloadOffset, payloadBytes, messageCount, allSameQueue);
                    seqIds[0] = seqId;
                    consumed += totalNeeded;
                    var frameCount = 1;

                    // 4. Opportunistically coalesce any additional COMPLETE frames already sitting in readBuf
                    while (frameCount < MaxCoalescedFrames && buffered - consumed >= ConstantsV2.FrameHeaderSize)
                    {
                        var nextMagic = BinaryPrimitives.ReadUInt16LittleEndian(readBuf.AsSpan(consumed + ConstantsV2.OffsetMagic));
                        if (nextMagic != ConstantsV2.FrameMagic)
                            break;

                        var nextPayloadBytes = BinaryPrimitives.ReadInt32LittleEndian(readBuf.AsSpan(consumed + ConstantsV2.OffsetPayloadBytes));
                        var nextMessageCount = BinaryPrimitives.ReadInt32LittleEndian(readBuf.AsSpan(consumed + ConstantsV2.OffsetMessageCount));
                        if (nextPayloadBytes <= 0 || nextMessageCount <= 0 || nextMessageCount > 100_000)
                            break;

                        var nextTotalNeeded = ConstantsV2.FrameHeaderSize + nextPayloadBytes;
                        if (buffered - consumed < nextTotalNeeded)
                            break;

                        var nextPayloadOffset = consumed + ConstantsV2.FrameHeaderSize;
                        if (!TryValidateV2Frame(readBuf, nextPayloadOffset, nextPayloadBytes, nextMessageCount, out var nextQueueLen, out var nextSameQueue, out _))
                            break;

                        if (allSameQueue)
                        {
                            allSameQueue = nextSameQueue
                                && nextQueueLen == firstQueueLen
                                && readBuf.AsSpan(firstQueueOffset, firstQueueLen)
                                    .SequenceEqual(readBuf.AsSpan(nextPayloadOffset + MessageFormatV2.HeaderSize, nextQueueLen));
                        }

                        var nextSeqId = BinaryPrimitives.ReadInt32LittleEndian(readBuf.AsSpan(consumed + ConstantsV2.OffsetSequenceId));
                        frames[frameCount] = new RawV2FrameSlice(readBuf, nextPayloadOffset, nextPayloadBytes, nextMessageCount, nextSameQueue);
                        seqIds[frameCount] = nextSeqId;
                        consumed += nextTotalNeeded;
                        frameCount++;
                    }

                    // 5. Store all coalesced frames in ONE LMDB write transaction & send ONE coalesced ack WriteAsync
                    var storedCoalesced = false;
                    try
                    {
                        store.StoreRawIncomingV2Frames(frames.AsSpan(0, frameCount), serializer);
                        storedCoalesced = true;
                    }
                    catch (QueueDoesNotExistException) when (frameCount == 1)
                    {
                        await WriteSingleAckAsync(securedStream, ackBuf, seqIds[0], ConstantsV2.StatusQueueDoesNotExist, cancellationToken).ConfigureAwait(false);
                        ResetIfEmpty(ref buffered, ref consumed);
                        continue;
                    }
                    catch (Exception ex) when (frameCount == 1)
                    {
                        Logger.ProtocolProcessingError(ex);
                        await WriteSingleAckAsync(securedStream, ackBuf, seqIds[0], ConstantsV2.StatusProcessingFailure, cancellationToken).ConfigureAwait(false);
                        throw;
                    }
                    catch (Exception) when (frameCount > 1)
                    {
                        await StoreFramesIndividuallyAsync(
                            securedStream,
                            ackBuf,
                            frames,
                            seqIds,
                            frameCount,
                            receivedChannel,
                            onQueueReceived,
                            cancellationToken).ConfigureAwait(false);
                    }

                    if (storedCoalesced)
                    {
                        if (onQueueReceived is not null)
                        {
                            if (allSameQueue)
                            {
                                var qSpan = readBuf.AsSpan(firstQueueOffset, firstQueueLen);
                                var qName = _v2Serializer is not null
                                    ? _v2Serializer.InternUtf8String(qSpan)
                                    : Encoding.UTF8.GetString(qSpan);
                                onQueueReceived(qName);
                            }
                            else
                            {
                                NotifyQueuesV2(frames.AsSpan(0, frameCount), onQueueReceived);
                            }
                        }

                        if (!cancellationToken.IsCancellationRequested)
                        {
                            for (var f = 0; f < frameCount; f++)
                            {
                                var off = f * ConstantsV2.AckFrameSize;
                                BinaryPrimitives.WriteInt32LittleEndian(ackBuf.AsSpan(off), seqIds[f]);
                                ackBuf[off + 4] = ConstantsV2.StatusReceived;
                            }
                            await securedStream.WriteAsync(
                                ackBuf.AsMemory(0, frameCount * ConstantsV2.AckFrameSize),
                                cancellationToken).ConfigureAwait(false);
                        }

                        if (receivedChannel is not null)
                        {
                            await WriteFramesToChannelAsync(frames, frameCount, receivedChannel, cancellationToken).ConfigureAwait(false);
                        }
                    }

                    ResetIfEmpty(ref buffered, ref consumed);
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(readBuf);
                ArrayPool<byte>.Shared.Return(ackBuf);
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

    private async ValueTask StoreFramesIndividuallyAsync(
        Stream securedStream,
        byte[] ackBuf,
        RawV2FrameSlice[] frames,
        int[] seqIds,
        int frameCount,
        ChannelWriter<Message>? receivedChannel,
        Action<string>? onQueueReceived,
        CancellationToken cancellationToken)
    {
        for (var f = 0; f < frameCount; f++)
        {
            try
            {
                store.StoreRawIncomingV2Frames(frames.AsSpan(f, 1), serializer);
            }
            catch (QueueDoesNotExistException)
            {
                await WriteSingleAckAsync(securedStream, ackBuf, seqIds[f], ConstantsV2.StatusQueueDoesNotExist, cancellationToken).ConfigureAwait(false);
                continue;
            }
            catch (Exception ex)
            {
                Logger.ProtocolProcessingError(ex);
                await WriteSingleAckAsync(securedStream, ackBuf, seqIds[f], ConstantsV2.StatusProcessingFailure, cancellationToken).ConfigureAwait(false);
                throw;
            }

            if (onQueueReceived is not null)
                NotifyQueuesV2(frames.AsSpan(f, 1), onQueueReceived);

            if (!cancellationToken.IsCancellationRequested)
                await WriteSingleAckAsync(securedStream, ackBuf, seqIds[f], ConstantsV2.StatusReceived, cancellationToken).ConfigureAwait(false);

            if (receivedChannel is not null)
                await WriteSingleFrameToChannelAsync(frames[f], receivedChannel, cancellationToken).ConfigureAwait(false);
        }
    }

    private async ValueTask WriteFramesToChannelAsync(
        RawV2FrameSlice[] frames,
        int frameCount,
        ChannelWriter<Message> receivedChannel,
        CancellationToken cancellationToken)
    {
        for (var f = 0; f < frameCount; f++)
        {
            await WriteSingleFrameToChannelAsync(frames[f], receivedChannel, cancellationToken).ConfigureAwait(false);
        }
    }

    private async ValueTask WriteSingleFrameToChannelAsync(
        RawV2FrameSlice frame,
        ChannelWriter<Message> receivedChannel,
        CancellationToken cancellationToken)
    {
        var pos = 0;
        for (var m = 0; m < frame.MessageCount; m++)
        {
            var totalLen = BinaryPrimitives.ReadInt32LittleEndian(frame.Buffer.AsSpan(frame.Offset + pos));
            var msg = serializer.ToMessage(frame.Buffer.AsSpan(frame.Offset + pos, totalLen));
            await receivedChannel.WriteAsync(msg, cancellationToken).ConfigureAwait(false);
            pos += totalLen;
        }
    }

    private void NotifyQueuesV2(ReadOnlySpan<RawV2FrameSlice> frames, Action<string> onQueueReceived)
    {
        Span<byte> lastQueueBuf = stackalloc byte[128];
        var lastQueueLen = -1;

        for (var f = 0; f < frames.Length; f++)
        {
            var frame = frames[f];
            var span = frame.Span;
            var pos = 0;
            for (var m = 0; m < frame.MessageCount; m++)
            {
                var totalLen = BitConverter.IsLittleEndian
                    ? Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref MemoryMarshal.GetReference(span), pos))
                    : BinaryPrimitives.ReadInt32LittleEndian(span.Slice(pos));
                var queueLen = BitConverter.IsLittleEndian
                    ? Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref MemoryMarshal.GetReference(span), pos + MessageFormatV2.OffsetQueueByteLen))
                    : BinaryPrimitives.ReadUInt16LittleEndian(span.Slice(pos + MessageFormatV2.OffsetQueueByteLen));

                var queueSpan = span.Slice(pos + MessageFormatV2.HeaderSize, queueLen);
                if (lastQueueLen != queueLen
                    || queueLen > lastQueueBuf.Length
                    || !queueSpan.SequenceEqual(lastQueueBuf[..lastQueueLen]))
                {
                    var queueName = _v2Serializer is not null
                        ? _v2Serializer.InternUtf8String(queueSpan)
                        : Encoding.UTF8.GetString(queueSpan);
                    onQueueReceived(queueName);

                    if (queueLen <= lastQueueBuf.Length)
                    {
                        queueSpan.CopyTo(lastQueueBuf);
                        lastQueueLen = queueLen;
                    }
                    else
                    {
                        lastQueueLen = -1;
                    }
                }

                pos += totalLen;
            }
        }
    }

    private static bool TryValidateV2Frame(
        byte[] buffer,
        int offset,
        int length,
        int messageCount,
        out int firstQueueLen,
        out bool allSameQueue,
        out string? error)
    {
        var span = buffer.AsSpan(offset, length);
        ref var baseRef = ref MemoryMarshal.GetReference(span);
        var pos = 0;
        firstQueueLen = 0;
        allSameQueue = true;
        ReadOnlySpan<byte> firstQueueSpan = default;

        for (var i = 0; i < messageCount; i++)
        {
            if (pos + MessageFormatV2.HeaderSize > length)
            {
                error = $"Truncated V2 message header at index {i}";
                return false;
            }

            int totalLen;
            ushort flags;
            ushort queueLen;
            if (BitConverter.IsLittleEndian)
            {
                totalLen = Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref baseRef, pos + MessageFormatV2.OffsetTotalLength));
                flags = Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref baseRef, pos + MessageFormatV2.OffsetFlags));
                queueLen = Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref baseRef, pos + MessageFormatV2.OffsetQueueByteLen));
            }
            else
            {
                var msgSpan = span.Slice(pos);
                totalLen = BinaryPrimitives.ReadInt32LittleEndian(msgSpan.Slice(MessageFormatV2.OffsetTotalLength));
                flags = BinaryPrimitives.ReadUInt16LittleEndian(msgSpan.Slice(MessageFormatV2.OffsetFlags));
                queueLen = BinaryPrimitives.ReadUInt16LittleEndian(msgSpan.Slice(MessageFormatV2.OffsetQueueByteLen));
            }

            if (totalLen < MessageFormatV2.HeaderSize || pos + totalLen > length)
            {
                error = $"Invalid V2 message length {totalLen} at index {i}";
                return false;
            }

            if ((flags & MessageFormatV2.VersionMask) != MessageFormatV2.Version2)
            {
                error = $"Invalid V2 format version at index {i}";
                return false;
            }

            if (MessageFormatV2.HeaderSize + queueLen > totalLen)
            {
                error = $"Invalid V2 queue length {queueLen} at index {i}";
                return false;
            }

            if (i == 0)
            {
                firstQueueLen = queueLen;
                firstQueueSpan = span.Slice(pos + MessageFormatV2.HeaderSize, queueLen);
            }
            else if (allSameQueue)
            {
                if (queueLen != firstQueueLen || !span.Slice(pos + MessageFormatV2.HeaderSize, queueLen).SequenceEqual(firstQueueSpan))
                    allSameQueue = false;
            }

            pos += totalLen;
        }

        if (pos != length)
        {
            error = $"Trailing bytes after V2 frame: expected {length}, consumed {pos}";
            return false;
        }

        error = null;
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void CompactBuffer(byte[] buffer, ref int buffered, ref int consumed)
    {
        if (consumed == 0)
            return;

        var rem = buffered - consumed;
        if (rem > 0)
            Buffer.BlockCopy(buffer, consumed, buffer, 0, rem);
        buffered = rem;
        consumed = 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ResetIfEmpty(ref int buffered, ref int consumed)
    {
        if (consumed == buffered)
        {
            consumed = 0;
            buffered = 0;
        }
    }

    private static async ValueTask WriteSingleAckAsync(Stream stream, byte[] ackBuffer, int seqId, byte status, CancellationToken ct)
    {
        BinaryPrimitives.WriteInt32LittleEndian(ackBuffer, seqId);
        ackBuffer[4] = status;
        await stream.WriteAsync(ackBuffer.AsMemory(0, ConstantsV2.AckFrameSize), ct).ConfigureAwait(false);
    }
}
