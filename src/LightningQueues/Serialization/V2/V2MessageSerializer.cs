using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Runtime.CompilerServices;
using System.Text;

namespace LightningQueues.Serialization.V2;

/// <summary>
/// High-performance single-pass serializer for the unified V2 Wire == Storage format.
/// Eliminates virtual IBufferWriter calls, double string scanning where possible,
/// and UTF-8 -> UTF-16 decoding on cached queue/URI strings.
/// </summary>
public sealed class V2MessageSerializer : IMessageSerializer
{
    private const string SentAttemptsHeaderKey = "sent-attempts";
    private const int Utf8CacheSize = 64; // Power of 2 for fast bitmask indexing
    private const int Utf8CacheMask = Utf8CacheSize - 1;

    private readonly Utf8CacheEntry?[] _utf8Cache = new Utf8CacheEntry?[Utf8CacheSize];

    [ThreadStatic]
    private static byte[]? _tlsSingleBuffer;

    private sealed class Utf8CacheEntry(byte[] utf8Bytes, string value)
    {
        public readonly byte[] Utf8Bytes = utf8Bytes;
        public readonly string Value = value;
        public readonly ReadOnlyMemory<char> Memory = value.AsMemory();
    }

    public int FormatVersion => 2;

    public RawOutgoingMessage ReadOutgoingRouting(ReadOnlyMemory<byte> rawBytes)
        => MessageFormatV2.ReadOutgoingMessage(rawBytes);

    public int SplitBatch(byte[] batchArray, int offset, int length, RawMessageInfo[] output)
        => MessageFormatV2.SplitBatch(batchArray, offset, length, output);

    public bool TryReadRoutingSpans(
        ReadOnlySpan<byte> rawMessage,
        out ReadOnlySpan<byte> messageId,
        out ReadOnlySpan<byte> queueUtf8,
        out ReadOnlySpan<byte> destinationUtf8)
        => MessageFormatV2.TryReadRoutingSpans(rawMessage, out messageId, out queueUtf8, out destinationUtf8);

    /// <summary>
    /// Computes the exact serialized byte size of a single V2 message.
    /// </summary>
    public static int GetSerializedSize(in Message message)
    {
        var queueLen = Encoding.UTF8.GetByteCount(message.Queue.Span);
        var destLen = Encoding.UTF8.GetByteCount(message.DestinationUri.Span);
        var subQueueLen = Encoding.UTF8.GetByteCount(message.SubQueue.Span);

        var headersBytes = 0;
        var headerCount = message.Headers.Count;
        if (headerCount > 0)
        {
            var sentAttemptsKeySpan = SentAttemptsHeaderKey.AsSpan();
            for (var i = 0; i < headerCount; i++)
            {
                var (key, val) = message.Headers.GetHeaderAt(i);
                if (key.Span.SequenceEqual(sentAttemptsKeySpan))
                    continue; // Stored in fixed header SentAttempts field
                headersBytes += sizeof(ushort) * 2
                    + Encoding.UTF8.GetByteCount(key.Span)
                    + Encoding.UTF8.GetByteCount(val.Span);
            }
        }

        return MessageFormatV2.HeaderSize + queueLen + destLen + subQueueLen + headersBytes + message.Data.Length;
    }

    /// <summary>
    /// Computes an upper bound on serialized size using pure integer arithmetic (zero UTF-8 scanning).
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int GetMaxSerializedSize(in Message message)
    {
        var charCount = message.Queue.Length + message.DestinationUri.Length + message.SubQueue.Length;
        var headerCount = message.Headers.Count;
        var headerOverhead = 0;
        for (var i = 0; i < headerCount; i++)
        {
            var (k, v) = message.Headers.GetHeaderAt(i);
            charCount += k.Length + v.Length;
            headerOverhead += sizeof(ushort) * 2;
        }
        return MessageFormatV2.HeaderSize + (charCount * 3) + headerOverhead + message.Data.Length;
    }

    /// <summary>
    /// Single-pass writer: encodes UTF-8 strings directly into <paramref name="destination"/>
    /// starting at offset 72 without calling GetByteCount first, then writes the 72-byte header.
    /// Caller must ensure <paramref name="destination"/> has at least <see cref="GetMaxSerializedSize"/> bytes
    /// (or <see cref="GetSerializedSize"/> bytes).
    /// </summary>
    public static int WriteMessage(Span<byte> destination, in Message message)
    {
        var queueSpan = message.Queue.Span;
        var destSpan = message.DestinationUri.Span;
        var subQueueSpan = message.SubQueue.Span;

        var pos = MessageFormatV2.HeaderSize;
        var queueLen = queueSpan.IsEmpty ? 0 : Encoding.UTF8.GetBytes(queueSpan, destination.Slice(pos));
        pos += queueLen;

        var destLen = destSpan.IsEmpty ? 0 : Encoding.UTF8.GetBytes(destSpan, destination.Slice(pos));
        pos += destLen;

        var subQueueLen = subQueueSpan.IsEmpty ? 0 : Encoding.UTF8.GetBytes(subQueueSpan, destination.Slice(pos));
        pos += subQueueLen;

        if (queueLen > ushort.MaxValue || destLen > ushort.MaxValue || subQueueLen > ushort.MaxValue)
            throw new InvalidOperationException("Queue, DestinationUri, or SubQueue exceeds maximum V2 UTF-8 length (65535 bytes)");

        var rawHeaderCount = message.Headers.Count;
        var writtenHeaderCount = 0;
        ushort sentAttempts = 0;

        if (rawHeaderCount > 0)
        {
            var sentAttemptsKeySpan = SentAttemptsHeaderKey.AsSpan();
            for (var i = 0; i < rawHeaderCount; i++)
            {
                var (k, v) = message.Headers.GetHeaderAt(i);
                if (k.Span.SequenceEqual(sentAttemptsKeySpan))
                {
                    if (int.TryParse(v.Span, out var parsed) && parsed > 0)
                        sentAttempts = (ushort)Math.Min(parsed, ushort.MaxValue);
                    continue;
                }

                var headerLenPos = pos;
                pos += sizeof(ushort) * 2;

                var kl = k.IsEmpty ? 0 : Encoding.UTF8.GetBytes(k.Span, destination.Slice(pos));
                pos += kl;
                var vl = v.IsEmpty ? 0 : Encoding.UTF8.GetBytes(v.Span, destination.Slice(pos));
                pos += vl;

                if (kl > ushort.MaxValue || vl > ushort.MaxValue)
                    throw new InvalidOperationException("Header key or value exceeds maximum V2 UTF-8 length");

                BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(headerLenPos), (ushort)kl);
                BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(headerLenPos + sizeof(ushort)), (ushort)vl);
                writtenHeaderCount++;
            }
        }

        var dataSpan = message.Data.Span;
        if (!dataSpan.IsEmpty)
        {
            dataSpan.CopyTo(destination.Slice(pos, dataSpan.Length));
            pos += dataSpan.Length;
        }

        var totalLength = pos;

        // Write 72-byte fixed header
        ushort flags = MessageFormatV2.Version2;
        long deliverByBinary = 0;
        if (message.DeliverBy.HasValue)
        {
            flags |= MessageFormatV2.FlagHasDeliverBy;
            deliverByBinary = message.DeliverBy.Value.ToBinary();
        }

        var maxAttempts = 0;
        if (message.MaxAttempts.HasValue)
        {
            flags |= MessageFormatV2.FlagHasMaxAttempts;
            maxAttempts = message.MaxAttempts.Value;
        }

        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(MessageFormatV2.OffsetTotalLength), totalLength);
        message.Id.SourceInstanceId.TryWriteBytes(destination.Slice(MessageFormatV2.OffsetSourceInstanceId, 16));
        message.Id.MessageIdentifier.TryWriteBytes(destination.Slice(MessageFormatV2.OffsetMessageIdentifier, 16));
        BinaryPrimitives.WriteInt64LittleEndian(destination.Slice(MessageFormatV2.OffsetSentAt), message.SentAt.ToBinary());
        BinaryPrimitives.WriteInt64LittleEndian(destination.Slice(MessageFormatV2.OffsetDeliverBy), deliverByBinary);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(MessageFormatV2.OffsetMaxAttempts), maxAttempts);
        BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(MessageFormatV2.OffsetQueueByteLen), (ushort)queueLen);
        BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(MessageFormatV2.OffsetDestinationByteLen), (ushort)destLen);
        BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(MessageFormatV2.OffsetSubQueueByteLen), (ushort)subQueueLen);
        BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(MessageFormatV2.OffsetHeaderCount), (ushort)writtenHeaderCount);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(MessageFormatV2.OffsetDataLength), dataSpan.Length);
        BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(MessageFormatV2.OffsetSentAttempts), sentAttempts);
        BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(MessageFormatV2.OffsetFlags), flags);

        return totalLength;
    }

    public ReadOnlySpan<byte> AsSpan(Message message)
    {
        var maxSize = GetMaxSerializedSize(in message);
        var buf = _tlsSingleBuffer;
        if (buf is null || buf.Length < maxSize)
        {
            buf = new byte[Math.Max(maxSize, 1024)];
            _tlsSingleBuffer = buf;
        }

        var written = WriteMessage(buf, in message);
        return buf.AsSpan(0, written);
    }

    public ReadOnlyMemory<byte> ToMemory(List<Message> messages)
    {
        // Compute exact total batch size: 4-byte count + all messages
        var totalSize = sizeof(int);
        for (var i = 0; i < messages.Count; i++)
        {
            var msg = messages[i];
            totalSize += GetSerializedSize(in msg);
        }

        // Return an owned array so async callers cannot have bytes overwritten across awaits
        var buffer = GC.AllocateUninitializedArray<byte>(totalSize);
        BinaryPrimitives.WriteInt32LittleEndian(buffer, messages.Count);
        var pos = sizeof(int);
        for (var i = 0; i < messages.Count; i++)
        {
            var msg = messages[i];
            pos += WriteMessage(buffer.AsSpan(pos), in msg);
        }

        return buffer;
    }

    public IList<Message> ReadMessages(ReadOnlySequence<byte> buffer)
    {
        if (buffer.IsSingleSegment)
        {
            return ReadMessages(buffer.FirstSpan);
        }

        var length = (int)buffer.Length;
        var rented = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            buffer.CopyTo(rented);
            return ReadMessages(rented.AsSpan(0, length));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    public IList<Message> ReadMessages(ReadOnlySpan<byte> span)
    {
        if (span.Length < sizeof(int))
            throw new EndOfStreamException("Failed to read message count");

        var count = BinaryPrimitives.ReadInt32LittleEndian(span);
        if (count < 0 || count > 100_000)
            throw new ProtocolViolationException($"Invalid message count: {count}");

        List<Message> result = [with(count)];
        var pos = sizeof(int);
        for (var i = 0; i < count; i++)
        {
            if (pos + MessageFormatV2.HeaderSize > span.Length)
                throw new EndOfStreamException("Truncated V2 message in batch");

            var msgLen = BinaryPrimitives.ReadInt32LittleEndian(span.Slice(pos));
            if (msgLen < MessageFormatV2.HeaderSize || pos + msgLen > span.Length)
                throw new EndOfStreamException("Invalid V2 message length in batch");

            result.Add(ToMessage(span.Slice(pos, msgLen)));
            pos += msgLen;
        }

        return result;
    }

    public Message ToMessage(ReadOnlySpan<byte> buffer)
    {
        var dummyOffset = 0;
        return ToMessageCore(buffer, payloadSlab: null, ref dummyOffset);
    }

    /// <summary>
    /// Deserializes a V2 message while slicing its payload into a shared contiguous <paramref name="payloadSlab"/>,
    /// eliminating per-message byte[] allocations during batch reads while remaining 100% GC-safe.
    /// </summary>
    public Message ToMessage(ReadOnlySpan<byte> buffer, byte[] payloadSlab, ref int slabOffset)
        => ToMessageCore(buffer, payloadSlab, ref slabOffset);

    private Message ToMessageCore(ReadOnlySpan<byte> buffer, byte[]? payloadSlab, ref int slabOffset)
    {
        if (buffer.Length < MessageFormatV2.HeaderSize)
            throw new ProtocolViolationException($"V2 message buffer too small: {buffer.Length} bytes");

        var totalLen = BinaryPrimitives.ReadInt32LittleEndian(buffer.Slice(MessageFormatV2.OffsetTotalLength));
        if (totalLen < MessageFormatV2.HeaderSize || totalLen > buffer.Length)
            throw new ProtocolViolationException($"Invalid V2 message length: {totalLen} (buffer: {buffer.Length})");

        var flags = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(MessageFormatV2.OffsetFlags));
        if ((flags & MessageFormatV2.VersionMask) != MessageFormatV2.Version2)
            throw new ProtocolViolationException($"Unsupported V2 message format version: {flags & MessageFormatV2.VersionMask}");

        var id = new MessageId
        {
            SourceInstanceId = new Guid(buffer.Slice(MessageFormatV2.OffsetSourceInstanceId, 16)),
            MessageIdentifier = new Guid(buffer.Slice(MessageFormatV2.OffsetMessageIdentifier, 16))
        };

        var sentAt = DateTime.FromBinary(BinaryPrimitives.ReadInt64LittleEndian(buffer.Slice(MessageFormatV2.OffsetSentAt)));

        DateTime? deliverBy = null;
        if ((flags & MessageFormatV2.FlagHasDeliverBy) != 0)
        {
            deliverBy = DateTime.FromBinary(BinaryPrimitives.ReadInt64LittleEndian(buffer.Slice(MessageFormatV2.OffsetDeliverBy))).ToLocalTime();
        }

        int? maxAttempts = null;
        if ((flags & MessageFormatV2.FlagHasMaxAttempts) != 0)
        {
            maxAttempts = BinaryPrimitives.ReadInt32LittleEndian(buffer.Slice(MessageFormatV2.OffsetMaxAttempts));
        }

        var queueLen = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(MessageFormatV2.OffsetQueueByteLen));
        var destLen = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(MessageFormatV2.OffsetDestinationByteLen));
        var subQueueLen = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(MessageFormatV2.OffsetSubQueueByteLen));
        var headerCount = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(MessageFormatV2.OffsetHeaderCount));
        var dataLength = BinaryPrimitives.ReadInt32LittleEndian(buffer.Slice(MessageFormatV2.OffsetDataLength));
        var sentAttempts = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(MessageFormatV2.OffsetSentAttempts));

        var pos = MessageFormatV2.HeaderSize;
        if (pos + queueLen + destLen + subQueueLen > totalLen)
            throw new ProtocolViolationException("V2 message truncated in string section");

        var queue = queueLen > 0 ? InternUtf8(buffer.Slice(pos, queueLen)) : string.Empty.AsMemory();
        pos += queueLen;

        var destUri = destLen > 0 ? InternUtf8(buffer.Slice(pos, destLen)) : string.Empty.AsMemory();
        pos += destLen;

        var subQueue = subQueueLen > 0 ? InternUtf8(buffer.Slice(pos, subQueueLen)) : string.Empty.AsMemory();
        pos += subQueueLen;

        FixedHeaders headers = default;
        if (headerCount > 0)
        {
            string? k0 = null, v0 = null;
            string? k1 = null, v1 = null;
            string? k2 = null, v2 = null;
            string? k3 = null, v3 = null;

            for (var i = 0; i < headerCount; i++)
            {
                if (pos + sizeof(ushort) * 2 > totalLen)
                    throw new ProtocolViolationException("V2 message truncated in header lengths");

                var kl = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(pos));
                pos += sizeof(ushort);
                var vl = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(pos));
                pos += sizeof(ushort);

                if (pos + kl + vl > totalLen)
                    throw new ProtocolViolationException("V2 message truncated in header data");

                if (i < 4)
                {
                    var keyStr = kl > 0 ? InternUtf8String(buffer.Slice(pos, kl)) : string.Empty;
                    pos += kl;
                    var valStr = vl > 0 ? Encoding.UTF8.GetString(buffer.Slice(pos, vl)) : string.Empty;
                    pos += vl;

                    switch (i)
                    {
                        case 0: k0 = keyStr; v0 = valStr; break;
                        case 1: k1 = keyStr; v1 = valStr; break;
                        case 2: k2 = keyStr; v2 = valStr; break;
                        case 3: k3 = keyStr; v3 = valStr; break;
                    }
                }
                else
                {
                    pos += kl + vl;
                }
            }

            headers = FixedHeaders.CreateDirect(k0, v0, k1, v1, k2, v2, k3, v3);
        }

        if (sentAttempts > 0)
        {
            headers = headers.WithSentAttempts(sentAttempts);
        }

        ReadOnlyMemory<byte> data = default;
        if (dataLength > 0)
        {
            if (pos + dataLength > totalLen)
                throw new ProtocolViolationException("V2 message truncated in payload data");

            if (payloadSlab is not null && slabOffset + dataLength <= payloadSlab.Length)
            {
                buffer.Slice(pos, dataLength).CopyTo(payloadSlab.AsSpan(slabOffset, dataLength));
                data = new ReadOnlyMemory<byte>(payloadSlab, slabOffset, dataLength);
                slabOffset += dataLength;
            }
            else
            {
                var dataArray = GC.AllocateUninitializedArray<byte>(dataLength);
                buffer.Slice(pos, dataLength).CopyTo(dataArray);
                data = dataArray;
            }
        }

        return new Message(
            id: id,
            data: data,
            queue: queue,
            sentAt: sentAt,
            subQueue: subQueue,
            destinationUri: destUri,
            deliverBy: deliverBy,
            maxAttempts: maxAttempts,
            headers: headers);
    }

    /// <summary>
    /// Direct-mapped lock-free UTF-8 byte-keyed intern cache.
    /// Completely avoids Encoding.UTF8.GetChars / string allocations on cache hits.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private ReadOnlyMemory<char> InternUtf8(ReadOnlySpan<byte> utf8Bytes)
    {
        var slot = HashUtf8(utf8Bytes) & Utf8CacheMask;
        var entry = _utf8Cache[slot];
        if (entry is not null && utf8Bytes.SequenceEqual(entry.Utf8Bytes))
            return entry.Memory;

        return InternUtf8Slow(utf8Bytes, slot).Memory;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private string InternUtf8String(ReadOnlySpan<byte> utf8Bytes)
    {
        var slot = HashUtf8(utf8Bytes) & Utf8CacheMask;
        var entry = _utf8Cache[slot];
        if (entry is not null && utf8Bytes.SequenceEqual(entry.Utf8Bytes))
            return entry.Value;

        return InternUtf8Slow(utf8Bytes, slot).Value;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private Utf8CacheEntry InternUtf8Slow(ReadOnlySpan<byte> utf8Bytes, int slot)
    {
        var str = Encoding.UTF8.GetString(utf8Bytes);
        var entry = new Utf8CacheEntry(utf8Bytes.ToArray(), str);
        _utf8Cache[slot] = entry;
        return entry;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int HashUtf8(ReadOnlySpan<byte> bytes)
    {
        var len = bytes.Length;
        uint h = (uint)len * 2654435761u;
        if (len >= 4)
        {
            h ^= BinaryPrimitives.ReadUInt32LittleEndian(bytes);
            h = (h << 13) | (h >> 19);
            h ^= BinaryPrimitives.ReadUInt32LittleEndian(bytes.Slice(len - 4));
            if (len >= 12)
            {
                h ^= BinaryPrimitives.ReadUInt32LittleEndian(bytes.Slice(len >> 1));
            }
        }
        else
        {
            for (var i = 0; i < len; i++)
                h = (h * 31u) ^ bytes[i];
        }
        h ^= h >> 16;
        return (int)h;
    }
}
