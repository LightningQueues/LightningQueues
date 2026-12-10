using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;

namespace LightningQueues.Serialization.V2;

/// <summary>
/// High-performance single-pass serializer for the unified V2 Wire == Storage format.
/// Eliminates virtual IBufferWriter calls, double string scanning where possible,
/// and UTF-8 <-> UTF-16 transcoding on cached queue/URI/header strings.
/// </summary>
public sealed class V2MessageSerializer : IMessageSerializer
{
    private const string SentAttemptsHeaderKey = "sent-attempts";
    private const int Utf8CacheSize = 64; // Power of 2 for fast bitmask indexing
    private const int Utf8CacheMask = Utf8CacheSize - 1;
    private const int EncodeCacheSize = 128;
    private const int EncodeCacheMask = EncodeCacheSize - 1;
    private const int MaxCachedEncodeChars = 256;

    private readonly Utf8CacheEntry?[] _utf8Cache = new Utf8CacheEntry?[Utf8CacheSize];
    private static readonly Utf8EncodeCacheEntry?[] _encodeCache = new Utf8EncodeCacheEntry?[EncodeCacheSize];

    [ThreadStatic]
    private static byte[]? _tlsSingleBuffer;

    internal sealed class Utf8CacheEntry(byte[] utf8Bytes, string value)
    {
        public readonly byte[] Utf8Bytes = utf8Bytes;
        public readonly string Value = value;
        public readonly ReadOnlyMemory<char> Memory = value.AsMemory();
    }

    internal struct EncodeMruCache
    {
        public string? LastQueueText;
        public byte[]? LastQueueUtf8;
        public string? LastDestText;
        public byte[]? LastDestUtf8;
    }

    internal struct DecodeMruCache
    {
        public Utf8CacheEntry? LastQueue;
        public Utf8CacheEntry? LastDest;
    }

    internal readonly struct PreparedV2FastWrite(byte[]? queueUtf8, byte[]? destUtf8, byte[]? subQueueUtf8, int totalLength)
    {
        public readonly byte[]? QueueUtf8 = queueUtf8;
        public readonly byte[]? DestUtf8 = destUtf8;
        public readonly byte[]? SubQueueUtf8 = subQueueUtf8;
        public readonly int TotalLength = totalLength;
    }

    private sealed class Utf8EncodeCacheEntry(string text, byte[] utf8Bytes)
    {
        public readonly string Text = text;
        public readonly byte[] Utf8Bytes = utf8Bytes;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryResolveCachedUtf8(ReadOnlyMemory<char> mem, ref string? mruText, ref byte[]? mruUtf8, out byte[]? utf8)
    {
        if (mem.IsEmpty)
        {
            utf8 = null;
            return true;
        }

        if (!MemoryMarshal.TryGetString(mem, out var text, out var start, out var length)
            || start != 0 || length != text.Length || length > MaxCachedEncodeChars)
        {
            utf8 = null;
            return false;
        }

        if (ReferenceEquals(text, mruText))
        {
            utf8 = mruUtf8;
            return true;
        }

        var slot = (RuntimeHelpers.GetHashCode(text) >> 4) & EncodeCacheMask;
        var entry = _encodeCache[slot];
        byte[] bytes;
        if (entry is not null && ReferenceEquals(entry.Text, text))
            bytes = entry.Utf8Bytes;
        else
            bytes = PopulateEncodeCache(text, slot);

        mruText = text;
        mruUtf8 = bytes;
        utf8 = bytes;
        return true;
    }

    /// <summary>
    /// Single-lookup preparation for direct-to-page MDB_RESERVE serialization.
    /// Resolves Queue/Destination/SubQueue UTF-8 byte arrays once (using a batch MRU cache)
    /// and computes exact serialized length in O(1) without scanning UTF-16 strings.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static bool TryPrepareFastWrite(in Message message, ref EncodeMruCache mru, out PreparedV2FastWrite prepared)
    {
        if (message.Headers.Count != 0)
        {
            prepared = default;
            return false;
        }

        if (!TryResolveCachedUtf8(message.Queue, ref mru.LastQueueText, ref mru.LastQueueUtf8, out var qUtf8)
            || !TryResolveCachedUtf8(message.DestinationUri, ref mru.LastDestText, ref mru.LastDestUtf8, out var dUtf8))
        {
            prepared = default;
            return false;
        }

        byte[]? sqUtf8 = null;
        if (!message.SubQueue.IsEmpty)
        {
            sqUtf8 = TryGetCachedUtf8(message.SubQueue);
            if (sqUtf8 is null)
            {
                prepared = default;
                return false;
            }
        }

        var totalLen = MessageFormatV2.HeaderSize
            + (qUtf8?.Length ?? 0)
            + (dUtf8?.Length ?? 0)
            + (sqUtf8?.Length ?? 0)
            + message.Data.Length;

        prepared = new PreparedV2FastWrite(qUtf8, dUtf8, sqUtf8, totalLen);
        return true;
    }

    /// <summary>
    /// Writes a prepared header-free V2 message directly into a reserved LMDB mmap span
    /// with zero UTF-8 transcoding, zero cache lookups, and zero intermediate buffer copies.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void WritePreparedFast(Span<byte> destination, in Message message, in PreparedV2FastWrite prepared)
    {
        var qUtf8 = prepared.QueueUtf8;
        var dUtf8 = prepared.DestUtf8;
        var sqUtf8 = prepared.SubQueueUtf8;
        var qLen = qUtf8?.Length ?? 0;
        var dLen = dUtf8?.Length ?? 0;
        var sqLen = sqUtf8?.Length ?? 0;
        var dataSpan = message.Data.Span;
        var totalLength = prepared.TotalLength;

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

        if (BitConverter.IsLittleEndian)
        {
            ref var dst = ref MemoryMarshal.GetReference(destination);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetTotalLength), totalLength);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetSourceInstanceId), message.Id.SourceInstanceId);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetMessageIdentifier), message.Id.MessageIdentifier);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetSentAt), message.SentAt.ToBinary());
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetDeliverBy), deliverByBinary);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetMaxAttempts), maxAttempts);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetQueueByteLen), (ushort)qLen);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetDestinationByteLen), (ushort)dLen);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetSubQueueByteLen), (ushort)sqLen);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetHeaderCount), (ushort)0);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetDataLength), dataSpan.Length);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetSentAttempts), (ushort)0);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetFlags), flags);

            var pos = MessageFormatV2.HeaderSize;
            if (qLen > 0)
            {
                Unsafe.CopyBlockUnaligned(ref Unsafe.Add(ref dst, pos), ref MemoryMarshal.GetArrayDataReference(qUtf8!), (uint)qLen);
                pos += qLen;
            }
            if (dLen > 0)
            {
                Unsafe.CopyBlockUnaligned(ref Unsafe.Add(ref dst, pos), ref MemoryMarshal.GetArrayDataReference(dUtf8!), (uint)dLen);
                pos += dLen;
            }
            if (sqLen > 0)
            {
                Unsafe.CopyBlockUnaligned(ref Unsafe.Add(ref dst, pos), ref MemoryMarshal.GetArrayDataReference(sqUtf8!), (uint)sqLen);
                pos += sqLen;
            }
            if (!dataSpan.IsEmpty)
            {
                Unsafe.CopyBlockUnaligned(ref Unsafe.Add(ref dst, pos), ref MemoryMarshal.GetReference(dataSpan), (uint)dataSpan.Length);
            }
        }
        else
        {
            WriteMessage(destination, in message);
        }
    }

    /// <summary>
    /// Computes the exact serialized byte size of a contiguous chunk of V2 messages and determines whether
    /// all messages qualify for the zero-lookup template-stamped fast writer.
    /// </summary>
    internal static int GetBatchChunkPayloadSize(
        ReadOnlySpan<Message> chunk,
        ref EncodeMruCache mru,
        out bool canUseTemplate,
        out byte[]? sharedQueueUtf8,
        out byte[]? sharedDestUtf8)
    {
        canUseTemplate = false;
        sharedQueueUtf8 = null;
        sharedDestUtf8 = null;

        if (chunk.IsEmpty)
            return 0;

        ref readonly var first = ref chunk[0];
        byte[]? qUtf8 = null;
        byte[]? dUtf8 = null;
        var templateEligible = BitConverter.IsLittleEndian
            && first.Headers.Count == 0
            && first.SubQueue.IsEmpty
            && !first.DeliverBy.HasValue
            && !first.MaxAttempts.HasValue
            && first.SentAttempts == 0
            && TryResolveCachedUtf8(first.Queue, ref mru.LastQueueText, ref mru.LastQueueUtf8, out qUtf8)
            && TryResolveCachedUtf8(first.DestinationUri, ref mru.LastDestText, ref mru.LastDestUtf8, out dUtf8)
            && (MessageFormatV2.HeaderSize + (qUtf8?.Length ?? 0) + (dUtf8?.Length ?? 0)) <= 512;

        if (templateEligible)
        {
            var qText = mru.LastQueueText;
            var dText = mru.LastDestText;
            var qEmpty = first.Queue.IsEmpty;
            var dEmpty = first.DestinationUri.IsEmpty;
            var prefixLen = MessageFormatV2.HeaderSize + (qUtf8?.Length ?? 0) + (dUtf8?.Length ?? 0);
            var total = prefixLen + first.Data.Length;

            for (var i = 1; i < chunk.Length; i++)
            {
                ref readonly var m = ref chunk[i];
                if (m.Headers.Count != 0
                    || !m.SubQueue.IsEmpty
                    || m.DeliverBy.HasValue
                    || m.MaxAttempts.HasValue
                    || m.SentAttempts != 0
                    || m.Queue.IsEmpty != qEmpty
                    || m.DestinationUri.IsEmpty != dEmpty)
                {
                    templateEligible = false;
                    break;
                }

                if (!qEmpty && (!MemoryMarshal.TryGetString(m.Queue, out var mq, out var mqs, out var mql)
                    || mqs != 0 || mql != mq.Length || !ReferenceEquals(mq, qText)))
                {
                    templateEligible = false;
                    break;
                }

                if (!dEmpty && (!MemoryMarshal.TryGetString(m.DestinationUri, out var md, out var mds, out var mdl)
                    || mds != 0 || mdl != md.Length || !ReferenceEquals(md, dText)))
                {
                    templateEligible = false;
                    break;
                }

                total += prefixLen + m.Data.Length;
            }

            if (templateEligible)
            {
                canUseTemplate = true;
                sharedQueueUtf8 = qUtf8;
                sharedDestUtf8 = dUtf8;
                return total;
            }
        }

        // General exact-size path (handles headers, SubQueue, DeliverBy, MaxAttempts, or non-cached slices)
        var exactTotal = 0;
        for (var i = 0; i < chunk.Length; i++)
            exactTotal += GetSerializedSize(in chunk[i]);
        return exactTotal;
    }

    /// <summary>
    /// Serializes a V2 batch record ([12-byte BatchRecordHeader][V2Msg0]...[V2MsgN-1]) directly into a
    /// reserved LMDB mmap page. Uses a pre-built stack template when all messages share Queue/Destination
    /// and simple headers, eliminating per-message cache lookups and fixed-header field writes.
    /// </summary>
    internal static void WriteBatchChunkToReservedSpan(
        Span<byte> reservedSpan,
        ReadOnlySpan<Message> chunk,
        int payloadBytes,
        bool canUseTemplate,
        byte[]? sharedQueueUtf8,
        byte[]? sharedDestUtf8)
    {
        MessageFormatV2.WriteBatchRecordHeader(reservedSpan, chunk.Length, payloadBytes);
        var pos = MessageFormatV2.BatchRecordHeaderSize;

        if (canUseTemplate && BitConverter.IsLittleEndian)
        {
            var qLen = sharedQueueUtf8?.Length ?? 0;
            var dLen = sharedDestUtf8?.Length ?? 0;
            var templateLen = MessageFormatV2.HeaderSize + qLen + dLen;

            Span<byte> template = stackalloc byte[templateLen];
            template[..MessageFormatV2.HeaderSize].Clear();
            ref var tpl = ref MemoryMarshal.GetReference(template);
            var templateSourceId = chunk[0].Id.SourceInstanceId;
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref tpl, MessageFormatV2.OffsetSourceInstanceId), templateSourceId);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref tpl, MessageFormatV2.OffsetQueueByteLen), (ushort)qLen);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref tpl, MessageFormatV2.OffsetDestinationByteLen), (ushort)dLen);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref tpl, MessageFormatV2.OffsetFlags), MessageFormatV2.Version2);

            if (qLen > 0)
                Unsafe.CopyBlockUnaligned(ref Unsafe.Add(ref tpl, MessageFormatV2.HeaderSize), ref MemoryMarshal.GetArrayDataReference(sharedQueueUtf8!), (uint)qLen);
            if (dLen > 0)
                Unsafe.CopyBlockUnaligned(ref Unsafe.Add(ref tpl, MessageFormatV2.HeaderSize + qLen), ref MemoryMarshal.GetArrayDataReference(sharedDestUtf8!), (uint)dLen);

            ref var dstBase = ref MemoryMarshal.GetReference(reservedSpan);
            for (var i = 0; i < chunk.Length; i++)
            {
                ref readonly var msg = ref chunk[i];
                var dataSpan = msg.Data.Span;
                var dataLen = dataSpan.Length;
                var totalLen = templateLen + dataLen;
                ref var msgDst = ref Unsafe.Add(ref dstBase, pos);

                // Stamp the pre-built [72B header + Queue UTF-8 + Dest UTF-8] template in one copy
                Unsafe.CopyBlockUnaligned(ref msgDst, ref tpl, (uint)templateLen);

                // Fill only the per-message varying fields
                Unsafe.WriteUnaligned(ref msgDst, totalLen);
                if (msg.Id.SourceInstanceId != templateSourceId)
                    Unsafe.WriteUnaligned(ref Unsafe.Add(ref msgDst, MessageFormatV2.OffsetSourceInstanceId), msg.Id.SourceInstanceId);
                Unsafe.WriteUnaligned(ref Unsafe.Add(ref msgDst, MessageFormatV2.OffsetMessageIdentifier), msg.Id.MessageIdentifier);
                Unsafe.WriteUnaligned(ref Unsafe.Add(ref msgDst, MessageFormatV2.OffsetSentAt), msg.SentAt.ToBinary());
                Unsafe.WriteUnaligned(ref Unsafe.Add(ref msgDst, MessageFormatV2.OffsetDataLength), dataLen);

                if (dataLen > 0)
                {
                    Unsafe.CopyBlockUnaligned(
                        ref Unsafe.Add(ref msgDst, templateLen),
                        ref MemoryMarshal.GetReference(dataSpan),
                        (uint)dataLen);
                }

                pos += totalLen;
            }
            return;
        }

        for (var i = 0; i < chunk.Length; i++)
        {
            pos += WriteMessage(reservedSpan.Slice(pos), in chunk[i]);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static byte[]? TryGetCachedUtf8(ReadOnlyMemory<char> mem)
    {
        if (!MemoryMarshal.TryGetString(mem, out var text, out var start, out var length)
            || start != 0 || length != text.Length || length > MaxCachedEncodeChars)
        {
            return null;
        }

        var slot = (RuntimeHelpers.GetHashCode(text) >> 4) & EncodeCacheMask;
        var entry = _encodeCache[slot];
        if (entry is not null && ReferenceEquals(entry.Text, text))
            return entry.Utf8Bytes;

        return PopulateEncodeCache(text, slot);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static byte[] PopulateEncodeCache(string text, int slot)
    {
        var bytes = Encoding.UTF8.GetBytes(text);
        _encodeCache[slot] = new Utf8EncodeCacheEntry(text, bytes);
        return bytes;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int GetUtf8ByteCountCached(ReadOnlyMemory<char> mem)
    {
        if (mem.IsEmpty)
            return 0;
        var cached = TryGetCachedUtf8(mem);
        return cached is not null ? cached.Length : Encoding.UTF8.GetByteCount(mem.Span);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int WriteUtf8Cached(ReadOnlyMemory<char> mem, Span<byte> destination)
    {
        if (mem.IsEmpty)
            return 0;
        var cached = TryGetCachedUtf8(mem);
        if (cached is not null)
        {
            cached.AsSpan().CopyTo(destination);
            return cached.Length;
        }
        return Encoding.UTF8.GetBytes(mem.Span, destination);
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
    /// Uses the O(1) string-reference UTF-8 cache for Queue/Destination/SubQueue/Headers.
    /// </summary>
    public static int GetSerializedSize(in Message message)
    {
        var queueLen = GetUtf8ByteCountCached(message.Queue);
        var destLen = GetUtf8ByteCountCached(message.DestinationUri);
        var subQueueLen = GetUtf8ByteCountCached(message.SubQueue);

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
                    + GetUtf8ByteCountCached(key)
                    + GetUtf8ByteCountCached(val);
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
        if (destination.Length < MessageFormatV2.HeaderSize)
            throw new ArgumentException("Destination span too small for V2 header", nameof(destination));

        var pos = MessageFormatV2.HeaderSize;
        var queueLen = WriteUtf8Cached(message.Queue, destination.Slice(pos));
        pos += queueLen;

        var destLen = WriteUtf8Cached(message.DestinationUri, destination.Slice(pos));
        pos += destLen;

        var subQueueLen = WriteUtf8Cached(message.SubQueue, destination.Slice(pos));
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

                var kl = WriteUtf8Cached(k, destination.Slice(pos));
                pos += kl;
                var vl = WriteUtf8Cached(v, destination.Slice(pos));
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

        if (BitConverter.IsLittleEndian)
        {
            ref var dst = ref MemoryMarshal.GetReference(destination);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetTotalLength), totalLength);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetSourceInstanceId), message.Id.SourceInstanceId);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetMessageIdentifier), message.Id.MessageIdentifier);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetSentAt), message.SentAt.ToBinary());
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetDeliverBy), deliverByBinary);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetMaxAttempts), maxAttempts);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetQueueByteLen), (ushort)queueLen);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetDestinationByteLen), (ushort)destLen);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetSubQueueByteLen), (ushort)subQueueLen);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetHeaderCount), (ushort)writtenHeaderCount);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetDataLength), dataSpan.Length);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetSentAttempts), sentAttempts);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, MessageFormatV2.OffsetFlags), flags);
        }
        else
        {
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
        }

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
        DecodeMruCache mru = default;
        ToMessageCore(buffer, payloadSlab: null, ref dummyOffset, ref mru, out var result);
        return result;
    }

    /// <summary>
    /// Deserializes a V2 message while slicing its payload into a shared contiguous <paramref name="payloadSlab"/>,
    /// eliminating per-message byte[] allocations during batch reads while remaining 100% GC-safe.
    /// </summary>
    public Message ToMessage(ReadOnlySpan<byte> buffer, byte[] payloadSlab, ref int slabOffset)
    {
        DecodeMruCache mru = default;
        ToMessageCore(buffer, payloadSlab, ref slabOffset, ref mru, out var result);
        return result;
    }

    /// <summary>
    /// In-place batch deserializer writing directly to <paramref name="result"/> (avoiding a 200-byte struct return copy)
    /// and using <paramref name="mru"/> to skip UTF-8 hashing on repeated Queue and DestinationUri strings.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void ToMessageDirect(
        ReadOnlySpan<byte> buffer,
        byte[]? payloadSlab,
        ref int slabOffset,
        ref DecodeMruCache mru,
        out Message result)
        => ToMessageCore(buffer, payloadSlab, ref slabOffset, ref mru, out result);

    private void ToMessageCore(
        ReadOnlySpan<byte> buffer,
        byte[]? payloadSlab,
        ref int slabOffset,
        ref DecodeMruCache mru,
        out Message result)
    {
        if (buffer.Length < MessageFormatV2.HeaderSize)
            throw new ProtocolViolationException($"V2 message buffer too small: {buffer.Length} bytes");

        int totalLen;
        ushort flags;
        MessageId id;
        DateTime sentAt;
        DateTime? deliverBy = null;
        int? maxAttempts = null;
        ushort queueLen;
        ushort destLen;
        ushort subQueueLen;
        ushort headerCount;
        int dataLength;
        ushort sentAttempts;

        if (BitConverter.IsLittleEndian)
        {
            ref var src = ref MemoryMarshal.GetReference(buffer);
            totalLen = Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref src, MessageFormatV2.OffsetTotalLength));
            if (totalLen < MessageFormatV2.HeaderSize || totalLen > buffer.Length)
                throw new ProtocolViolationException($"Invalid V2 message length: {totalLen} (buffer: {buffer.Length})");

            flags = Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref src, MessageFormatV2.OffsetFlags));
            if ((flags & MessageFormatV2.VersionMask) != MessageFormatV2.Version2)
                throw new ProtocolViolationException($"Unsupported V2 message format version: {flags & MessageFormatV2.VersionMask}");

            id = new MessageId
            {
                SourceInstanceId = Unsafe.ReadUnaligned<Guid>(ref Unsafe.Add(ref src, MessageFormatV2.OffsetSourceInstanceId)),
                MessageIdentifier = Unsafe.ReadUnaligned<Guid>(ref Unsafe.Add(ref src, MessageFormatV2.OffsetMessageIdentifier))
            };

            sentAt = DateTime.FromBinary(Unsafe.ReadUnaligned<long>(ref Unsafe.Add(ref src, MessageFormatV2.OffsetSentAt)));

            if ((flags & MessageFormatV2.FlagHasDeliverBy) != 0)
            {
                deliverBy = DateTime.FromBinary(Unsafe.ReadUnaligned<long>(ref Unsafe.Add(ref src, MessageFormatV2.OffsetDeliverBy))).ToLocalTime();
            }

            if ((flags & MessageFormatV2.FlagHasMaxAttempts) != 0)
            {
                maxAttempts = Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref src, MessageFormatV2.OffsetMaxAttempts));
            }

            queueLen = Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref src, MessageFormatV2.OffsetQueueByteLen));
            destLen = Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref src, MessageFormatV2.OffsetDestinationByteLen));
            subQueueLen = Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref src, MessageFormatV2.OffsetSubQueueByteLen));
            headerCount = Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref src, MessageFormatV2.OffsetHeaderCount));
            dataLength = Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref src, MessageFormatV2.OffsetDataLength));
            sentAttempts = Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref src, MessageFormatV2.OffsetSentAttempts));
        }
        else
        {
            totalLen = BinaryPrimitives.ReadInt32LittleEndian(buffer.Slice(MessageFormatV2.OffsetTotalLength));
            if (totalLen < MessageFormatV2.HeaderSize || totalLen > buffer.Length)
                throw new ProtocolViolationException($"Invalid V2 message length: {totalLen} (buffer: {buffer.Length})");

            flags = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(MessageFormatV2.OffsetFlags));
            if ((flags & MessageFormatV2.VersionMask) != MessageFormatV2.Version2)
                throw new ProtocolViolationException($"Unsupported V2 message format version: {flags & MessageFormatV2.VersionMask}");

            id = new MessageId
            {
                SourceInstanceId = new Guid(buffer.Slice(MessageFormatV2.OffsetSourceInstanceId, 16)),
                MessageIdentifier = new Guid(buffer.Slice(MessageFormatV2.OffsetMessageIdentifier, 16))
            };

            sentAt = DateTime.FromBinary(BinaryPrimitives.ReadInt64LittleEndian(buffer.Slice(MessageFormatV2.OffsetSentAt)));

            if ((flags & MessageFormatV2.FlagHasDeliverBy) != 0)
            {
                deliverBy = DateTime.FromBinary(BinaryPrimitives.ReadInt64LittleEndian(buffer.Slice(MessageFormatV2.OffsetDeliverBy))).ToLocalTime();
            }

            if ((flags & MessageFormatV2.FlagHasMaxAttempts) != 0)
            {
                maxAttempts = BinaryPrimitives.ReadInt32LittleEndian(buffer.Slice(MessageFormatV2.OffsetMaxAttempts));
            }

            queueLen = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(MessageFormatV2.OffsetQueueByteLen));
            destLen = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(MessageFormatV2.OffsetDestinationByteLen));
            subQueueLen = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(MessageFormatV2.OffsetSubQueueByteLen));
            headerCount = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(MessageFormatV2.OffsetHeaderCount));
            dataLength = BinaryPrimitives.ReadInt32LittleEndian(buffer.Slice(MessageFormatV2.OffsetDataLength));
            sentAttempts = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(MessageFormatV2.OffsetSentAttempts));
        }

        var pos = MessageFormatV2.HeaderSize;
        if (pos + queueLen + destLen + subQueueLen > totalLen)
            throw new ProtocolViolationException("V2 message truncated in string section");

        ReadOnlyMemory<char> queue;
        if (queueLen > 0)
        {
            var qSpan = buffer.Slice(pos, queueLen);
            if (mru.LastQueue is { } lq && qSpan.SequenceEqual(lq.Utf8Bytes))
            {
                queue = lq.Memory;
            }
            else
            {
                var entry = InternUtf8Entry(qSpan);
                mru.LastQueue = entry;
                queue = entry.Memory;
            }
            pos += queueLen;
        }
        else
        {
            queue = string.Empty.AsMemory();
        }

        ReadOnlyMemory<char> destUri;
        if (destLen > 0)
        {
            var dSpan = buffer.Slice(pos, destLen);
            if (mru.LastDest is { } ld && dSpan.SequenceEqual(ld.Utf8Bytes))
            {
                destUri = ld.Memory;
            }
            else
            {
                var entry = InternUtf8Entry(dSpan);
                mru.LastDest = entry;
                destUri = entry.Memory;
            }
            pos += destLen;
        }
        else
        {
            destUri = string.Empty.AsMemory();
        }

        var subQueue = subQueueLen > 0 ? InternUtf8(buffer.Slice(pos, subQueueLen)) : string.Empty.AsMemory();
        pos += subQueueLen;

        FixedHeaders headers = default;
        if (headerCount > 0)
        {
            string? k0 = null, v0 = null;
            string? k1 = null, v1 = null;
            string? k2 = null, v2 = null;
            string? k3 = null, v3 = null;
            KeyValuePair<string, string>[]? overflow = headerCount > 4
                ? new KeyValuePair<string, string>[headerCount - 4]
                : null;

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

                var keyStr = kl > 0 ? InternUtf8String(buffer.Slice(pos, kl)) : string.Empty;
                pos += kl;
                var valStr = vl > 0 ? Encoding.UTF8.GetString(buffer.Slice(pos, vl)) : string.Empty;
                pos += vl;

                if (i < 4)
                {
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
                    overflow![i - 4] = new KeyValuePair<string, string>(keyStr, valStr);
                }
            }

            headers = overflow is null
                ? FixedHeaders.CreateDirect(k0, v0, k1, v1, k2, v2, k3, v3)
                : FixedHeaders.FromInlineAndOverflow(k0, v0, k1, v1, k2, v2, k3, v3, overflow);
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

        result = new Message(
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

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private Utf8CacheEntry InternUtf8Entry(ReadOnlySpan<byte> utf8Bytes)
    {
        var slot = HashUtf8(utf8Bytes) & Utf8CacheMask;
        var entry = _utf8Cache[slot];
        if (entry is not null && utf8Bytes.SequenceEqual(entry.Utf8Bytes))
            return entry;

        return InternUtf8Slow(utf8Bytes, slot);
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
    internal string InternUtf8String(ReadOnlySpan<byte> utf8Bytes)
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
            ref var r = ref MemoryMarshal.GetReference(bytes);
            h ^= Unsafe.ReadUnaligned<uint>(ref r);
            h = (h << 13) | (h >> 19);
            h ^= Unsafe.ReadUnaligned<uint>(ref Unsafe.Add(ref r, len - 4));
            if (len >= 12)
            {
                h ^= Unsafe.ReadUnaligned<uint>(ref Unsafe.Add(ref r, len >> 1));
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
