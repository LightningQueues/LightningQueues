using System;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;

namespace LightningQueues.Serialization.V2;

/// <summary>
/// Unified V2 binary wire and storage format (Wire Format == Storage Format).
///
/// Layout (72-byte little-endian fixed header + contiguous variable section):
///   [0..3]    int32   TotalMessageLength (includes the 72-byte header)
///   [4..19]   Guid    SourceInstanceId
///   [20..35]  Guid    MessageIdentifier (LMDB key at fixed offset 20)
///   [36..43]  int64   SentAt (DateTime.ToBinary())
///   [44..51]  int64   DeliverBy (DateTime.ToBinary(), 0 if unset)
///   [52..55]  int32   MaxAttempts (0 if unset)
///   [56..57]  ushort  QueueByteLen (UTF-8 byte length; starts at offset 72)
///   [58..59]  ushort  DestinationByteLen (UTF-8 byte length; starts at 72 + QueueByteLen)
///   [60..61]  ushort  SubQueueByteLen (UTF-8 byte length)
///   [62..63]  ushort  HeaderCount
///   [64..67]  int32   DataLength
///   [68..69]  ushort  SentAttempts
///   [70..71]  ushort  Flags (bits 0..3 = Version(2), bit 4 = HasDeliverBy, bit 5 = HasMaxAttempts)
///   [72..]    Variable section: Queue UTF-8 | Destination UTF-8 | SubQueue UTF-8 | Headers | Data
/// </summary>
public static class MessageFormatV2
{
    public const int HeaderSize = 72;

    /// <summary>
    /// Header size of a V2 chunked storage batch record:
    /// [0..3]  int32 BatchRecordMagic (negative sentinel 0x8002514C; single V2 messages always have TotalLength >= 72)
    /// [4..7]  int32 MessageCount
    /// [8..11] int32 PayloadBytes (concatenated raw V2 messages starting at offset 12, identical to V2 wire frame payload)
    /// </summary>
    public const int BatchRecordHeaderSize = 12;
    public const int BatchRecordMagic = unchecked((int)0x8002514C);
    public const int BatchOffsetMessageCount = 4;
    public const int BatchOffsetPayloadBytes = 8;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool IsBatchRecord(ReadOnlySpan<byte> rawRecord)
        => rawRecord.Length >= BatchRecordHeaderSize
           && (BitConverter.IsLittleEndian
               ? Unsafe.ReadUnaligned<int>(ref MemoryMarshal.GetReference(rawRecord))
               : BinaryPrimitives.ReadInt32LittleEndian(rawRecord)) == BatchRecordMagic;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void WriteBatchRecordHeader(Span<byte> destination, int messageCount, int payloadBytes)
    {
        if (BitConverter.IsLittleEndian)
        {
            ref var dst = ref MemoryMarshal.GetReference(destination);
            Unsafe.WriteUnaligned(ref dst, BatchRecordMagic);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, BatchOffsetMessageCount), messageCount);
            Unsafe.WriteUnaligned(ref Unsafe.Add(ref dst, BatchOffsetPayloadBytes), payloadBytes);
        }
        else
        {
            BinaryPrimitives.WriteInt32LittleEndian(destination, BatchRecordMagic);
            BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(BatchOffsetMessageCount), messageCount);
            BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(BatchOffsetPayloadBytes), payloadBytes);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void ReadBatchRecordHeader(ReadOnlySpan<byte> rawRecord, out int messageCount, out int payloadBytes)
    {
        if (BitConverter.IsLittleEndian)
        {
            ref var src = ref MemoryMarshal.GetReference(rawRecord);
            messageCount = Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref src, BatchOffsetMessageCount));
            payloadBytes = Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref src, BatchOffsetPayloadBytes));
        }
        else
        {
            messageCount = BinaryPrimitives.ReadInt32LittleEndian(rawRecord.Slice(BatchOffsetMessageCount));
            payloadBytes = BinaryPrimitives.ReadInt32LittleEndian(rawRecord.Slice(BatchOffsetPayloadBytes));
        }
    }

    public const int OffsetTotalLength = 0;
    public const int OffsetSourceInstanceId = 4;
    public const int OffsetMessageIdentifier = 20;
    public const int OffsetSentAt = 36;
    public const int OffsetDeliverBy = 44;
    public const int OffsetMaxAttempts = 52;
    public const int OffsetQueueByteLen = 56;
    public const int OffsetDestinationByteLen = 58;
    public const int OffsetSubQueueByteLen = 60;
    public const int OffsetHeaderCount = 62;
    public const int OffsetDataLength = 64;
    public const int OffsetSentAttempts = 68;
    public const int OffsetFlags = 70;

    public const ushort VersionMask = 0x000F;
    public const ushort Version2 = 0x0002;
    public const ushort FlagHasDeliverBy = 0x0010;
    public const ushort FlagHasMaxAttempts = 0x0020;

    /// <summary>
    /// O(1) extraction of MessageId, Queue UTF-8, and Destination UTF-8 spans directly
    /// from an LMDB mmap span or network buffer without touching headers or payload.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool TryReadRoutingSpans(
        ReadOnlySpan<byte> rawMessage,
        out ReadOnlySpan<byte> messageId,
        out ReadOnlySpan<byte> queueUtf8,
        out ReadOnlySpan<byte> destinationUtf8)
    {
        if (rawMessage.Length < HeaderSize)
        {
            messageId = default;
            queueUtf8 = default;
            destinationUtf8 = default;
            return false;
        }

        ushort flags;
        ushort queueLen;
        ushort destLen;
        if (BitConverter.IsLittleEndian)
        {
            ref var src = ref MemoryMarshal.GetReference(rawMessage);
            flags = Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref src, OffsetFlags));
            if ((flags & VersionMask) != Version2)
            {
                messageId = default;
                queueUtf8 = default;
                destinationUtf8 = default;
                return false;
            }
            queueLen = Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref src, OffsetQueueByteLen));
            destLen = Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref src, OffsetDestinationByteLen));
        }
        else
        {
            flags = BinaryPrimitives.ReadUInt16LittleEndian(rawMessage.Slice(OffsetFlags));
            if ((flags & VersionMask) != Version2)
            {
                messageId = default;
                queueUtf8 = default;
                destinationUtf8 = default;
                return false;
            }
            queueLen = BinaryPrimitives.ReadUInt16LittleEndian(rawMessage.Slice(OffsetQueueByteLen));
            destLen = BinaryPrimitives.ReadUInt16LittleEndian(rawMessage.Slice(OffsetDestinationByteLen));
        }
        var routingEnd = HeaderSize + queueLen + destLen;
        if (routingEnd > rawMessage.Length)
        {
            messageId = default;
            queueUtf8 = default;
            destinationUtf8 = default;
            return false;
        }

        messageId = rawMessage.Slice(OffsetMessageIdentifier, 16);
        queueUtf8 = rawMessage.Slice(HeaderSize, queueLen);
        destinationUtf8 = rawMessage.Slice(HeaderSize + queueLen, destLen);
        return true;
    }

    /// <summary>
    /// O(1) routing extraction returning ReadOnlyMemory slices for RawOutgoingMessage.
    /// </summary>
    public static RawOutgoingMessage ReadOutgoingMessage(ReadOnlyMemory<byte> messageBytes)
    {
        var span = messageBytes.Span;
        if (span.Length < HeaderSize)
            throw new FormatException($"V2 message too small: {span.Length} bytes");

        var flags = BinaryPrimitives.ReadUInt16LittleEndian(span.Slice(OffsetFlags));
        if ((flags & VersionMask) != Version2)
            throw new FormatException($"Invalid V2 message format version: {flags & VersionMask}");

        var queueLen = BinaryPrimitives.ReadUInt16LittleEndian(span.Slice(OffsetQueueByteLen));
        var destLen = BinaryPrimitives.ReadUInt16LittleEndian(span.Slice(OffsetDestinationByteLen));
        if (HeaderSize + queueLen + destLen > span.Length)
            throw new FormatException("V2 message truncated in routing header");

        return new RawOutgoingMessage
        {
            MessageId = messageBytes.Slice(OffsetMessageIdentifier, 16),
            QueueNameBytes = messageBytes.Slice(HeaderSize, queueLen),
            DestinationUriBytes = messageBytes.Slice(HeaderSize + queueLen, destLen),
            FullMessage = messageBytes
        };
    }

    /// <summary>
    /// O(1)-per-message batch splitter. Uses fixed TotalMessageLength to jump directly
    /// between messages without parsing headers, subqueue, destination, or payload bytes.
    /// Batch format: [4-byte messageCount][V2Msg0][V2Msg1]...
    /// </summary>
    public static int SplitBatch(byte[] batchArray, int offset, int length, RawMessageInfo[] output)
    {
        if (length < sizeof(int))
            throw new FormatException("Buffer too small to contain message count");

        var batchSpan = batchArray.AsSpan(offset, length);
        var messageCount = BinaryPrimitives.ReadInt32LittleEndian(batchSpan);
        if (messageCount < 0 || messageCount > 100_000)
            throw new FormatException($"Invalid message count: {messageCount}");
        if (messageCount > output.Length)
            throw new ArgumentException($"Output array too small: need {messageCount}, have {output.Length}");

        var pos = sizeof(int);
        for (var i = 0; i < messageCount; i++)
        {
            if (pos + HeaderSize > length)
                throw new FormatException($"Truncated V2 message header at index {i}");

            var msgSpan = batchSpan.Slice(pos);
            var totalLen = BinaryPrimitives.ReadInt32LittleEndian(msgSpan.Slice(OffsetTotalLength));
            if (totalLen < HeaderSize || pos + totalLen > length)
                throw new FormatException($"Invalid V2 message length {totalLen} at index {i}");

            var flags = BinaryPrimitives.ReadUInt16LittleEndian(msgSpan.Slice(OffsetFlags));
            if ((flags & VersionMask) != Version2)
                throw new FormatException($"Invalid V2 format version at index {i}");

            var queueLen = BinaryPrimitives.ReadUInt16LittleEndian(msgSpan.Slice(OffsetQueueByteLen));
            if (HeaderSize + queueLen > totalLen)
                throw new FormatException($"Invalid V2 queue length {queueLen} at index {i}");

            output[i] = new RawMessageInfo
            {
                MessageId = new ReadOnlyMemory<byte>(batchArray, offset + pos + OffsetMessageIdentifier, 16),
                QueueNameBytes = new ReadOnlyMemory<byte>(batchArray, offset + pos + HeaderSize, queueLen),
                FullMessage = new ReadOnlyMemory<byte>(batchArray, offset + pos, totalLen)
            };

            pos += totalLen;
        }

        if (pos != length)
            throw new FormatException($"Trailing bytes after V2 batch: expected {length}, consumed {pos}");

        return messageCount;
    }

    /// <summary>
    /// O(1)-per-message batch splitter for raw concatenated V2 messages (no leading count prefix).
    /// Used by V2 wire frames where messageCount is carried in the frame header.
    /// </summary>
    public static int SplitRawMessages(byte[] buffer, int offset, int length, int messageCount, RawMessageInfo[] output)
    {
        if (messageCount < 0 || messageCount > output.Length)
            throw new ArgumentException($"Invalid message count {messageCount} for output length {output.Length}");

        var span = buffer.AsSpan(offset, length);
        var pos = 0;
        for (var i = 0; i < messageCount; i++)
        {
            if (pos + HeaderSize > length)
                throw new FormatException($"Truncated V2 message header at index {i}");

            var msgSpan = span.Slice(pos);
            var totalLen = BinaryPrimitives.ReadInt32LittleEndian(msgSpan.Slice(OffsetTotalLength));
            if (totalLen < HeaderSize || pos + totalLen > length)
                throw new FormatException($"Invalid V2 message length {totalLen} at index {i}");

            var flags = BinaryPrimitives.ReadUInt16LittleEndian(msgSpan.Slice(OffsetFlags));
            if ((flags & VersionMask) != Version2)
                throw new FormatException($"Invalid V2 format version at index {i}");

            var queueLen = BinaryPrimitives.ReadUInt16LittleEndian(msgSpan.Slice(OffsetQueueByteLen));
            if (HeaderSize + queueLen > totalLen)
                throw new FormatException($"Invalid V2 queue length {queueLen} at index {i}");

            output[i] = new RawMessageInfo
            {
                MessageId = new ReadOnlyMemory<byte>(buffer, offset + pos + OffsetMessageIdentifier, 16),
                QueueNameBytes = new ReadOnlyMemory<byte>(buffer, offset + pos + HeaderSize, queueLen),
                FullMessage = new ReadOnlyMemory<byte>(buffer, offset + pos, totalLen)
            };

            pos += totalLen;
        }

        if (pos != length)
            throw new FormatException($"Trailing bytes after V2 frame: expected {length}, consumed {pos}");

        return messageCount;
    }

    /// <summary>
    /// Reads DataLength in O(1) without deserializing the message.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int ReadDataLength(ReadOnlySpan<byte> rawMessage)
    {
        if (rawMessage.Length < HeaderSize)
            return 0;
        return BitConverter.IsLittleEndian
            ? Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref MemoryMarshal.GetReference(rawMessage), OffsetDataLength))
            : BinaryPrimitives.ReadInt32LittleEndian(rawMessage.Slice(OffsetDataLength));
    }

    /// <summary>
    /// Reads SentAttempts in O(1) without deserializing the message.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ushort ReadSentAttempts(ReadOnlySpan<byte> rawMessage)
        => BinaryPrimitives.ReadUInt16LittleEndian(rawMessage.Slice(OffsetSentAttempts));

    /// <summary>
    /// Updates SentAttempts in-place in O(1) without deserializing or re-serializing.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void WriteSentAttempts(Span<byte> rawMessage, ushort attempts)
        => BinaryPrimitives.WriteUInt16LittleEndian(rawMessage.Slice(OffsetSentAttempts), attempts);

    /// <summary>
    /// Reads Queue name as string (for diagnostic/non-hot paths).
    /// </summary>
    public static string GetQueueName(ReadOnlySpan<byte> rawMessage)
    {
        var queueLen = BinaryPrimitives.ReadUInt16LittleEndian(rawMessage.Slice(OffsetQueueByteLen));
        return Encoding.UTF8.GetString(rawMessage.Slice(HeaderSize, queueLen));
    }
}
