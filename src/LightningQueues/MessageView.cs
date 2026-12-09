using System;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using LightningQueues.Serialization.V2;
using LightningQueues.Storage.LMDB;

namespace LightningQueues;

/// <summary>
/// Synchronous callback invoked with a zero-copy <see cref="MessageBatchView"/> directly over LMDB's MVCC pages.
/// </summary>
public delegate void MessageBatchHandler(MessageBatchView batch);

/// <summary>
/// Synchronous callback invoked for each batch in <see cref="Queue.ProcessBatchesAsync"/>.
/// Return <c>true</c> to continue processing subsequent batches, or <c>false</c> to stop.
/// </summary>
public delegate bool MessageBatchContinueHandler(MessageBatchView batch);

/// <summary>
/// Zero-copy read-only view over a single persisted message directly in LMDB's MVCC memory-mapped page.
/// Valid strictly for the synchronous lifetime of the <see cref="MessageBatchView"/> callback;
/// call <see cref="ToMessage"/> if a message must outlive the callback.
/// </summary>
public readonly ref struct MessageView
{
    private readonly ReadOnlySpan<byte> _rawV2;
    private readonly V2MessageSerializer? _v2Serializer;
    private readonly Message _fallbackMessage;
    private readonly bool _isRawV2;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal MessageView(ReadOnlySpan<byte> rawV2, V2MessageSerializer? v2Serializer)
    {
        _rawV2 = rawV2;
        _v2Serializer = v2Serializer;
        _fallbackMessage = default;
        _isRawV2 = true;
    }

    internal MessageView(in Message fallbackMessage)
    {
        _rawV2 = default;
        _v2Serializer = null;
        _fallbackMessage = fallbackMessage;
        _isRawV2 = false;
    }

    /// <summary>
    /// Gets the message identifier directly from the V2 fixed header without allocation.
    /// </summary>
    public MessageId Id
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if (!_isRawV2)
                return _fallbackMessage.Id;

            if (BitConverter.IsLittleEndian)
            {
                ref var r = ref MemoryMarshal.GetReference(_rawV2);
                var sourceId = Unsafe.ReadUnaligned<Guid>(ref Unsafe.Add(ref r, MessageFormatV2.OffsetSourceInstanceId));
                var msgId = Unsafe.ReadUnaligned<Guid>(ref Unsafe.Add(ref r, MessageFormatV2.OffsetMessageIdentifier));
                return new MessageId { SourceInstanceId = sourceId, MessageIdentifier = msgId };
            }

            return new MessageId
            {
                SourceInstanceId = new Guid(_rawV2.Slice(MessageFormatV2.OffsetSourceInstanceId, 16)),
                MessageIdentifier = new Guid(_rawV2.Slice(MessageFormatV2.OffsetMessageIdentifier, 16))
            };
        }
    }

    /// <summary>
    /// Gets the message sent timestamp directly from the V2 fixed header.
    /// </summary>
    public DateTime SentAt
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if (!_isRawV2)
                return _fallbackMessage.SentAt;

            var binary = BitConverter.IsLittleEndian
                ? Unsafe.ReadUnaligned<long>(ref Unsafe.Add(ref MemoryMarshal.GetReference(_rawV2), MessageFormatV2.OffsetSentAt))
                : BinaryPrimitives.ReadInt64LittleEndian(_rawV2.Slice(MessageFormatV2.OffsetSentAt));
            return DateTime.FromBinary(binary);
        }
    }

    /// <summary>
    /// Gets the number of send attempts recorded for this message.
    /// </summary>
    public int SentAttempts
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if (!_isRawV2)
                return _fallbackMessage.SentAttempts;

            return BitConverter.IsLittleEndian
                ? Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref MemoryMarshal.GetReference(_rawV2), MessageFormatV2.OffsetSentAttempts))
                : BinaryPrimitives.ReadUInt16LittleEndian(_rawV2.Slice(MessageFormatV2.OffsetSentAttempts));
        }
    }

    /// <summary>
    /// Gets the number of headers attached to this message.
    /// </summary>
    public int HeaderCount
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if (!_isRawV2)
                return _fallbackMessage.Headers.Count;

            return BitConverter.IsLittleEndian
                ? Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref MemoryMarshal.GetReference(_rawV2), MessageFormatV2.OffsetHeaderCount))
                : BinaryPrimitives.ReadUInt16LittleEndian(_rawV2.Slice(MessageFormatV2.OffsetHeaderCount));
        }
    }

    /// <summary>
    /// Gets the payload length in bytes without touching the payload bytes.
    /// </summary>
    public int DataLength
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if (!_isRawV2)
                return _fallbackMessage.Data.Length;

            return MessageFormatV2.ReadDataLength(_rawV2);
        }
    }

    /// <summary>
    /// Gets a zero-copy span over the message payload bytes directly in LMDB's memory-mapped page.
    /// </summary>
    public ReadOnlySpan<byte> Data
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if (!_isRawV2)
                return _fallbackMessage.Data.Span;

            if (BitConverter.IsLittleEndian)
            {
                ref var r = ref MemoryMarshal.GetReference(_rawV2);
                var dataLen = Unsafe.ReadUnaligned<int>(ref Unsafe.Add(ref r, MessageFormatV2.OffsetDataLength));
                if (dataLen <= 0)
                    return ReadOnlySpan<byte>.Empty;
                var totalLen = Unsafe.ReadUnaligned<int>(ref r);
                // Payload is always the trailing dataLen bytes of a V2 record!
                return MemoryMarshal.CreateReadOnlySpan(ref Unsafe.Add(ref r, totalLen - dataLen), dataLen);
            }

            var len = BinaryPrimitives.ReadInt32LittleEndian(_rawV2.Slice(MessageFormatV2.OffsetDataLength));
            if (len <= 0)
                return ReadOnlySpan<byte>.Empty;
            var total = BinaryPrimitives.ReadInt32LittleEndian(_rawV2);
            return _rawV2.Slice(total - len, len);
        }
    }

    /// <summary>
    /// Gets a zero-copy UTF-8 span of the target queue name directly in LMDB's memory-mapped page.
    /// </summary>
    public ReadOnlySpan<byte> QueueUtf8
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if (!_isRawV2)
                return _fallbackMessage.Queue.IsEmpty ? ReadOnlySpan<byte>.Empty : Encoding.UTF8.GetBytes(_fallbackMessage.Queue.Span.ToString());

            var qLen = BitConverter.IsLittleEndian
                ? Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref MemoryMarshal.GetReference(_rawV2), MessageFormatV2.OffsetQueueByteLen))
                : BinaryPrimitives.ReadUInt16LittleEndian(_rawV2.Slice(MessageFormatV2.OffsetQueueByteLen));
            return qLen == 0 ? ReadOnlySpan<byte>.Empty : _rawV2.Slice(MessageFormatV2.HeaderSize, qLen);
        }
    }

    /// <summary>
    /// Gets a zero-copy UTF-8 span of the destination URI directly in LMDB's memory-mapped page.
    /// </summary>
    public ReadOnlySpan<byte> DestinationUtf8
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if (!_isRawV2)
                return _fallbackMessage.DestinationUri.IsEmpty ? ReadOnlySpan<byte>.Empty : Encoding.UTF8.GetBytes(_fallbackMessage.DestinationUri.Span.ToString());

            var qLen = BitConverter.IsLittleEndian
                ? Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref MemoryMarshal.GetReference(_rawV2), MessageFormatV2.OffsetQueueByteLen))
                : BinaryPrimitives.ReadUInt16LittleEndian(_rawV2.Slice(MessageFormatV2.OffsetQueueByteLen));
            var dLen = BitConverter.IsLittleEndian
                ? Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref MemoryMarshal.GetReference(_rawV2), MessageFormatV2.OffsetDestinationByteLen))
                : BinaryPrimitives.ReadUInt16LittleEndian(_rawV2.Slice(MessageFormatV2.OffsetDestinationByteLen));
            return dLen == 0 ? ReadOnlySpan<byte>.Empty : _rawV2.Slice(MessageFormatV2.HeaderSize + qLen, dLen);
        }
    }

    /// <summary>
    /// Gets a zero-copy UTF-8 span of the sub-queue name directly in LMDB's memory-mapped page.
    /// </summary>
    public ReadOnlySpan<byte> SubQueueUtf8
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if (!_isRawV2)
                return _fallbackMessage.SubQueue.IsEmpty ? ReadOnlySpan<byte>.Empty : Encoding.UTF8.GetBytes(_fallbackMessage.SubQueue.Span.ToString());

            var qLen = BitConverter.IsLittleEndian
                ? Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref MemoryMarshal.GetReference(_rawV2), MessageFormatV2.OffsetQueueByteLen))
                : BinaryPrimitives.ReadUInt16LittleEndian(_rawV2.Slice(MessageFormatV2.OffsetQueueByteLen));
            var dLen = BitConverter.IsLittleEndian
                ? Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref MemoryMarshal.GetReference(_rawV2), MessageFormatV2.OffsetDestinationByteLen))
                : BinaryPrimitives.ReadUInt16LittleEndian(_rawV2.Slice(MessageFormatV2.OffsetDestinationByteLen));
            var sqLen = BitConverter.IsLittleEndian
                ? Unsafe.ReadUnaligned<ushort>(ref Unsafe.Add(ref MemoryMarshal.GetReference(_rawV2), MessageFormatV2.OffsetSubQueueByteLen))
                : BinaryPrimitives.ReadUInt16LittleEndian(_rawV2.Slice(MessageFormatV2.OffsetSubQueueByteLen));
            return sqLen == 0 ? ReadOnlySpan<byte>.Empty : _rawV2.Slice(MessageFormatV2.HeaderSize + qLen + dLen, sqLen);
        }
    }

    /// <summary>
    /// Materializes a heap-safe <see cref="Message"/> copy that can safely outlive the callback.
    /// </summary>
    public Message ToMessage()
    {
        if (!_isRawV2)
            return _fallbackMessage;

        return _v2Serializer is not null
            ? _v2Serializer.ToMessage(_rawV2)
            : new V2MessageSerializer().ToMessage(_rawV2);
    }
}

/// <summary>
/// Zero-copy batch view over 1..N messages directly in LMDB's read-only MVCC memory-mapped pages.
/// Because this type is a <c>ref struct</c>, it cannot escape the synchronous callback or cross
/// an <c>await</c> or thread boundary, guaranteeing strict LMDB transaction thread affinity.
/// </summary>
public ref struct MessageBatchView
{
    private readonly ReadOnlySpan<LmdbMessageStore.MdbSlice> _slices;
    private readonly V2MessageSerializer? _v2Serializer;
    private readonly ReadOnlySpan<Message> _fallbackMessages;
    private readonly bool _isRawV2;
    private readonly ref bool _acknowledged;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal MessageBatchView(ReadOnlySpan<LmdbMessageStore.MdbSlice> slices, V2MessageSerializer? v2Serializer, ref bool acknowledged)
    {
        _slices = slices;
        _v2Serializer = v2Serializer;
        _fallbackMessages = default;
        _isRawV2 = true;
        _acknowledged = ref acknowledged;
    }

    internal MessageBatchView(ReadOnlySpan<Message> fallbackMessages, ref bool acknowledged)
    {
        _slices = default;
        _v2Serializer = null;
        _fallbackMessages = fallbackMessages;
        _isRawV2 = false;
        _acknowledged = ref acknowledged;
    }

    /// <summary>
    /// Gets the number of messages in this batch.
    /// </summary>
    public int Count
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _isRawV2 ? _slices.Length : _fallbackMessages.Length;
    }

    /// <summary>
    /// Gets a zero-copy <see cref="MessageView"/> for the message at <paramref name="index"/>.
    /// </summary>
    public unsafe MessageView this[int index]
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if (!_isRawV2)
                return new MessageView(in _fallbackMessages[index]);

            ref readonly var slice = ref _slices[index];
            return new MessageView(new ReadOnlySpan<byte>((void*)slice.Ptr, slice.Length), _v2Serializer);
        }
    }

    /// <summary>
    /// Marks every message in this batch as successfully received. The underlying storage keys are
    /// deleted synchronously in a single LMDB write transaction immediately after the read transaction closes.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void SuccessfullyReceivedAll() => _acknowledged = true;
}
