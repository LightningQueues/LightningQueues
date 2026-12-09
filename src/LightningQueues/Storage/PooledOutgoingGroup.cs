using System;
using System.Buffers;
using System.Collections.Generic;
using LightningQueues.Serialization;

namespace LightningQueues.Storage;

/// <summary>
/// Holds a pooled contiguous frame buffer of raw wire-format outgoing messages sharing the same
/// (DestinationUri, Queue) routing pair, copied directly from LMDB mmap pages with zero per-message allocations.
/// The first <see cref="HeaderOffset"/> bytes are reserved for the transport protocol frame header.
/// </summary>
public sealed class PooledOutgoingGroup : IDisposable
{
    private byte[]? _frameBuffer;
    private byte[]? _flatMessageIds;
    private byte[]? _destinationUtf8;
    private byte[]? _queueUtf8;
    private int[]? _messageOffsets;

    public int HeaderOffset { get; }
    public int MessageCount { get; private set; }
    public int PayloadBytes { get; private set; }
    public int TotalFrameBytes => HeaderOffset + PayloadBytes;
    public int DestinationUtf8Length { get; }
    public int QueueUtf8Length { get; }

    public byte[] FrameBuffer => _frameBuffer ?? throw new ObjectDisposedException(nameof(PooledOutgoingGroup));
    public ReadOnlySpan<byte> DestinationUtf8 => _destinationUtf8.AsSpan(0, DestinationUtf8Length);
    public ReadOnlySpan<byte> QueueUtf8 => _queueUtf8.AsSpan(0, QueueUtf8Length);
    public ReadOnlySpan<byte> FlatMessageIds => _flatMessageIds.AsSpan(0, MessageCount * 16);

    public PooledOutgoingGroup(
        ReadOnlySpan<byte> destinationUtf8,
        ReadOnlySpan<byte> queueUtf8,
        int headerOffset,
        int initialBufferCapacity = 16384,
        int initialMessageCapacity = 64)
    {
        HeaderOffset = headerOffset;
        DestinationUtf8Length = destinationUtf8.Length;
        QueueUtf8Length = queueUtf8.Length;

        _destinationUtf8 = ArrayPool<byte>.Shared.Rent(Math.Max(destinationUtf8.Length, 1));
        destinationUtf8.CopyTo(_destinationUtf8);

        _queueUtf8 = ArrayPool<byte>.Shared.Rent(Math.Max(queueUtf8.Length, 1));
        queueUtf8.CopyTo(_queueUtf8);

        _frameBuffer = ArrayPool<byte>.Shared.Rent(Math.Max(initialBufferCapacity, headerOffset + 256));
        _flatMessageIds = ArrayPool<byte>.Shared.Rent(Math.Max(initialMessageCapacity * 16, 256));
        _messageOffsets = ArrayPool<int>.Shared.Rent(Math.Max(initialMessageCapacity + 1, 65));
        _messageOffsets[0] = headerOffset;
    }

    public bool MatchesRoute(ReadOnlySpan<byte> destinationUtf8, ReadOnlySpan<byte> queueUtf8)
        => DestinationUtf8.SequenceEqual(destinationUtf8) && QueueUtf8.SequenceEqual(queueUtf8);

    public void AppendRawMessage(ReadOnlySpan<byte> messageId16, ReadOnlySpan<byte> rawMessage)
    {
        var writePos = HeaderOffset + PayloadBytes;
        var needed = writePos + rawMessage.Length;
        if (needed > _frameBuffer!.Length)
        {
            var newSize = Math.Max(_frameBuffer.Length * 2, needed);
            var next = ArrayPool<byte>.Shared.Rent(newSize);
            _frameBuffer.AsSpan(0, writePos).CopyTo(next);
            ArrayPool<byte>.Shared.Return(_frameBuffer);
            _frameBuffer = next;
        }

        rawMessage.CopyTo(_frameBuffer.AsSpan(writePos));
        PayloadBytes += rawMessage.Length;

        var idPos = MessageCount * 16;
        if (idPos + 16 > _flatMessageIds!.Length)
        {
            var nextIds = ArrayPool<byte>.Shared.Rent(_flatMessageIds.Length * 2);
            _flatMessageIds.AsSpan(0, idPos).CopyTo(nextIds);
            ArrayPool<byte>.Shared.Return(_flatMessageIds);
            _flatMessageIds = nextIds;
        }
        messageId16.CopyTo(_flatMessageIds.AsSpan(idPos, 16));

        MessageCount++;
        if (MessageCount >= _messageOffsets!.Length)
        {
            var nextOffsets = ArrayPool<int>.Shared.Rent(_messageOffsets.Length * 2);
            _messageOffsets.AsSpan(0, MessageCount).CopyTo(nextOffsets);
            ArrayPool<int>.Shared.Return(_messageOffsets);
            _messageOffsets = nextOffsets;
        }
        _messageOffsets[MessageCount] = HeaderOffset + PayloadBytes;
    }

    /// <summary>
    /// Deserializes all messages in this group (only invoked on rare failure/retry paths).
    /// </summary>
    public List<Message> DeserializeMessages(IMessageSerializer serializer)
    {
        List<Message> result = [with(MessageCount)];
        var frameSpan = _frameBuffer.AsSpan();
        var offsets = _messageOffsets!;
        for (var i = 0; i < MessageCount; i++)
        {
            var start = offsets[i];
            var len = offsets[i + 1] - start;
            result.Add(serializer.ToMessage(frameSpan.Slice(start, len)));
        }
        return result;
    }

    public void Dispose()
    {
        if (_frameBuffer is not null)
        {
            ArrayPool<byte>.Shared.Return(_frameBuffer);
            _frameBuffer = null;
        }
        if (_flatMessageIds is not null)
        {
            ArrayPool<byte>.Shared.Return(_flatMessageIds);
            _flatMessageIds = null;
        }
        if (_destinationUtf8 is not null)
        {
            ArrayPool<byte>.Shared.Return(_destinationUtf8);
            _destinationUtf8 = null;
        }
        if (_queueUtf8 is not null)
        {
            ArrayPool<byte>.Shared.Return(_queueUtf8);
            _queueUtf8 = null;
        }
        if (_messageOffsets is not null)
        {
            ArrayPool<int>.Shared.Return(_messageOffsets);
            _messageOffsets = null;
        }
    }
}
