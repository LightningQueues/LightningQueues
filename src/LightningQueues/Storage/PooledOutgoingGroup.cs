using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;
using LightningQueues.Serialization;
using LightningQueues.Serialization.V2;

namespace LightningQueues.Storage;

/// <summary>
/// Holds a pooled contiguous frame buffer of raw wire-format outgoing messages sharing the same
/// (DestinationUri, Queue) routing pair, copied directly from LMDB mmap pages with zero per-message allocations.
/// Instances and their backing buffers are pooled across batches to eliminate steady-state
/// ArrayPool resize/copy overhead and per-batch allocations.
/// </summary>
public sealed class PooledOutgoingGroup : IDisposable
{
    private const int MaxPooledInstances = 24;
    private const int MaxRetainedFrameBytes = 2 * 1024 * 1024;
    private const int MaxRetainedIdBytes = 256 * 1024;

    private static readonly ConcurrentQueue<PooledOutgoingGroup> _pool = new();
    private static int _poolCount;

    private byte[]? _frameBuffer;
    private byte[]? _flatMessageIds;
    private byte[]? _destinationUtf8;
    private byte[]? _queueUtf8;
    private bool _disposed;

    public int HeaderOffset { get; private set; }
    public int MessageCount { get; private set; }
    public int StorageKeyCount { get; private set; }
    public int PayloadBytes { get; private set; }
    public int TotalFrameBytes => HeaderOffset + PayloadBytes;
    public int DestinationUtf8Length { get; private set; }
    public int QueueUtf8Length { get; private set; }
    internal long OutgoingWriteGeneration { get; set; } = -1;

    public byte[] FrameBuffer => _frameBuffer ?? throw new ObjectDisposedException(nameof(PooledOutgoingGroup));
    public ReadOnlySpan<byte> DestinationUtf8 => _destinationUtf8.AsSpan(0, DestinationUtf8Length);
    public ReadOnlySpan<byte> QueueUtf8 => _queueUtf8.AsSpan(0, QueueUtf8Length);
    public ReadOnlySpan<byte> FlatMessageIds => _flatMessageIds.AsSpan(0, StorageKeyCount * 16);
    public ReadOnlyMemory<byte> FlatMessageIdsMemory => new(_flatMessageIds!, 0, StorageKeyCount * 16);

    public static PooledOutgoingGroup Rent(
        ReadOnlySpan<byte> destinationUtf8,
        ReadOnlySpan<byte> queueUtf8,
        int headerOffset,
        int initialBufferCapacity = 65536,
        int initialMessageCapacity = 512)
    {
        if (_pool.TryDequeue(out var reused))
        {
            Interlocked.Decrement(ref _poolCount);
            reused.Reset(destinationUtf8, queueUtf8, headerOffset);
            return reused;
        }

        return new PooledOutgoingGroup(destinationUtf8, queueUtf8, headerOffset, initialBufferCapacity, initialMessageCapacity);
    }

    public PooledOutgoingGroup(
        ReadOnlySpan<byte> destinationUtf8,
        ReadOnlySpan<byte> queueUtf8,
        int headerOffset,
        int initialBufferCapacity = 65536,
        int initialMessageCapacity = 512)
    {
        HeaderOffset = headerOffset;
        DestinationUtf8Length = destinationUtf8.Length;
        QueueUtf8Length = queueUtf8.Length;

        _destinationUtf8 = ArrayPool<byte>.Shared.Rent(Math.Max(destinationUtf8.Length, 64));
        destinationUtf8.CopyTo(_destinationUtf8);

        _queueUtf8 = ArrayPool<byte>.Shared.Rent(Math.Max(queueUtf8.Length, 32));
        queueUtf8.CopyTo(_queueUtf8);

        _frameBuffer = ArrayPool<byte>.Shared.Rent(Math.Max(initialBufferCapacity, headerOffset + 256));
        _flatMessageIds = ArrayPool<byte>.Shared.Rent(Math.Max(initialMessageCapacity * 16, 1024));
    }

    private void Reset(ReadOnlySpan<byte> destinationUtf8, ReadOnlySpan<byte> queueUtf8, int headerOffset)
    {
        _disposed = false;
        HeaderOffset = headerOffset;
        MessageCount = 0;
        StorageKeyCount = 0;
        PayloadBytes = 0;
        OutgoingWriteGeneration = -1;
        DestinationUtf8Length = destinationUtf8.Length;
        QueueUtf8Length = queueUtf8.Length;

        if (_destinationUtf8!.Length < destinationUtf8.Length)
        {
            ArrayPool<byte>.Shared.Return(_destinationUtf8);
            _destinationUtf8 = ArrayPool<byte>.Shared.Rent(destinationUtf8.Length);
        }
        destinationUtf8.CopyTo(_destinationUtf8);

        if (_queueUtf8!.Length < queueUtf8.Length)
        {
            ArrayPool<byte>.Shared.Return(_queueUtf8);
            _queueUtf8 = ArrayPool<byte>.Shared.Rent(queueUtf8.Length);
        }
        queueUtf8.CopyTo(_queueUtf8);
    }

    public bool MatchesRoute(ReadOnlySpan<byte> destinationUtf8, ReadOnlySpan<byte> queueUtf8)
        => DestinationUtf8.SequenceEqual(destinationUtf8) && QueueUtf8.SequenceEqual(queueUtf8);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void AppendRawMessage(ReadOnlySpan<byte> messageId16, ReadOnlySpan<byte> rawMessage)
    {
        var writePos = HeaderOffset + PayloadBytes;
        var msgLen = rawMessage.Length;
        var needed = writePos + msgLen;
        var frameBuf = _frameBuffer!;
        if (needed > frameBuf.Length)
        {
            frameBuf = GrowFrameBuffer(frameBuf, writePos, needed);
        }

        if (msgLen > 0)
        {
            Unsafe.CopyBlockUnaligned(
                ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(frameBuf), writePos),
                ref MemoryMarshal.GetReference(rawMessage),
                (uint)msgLen);
            PayloadBytes += msgLen;
        }

        var idPos = StorageKeyCount * 16;
        var idBuf = _flatMessageIds!;
        if (idPos + 16 > idBuf.Length)
        {
            idBuf = GrowIdBuffer(idBuf, idPos);
        }

        Unsafe.CopyBlockUnaligned(
            ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(idBuf), idPos),
            ref MemoryMarshal.GetReference(messageId16),
            16u);

        MessageCount++;
        StorageKeyCount++;
    }

    /// <summary>
    /// Appends an entire pre-serialized V2 batch chunk in ONE memory copy and records its single
    /// 16-byte LMDB storage key for O(1) ack deletion.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void AppendRawBatch(ReadOnlySpan<byte> storageKey16, ReadOnlySpan<byte> rawBatchPayload, int messageCount)
    {
        var writePos = HeaderOffset + PayloadBytes;
        var payloadLen = rawBatchPayload.Length;
        var needed = writePos + payloadLen;
        var frameBuf = _frameBuffer!;
        if (needed > frameBuf.Length)
        {
            frameBuf = GrowFrameBuffer(frameBuf, writePos, needed);
        }

        if (payloadLen > 0)
        {
            Unsafe.CopyBlockUnaligned(
                ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(frameBuf), writePos),
                ref MemoryMarshal.GetReference(rawBatchPayload),
                (uint)payloadLen);
            PayloadBytes += payloadLen;
        }

        var idPos = StorageKeyCount * 16;
        var idBuf = _flatMessageIds!;
        if (idPos + 16 > idBuf.Length)
        {
            idBuf = GrowIdBuffer(idBuf, idPos);
        }

        Unsafe.CopyBlockUnaligned(
            ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(idBuf), idPos),
            ref MemoryMarshal.GetReference(storageKey16),
            16u);

        MessageCount += messageCount;
        StorageKeyCount++;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private byte[] GrowFrameBuffer(byte[] current, int usedBytes, int needed)
    {
        var newSize = Math.Max(current.Length * 2, needed);
        var next = ArrayPool<byte>.Shared.Rent(newSize);
        current.AsSpan(0, usedBytes).CopyTo(next);
        ArrayPool<byte>.Shared.Return(current);
        _frameBuffer = next;
        return next;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private byte[] GrowIdBuffer(byte[] current, int usedBytes)
    {
        var nextIds = ArrayPool<byte>.Shared.Rent(current.Length * 2);
        current.AsSpan(0, usedBytes).CopyTo(nextIds);
        ArrayPool<byte>.Shared.Return(current);
        _flatMessageIds = nextIds;
        return nextIds;
    }

    /// <summary>
    /// Deserializes all messages in this group (only invoked on rare failure/retry paths).
    /// Walks message boundaries directly without maintaining an offsets array on the hot path.
    /// </summary>
    public List<Message> DeserializeMessages(IMessageSerializer serializer)
    {
        if (MessageCount == 0)
            return [];

        if (serializer.FormatVersion == 2)
        {
            List<Message> result = [with(MessageCount)];
            var frameSpan = _frameBuffer.AsSpan(HeaderOffset, PayloadBytes);
            var pos = 0;
            for (var i = 0; i < MessageCount && pos + MessageFormatV2.HeaderSize <= frameSpan.Length; i++)
            {
                var len = BinaryPrimitives.ReadInt32LittleEndian(frameSpan.Slice(pos));
                if (len < MessageFormatV2.HeaderSize || pos + len > frameSpan.Length)
                    break;
                result.Add(serializer.ToMessage(frameSpan.Slice(pos, len)));
                pos += len;
            }
            return result;
        }

        // V1 fallback: HeaderOffset is >= 4 (8 for V1), so write count prefix right before payload
        if (HeaderOffset >= sizeof(int))
        {
            BinaryPrimitives.WriteInt32LittleEndian(_frameBuffer.AsSpan(HeaderOffset - sizeof(int)), MessageCount);
            var decoded = serializer.ReadMessages(new ReadOnlySequence<byte>(_frameBuffer!, HeaderOffset - sizeof(int), PayloadBytes + sizeof(int)));
            return decoded as List<Message> ?? new List<Message>(decoded);
        }

        var tmp = ArrayPool<byte>.Shared.Rent(PayloadBytes + sizeof(int));
        try
        {
            BinaryPrimitives.WriteInt32LittleEndian(tmp, MessageCount);
            _frameBuffer.AsSpan(HeaderOffset, PayloadBytes).CopyTo(tmp.AsSpan(sizeof(int)));
            var decoded = serializer.ReadMessages(new ReadOnlySequence<byte>(tmp, 0, PayloadBytes + sizeof(int)));
            return decoded as List<Message> ?? new List<Message>(decoded);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(tmp);
        }
    }

    public void Dispose()
    {
        if (_disposed)
            return;
        _disposed = true;

        if (_frameBuffer is not null
            && _flatMessageIds is not null
            && _destinationUtf8 is not null
            && _queueUtf8 is not null
            && _frameBuffer.Length <= MaxRetainedFrameBytes
            && _flatMessageIds.Length <= MaxRetainedIdBytes
            && Volatile.Read(ref _poolCount) < MaxPooledInstances)
        {
            MessageCount = 0;
            StorageKeyCount = 0;
            PayloadBytes = 0;
            _pool.Enqueue(this);
            Interlocked.Increment(ref _poolCount);
            return;
        }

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
    }
}
