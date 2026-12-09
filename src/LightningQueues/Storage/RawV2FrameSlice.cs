using System;

namespace LightningQueues.Storage;

/// <summary>
/// Points to a validated contiguous slice of concatenated V2 wire-format messages
/// inside a receive buffer, enabling zero-allocation multi-frame storage commits
/// and direct chunked V2 storage when all messages target the same queue.
/// </summary>
public readonly struct RawV2FrameSlice(byte[] buffer, int offset, int length, int messageCount, bool allSameQueue = false)
{
    public readonly byte[] Buffer = buffer;
    public readonly int Offset = offset;
    public readonly int Length = length;
    public readonly int MessageCount = messageCount;
    public readonly bool AllSameQueue = allSameQueue;

    public ReadOnlySpan<byte> Span => Buffer.AsSpan(Offset, Length);
}
