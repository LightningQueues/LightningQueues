namespace LightningQueues.Net.Protocol.V2;

/// <summary>
/// Wire framing constants for LightningQueues Protocol V2.
///
/// Request Frame (14-byte fixed header + concatenated V2 raw messages):
///   [0..1]   ushort Magic (0x4C51 = 'LQ')
///   [2..5]   int32  SequenceId
///   [6..9]   int32  PayloadBytes
///   [10..13] int32  MessageCount
///   [14..]   byte[] Concatenated V2 messages (identical to LMDB storage format)
///
/// Response Ack Frame (5-byte fixed frame):
///   [0..3]   int32  SequenceId
///   [4]      byte   StatusCode (0=Received, 1=QueueDoesNotExist, 2=SerializationFailure, 3=ProcessingFailure)
/// </summary>
public static class ConstantsV2
{
    public const ushort FrameMagic = 0x4C51;
    public const int FrameHeaderSize = 14;
    public const int AckFrameSize = 5;

    public const int OffsetMagic = 0;
    public const int OffsetSequenceId = 2;
    public const int OffsetPayloadBytes = 6;
    public const int OffsetMessageCount = 10;

    public const byte StatusReceived = 0;
    public const byte StatusQueueDoesNotExist = 1;
    public const byte StatusSerializationFailure = 2;
    public const byte StatusProcessingFailure = 3;
}
