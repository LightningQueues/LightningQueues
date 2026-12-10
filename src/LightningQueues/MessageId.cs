using System;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Threading;

namespace LightningQueues;

/// <summary>
/// Represents a unique identifier for messages in the LightningQueues system.
/// </summary>
/// <remarks>
/// MessageId combines a source instance identifier and a message-specific identifier
/// to ensure global uniqueness. The identifiers use a COMB (Combined GUID) approach
/// which embeds timestamp information at the BEGINNING of the GUID bytes.
/// This timestamp-first ordering enables LMDB's MDB_APPEND optimization for
/// sequential key inserts, providing ~2x faster storage performance.
/// </remarks>
public readonly record struct MessageId
{
    private const int CounterBlockSize = 64;
    private const int CounterBits = 17; // 0..65536 (65536 = exhausted)
    private const long CounterMask = (1L << CounterBits) - 1;
    private static readonly Guid InstanceId = GenerateGuidComb();
    private static readonly long BaseDateTicks = new DateTime(1900, 1, 1).Ticks;
    // Atomic packed state: [timestamp (43 bits: days<<27 | msecs) << 17] | [nextGlobalCounter (17 bits)]
    private static long _tsAndCounter;

    // Thread-local reserved counter slice eliminates cross-core Interlocked cache-line bouncing
    // under multi-producer load while keeping wall-clock timestamps accurate and per-thread keys strictly ascending.
    [ThreadStatic]
    private static long _tlsTimestamp;
    [ThreadStatic]
    private static int _tlsNextCounter;
    [ThreadStatic]
    private static int _tlsCounterLimit;
    
    /// <summary>
    /// Gets the instance identifier that indicates which queue process generated this message.
    /// </summary>
    /// <remarks>
    /// Each running instance of LightningQueues (assuming one per process) generates a unique identifier at startup.
    /// This helps track the origin of messages across distributed systems.
    /// </remarks>
    public Guid SourceInstanceId { get; init; }
    
    /// <summary>
    /// Gets the unique identifier specific to this message.
    /// </summary>
    /// <remarks>
    /// This identifier is generated using the COMB algorithm which embeds timestamp information
    /// into a GUID, providing both uniqueness and chronological sorting capabilities.
    /// </remarks>
    public Guid MessageIdentifier { get; init; }

    /// <summary>
    /// Generates a new random MessageId.
    /// </summary>
    /// <returns>A new MessageId with the current instance identifier and a unique message identifier.</returns>
    /// <remarks>
    /// The generated MessageId uses the COMB algorithm for the message identifier part,
    /// which embeds timestamp information for better database performance.
    /// </remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static MessageId GenerateRandom()
    {
        return new MessageId
        {
            SourceInstanceId = InstanceId,
            MessageIdentifier = GenerateGuidComb()
        };
    }
    
    /// <summary>
    /// Generates a GUID using the COMB (Combined GUID) algorithm with timestamp-first ordering.
    /// </summary>
    /// <returns>A GUID with embedded timestamp information at the beginning.</returns>
    /// <remarks>
    /// Byte layout (big-endian for correct lexicographic sort):
    /// - Bytes 0-1: Days since 1900-01-01 (big-endian)
    /// - Bytes 2-5: Milliseconds of day (big-endian)
    /// - Bytes 6-7: Counter for strict ordering within same millisecond (big-endian)
    /// - Bytes 8-15: Random bytes for uniqueness
    /// </remarks>
    internal static Guid GenerateGuidComb()
    {
        var nowTicks = DateTime.UtcNow.Ticks;
        var days = (ushort)((nowTicks - BaseDateTicks) / TimeSpan.TicksPerDay);
        var msecs = (uint)((nowTicks % TimeSpan.TicksPerDay) / TimeSpan.TicksPerMillisecond);
        var timestamp = ((long)days << 27) | msecs;

        int counter;
        if (timestamp == _tlsTimestamp && _tlsNextCounter < _tlsCounterLimit)
        {
            counter = _tlsNextCounter++;
        }
        else
        {
            counter = ReserveCounterBlock(ref timestamp, ref days, ref msecs);
        }

        Span<byte> guidArray = stackalloc byte[16];

        // Write days (0-1), milliseconds (2-5), and counter (6-7) in big-endian for lexicographic ordering
        BinaryPrimitives.WriteUInt16BigEndian(guidArray, days);
        BinaryPrimitives.WriteUInt32BigEndian(guidArray[2..], msecs);
        BinaryPrimitives.WriteUInt16BigEndian(guidArray[6..], (ushort)counter);

        // Bytes 8-15: fast thread-local PRNG avoids OS CSPRNG syscall (Guid.NewGuid) per message
        BinaryPrimitives.WriteInt64LittleEndian(guidArray[8..], Random.Shared.NextInt64());

        return new Guid(guidArray);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static int ReserveCounterBlock(ref long timestamp, ref ushort days, ref uint msecs)
    {
        while (true)
        {
            var current = Volatile.Read(ref _tsAndCounter);
            var lastTs = current >> CounterBits;
            var currentCounter = (int)(current & CounterMask);

            if (timestamp > lastTs)
            {
                var next = (timestamp << CounterBits) | CounterBlockSize;
                if (Interlocked.CompareExchange(ref _tsAndCounter, next, current) == current)
                {
                    _tlsTimestamp = timestamp;
                    _tlsNextCounter = 1;
                    _tlsCounterLimit = CounterBlockSize;
                    return 0;
                }
            }
            else if (currentCounter <= ushort.MaxValue)
            {
                var blockEnd = Math.Min(currentCounter + CounterBlockSize, ushort.MaxValue + 1);
                var next = (lastTs << CounterBits) | (long)blockEnd;
                if (Interlocked.CompareExchange(ref _tsAndCounter, next, current) == current)
                {
                    // Use the global monotonic timestamp in case of minor clock skew
                    timestamp = lastTs;
                    days = (ushort)(lastTs >> 27);
                    msecs = (uint)(lastTs & ((1L << 27) - 1));
                    _tlsTimestamp = lastTs;
                    _tlsNextCounter = currentCounter + 1;
                    _tlsCounterLimit = blockEnd;
                    return currentCounter;
                }
            }
            else
            {
                Thread.SpinWait(1);
                var nowTicks = DateTime.UtcNow.Ticks;
                days = (ushort)((nowTicks - BaseDateTicks) / TimeSpan.TicksPerDay);
                msecs = (uint)((nowTicks % TimeSpan.TicksPerDay) / TimeSpan.TicksPerMillisecond);
                timestamp = ((long)days << 27) | msecs;
            }
        }
    }
}