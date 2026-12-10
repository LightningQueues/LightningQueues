using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Threading;
using LightningDB;
using LightningDB.Comparers;

namespace LightningQueues.Storage.LMDB;

/// <summary>
/// High-level durability vs. throughput preset for LMDB storage.
/// </summary>
public enum DurabilityMode
{
    /// <summary>
    /// Full ACID durability (default): synchronous <c>fsync</c> on every commit, zero message loss on crash or power loss.
    /// </summary>
    StrictAcid = 0,

    /// <summary>
    /// Skips metadata page sync (<c>MDB_NOMETASYNC</c>): preserves database integrity; at most the last committed transaction may be lost on OS crash.
    /// </summary>
    NoMetaSync = 1,

    /// <summary>
    /// Skips <c>fsync</c> on commit (<c>MDB_NOSYNC | MDB_WRITEMAP | MDB_MAPASYNC | MDB_NOMEMINIT</c>): survives process restarts, may lose buffered commits on OS crash.
    /// </summary>
    NoSync = 2,

    /// <summary>
    /// Maximum write throughput (<see cref="NoSync"/> + <c>MDB_APPEND</c>): best for ascending COMB keys when OS-crash durability is not required.
    /// </summary>
    MaxThroughput = 3
}

/// <summary>
/// Configuration options for LMDB storage including custom comparer support.
/// </summary>
public class LmdbStorageOptions
{
    /// <summary>
    /// Creates <see cref="LmdbStorageOptions"/> matching the requested <see cref="DurabilityMode"/>.
    /// </summary>
    public static LmdbStorageOptions FromDurability(DurabilityMode mode) => mode switch
    {
        DurabilityMode.StrictAcid => new LmdbStorageOptions(),
        DurabilityMode.NoMetaSync => NoMetaSyncOnly(),
        DurabilityMode.NoSync => HighPerformance(),
        DurabilityMode.MaxThroughput => MaxThroughput(),
        _ => throw new ArgumentOutOfRangeException(nameof(mode), mode, "Unknown DurabilityMode.")
    };
    /// <summary>
    /// Gets or sets the custom key comparer for database operations.
    /// If null, the default LMDB comparison (lexicographic byte order) is used.
    /// </summary>
    public IComparer<MDBValue>? KeyComparer { get; set; }

    /// <summary>
    /// Gets or sets the environment open flags.
    /// Default is NoThreadLocalStorage (MDB_NOTLS), enabling LMDB's native lock-free MVCC
    /// concurrent reads across async/ThreadPool threads while maintaining full durability.
    /// </summary>
    /// <remarks>
    /// Performance flags (use with caution):
    /// - NoSync: Skip fsync on commit. Much faster but data may be lost on system crash.
    /// - WriteMap: Use writable memory map. Faster writes; required for MapAsync to take effect.
    /// - MapAsync: Async flushes when combined with WriteMap.
    /// - NoMetaSync: Don't sync metadata pages. Moderate speedup with less risk than NoSync.
    /// </remarks>
    public EnvironmentOpenFlags EnvironmentFlags { get; set; } =
        EnvironmentOpenFlags.NoThreadLocalStorage;

    /// <summary>
    /// Gets or sets whether to use LMDB's AppendData optimization for incoming message storage.
    /// When enabled, uses MDB_APPEND which is ~2x faster but requires keys to be in ascending order.
    /// This works with the timestamp-first COMB GUID format in MessageId.
    /// Default is false for compatibility; set to true for maximum write throughput.
    /// </summary>
    /// <remarks>
    /// Requirements for AppendData:
    /// - Messages must arrive in ascending MessageId order (timestamp-first COMB format ensures this)
    /// - Single-threaded writes per queue (typical for receiver scenarios)
    /// - Database should be empty or last key should be less than new keys
    /// </remarks>
    public bool UseAppendData { get; set; }

    /// <summary>
    /// Gets or sets whether to use LMDB's MDB_RESERVE (PutOptions.ReserveSpace) for V2 message writes,
    /// serializing messages directly into LMDB's reserved dirty/mmap page with zero intermediate buffer copy.
    /// Default is true (applied automatically for payloads &gt;= <see cref="ReserveSpaceThresholdBytes"/>).
    /// </summary>
    public bool UseReserveSpace { get; set; } = true;

    /// <summary>
    /// Minimum payload size in bytes before using MDB_RESERVE instead of the single-pass TLS buffer copy.
    /// With single-lookup UTF-8 encode caching, MDB_RESERVE is faster at all payload sizes (64B, 1KB, 16KB+).
    /// Default is 0 bytes (always use MDB_RESERVE for V2).
    /// </summary>
    public int ReserveSpaceThresholdBytes { get; set; } = 0;

    /// <summary>
    /// Creates options with LightningDB's built-in GuidComparer optimized for 16-byte GUID keys.
    /// This is recommended when using MessageId as the database key.
    /// </summary>
    public static LmdbStorageOptions WithGuidComparer() => new()
    {
        KeyComparer = GuidComparer.Instance
    };

    /// <summary>
    /// Creates options optimized for maximum write throughput.
    /// WARNING: Sacrifices durability - data may be lost on system crash.
    /// Use only when performance is critical and data loss is acceptable.
    /// </summary>
    public static LmdbStorageOptions HighPerformance() => new()
    {
        EnvironmentFlags = EnvironmentOpenFlags.NoThreadLocalStorage |
                          EnvironmentOpenFlags.MapAsync |
                          EnvironmentOpenFlags.NoSync |
                          EnvironmentOpenFlags.WriteMap |
                          EnvironmentOpenFlags.NoMemoryInitialization
    };

    /// <summary>
    /// Creates options with NoMetaSync - skips metadata sync on commit.
    /// Safest performance option: maintains database integrity, may lose
    /// only the last committed transaction on OS crash.
    /// </summary>
    public static LmdbStorageOptions NoMetaSyncOnly() => new()
    {
        EnvironmentFlags = EnvironmentOpenFlags.NoThreadLocalStorage |
                          EnvironmentOpenFlags.NoMetaSync
    };

    /// <summary>
    /// Creates options with NoSync + WriteMap for use with periodic manual sync.
    /// Call LightningEnvironment.Flush() periodically (e.g., every second) to
    /// ensure durability while maintaining high throughput.
    /// Risk: May lose data written since last Flush() call on crash.
    /// </summary>
    public static LmdbStorageOptions NoSyncWithPeriodicFlush() => new()
    {
        EnvironmentFlags = EnvironmentOpenFlags.NoThreadLocalStorage |
                          EnvironmentOpenFlags.MapAsync |
                          EnvironmentOpenFlags.NoSync |
                          EnvironmentOpenFlags.WriteMap |
                          EnvironmentOpenFlags.NoMemoryInitialization
    };

    /// <summary>
    /// Creates options for maximum write throughput using NoSync + AppendData + NoMemoryInitialization.
    /// Combines NoSync (skip fsync), AppendData (optimized B+ tree inserts), and NoMemoryInitialization
    /// (skip redundant zeroing of writable mmap pages before MDB_RESERVE overwrites them).
    /// WARNING: Data may be lost on system crash. Use when throughput is critical.
    /// </summary>
    public static LmdbStorageOptions MaxThroughput() => new()
    {
        EnvironmentFlags = EnvironmentOpenFlags.NoThreadLocalStorage |
                          EnvironmentOpenFlags.MapAsync |
                          EnvironmentOpenFlags.NoSync |
                          EnvironmentOpenFlags.WriteMap |
                          EnvironmentOpenFlags.NoMemoryInitialization,
        UseAppendData = true
    };

    /// <summary>
    /// Creates options with AppendData only (safe durability, optimized inserts).
    /// Uses AppendData for faster inserts while maintaining full durability.
    /// Best for scenarios where messages arrive in ascending key order.
    /// </summary>
    public static LmdbStorageOptions WithAppendData() => new()
    {
        UseAppendData = true
    };
}

/// <summary>
/// Generates sequential 16-byte keys optimized for LMDB's MDB_APPEND mode.
/// Keys are ordered by: timestamp (8 bytes) + counter (4 bytes) + instance (4 bytes)
/// </summary>
public static class SequentialKeyGenerator
{
    private static long _counter;
    private static readonly byte[] InstanceBytes;

    static SequentialKeyGenerator()
    {
        // Use hash of machine name + process ID for instance uniqueness
        var instanceId = Environment.MachineName.GetHashCode() ^ Environment.ProcessId;
        InstanceBytes = BitConverter.GetBytes(instanceId);
    }

    /// <summary>
    /// Generates a 16-byte sequential key suitable for MDB_APPEND.
    /// Format: [8 bytes timestamp][4 bytes counter][4 bytes instance]
    /// </summary>
    public static void GenerateKey(Span<byte> destination)
    {
        if (destination.Length < 16)
            throw new ArgumentException("Destination must be at least 16 bytes", nameof(destination));

        // Timestamp in ticks (big-endian for correct sort order)
        BinaryPrimitives.WriteInt64BigEndian(destination, DateTime.UtcNow.Ticks);

        // Counter (big-endian for correct sort order)
        BinaryPrimitives.WriteUInt32BigEndian(destination[8..], (uint)Interlocked.Increment(ref _counter));

        // Instance ID
        InstanceBytes.CopyTo(destination.Slice(12, 4));
    }
}
