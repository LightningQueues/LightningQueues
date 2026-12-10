using System;
using System.Buffers;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace LightningQueues;

/// <summary>
/// Represents a message that can be sent or received through a queue.
/// High-performance struct implementation that eliminates heap allocations.
/// </summary>
/// <remarks>
/// Messages are the core data structure in LightningQueues. Each message contains
/// the payload data, routing information, and metadata needed for delivery.
/// </remarks>
[StructLayout(LayoutKind.Sequential)]
public readonly struct Message
{
    /// <summary>
    /// Gets the unique identifier for this message.
    /// </summary>
    public readonly MessageId Id;

    /// <summary>
    /// Gets the name of the queue this message belongs to.
    /// </summary>
    public readonly ReadOnlyMemory<char> Queue;

    /// <summary>
    /// Gets the timestamp when this message was sent.
    /// </summary>
    public readonly DateTime SentAt;

    /// <summary>
    /// Gets the headers containing metadata about this message.
    /// </summary>
    /// <remarks>
    /// Headers can be used to store application-specific metadata, routing information,
    /// or other contextual data that should travel with the message.
    /// </remarks>
    public readonly FixedHeaders Headers;

    /// <summary>
    /// Gets the payload data of the message.
    /// </summary>
    /// <remarks>
    /// This contains the raw binary content of the message. The application is responsible
    /// for serializing and deserializing this data.
    /// </remarks>
    public readonly ReadOnlyMemory<byte> Data;

    /// <summary>
    /// Gets an optional sub-queue identifier for more granular routing.
    /// </summary>
    /// <remarks>
    /// Sub-queues can be used to categorize messages within a queue without
    /// requiring separate physical queues.
    /// </remarks>
    public readonly ReadOnlyMemory<char> SubQueue;

    /// <summary>
    /// Gets the URI destination for this message.
    /// </summary>
    /// <remarks>
    /// For outgoing messages, this specifies the endpoint where the message should be sent.
    /// The format is typically "lq.tcp://hostname:port".
    /// </remarks>
    public readonly ReadOnlyMemory<char> DestinationUri;

    /// <summary>
    /// Gets the time by which this message must be delivered.
    /// </summary>
    /// <remarks>
    /// If specified, the message will be considered expired if it cannot be
    /// delivered by this time. How expiration is handled depends on the queue configuration.
    /// </remarks>
    public readonly DateTime? DeliverBy;

    /// <summary>
    /// Gets the maximum number of delivery attempts for this message.
    /// </summary>
    /// <remarks>
    /// If specified, the queue will not attempt to deliver the message more than
    /// this number of times before considering it undeliverable.
    /// </remarks>
    public readonly int? MaxAttempts;

    private readonly ushort _sentAttempts;

    /// <summary>
    /// Initializes a new instance of the <see cref="Message"/> struct.
    /// </summary>
    public Message(
        MessageId id,
        ReadOnlyMemory<byte> data,
        ReadOnlyMemory<char> queue,
        DateTime sentAt = default,
        ReadOnlyMemory<char> subQueue = default,
        ReadOnlyMemory<char> destinationUri = default,
        DateTime? deliverBy = null,
        int? maxAttempts = null,
        FixedHeaders headers = default,
        int sentAttempts = 0)
    {
        Id = id;
        Data = data;
        Queue = queue;
        SentAt = sentAt == default ? DateTime.UtcNow : sentAt;
        SubQueue = subQueue;
        DestinationUri = destinationUri;
        DeliverBy = deliverBy;
        MaxAttempts = maxAttempts;
        Headers = headers;
        _sentAttempts = (ushort)Math.Clamp(sentAttempts > 0 ? sentAttempts : headers.GetSentAttempts(), 0, ushort.MaxValue);
    }

    /// <summary>
    /// Creates a new message with string parameters and a byte array payload.
    /// </summary>
    public static Message Create(
        byte[]? data = null,
        string? queue = null,
        string? subQueue = null,
        string? destinationUri = null,
        DateTime? deliverBy = null,
        int? maxAttempts = null,
        Dictionary<string, string>? headers = null)
    {
        return new Message(
            id: MessageId.GenerateRandom(),
            data: data?.AsMemory() ?? default,
            queue: queue?.AsMemory() ?? default,
            subQueue: subQueue?.AsMemory() ?? default,
            destinationUri: destinationUri?.AsMemory() ?? default,
            deliverBy: deliverBy,
            maxAttempts: maxAttempts,
            headers: headers != null ? FixedHeaders.FromDictionary(headers) : default
        );
    }

    /// <summary>
    /// Creates a new message with a zero-copy <see cref="ReadOnlyMemory{T}"/> payload
    /// (avoiding <see cref="byte"/>[] copies when using pooled buffers or slices).
    /// </summary>
    public static Message Create(
        ReadOnlyMemory<byte> data,
        string queue,
        string? destinationUri = null,
        string? subQueue = null,
        DateTime? deliverBy = null,
        int? maxAttempts = null,
        IDictionary<string, string>? headers = null)
    {
        return new Message(
            id: MessageId.GenerateRandom(),
            data: data,
            queue: queue.AsMemory(),
            subQueue: subQueue?.AsMemory() ?? default,
            destinationUri: destinationUri?.AsMemory() ?? default,
            deliverBy: deliverBy,
            maxAttempts: maxAttempts,
            headers: headers != null ? FixedHeaders.FromDictionary(headers) : default
        );
    }

    /// <summary>
    /// Gets the URI destination for this message
    /// </summary>
    public Uri? Destination => DestinationUri.IsEmpty ? null : new Uri(DestinationUri.ToString());

    /// <summary>
    /// Gets the number of times this message has been sent (O(1) without scanning headers).
    /// </summary>
    public int SentAttempts => _sentAttempts;

    /// <summary>
    /// Creates a new Message with updated sent attempts
    /// </summary>
    public Message WithSentAttempts(int attempts)
    {
        return new Message(
            Id, Data, Queue, SentAt, SubQueue, DestinationUri,
            DeliverBy, MaxAttempts, Headers.WithSentAttempts(attempts), attempts);
    }

    /// <summary>
    /// Creates a new Message with updated headers
    /// </summary>
    public Message WithHeaders(FixedHeaders headers)
    {
        return new Message(
            Id, Data, Queue, SentAt, SubQueue, DestinationUri,
            DeliverBy, MaxAttempts, headers, _sentAttempts);
    }

    /// <summary>
    /// Creates a new Message with the specified header added or updated.
    /// </summary>
    public Message WithHeader(string key, string value)
    {
        var updatedHeaders = Headers.With(key, value);
        return new Message(
            Id, Data, Queue, SentAt, SubQueue, DestinationUri,
            DeliverBy, MaxAttempts, updatedHeaders, updatedHeaders.GetSentAttempts() is > 0 and var parsed ? parsed : _sentAttempts);
    }

    /// <summary>
    /// Looks up a header value by key without allocating a dictionary.
    /// </summary>
    public bool TryGetHeader(string key, out string? value)
        => Headers.TryGetValue(key, out value);

    /// <summary>
    /// Creates a new Message with an updated queue name
    /// </summary>
    public Message WithQueue(ReadOnlyMemory<char> queue)
    {
        return new Message(
            Id, Data, queue, SentAt, SubQueue, DestinationUri,
            DeliverBy, MaxAttempts, Headers, _sentAttempts);
    }

    /// <summary>
    /// Gets the queue name as a string (allocates)
    /// </summary>
    public string? QueueString => Queue.IsEmpty ? null : Queue.ToString();

    /// <summary>
    /// Gets the sub-queue name as a string (allocates)
    /// </summary>
    public string? SubQueueString => SubQueue.IsEmpty ? null : SubQueue.ToString();

    /// <summary>
    /// Gets the data as a byte array (allocates)
    /// </summary>
    public byte[]? DataArray => Data.IsEmpty ? null : Data.ToArray();

    /// <summary>
    /// Copies headers to a dictionary (allocates)
    /// </summary>
    public Dictionary<string, string> GetHeadersDictionary()
    {
        var dict = new Dictionary<string, string>(Headers.Count);
        Headers.CopyTo(dict);
        return dict;
    }
}

/// <summary>
/// Fixed-size header storage to avoid Dictionary allocations for common scenarios
/// </summary>
[StructLayout(LayoutKind.Sequential)]
public readonly struct FixedHeaders
{
    private const int MaxHeaders = 4; // Most messages have 0-2 headers
    private const string SentAttemptsKey = "sent-attempts";

    // Cache common sent attempt values to avoid string allocations
    private static readonly string[] CachedSentAttempts =
    [
        "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10"
    ];

    [InlineArray(MaxHeaders)]
    private struct HeaderBuffer
    {
        private HeaderEntry _element0;
    }

    private readonly HeaderBuffer _headers;
    private readonly KeyValuePair<string, string>[]? _overflow;
    private readonly byte _count;

    // 16 bytes per entry (string? + string?) instead of 32 bytes (ReadOnlyMemory<char> x 2),
    // shrinking inline header storage to 64 bytes with optional overflow array for > 4 headers.
    private readonly struct HeaderEntry(string? key, string? value)
    {
        public readonly string? Key = key;
        public readonly string? Value = value;

        public bool IsEmpty => string.IsNullOrEmpty(Key);
    }

    private FixedHeaders(HeaderBuffer headers, byte count, KeyValuePair<string, string>[]? overflow = null)
    {
        _headers = headers;
        _count = count;
        _overflow = overflow;
    }

    public static FixedHeaders FromDictionary(IDictionary<string, string> headers)
    {
        if (headers.Count == 0)
            return default;

        HeaderBuffer buffer = default;
        KeyValuePair<string, string>[]? overflow = headers.Count > MaxHeaders
            ? new KeyValuePair<string, string>[headers.Count - MaxHeaders]
            : null;
        var index = 0;
        var overflowIndex = 0;
        foreach (var kvp in headers)
        {
            if (index < MaxHeaders)
            {
                buffer[index++] = new HeaderEntry(kvp.Key, kvp.Value);
            }
            else if (overflow is not null)
            {
                overflow[overflowIndex++] = new KeyValuePair<string, string>(kvp.Key, kvp.Value);
            }
        }

        if (overflow is not null && overflowIndex < overflow.Length)
            Array.Resize(ref overflow, overflowIndex);

        return new FixedHeaders(buffer, (byte)index, overflow);
    }

    internal static FixedHeaders FromInlineAndOverflow(
        string? key0, string? value0,
        string? key1, string? value1,
        string? key2, string? value2,
        string? key3, string? value3,
        KeyValuePair<string, string>[]? overflow)
    {
        HeaderBuffer buffer = default;
        var count = 0;
        if (!string.IsNullOrEmpty(key0)) buffer[count++] = new HeaderEntry(key0, value0);
        if (!string.IsNullOrEmpty(key1)) buffer[count++] = new HeaderEntry(key1, value1);
        if (!string.IsNullOrEmpty(key2)) buffer[count++] = new HeaderEntry(key2, value2);
        if (!string.IsNullOrEmpty(key3)) buffer[count++] = new HeaderEntry(key3, value3);
        return new FixedHeaders(buffer, (byte)count, overflow);
    }

    public void CopyTo(IDictionary<string, string> target)
    {
        target.Clear();

        for (var i = 0; i < _count; i++)
        {
            var entry = _headers[i];
            if (!entry.IsEmpty)
                target[entry.Key!] = entry.Value ?? string.Empty;
        }

        if (_overflow is not null)
        {
            for (var i = 0; i < _overflow.Length; i++)
            {
                var entry = _overflow[i];
                if (!string.IsNullOrEmpty(entry.Key))
                    target[entry.Key] = entry.Value ?? string.Empty;
            }
        }
    }

    /// <summary>
    /// Looks up a header value by key without allocating a dictionary.
    /// </summary>
    public bool TryGetValue(string key, out string? value)
    {
        for (var i = 0; i < _count; i++)
        {
            var entry = _headers[i];
            if (string.Equals(entry.Key, key, StringComparison.Ordinal))
            {
                value = entry.Value;
                return true;
            }
        }

        if (_overflow is not null)
        {
            for (var i = 0; i < _overflow.Length; i++)
            {
                if (string.Equals(_overflow[i].Key, key, StringComparison.Ordinal))
                {
                    value = _overflow[i].Value;
                    return true;
                }
            }
        }

        value = null;
        return false;
    }

    /// <summary>
    /// Returns a new <see cref="FixedHeaders"/> with the specified key added or updated,
    /// overflowing seamlessly beyond 4 headers without dropping entries.
    /// </summary>
    public FixedHeaders With(string key, string value)
    {
        ArgumentException.ThrowIfNullOrEmpty(key);

        for (var i = 0; i < _count; i++)
        {
            if (!_headers[i].IsEmpty && string.Equals(_headers[i].Key, key, StringComparison.Ordinal))
            {
                var copy = _headers;
                copy[i] = new HeaderEntry(key, value);
                return new FixedHeaders(copy, _count, _overflow);
            }
        }

        if (_overflow is not null)
        {
            for (var i = 0; i < _overflow.Length; i++)
            {
                if (string.Equals(_overflow[i].Key, key, StringComparison.Ordinal))
                {
                    var newOverflow = new KeyValuePair<string, string>[_overflow.Length];
                    Array.Copy(_overflow, newOverflow, _overflow.Length);
                    newOverflow[i] = new KeyValuePair<string, string>(key, value);
                    return new FixedHeaders(_headers, _count, newOverflow);
                }
            }
        }

        if (_count < MaxHeaders)
        {
            var copy = _headers;
            copy[_count] = new HeaderEntry(key, value);
            return new FixedHeaders(copy, (byte)(_count + 1), _overflow);
        }

        var oldLen = _overflow?.Length ?? 0;
        var grown = new KeyValuePair<string, string>[oldLen + 1];
        if (_overflow is not null)
            Array.Copy(_overflow, grown, oldLen);
        grown[oldLen] = new KeyValuePair<string, string>(key, value);
        return new FixedHeaders(_headers, _count, grown);
    }

    public int GetSentAttempts()
    {
        return TryGetValue(SentAttemptsKey, out var value) && int.TryParse(value, out var parsed)
            ? parsed
            : 0;
    }

    public FixedHeaders WithSentAttempts(int attempts)
    {
        var attemptsStr = (uint)attempts < (uint)CachedSentAttempts.Length
            ? CachedSentAttempts[attempts]
            : attempts.ToString();

        return With(SentAttemptsKey, attemptsStr);
    }

    public int Count => _count + (_overflow?.Length ?? 0);

    /// <summary>
    /// Gets the header at the specified index for efficient iteration
    /// </summary>
    public (ReadOnlyMemory<char> key, ReadOnlyMemory<char> value) GetHeaderAt(int index)
    {
        if ((uint)index < _count)
        {
            var entry = _headers[index];
            if (!entry.IsEmpty)
                return (entry.Key.AsMemory(), entry.Value.AsMemory());
        }
        else if (_overflow is not null)
        {
            var overflowIdx = index - _count;
            if ((uint)overflowIdx < (uint)_overflow.Length)
            {
                var entry = _overflow[overflowIdx];
                return (entry.Key.AsMemory(), entry.Value.AsMemory());
            }
        }

        return (default, default);
    }

    /// <summary>
    /// Creates FixedHeaders directly from individual entries without intermediate array allocation
    /// </summary>
    public static FixedHeaders CreateDirect(
        ReadOnlyMemory<char> key0 = default, ReadOnlyMemory<char> value0 = default,
        ReadOnlyMemory<char> key1 = default, ReadOnlyMemory<char> value1 = default,
        ReadOnlyMemory<char> key2 = default, ReadOnlyMemory<char> value2 = default,
        ReadOnlyMemory<char> key3 = default, ReadOnlyMemory<char> value3 = default)
    {
        HeaderBuffer buffer = default;
        var count = 0;
        if (!key0.IsEmpty) buffer[count++] = new HeaderEntry(ToStringZeroAlloc(key0), ToStringZeroAlloc(value0));
        if (!key1.IsEmpty) buffer[count++] = new HeaderEntry(ToStringZeroAlloc(key1), ToStringZeroAlloc(value1));
        if (!key2.IsEmpty) buffer[count++] = new HeaderEntry(ToStringZeroAlloc(key2), ToStringZeroAlloc(value2));
        if (!key3.IsEmpty) buffer[count++] = new HeaderEntry(ToStringZeroAlloc(key3), ToStringZeroAlloc(value3));

        return new FixedHeaders(buffer, (byte)count);
    }

    /// <summary>
    /// Creates FixedHeaders directly from string entries without MemoryMarshal overhead.
    /// </summary>
    public static FixedHeaders CreateDirect(
        string? key0, string? value0 = null,
        string? key1 = null, string? value1 = null,
        string? key2 = null, string? value2 = null,
        string? key3 = null, string? value3 = null)
    {
        HeaderBuffer buffer = default;
        var count = 0;
        if (!string.IsNullOrEmpty(key0)) buffer[count++] = new HeaderEntry(key0, value0);
        if (!string.IsNullOrEmpty(key1)) buffer[count++] = new HeaderEntry(key1, value1);
        if (!string.IsNullOrEmpty(key2)) buffer[count++] = new HeaderEntry(key2, value2);
        if (!string.IsNullOrEmpty(key3)) buffer[count++] = new HeaderEntry(key3, value3);

        return new FixedHeaders(buffer, (byte)count);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static string? ToStringZeroAlloc(ReadOnlyMemory<char> mem)
    {
        if (mem.IsEmpty)
            return null;
        if (MemoryMarshal.TryGetString(mem, out var text, out var start, out var length)
            && start == 0 && length == text.Length)
            return text;
        return mem.ToString();
    }
}