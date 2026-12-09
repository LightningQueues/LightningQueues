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
        ReadOnlySequence<byte> bytes = default)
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
    }

    /// <summary>
    /// Creates a new message with string parameters for convenience.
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
    /// Gets the URI destination for this message
    /// </summary>
    public Uri? Destination => DestinationUri.IsEmpty ? null : new Uri(DestinationUri.ToString());

    /// <summary>
    /// Gets the number of times this message has been sent
    /// </summary>
    public int SentAttempts => Headers.GetSentAttempts();

    /// <summary>
    /// Creates a new Message with updated sent attempts
    /// </summary>
    public Message WithSentAttempts(int attempts)
    {
        return new Message(
            Id, Data, Queue, SentAt, SubQueue, DestinationUri,
            DeliverBy, MaxAttempts, Headers.WithSentAttempts(attempts));
    }

    /// <summary>
    /// Creates a new Message with updated headers
    /// </summary>
    public Message WithHeaders(FixedHeaders headers)
    {
        return new Message(
            Id, Data, Queue, SentAt, SubQueue, DestinationUri,
            DeliverBy, MaxAttempts, headers);
    }

    /// <summary>
    /// Creates a new Message with an updated queue name
    /// </summary>
    public Message WithQueue(ReadOnlyMemory<char> queue)
    {
        return new Message(
            Id, Data, queue, SentAt, SubQueue, DestinationUri,
            DeliverBy, MaxAttempts, Headers);
    }

    /// <summary>
    /// Creates a new Message with updated bytes
    /// </summary>
    public Message WithBytes(ReadOnlySequence<byte> bytes)
    {
        return new Message(
            Id, Data, Queue, SentAt, SubQueue, DestinationUri,
            DeliverBy, MaxAttempts, Headers, bytes);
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
    private readonly byte _count;

    // 16 bytes per entry (string? + string?) instead of 32 bytes (ReadOnlyMemory<char> x 2),
    // shrinking FixedHeaders from 136 bytes to 72 bytes on every Message struct.
    private readonly struct HeaderEntry(string? key, string? value)
    {
        public readonly string? Key = key;
        public readonly string? Value = value;

        public bool IsEmpty => string.IsNullOrEmpty(Key);
    }

    private FixedHeaders(HeaderBuffer headers, byte count)
    {
        _headers = headers;
        _count = count;
    }

    public static FixedHeaders FromDictionary(IDictionary<string, string> headers)
    {
        if (headers.Count == 0)
            return default;

        HeaderBuffer buffer = default;
        var index = 0;
        foreach (var kvp in headers)
        {
            if (index >= MaxHeaders) break;
            buffer[index] = new HeaderEntry(kvp.Key, kvp.Value);
            index++;
        }

        return new FixedHeaders(buffer, (byte)index);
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
    }

    public int GetSentAttempts()
    {
        for (var i = 0; i < _count; i++)
        {
            var entry = _headers[i];
            if (string.Equals(entry.Key, SentAttemptsKey, StringComparison.Ordinal))
                return int.TryParse(entry.Value, out var val) ? val : 0;
        }

        return 0;
    }

    public FixedHeaders WithSentAttempts(int attempts)
    {
        var attemptsStr = (uint)attempts < (uint)CachedSentAttempts.Length
            ? CachedSentAttempts[attempts]
            : attempts.ToString();

        var updatedEntry = new HeaderEntry(SentAttemptsKey, attemptsStr);

        for (var i = 0; i < _count; i++)
        {
            if (!_headers[i].IsEmpty && string.Equals(_headers[i].Key, SentAttemptsKey, StringComparison.Ordinal))
            {
                var copy = _headers;
                copy[i] = updatedEntry;
                return new FixedHeaders(copy, _count);
            }
        }

        if (_count < MaxHeaders)
        {
            var copy = _headers;
            copy[_count] = updatedEntry;
            return new FixedHeaders(copy, (byte)(_count + 1));
        }

        return this;
    }

    public int Count => _count;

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