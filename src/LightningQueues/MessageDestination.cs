using System;
using System.Collections.Generic;

namespace LightningQueues;

/// <summary>
/// Reusable routing target (destination URI + target queue + optional sub-queue)
/// that avoids repeatedly constructing URI/memory metadata in hot producer loops.
/// </summary>
public readonly record struct MessageDestination
{
    public string Uri { get; }
    public string Queue { get; }
    public string? SubQueue { get; }

    internal ReadOnlyMemory<char> UriMemory { get; }
    internal ReadOnlyMemory<char> QueueMemory { get; }
    internal ReadOnlyMemory<char> SubQueueMemory { get; }

    public MessageDestination(string uri, string queue, string? subQueue = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(uri);
        ArgumentException.ThrowIfNullOrEmpty(queue);
        Uri = uri;
        Queue = queue;
        SubQueue = subQueue;
        UriMemory = uri.AsMemory();
        QueueMemory = queue.AsMemory();
        SubQueueMemory = subQueue?.AsMemory() ?? default;
    }

    public MessageDestination(Uri uri, string queue, string? subQueue = null)
        : this((uri ?? throw new ArgumentNullException(nameof(uri))).AbsoluteUri, queue, subQueue)
    {
    }

    /// <summary>
    /// Creates a <see cref="Message"/> targeted at this destination with a zero-copy payload.
    /// </summary>
    public Message CreateMessage(
        ReadOnlyMemory<byte> data,
        DateTime? deliverBy = null,
        int? maxAttempts = null,
        IDictionary<string, string>? headers = null)
    {
        return new Message(
            id: MessageId.GenerateRandom(),
            data: data,
            queue: QueueMemory,
            subQueue: SubQueueMemory,
            destinationUri: UriMemory,
            deliverBy: deliverBy,
            maxAttempts: maxAttempts,
            headers: headers != null ? FixedHeaders.FromDictionary(headers) : default);
    }
}
