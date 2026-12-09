using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using LightningQueues.Serialization;

namespace LightningQueues.Net;

/// <summary>
/// Defines the protocol for sending messages over a network connection.
/// </summary>
/// <remarks>
/// The sending protocol is responsible for serializing messages into the wire format
/// and transmitting them to their destination. It handles the outbound communication
/// aspects of the messaging system.
/// 
/// Different protocol implementations can support different versions or formats
/// for backward compatibility or integration with other systems.
/// </remarks>
public interface ISendingProtocol
{
    /// <summary>
    /// Asynchronously sends a batch of messages to a destination.
    /// </summary>
    /// <param name="destination">The URI of the destination queue.</param>
    /// <param name="stream">The network stream to write messages to.</param>
    /// <param name="batch">The list of messages to send.</param>
    /// <param name="token">A token to cancel the operation.</param>
    /// <returns>A task that completes when the messages have been sent.</returns>
    /// <remarks>
    /// This method serializes the messages according to the protocol's format
    /// and writes them to the stream. The destination URI is used to determine
    /// the target endpoint and may influence protocol-specific behavior.
    ///
    /// The operation can be canceled using the cancellation token, which allows
    /// for graceful shutdown or timeout handling.
    /// </remarks>
    ValueTask SendAsync(Uri destination, Stream stream, List<Message> batch, CancellationToken token);

    /// <summary>
    /// Asynchronously sends pre-serialized raw messages to a destination (zero-copy path).
    /// </summary>
    /// <param name="destination">The URI of the destination queue.</param>
    /// <param name="stream">The network stream to write messages to.</param>
    /// <param name="rawMessages">Pre-serialized messages with routing info extracted.</param>
    /// <param name="token">A token to cancel the operation.</param>
    /// <returns>A task that completes when the messages have been sent.</returns>
    /// <remarks>
    /// This method sends pre-serialized wire-format bytes directly without re-serialization.
    /// It provides better performance by avoiding the serialize→deserialize→re-serialize cycle.
    /// The rawMessages contain the complete wire-format bytes and MessageIds for deletion after send.
    /// </remarks>
    ValueTask SendRawAsync(Uri destination, Stream stream, List<RawOutgoingMessage> rawMessages, CancellationToken token);

    /// <summary>
    /// Number of bytes reserved at the beginning of a <see cref="Storage.PooledOutgoingGroup.FrameBuffer"/>
    /// for this protocol's batch frame header (8 for V1, 14 for V2).
    /// </summary>
    int FrameHeaderSize => sizeof(int) * 2;

    /// <summary>
    /// Indicates whether this protocol supports sliding-window batch pipelining over a persistent connection.
    /// </summary>
    bool SupportsPipelining => false;

    /// <summary>
    /// Applies transport security (e.g. TLS handshake) once per persistent connection.
    /// </summary>
    ValueTask<Stream> SecureStreamAsync(Uri destination, Stream stream) => ValueTask.FromResult(stream);

    /// <summary>
    /// Sends pre-serialized raw messages over an already-secured persistent stream without re-applying security.
    /// </summary>
    ValueTask SendRawOnSecuredStreamAsync(Uri destination, Stream securedStream, List<RawOutgoingMessage> rawMessages, CancellationToken token)
        => SendRawAsync(destination, securedStream, rawMessages, token);

    /// <summary>
    /// Sends a pre-packed contiguous <see cref="Storage.PooledOutgoingGroup"/> copied straight from LMDB mmap
    /// over an already-secured stream with a single WriteAsync and zero per-message allocations.
    /// </summary>
    ValueTask SendPooledGroupAsync(Uri destination, Stream securedStream, Storage.PooledOutgoingGroup group, CancellationToken token)
    {
        throw new NotSupportedException("SendPooledGroupAsync is not implemented by this protocol");
    }
}