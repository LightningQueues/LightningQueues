using System;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using LightningDB;
using LightningQueues.Net;
using LightningQueues.Net.Security;
using LightningQueues.Net.Tcp;
using LightningQueues.Serialization;
using LightningQueues.Serialization.V2;
using LightningQueues.Storage;
using LightningQueues.Storage.LMDB;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using V1Protocol = LightningQueues.Net.Protocol.V1;
using V2Protocol = LightningQueues.Net.Protocol.V2;

namespace LightningQueues;

/// <summary>
/// Provides a fluent API for configuring and building queue instances.
/// </summary>
public class QueueConfiguration
{
    private IStreamSecurity? _sendingSecurity;
    private IStreamSecurity? _receivingSecurity;
    private Func<IMessageStore>? _store;
    private IPEndPoint? _endpoint;
    private IReceivingProtocol? _receivingProtocol;
    private ISendingProtocol? _sendingProtocol;
    private IMessageSerializer? _serializer;
    private ILogger? _logger;
    private TimeProvider _timeProvider = TimeProvider.System;
    private TimeSpan _timeoutBatchAfter;
    private int _senderBatchSize = 1000;
    private int _maxBatchBytes = 256 * 1024;
    private int _maxInFlightBatches = 16;

    /// <summary>
    /// Gets the message serializer used for converting messages to and from binary format.
    /// </summary>
    public IMessageSerializer? Serializer => _serializer;

    /// <summary>
    /// Configures the message storage mechanism for the queue.
    /// </summary>
    public QueueConfiguration StoreMessagesWith(Func<IMessageStore> store)
    {
        _store = store;
        return this;
    }

    /// <summary>
    /// Sets the timeout period for network batches of messages.
    /// </summary>
    public QueueConfiguration TimeoutNetworkBatchAfter(TimeSpan timeSpan)
    {
        _timeoutBatchAfter = timeSpan;
        return this;
    }

    /// <summary>
    /// Configures sender batch limits (maximum messages and maximum payload bytes per wire frame).
    /// </summary>
    public QueueConfiguration WithSenderBatchSize(int maxMessages, int maxBytes = 256 * 1024)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxMessages, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxBytes, 256);
        _senderBatchSize = maxMessages;
        _maxBatchBytes = maxBytes;
        return this;
    }

    /// <summary>
    /// Configures the maximum number of pipelined in-flight batches per connection for Protocol V2.
    /// </summary>
    public QueueConfiguration WithMaxInFlightBatches(int maxInFlightBatches)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxInFlightBatches, 1);
        _maxInFlightBatches = maxInFlightBatches;
        return this;
    }

    /// <summary>
    /// Configures the network endpoint where the queue will listen for incoming messages.
    /// </summary>
    public QueueConfiguration ReceiveMessagesAt(IPEndPoint endpoint)
    {
        _endpoint = endpoint;
        return this;
    }

    /// <summary>
    /// Configures the protocols used for sending and receiving messages.
    /// </summary>
    public QueueConfiguration CommunicateWithProtocol(IReceivingProtocol receivingProtocol, ISendingProtocol sendingProtocol)
    {
        _receivingProtocol = receivingProtocol;
        _sendingProtocol = sendingProtocol;
        return this;
    }

    /// <summary>
    /// Configures the queue to use the legacy V1 wire and storage format for backward compatibility.
    /// </summary>
    public QueueConfiguration UseProtocolV1()
    {
        _serializer = new MessageSerializer();
        _receivingProtocol = null;
        _sendingProtocol = null;
        return this;
    }

    /// <summary>
    /// Configures the queue to use the unified V2 wire and storage format and pipelined V2 protocol (default).
    /// </summary>
    public QueueConfiguration UseProtocolV2()
    {
        _serializer = new V2MessageSerializer();
        _receivingProtocol = null;
        _sendingProtocol = null;
        return this;
    }

    /// <summary>
    /// Configures the <see cref="TimeProvider"/> used for delayed message scheduling (<see cref="Queue.ReceiveLater(Message, TimeSpan)"/>)
    /// and retry backoff timing. Defaults to <see cref="TimeProvider.System"/>.
    /// </summary>
    public QueueConfiguration WithTimeProvider(TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        _timeProvider = timeProvider;
        return this;
    }

    /// <summary>
    /// Configures the queue to use an OS-assigned ephemeral loopback port (port 0),
    /// eliminating TOCTOU port-allocation races.
    /// </summary>
    public QueueConfiguration AutomaticEndpoint()
    {
        return ReceiveMessagesAt(new IPEndPoint(IPAddress.Loopback, 0));
    }

    /// <summary>
    /// Configures the serializer used to convert messages to and from binary format.
    /// </summary>
    public QueueConfiguration SerializeWith(IMessageSerializer serializer)
    {
        _serializer = serializer;
        return this;
    }

    /// <summary>
    /// Configures the logger used for queue operations.
    /// </summary>
    public QueueConfiguration LogWith(ILogger logger)
    {
        _logger = logger;
        return this;
    }

    /// <summary>
    /// Configures the security mechanisms for sending and receiving messages.
    /// </summary>
    public QueueConfiguration SecureTransportWith(IStreamSecurity sending, IStreamSecurity receiving)
    {
        _receivingSecurity = receiving;
        _sendingSecurity = sending;
        return this;
    }

    /// <summary>
    /// Configures both client and server TLS transport security using OS-default modern TLS (TLS 1.2/1.3).
    /// </summary>
    public QueueConfiguration SecureTransportWithTls(
        X509Certificate2 serverCertificate,
        RemoteCertificateValidationCallback? serverCertificateValidation = null,
        SslProtocols enabledSslProtocols = SslProtocols.None)
    {
        ArgumentNullException.ThrowIfNull(serverCertificate);
        return SecureTransportWith(
            TlsStreamSecurity.CreateClient(serverCertificateValidation, enabledSslProtocols),
            TlsStreamSecurity.CreateServer(serverCertificate, enabledSslProtocols: enabledSslProtocols));
    }

    /// <summary>
    /// Configures the queue with sensible default settings (Protocol V2 + unified V2 binary format + strict-ACID LMDB if path is specified).
    /// </summary>
    public QueueConfiguration WithDefaults(string? path = null)
    {
        UseProtocolV2();
        LogWith(NullLogger.Instance);
        SecureTransportWith(NoSecurity.Instance, NoSecurity.Instance);
        TimeoutNetworkBatchAfter(TimeSpan.FromSeconds(5));
        AutomaticEndpoint();
        if (path != null)
            this.StoreWithLmdb(path, new EnvironmentConfiguration { MaxDatabases = 16, MapSize = 1024L * 1024 * 256 });
        return this;
    }

    /// <summary>
    /// Builds a configured queue instance.
    /// </summary>
    public Queue BuildQueue()
    {
        var storeFactory = _store
            ?? throw new ArgumentNullException(nameof(_store), "Storage has not been configured. Are you missing a call to StoreMessagesWith?");

        var endpoint = _endpoint
            ?? throw new ArgumentNullException(nameof(_endpoint), "Endpoint has not been configured. Are you missing a call to ReceiveMessageAt?");

        var logger = _logger
            ?? throw new ArgumentNullException(nameof(_logger), "Logger has not been configured. Are you missing a call to LogWith or WithDefaults?");

        if (_sendingSecurity is null || _receivingSecurity is null)
            throw new ArgumentNullException(nameof(_sendingSecurity), "Security has not been configured. Are you missing a call to SecureTransportWith or WithDefaults?");

        var serializer = _serializer ?? new V2MessageSerializer();
        var store = storeFactory();

        TcpListener? boundListener = null;
        var effectiveEndpoint = endpoint;
        if (endpoint.Port == 0)
        {
            boundListener = new TcpListener(endpoint);
            boundListener.Server.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
            boundListener.Start();
            effectiveEndpoint = (IPEndPoint)boundListener.LocalEndpoint;
        }

        try
        {
            var sendingProtocol = _sendingProtocol;
            var receivingProtocol = _receivingProtocol;

            if (sendingProtocol is null)
            {
                sendingProtocol = serializer.FormatVersion == 2
                    ? new V2Protocol.SendingProtocol(store, _sendingSecurity, serializer, logger)
                    : new V1Protocol.SendingProtocol(store, _sendingSecurity, serializer, logger);
            }

            if (receivingProtocol is null)
            {
                var receivingUri = new Uri($"lq.tcp://{effectiveEndpoint}");
                receivingProtocol = serializer.FormatVersion == 2
                    ? new V2Protocol.ReceivingProtocol(store, _receivingSecurity, serializer, receivingUri, logger)
                    : new V1Protocol.ReceivingProtocol(store, _receivingSecurity, serializer, receivingUri, logger);
            }

            var receiver = boundListener is not null
                ? new Receiver(boundListener, receivingProtocol, logger)
                : new Receiver(effectiveEndpoint, receivingProtocol, logger);
            var sender = new Sender(sendingProtocol, serializer, logger, _timeoutBatchAfter, _maxBatchBytes, _maxInFlightBatches);
            return new Queue(receiver, sender, store, logger, _senderBatchSize, _timeProvider);
        }
        catch
        {
            boundListener?.Stop();
            throw;
        }
    }

    /// <summary>
    /// Builds, creates, and starts a queue with the specified name.
    /// </summary>
    public Queue BuildAndStart(string queueName)
    {
        var queue = BuildQueue();
        queue.CreateQueue(queueName);
        queue.Start();
        return queue;
    }

    /// <summary>
    /// Builds, creates all specified queues, and starts the queue instance.
    /// </summary>
    public Queue BuildAndStart(params ReadOnlySpan<string> queueNames)
    {
        var queue = BuildQueue();
        foreach (var queueName in queueNames)
            queue.CreateQueue(queueName);
        queue.Start();
        return queue;
    }
}
