using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using LightningQueues.Net.Protocol.V2;
using LightningQueues.Serialization;
using LightningQueues.Storage;

namespace LightningQueues.Net.Tcp;

public class Sender : IDisposable
{
    private readonly ISendingProtocol _protocol;
    private readonly IMessageSerializer _serializer;
    private readonly Channel<OutgoingMessageFailure> _failedToSend;
    private readonly ILogger _logger;
    private readonly TimeSpan _sendTimeout;
    private readonly int _maxBatchBytes;
    private readonly int _maxInFlightBatches;
    private readonly AsyncSignal _outgoingSignal = new();

    // Connection pooling for improved performance
    private readonly ConcurrentDictionary<string, ConcurrentQueue<PooledTcpClient>> _connectionPools = new(StringComparer.Ordinal);
    private readonly Timer _poolCleanupTimer;
    private const int MaxConnectionsPerEndpoint = 8;
    private const int ConnectionIdleTimeoutMs = 30000;

    // DNS resolution cache for improved performance
    private readonly ConcurrentDictionary<string, CachedDnsEntry> _dnsCache = new(StringComparer.Ordinal);
    private const int DnsCacheTimeoutMs = 300000; // 5 minutes

    // Parsed URI & endpoint key cache to avoid per-batch Uri + string allocations
    private readonly ConcurrentDictionary<string, CachedEndpointInfo> _uriCache = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, string> _stringCache = new(StringComparer.Ordinal);

    private sealed class CachedDnsEntry
    {
        public required IPAddress[] Addresses { get; init; }
        public DateTime CachedAt { get; init; }
        public bool IsExpired => DateTime.UtcNow - CachedAt > TimeSpan.FromMilliseconds(DnsCacheTimeoutMs);
    }

    private sealed class CachedEndpointInfo(Uri uri, string endpointKey)
    {
        public Uri Uri { get; } = uri;
        public string EndpointKey { get; } = endpointKey;
    }

    public Sender(
        ISendingProtocol protocol,
        IMessageSerializer serializer,
        ILogger logger,
        TimeSpan sendTimeout,
        int maxBatchBytes = 1024 * 1024,
        int maxInFlightBatches = 4)
    {
        _protocol = protocol;
        _serializer = serializer;
        _logger = logger;
        _sendTimeout = sendTimeout;
        _maxBatchBytes = maxBatchBytes > 0 ? maxBatchBytes : 1024 * 1024;
        _maxInFlightBatches = Math.Max(1, maxInFlightBatches);
        _failedToSend = Channel.CreateUnbounded<OutgoingMessageFailure>();

        _poolCleanupTimer = new Timer(CleanupIdleConnections, null,
            TimeSpan.FromMilliseconds(ConnectionIdleTimeoutMs),
            TimeSpan.FromMilliseconds(ConnectionIdleTimeoutMs));
    }

    /// <summary>
    /// Wakes the sending loop immediately when new outgoing messages are persisted.
    /// </summary>
    public void NotifyOutgoing() => _outgoingSignal.Signal();

    private sealed class PooledTcpClient(Socket socket, NetworkStream networkStream, Stream securedStream, string endpoint) : IDisposable
    {
        public Socket Socket { get; } = socket;
        public NetworkStream NetworkStream { get; } = networkStream;
        public Stream Stream { get; } = securedStream;
        public DateTime LastUsed { get; private set; } = DateTime.UtcNow;
        public string Endpoint { get; } = endpoint;

        public bool IsConnected => Socket.Connected;

        public bool IsExpired => DateTime.UtcNow - LastUsed > TimeSpan.FromMilliseconds(ConnectionIdleTimeoutMs);

        public void UpdateLastUsed() => LastUsed = DateTime.UtcNow;

        public void Dispose()
        {
            if (!ReferenceEquals(Stream, NetworkStream))
                Stream.Dispose();
            NetworkStream.Dispose();
            Socket.Dispose();
        }
    }

    private void CleanupIdleConnections(object? state)
    {
        foreach (var kvp in _connectionPools)
        {
            var pool = kvp.Value;
            var processedCount = 0;
            const int maxToProcess = 10;

            while (processedCount < maxToProcess && pool.TryDequeue(out var pooledClient))
            {
                if (pooledClient.IsExpired || !pooledClient.IsConnected)
                {
                    pooledClient.Dispose();
                }
                else
                {
                    pool.Enqueue(pooledClient);
                    break;
                }
                processedCount++;
            }
        }

        foreach (var kvp in _dnsCache)
        {
            if (kvp.Value.IsExpired)
            {
                _dnsCache.TryRemove(kvp.Key, out _);
            }
        }
    }

    private async Task<IPAddress?> ResolveDnsAsync(string hostName, CancellationToken cancellationToken)
    {
        if (_dnsCache.TryGetValue(hostName, out var cachedEntry) && !cachedEntry.IsExpired)
        {
            return cachedEntry.Addresses[0];
        }

        try
        {
            var addresses = await Dns.GetHostAddressesAsync(hostName, cancellationToken).ConfigureAwait(false);
            if (addresses.Length > 0)
            {
                _dnsCache[hostName] = new CachedDnsEntry
                {
                    Addresses = addresses,
                    CachedAt = DateTime.UtcNow
                };
                return addresses[0];
            }
        }
        catch
        {
            // Fall back to default resolution if caching fails
        }

        var fallbackAddresses = Dns.GetHostAddresses(hostName);
        return fallbackAddresses.Length > 0 ? fallbackAddresses[0] : null;
    }

    private async Task<(PooledTcpClient Client, bool Reused)> GetConnectionAsync(CachedEndpointInfo endpointInfo, CancellationToken cancellationToken)
    {
        var endpoint = endpointInfo.EndpointKey;
        var pool = _connectionPools.GetOrAdd(endpoint, static _ => new ConcurrentQueue<PooledTcpClient>());

        while (pool.TryDequeue(out var pooledClient))
        {
            if (pooledClient.IsConnected && !pooledClient.IsExpired)
            {
                pooledClient.UpdateLastUsed();
                return (pooledClient, true);
            }
            pooledClient.Dispose();
        }

        var client = await CreateFreshConnectionAsync(endpointInfo, cancellationToken).ConfigureAwait(false);
        return (client, false);
    }

    private async Task<PooledTcpClient> CreateFreshConnectionAsync(CachedEndpointInfo endpointInfo, CancellationToken cancellationToken)
    {
        var uri = endpointInfo.Uri;
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        try
        {
            if (uri.IsLoopback || Dns.GetHostName() == uri.Host)
            {
                await socket.ConnectAsync(IPAddress.Loopback, uri.Port, cancellationToken)
                    .ConfigureAwait(false);
            }
            else
            {
                var resolvedAddress = await ResolveDnsAsync(uri.Host, cancellationToken).ConfigureAwait(false);
                if (resolvedAddress != null)
                {
                    await socket.ConnectAsync(resolvedAddress, uri.Port, cancellationToken)
                        .ConfigureAwait(false);
                }
                else
                {
                    await socket.ConnectAsync(uri.Host, uri.Port, cancellationToken)
                        .ConfigureAwait(false);
                }
            }

            socket.NoDelay = true;

            var networkStream = new NetworkStream(socket, ownsSocket: false);
            var securedStream = await _protocol.SecureStreamAsync(uri, networkStream).ConfigureAwait(false);
            return new PooledTcpClient(socket, networkStream, securedStream, endpointInfo.EndpointKey);
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }

    private void ReturnConnection(PooledTcpClient pooledClient)
    {
        if (pooledClient is { IsConnected: true, IsExpired: false })
        {
            var pool = _connectionPools.GetOrAdd(pooledClient.Endpoint, static _ => new ConcurrentQueue<PooledTcpClient>());

            while (pool.Count >= MaxConnectionsPerEndpoint && pool.TryDequeue(out var existing))
            {
                if (existing.IsConnected && !existing.IsExpired)
                {
                    pool.Enqueue(existing);
                    pooledClient.Dispose();
                    return;
                }
                existing.Dispose();
            }

            if (pool.Count < MaxConnectionsPerEndpoint)
            {
                pooledClient.UpdateLastUsed();
                pool.Enqueue(pooledClient);
                return;
            }
        }

        pooledClient.Dispose();
    }

    public Channel<OutgoingMessageFailure> FailedToSend() => _failedToSend;

    public async ValueTask StartSendingAsync(IMessageStore messageStore, int batchSize = 500, TimeSpan pollInterval = default, CancellationToken cancellationToken = default)
    {
        pollInterval = pollInterval == default ? TimeSpan.FromMilliseconds(200) : pollInterval;
        var frameHeaderSize = _protocol.FrameHeaderSize;
        var v2Protocol = _protocol as Protocol.V2.SendingProtocol;
        var groups = new List<PooledOutgoingGroup>(4);
        var lastKey = new byte[16];

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                _outgoingSignal.Reset();
                groups.Clear();

                var readCount = messageStore.ReadOutgoingGroups(
                    groups,
                    batchSize,
                    _maxBatchBytes,
                    frameHeaderSize,
                    ReadOnlySpan<byte>.Empty,
                    lastKey);

                if (readCount == 0)
                {
                    await _outgoingSignal.WaitAsync(pollInterval, cancellationToken).ConfigureAwait(false);
                    continue;
                }

                // V2 Pipelined fast path: when draining a full batch to a single route, overlap LMDB reads,
                // network writes, and async 5-byte ack deletes over one persistent connection.
                if (v2Protocol is not null
                    && _maxInFlightBatches > 1
                    && groups.Count == 1
                    && (readCount >= batchSize || groups[0].PayloadBytes >= _maxBatchBytes))
                {
                    var firstGroup = groups[0];
                    groups.Clear();
                    await SendPipelinedV2Async(v2Protocol, messageStore, firstGroup, lastKey, batchSize, cancellationToken).ConfigureAwait(false);
                    continue;
                }

                using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                linked.CancelAfter(_sendTimeout);

                if (groups.Count == 1)
                {
                    var group = groups[0];
                    groups.Clear();
                    try
                    {
                        var endpointInfo = GetOrAddEndpointInfo(group.DestinationUtf8);
                        await SendPooledGroupAsync(endpointInfo, group, linked.Token, cancellationToken).ConfigureAwait(false);
                    }
                    finally
                    {
                        group.Dispose();
                    }
                }
                else
                {
                    // Dispatch distinct endpoints concurrently while preserving per-endpoint ordering
                    await SendMultipleGroupsAsync(groups, linked.Token, cancellationToken).ConfigureAwait(false);
                    groups.Clear();
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Expected during shutdown - don't log
            }
            catch (Exception ex)
            {
                _logger.SenderSendingLoopError(ex);
            }
            finally
            {
                for (var i = 0; i < groups.Count; i++)
                    groups[i].Dispose();
                groups.Clear();
            }
        }
    }

    private async Task SendMultipleGroupsAsync(
        List<PooledOutgoingGroup> groups,
        CancellationToken sendToken,
        CancellationToken shutdownToken)
    {
        // Partition groups by destination endpoint so distinct destinations send in parallel
        var byEndpoint = new Dictionary<string, (CachedEndpointInfo Info, List<PooledOutgoingGroup> Groups)>(StringComparer.Ordinal);
        for (var i = 0; i < groups.Count; i++)
        {
            var group = groups[i];
            var info = GetOrAddEndpointInfo(group.DestinationUtf8);
            if (!byEndpoint.TryGetValue(info.EndpointKey, out var entry))
            {
                entry = (info, new List<PooledOutgoingGroup>());
                byEndpoint[info.EndpointKey] = entry;
            }
            entry.Groups.Add(group);
        }

        if (byEndpoint.Count == 1)
        {
            foreach (var entry in byEndpoint.Values)
            {
                for (var i = 0; i < entry.Groups.Count; i++)
                {
                    var g = entry.Groups[i];
                    try
                    {
                        await SendPooledGroupAsync(entry.Info, g, sendToken, shutdownToken).ConfigureAwait(false);
                    }
                    finally
                    {
                        g.Dispose();
                    }
                }
            }
            return;
        }

        var tasks = new Task[byEndpoint.Count];
        var idx = 0;
        foreach (var entry in byEndpoint.Values)
        {
            var info = entry.Info;
            var endpointGroups = entry.Groups;
            tasks[idx++] = Task.Run(async () =>
            {
                for (var i = 0; i < endpointGroups.Count; i++)
                {
                    var g = endpointGroups[i];
                    try
                    {
                        await SendPooledGroupAsync(info, g, sendToken, shutdownToken).ConfigureAwait(false);
                    }
                    finally
                    {
                        g.Dispose();
                    }
                }
            }, shutdownToken);
        }

        await Task.WhenAll(tasks).ConfigureAwait(false);
    }

    private async Task SendPipelinedV2Async(
        Protocol.V2.SendingProtocol v2Protocol,
        IMessageStore messageStore,
        PooledOutgoingGroup firstGroup,
        byte[] lastKey,
        int batchSize,
        CancellationToken shutdownToken)
    {
        var endpointInfo = GetOrAddEndpointInfo(firstGroup.DestinationUtf8);
        var uri = endpointInfo.Uri;
        var targetDest = firstGroup.DestinationUtf8.ToArray();
        var targetQueue = firstGroup.QueueUtf8.ToArray();

        PooledTcpClient? pooledClient = null;
        var reused = false;

        try
        {
            using var initialTimeout = CancellationTokenSource.CreateLinkedTokenSource(shutdownToken);
            initialTimeout.CancelAfter(_sendTimeout);

            (pooledClient, reused) = await GetConnectionAsync(endpointInfo, initialTimeout.Token).ConfigureAwait(false);

            // Send first frame; if reused connection was stale, fall back to a fresh connection cleanly
            int firstSeqId;
            try
            {
                firstSeqId = await v2Protocol.WritePipelinedFrameAsync(pooledClient.Stream, firstGroup, initialTimeout.Token).ConfigureAwait(false);
            }
            catch (Exception ex) when (reused && ex is IOException or SocketException or ProtocolViolationException)
            {
                pooledClient.Dispose();
                pooledClient = await CreateFreshConnectionAsync(endpointInfo, initialTimeout.Token).ConfigureAwait(false);
                firstSeqId = await v2Protocol.WritePipelinedFrameAsync(pooledClient.Stream, firstGroup, initialTimeout.Token).ConfigureAwait(false);
            }

            var inFlight = Channel.CreateBounded<(int SeqId, PooledOutgoingGroup Group)>(new BoundedChannelOptions(_maxInFlightBatches)
            {
                SingleWriter = true,
                SingleReader = true,
                FullMode = BoundedChannelFullMode.Wait
            });
            inFlight.Writer.TryWrite((firstSeqId, firstGroup));
            firstGroup = null!; // Ownership transferred to inFlight channel

            using var pipeCts = CancellationTokenSource.CreateLinkedTokenSource(shutdownToken);
            var stream = pooledClient.Stream;
            var connectionHealthy = true;

            // Concurrent ack reader: reads 5-byte binary acks and deletes confirmed batches from LMDB outgoing
            var ackReaderTask = Task.Run(async () =>
            {
                var ackBuf = ArrayPool<byte>.Shared.Rent(ConstantsV2.AckFrameSize);
                try
                {
                    await foreach (var (expectedSeqId, group) in inFlight.Reader.ReadAllAsync(pipeCts.Token).ConfigureAwait(false))
                    {
                        try
                        {
                            using var ackTimeout = CancellationTokenSource.CreateLinkedTokenSource(pipeCts.Token);
                            ackTimeout.CancelAfter(_sendTimeout);

                            var (ackSeqId, status) = await Protocol.V2.SendingProtocol.ReadPipelinedAckAsync(stream, ackBuf, ackTimeout.Token).ConfigureAwait(false);
                            if (ackSeqId != expectedSeqId)
                                throw new ProtocolViolationException($"V2 ack sequence mismatch: expected {expectedSeqId}, got {ackSeqId}");

                            if (status == ConstantsV2.StatusReceived)
                            {
                                messageStore.SuccessfullySentByFlatIds(group.FlatMessageIds, group.MessageCount);
                            }
                            else if (status == ConstantsV2.StatusQueueDoesNotExist)
                            {
                                _logger.SenderQueueDoesNotExistError(uri, new QueueDoesNotExistException("Destination queue does not exist."));
                                await RecordFailureAsync(group, shouldRetry: true, splitByQueue: true, shutdownToken).ConfigureAwait(false);
                            }
                            else
                            {
                                Protocol.V2.SendingProtocol.ThrowIfAckError(status);
                            }
                        }
                        finally
                        {
                            group.Dispose();
                        }
                    }
                }
                catch (Exception ex) when (!shutdownToken.IsCancellationRequested)
                {
                    connectionHealthy = false;
                    _logger.SenderSendingError(uri, ex);
                    await pipeCts.CancelAsync().ConfigureAwait(false);

                    // Drain any remaining unacknowledged groups cleanly (leave in LMDB for retry)
                    while (inFlight.Reader.TryRead(out var remaining))
                    {
                        remaining.Group.Dispose();
                    }
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(ackBuf);
                }
            }, CancellationToken.None);

            // Writer loop: keep streaming subsequent batches for the same route while backlog exists
            var nextGroups = new List<PooledOutgoingGroup>(2);
            try
            {
                while (!pipeCts.IsCancellationRequested)
                {
                    nextGroups.Clear();
                    var nextCount = messageStore.ReadOutgoingGroups(
                        nextGroups,
                        batchSize,
                        _maxBatchBytes,
                        ConstantsV2.FrameHeaderSize,
                        lastKey,
                        lastKey);

                    if (nextCount == 0)
                        break;

                    if (nextGroups.Count != 1 || !nextGroups[0].MatchesRoute(targetDest, targetQueue))
                    {
                        for (var i = 0; i < nextGroups.Count; i++)
                            nextGroups[i].Dispose();
                        nextGroups.Clear();
                        break;
                    }

                    var nextGroup = nextGroups[0];
                    nextGroups.Clear();

                    try
                    {
                        if (!await inFlight.Writer.WaitToWriteAsync(pipeCts.Token).ConfigureAwait(false))
                        {
                            nextGroup.Dispose();
                            break;
                        }

                        using var writeTimeout = CancellationTokenSource.CreateLinkedTokenSource(pipeCts.Token);
                        writeTimeout.CancelAfter(_sendTimeout);

                        var seqId = await v2Protocol.WritePipelinedFrameAsync(stream, nextGroup, writeTimeout.Token).ConfigureAwait(false);
                        inFlight.Writer.TryWrite((seqId, nextGroup));
                        nextGroup = null!; // Ownership transferred
                    }
                    catch
                    {
                        nextGroup?.Dispose();
                        connectionHealthy = false;
                        await pipeCts.CancelAsync().ConfigureAwait(false);
                        break;
                    }

                    if (nextCount < batchSize)
                        break;
                }
            }
            finally
            {
                inFlight.Writer.TryComplete();
                await ackReaderTask.ConfigureAwait(false);
            }

            if (connectionHealthy)
            {
                ReturnConnection(pooledClient);
                pooledClient = null;
            }
        }
        catch (SocketException ex) when (ex.SocketErrorCode == SocketError.HostNotFound)
        {
            _logger.SenderSendingError(uri, ex);
            if (firstGroup is not null)
                await RecordFailureAsync(firstGroup, shouldRetry: false, splitByQueue: false, shutdownToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (!shutdownToken.IsCancellationRequested)
        {
            _logger.SenderSendingError(uri, ex);
            if (firstGroup is not null)
                await RecordFailureAsync(firstGroup, shouldRetry: true, splitByQueue: false, shutdownToken).ConfigureAwait(false);
        }
        finally
        {
            firstGroup?.Dispose();
            pooledClient?.Dispose();
        }
    }

    private async Task SendPooledGroupAsync(
        CachedEndpointInfo endpointInfo,
        PooledOutgoingGroup group,
        CancellationToken sendToken,
        CancellationToken shutdownToken)
    {
        var uri = endpointInfo.Uri;
        PooledTcpClient? pooledClient = null;
        var reused = false;

        try
        {
            (pooledClient, reused) = await GetConnectionAsync(endpointInfo, sendToken).ConfigureAwait(false);

            try
            {
                await _protocol.SendPooledGroupAsync(uri, pooledClient.Stream, group, sendToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (reused && ex is IOException or SocketException or ProtocolViolationException)
            {
                pooledClient.Dispose();
                pooledClient = null;

                pooledClient = await CreateFreshConnectionAsync(endpointInfo, sendToken).ConfigureAwait(false);
                await _protocol.SendPooledGroupAsync(uri, pooledClient.Stream, group, sendToken)
                    .ConfigureAwait(false);
            }

            ReturnConnection(pooledClient);
            pooledClient = null;
        }
        catch (SocketException ex) when (ex.SocketErrorCode == SocketError.HostNotFound)
        {
            _logger.SenderSendingError(uri, ex);
            await RecordFailureAsync(group, shouldRetry: false, splitByQueue: false, shutdownToken).ConfigureAwait(false);
        }
        catch (QueueDoesNotExistException ex)
        {
            _logger.SenderQueueDoesNotExistError(uri, ex);
            await RecordFailureAsync(group, shouldRetry: true, splitByQueue: true, shutdownToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.SenderSendingError(uri, ex);
            await RecordFailureAsync(group, shouldRetry: true, splitByQueue: false, shutdownToken).ConfigureAwait(false);
        }
        finally
        {
            pooledClient?.Dispose();
        }
    }

    private async ValueTask RecordFailureAsync(PooledOutgoingGroup group, bool shouldRetry, bool splitByQueue, CancellationToken shutdownToken)
    {
        var messages = group.DeserializeMessages(_serializer);
        if (splitByQueue)
        {
            foreach (var queueGroup in messages.GroupBy(m => m.QueueString))
            {
                var failed = new OutgoingMessageFailure
                {
                    Messages = queueGroup.ToList(),
                    ShouldRetry = shouldRetry
                };
                await _failedToSend.Writer.WriteAsync(failed, shutdownToken).ConfigureAwait(false);
            }
        }
        else
        {
            var failed = new OutgoingMessageFailure
            {
                Messages = messages,
                ShouldRetry = shouldRetry
            };
            await _failedToSend.Writer.WriteAsync(failed, shutdownToken).ConfigureAwait(false);
        }
    }

    private CachedEndpointInfo GetOrAddEndpointInfo(ReadOnlySpan<byte> destUtf8)
    {
        var destStr = InternUtf8(destUtf8);
        return GetOrAddEndpointInfo(destStr);
    }

    private CachedEndpointInfo GetOrAddEndpointInfo(string uriString)
    {
        if (_uriCache.TryGetValue(uriString, out var cached))
            return cached;

        var uri = new Uri(uriString);
        var info = new CachedEndpointInfo(uri, $"{uri.Host}:{uri.Port}");
        if (_uriCache.Count < 1024)
            _uriCache.TryAdd(uriString, info);
        return info;
    }

    private string InternUtf8(ReadOnlySpan<byte> utf8Bytes)
    {
        var maxChars = Encoding.UTF8.GetMaxCharCount(utf8Bytes.Length);
        if (maxChars <= 256)
        {
            Span<char> charBuf = stackalloc char[maxChars];
            var count = Encoding.UTF8.GetChars(utf8Bytes, charBuf);
            var span = charBuf[..count];
            var lookup = _stringCache.GetAlternateLookup<ReadOnlySpan<char>>();
            if (lookup.TryGetValue(span, out var existing))
                return existing;

            var created = new string(span);
            if (_stringCache.Count < 1024)
                _stringCache.TryAdd(created, created);
            return created;
        }

        return Encoding.UTF8.GetString(utf8Bytes);
    }

    public void Dispose()
    {
        _logger.SenderDisposing();

        try
        {
            _failedToSend.Writer.TryComplete();
            _poolCleanupTimer?.Dispose();

            foreach (var kvp in _connectionPools)
            {
                while (kvp.Value.TryDequeue(out var pooledClient))
                {
                    pooledClient.Dispose();
                }
            }
            _connectionPools.Clear();
            _dnsCache.Clear();
            _uriCache.Clear();
            _stringCache.Clear();
        }
        catch (Exception ex)
        {
            _logger.SenderDisposalError(ex);
        }

        GC.SuppressFinalize(this);
    }
}
