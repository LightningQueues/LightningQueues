using System;
using System.Buffers;
using System.Buffers.Binary;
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
using LightningQueues.Storage.LMDB;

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

    // Reusable per-Sender scratch collections for multi-destination dispatch (accessed only on StartSendingAsync loop)
    private readonly Dictionary<string, EndpointGroupBucket> _multiBuckets = new(StringComparer.Ordinal);
    private readonly List<EndpointGroupBucket> _activeBuckets = new(8);
    private readonly List<Task> _multiTasks = new(8);
    private readonly Dictionary<string, EndpointFanOutWorker> _fanOutWorkers = new(StringComparer.Ordinal);
    private readonly List<EndpointFanOutWorker> _fanOutWorkerList = new(8);
    private readonly ConcurrentQueue<AckScratch> _ackScratchPool = new();

    private sealed class AckScratch(int capacity)
    {
        public readonly List<PooledOutgoingGroup> Groups = new(capacity);
        public readonly ReadOnlyMemory<byte>[] IdBatches = new ReadOnlyMemory<byte>[capacity];
    }

    private AckScratch RentAckScratch()
        => _ackScratchPool.TryDequeue(out var scratch) ? scratch : new AckScratch(_maxInFlightBatches);

    private void ReturnAckScratch(AckScratch scratch)
    {
        scratch.Groups.Clear();
        Array.Clear(scratch.IdBatches);
        _ackScratchPool.Enqueue(scratch);
    }

    private sealed class EndpointGroupBucket(CachedEndpointInfo info)
    {
        public CachedEndpointInfo Info { get; set; } = info;
        public List<PooledOutgoingGroup> Groups { get; } = new(4);
    }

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
        if (IPAddress.TryParse(hostName, out var parsed))
            return parsed;

        if (_dnsCache.TryGetValue(hostName, out var cachedEntry) && !cachedEntry.IsExpired)
            return SelectPreferredAddress(cachedEntry.Addresses);

        var addresses = await Dns.GetHostAddressesAsync(hostName, cancellationToken).ConfigureAwait(false);
        if (addresses.Length > 0)
        {
            _dnsCache[hostName] = new CachedDnsEntry
            {
                Addresses = addresses,
                CachedAt = DateTime.UtcNow
            };
            return SelectPreferredAddress(addresses);
        }

        return null;
    }

    private static IPAddress SelectPreferredAddress(IPAddress[] addresses)
    {
        for (var i = 0; i < addresses.Length; i++)
        {
            if (addresses[i].AddressFamily == AddressFamily.InterNetwork)
                return addresses[i];
        }
        return addresses[0];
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
        IPAddress? targetAddress = null;
        if (uri.IsLoopback || Dns.GetHostName() == uri.Host)
        {
            targetAddress = IPAddress.Loopback;
        }
        else
        {
            targetAddress = await ResolveDnsAsync(uri.Host, cancellationToken).ConfigureAwait(false);
        }

        var addressFamily = targetAddress?.AddressFamily ?? AddressFamily.InterNetwork;
        var socket = new Socket(addressFamily, SocketType.Stream, ProtocolType.Tcp);
        try
        {
            if (targetAddress is not null)
            {
                await socket.ConnectAsync(targetAddress, uri.Port, cancellationToken)
                    .ConfigureAwait(false);
            }
            else
            {
                await socket.ConnectAsync(uri.Host, uri.Port, cancellationToken)
                    .ConfigureAwait(false);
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

    public async ValueTask StartSendingAsync(IMessageStore messageStore, int batchSize = 1000, TimeSpan pollInterval = default, CancellationToken cancellationToken = default)
    {
        pollInterval = pollInterval == default ? TimeSpan.FromMilliseconds(200) : pollInterval;
        var frameHeaderSize = _protocol.FrameHeaderSize;
        var v2Protocol = _protocol as Protocol.V2.SendingProtocol;
        var lmdbStore = messageStore as LmdbMessageStore;
        var groups = new List<PooledOutgoingGroup>(4);
        var nextGroups = new List<PooledOutgoingGroup>(2);
        var ackedGroups = new List<PooledOutgoingGroup>(_maxInFlightBatches);
        var ackedIdBatches = new ReadOnlyMemory<byte>[_maxInFlightBatches];
        var lastKey = new byte[16];
        var targetDestBuf = new byte[256];
        var targetQueueBuf = new byte[128];
        var preferMultiDestPipeline = false;

        using var singleTimeoutCts = new CancellationTokenSource();
        using var singleShutdownReg = cancellationToken.UnsafeRegister(
            static state => ((CancellationTokenSource)state!).Cancel(),
            singleTimeoutCts);

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                _outgoingSignal.Reset();
                groups.Clear();

                var outgoingGen = lmdbStore is not null ? lmdbStore.CaptureOutgoingWriteGeneration() : -1;
                var readCount = messageStore.ReadOutgoingGroups(
                    groups,
                    batchSize,
                    _maxBatchBytes,
                    frameHeaderSize,
                    ReadOnlySpan<byte>.Empty,
                    lastKey,
                    out var hasMore);

                if (readCount == 0)
                {
                    preferMultiDestPipeline = false;
                    await _outgoingSignal.WaitAsync(pollInterval, cancellationToken).ConfigureAwait(false);
                    continue;
                }

                if (outgoingGen >= 0 && groups.Count == 1)
                    groups[0].OutgoingWriteGeneration = outgoingGen;

                // V2 Pipelined Multi-Destination Fan-Out fast path:
                // When backlog spans multiple destinations (or a single-dest pipeline just detected a route switch),
                // stream batches continuously to concurrent per-destination pipelined workers with zero stop-and-wait.
                if (v2Protocol is not null
                    && _maxInFlightBatches > 1
                    && hasMore
                    && (groups.Count > 1 || preferMultiDestPipeline))
                {
                    preferMultiDestPipeline = false;
                    await SendPipelinedMultiDestinationV2Async(
                        v2Protocol,
                        messageStore,
                        lmdbStore,
                        groups,
                        nextGroups,
                        lastKey,
                        batchSize,
                        cancellationToken).ConfigureAwait(false);
                    groups.Clear();
                    continue;
                }

                // V2 Pipelined Single-Route fast path: when additional outgoing batches remain for a single route, overlap LMDB reads,
                // network writes, and coalesced binary ack deletes over one persistent connection.
                if (v2Protocol is not null
                    && _maxInFlightBatches > 1
                    && groups.Count == 1
                    && hasMore)
                {
                    var firstGroup = groups[0];
                    groups.Clear();
                    if (targetDestBuf.Length < firstGroup.DestinationUtf8Length)
                        targetDestBuf = new byte[firstGroup.DestinationUtf8Length];
                    if (targetQueueBuf.Length < firstGroup.QueueUtf8Length)
                        targetQueueBuf = new byte[firstGroup.QueueUtf8Length];

                    var switchedRoute = await SendPipelinedV2Async(
                        v2Protocol,
                        messageStore,
                        lmdbStore,
                        firstGroup,
                        lastKey,
                        targetDestBuf,
                        targetQueueBuf,
                        nextGroups,
                        ackedGroups,
                        ackedIdBatches,
                        batchSize,
                        cancellationToken).ConfigureAwait(false);
                    preferMultiDestPipeline = switchedRoute;
                    continue;
                }

                preferMultiDestPipeline = false;

                // Reuse CTS if uncancelled; recreate only if a previous operation timed out
                CancellationToken sendToken;
                CancellationTokenSource? fallbackTimeoutCts = null;
                if (!singleTimeoutCts.IsCancellationRequested)
                {
                    singleTimeoutCts.CancelAfter(_sendTimeout);
                    sendToken = singleTimeoutCts.Token;
                }
                else
                {
                    fallbackTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                    fallbackTimeoutCts.CancelAfter(_sendTimeout);
                    sendToken = fallbackTimeoutCts.Token;
                }

                try
                {
                    if (groups.Count == 1)
                    {
                        var group = groups[0];
                        groups.Clear();
                        try
                        {
                            var endpointInfo = GetOrAddEndpointInfo(group.DestinationUtf8);
                            await SendPooledGroupAsync(endpointInfo, group, sendToken, cancellationToken).ConfigureAwait(false);
                        }
                        finally
                        {
                            group.Dispose();
                        }
                    }
                    else
                    {
                        // Dispatch distinct endpoints concurrently while preserving per-endpoint ordering
                        await SendMultipleGroupsAsync(groups, sendToken, cancellationToken).ConfigureAwait(false);
                        groups.Clear();
                    }
                }
                finally
                {
                    if (fallbackTimeoutCts is not null)
                        fallbackTimeoutCts.Dispose();
                    else if (!singleTimeoutCts.IsCancellationRequested)
                        singleTimeoutCts.CancelAfter(Timeout.Infinite);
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
        // Partition groups by destination endpoint using reusable buckets (zero per-batch Dictionary/List allocations)
        _activeBuckets.Clear();
        for (var i = 0; i < groups.Count; i++)
        {
            var group = groups[i];
            var info = GetOrAddEndpointInfo(group.DestinationUtf8);
            if (!_multiBuckets.TryGetValue(info.EndpointKey, out var bucket))
            {
                bucket = new EndpointGroupBucket(info);
                _multiBuckets[info.EndpointKey] = bucket;
            }
            if (bucket.Groups.Count == 0)
                _activeBuckets.Add(bucket);
            bucket.Groups.Add(group);
        }

        try
        {
            if (_activeBuckets.Count == 1)
            {
                var bucket = _activeBuckets[0];
                for (var i = 0; i < bucket.Groups.Count; i++)
                {
                    var g = bucket.Groups[i];
                    try
                    {
                        await SendPooledGroupAsync(bucket.Info, g, sendToken, shutdownToken).ConfigureAwait(false);
                    }
                    finally
                    {
                        g.Dispose();
                    }
                }
                return;
            }

            _multiTasks.Clear();
            for (var b = 0; b < _activeBuckets.Count; b++)
            {
                var bucket = _activeBuckets[b];
                _multiTasks.Add(SendEndpointBucketAsync(bucket.Info, bucket.Groups, sendToken, shutdownToken));
            }

            await Task.WhenAll(_multiTasks).ConfigureAwait(false);
        }
        finally
        {
            for (var b = 0; b < _activeBuckets.Count; b++)
                _activeBuckets[b].Groups.Clear();
            _activeBuckets.Clear();
            _multiTasks.Clear();
        }
    }

    private async Task SendEndpointBucketAsync(
        CachedEndpointInfo info,
        List<PooledOutgoingGroup> endpointGroups,
        CancellationToken sendToken,
        CancellationToken shutdownToken)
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
    }

    private sealed class EndpointFanOutWorker(CachedEndpointInfo info, int channelCapacity)
    {
        public CachedEndpointInfo Info { get; } = info;
        public Channel<PooledOutgoingGroup> Input { get; } = Channel.CreateBounded<PooledOutgoingGroup>(
            new BoundedChannelOptions(channelCapacity)
            {
                SingleWriter = true,
                SingleReader = true,
                FullMode = BoundedChannelFullMode.Wait
            });
        public Task? RunTask { get; set; }
        public volatile bool Failed;
    }

    private async Task SendPipelinedMultiDestinationV2Async(
        Protocol.V2.SendingProtocol v2Protocol,
        IMessageStore messageStore,
        LmdbMessageStore? lmdbStore,
        List<PooledOutgoingGroup> initialGroups,
        List<PooledOutgoingGroup> nextGroups,
        byte[] lastKey,
        int batchSize,
        CancellationToken shutdownToken)
    {
        var workers = _fanOutWorkers;
        var workerList = _fanOutWorkerList;
        workers.Clear();
        workerList.Clear();

        async ValueTask DispatchGroupAsync(PooledOutgoingGroup group)
        {
            // Multi-destination concurrent deletes cannot assume whole-outgoing-DB ownership
            group.OutgoingWriteGeneration = -1;
            var info = GetOrAddEndpointInfo(group.DestinationUtf8);
            if (!workers.TryGetValue(info.EndpointKey, out var worker))
            {
                worker = new EndpointFanOutWorker(info, _maxInFlightBatches);
                workers[info.EndpointKey] = worker;
                workerList.Add(worker);
                worker.RunTask = RunEndpointPipelinedV2WorkerAsync(v2Protocol, messageStore, lmdbStore, worker, shutdownToken);
            }

            if (worker.Failed)
            {
                group.Dispose();
                return;
            }

            if (!worker.Input.Writer.TryWrite(group))
            {
                try
                {
                    await worker.Input.Writer.WriteAsync(group, shutdownToken).ConfigureAwait(false);
                }
                catch
                {
                    group.Dispose();
                }
            }
        }

        try
        {
            // 1. Dispatch initial batch groups across endpoints
            for (var i = 0; i < initialGroups.Count; i++)
            {
                var g = initialGroups[i];
                initialGroups[i] = null!;
                await DispatchGroupAsync(g).ConfigureAwait(false);
            }
            initialGroups.Clear();

            // 2. Continuously read subsequent outgoing batches synchronously (closing LMDB read tx before any await)
            //    and fan them out across all active per-endpoint V2 pipelines. Keep warm workers alive briefly
            //    (up to 3ms idle) so back-to-back multi-dest bursts reuse the same channels, workers, and sockets.
            var warmIdleTimeout = TimeSpan.FromMilliseconds(3);
            while (!shutdownToken.IsCancellationRequested)
            {
                _outgoingSignal.Reset();
                nextGroups.Clear();
                var nextCount = messageStore.ReadOutgoingGroups(
                    nextGroups,
                    batchSize,
                    _maxBatchBytes,
                    ConstantsV2.FrameHeaderSize,
                    lastKey,
                    lastKey,
                    out var hasMore);

                if (nextCount == 0)
                {
                    if (_outgoingSignal.TryConsumeSignal())
                        continue;

                    // Wait briefly for back-to-back bursts (e.g. sequential Send(batch) fsyncs) before tearing down
                    bool woke;
                    try
                    {
                        woke = await _outgoingSignal.WaitAsync(warmIdleTimeout, shutdownToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                    if (woke)
                        continue;
                    break;
                }

                for (var i = 0; i < nextGroups.Count; i++)
                {
                    var g = nextGroups[i];
                    nextGroups[i] = null!;
                    await DispatchGroupAsync(g).ConfigureAwait(false);
                }
                nextGroups.Clear();

                if (!hasMore && !_outgoingSignal.TryConsumeSignal())
                {
                    bool woke;
                    try
                    {
                        woke = await _outgoingSignal.WaitAsync(warmIdleTimeout, shutdownToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                    if (!woke)
                        break;
                }
            }
        }
        finally
        {
            for (var i = 0; i < initialGroups.Count; i++)
                initialGroups[i]?.Dispose();
            initialGroups.Clear();
            for (var i = 0; i < nextGroups.Count; i++)
                nextGroups[i]?.Dispose();
            nextGroups.Clear();

            for (var i = 0; i < workerList.Count; i++)
                workerList[i].Input.Writer.TryComplete();

            for (var i = 0; i < workerList.Count; i++)
            {
                var task = workerList[i].RunTask;
                if (task is not null)
                    await task.ConfigureAwait(false);
            }

            workers.Clear();
            workerList.Clear();
        }
    }

    private async Task RunEndpointPipelinedV2WorkerAsync(
        Protocol.V2.SendingProtocol v2Protocol,
        IMessageStore messageStore,
        LmdbMessageStore? lmdbStore,
        EndpointFanOutWorker worker,
        CancellationToken shutdownToken)
    {
        var endpointInfo = worker.Info;
        var uri = endpointInfo.Uri;
        var inputReader = worker.Input.Reader;
        PooledOutgoingGroup? firstGroup = null;
        PooledTcpClient? pooledClient = null;

        try
        {
            if (!await inputReader.WaitToReadAsync(shutdownToken).ConfigureAwait(false)
                || !inputReader.TryRead(out firstGroup))
            {
                return;
            }

            using var initialTimeout = CancellationTokenSource.CreateLinkedTokenSource(shutdownToken);
            initialTimeout.CancelAfter(_sendTimeout);

            var (client, reused) = await GetConnectionAsync(endpointInfo, initialTimeout.Token).ConfigureAwait(false);
            pooledClient = client;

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
            firstGroup = null;

            using var pipeCts = CancellationTokenSource.CreateLinkedTokenSource(shutdownToken);
            var stream = pooledClient.Stream;
            var connectionHealthy = true;
            var ackScratch = RentAckScratch();
            var ackedGroups = ackScratch.Groups;
            var ackedIdBatches = ackScratch.IdBatches;

            var ackReaderTask = Task.Run(async () =>
            {
                const int ackBufSize = ConstantsV2.AckFrameSize * 32;
                var ackBuf = ArrayPool<byte>.Shared.Rent(ackBufSize);
                var buffered = 0;
                var consumed = 0;

                using var ackTimeoutCts = new CancellationTokenSource();
                using var ackPipeReg = pipeCts.Token.UnsafeRegister(
                    static state => ((CancellationTokenSource)state!).Cancel(),
                    ackTimeoutCts);

                try
                {
                    while (await inFlight.Reader.WaitToReadAsync(pipeCts.Token).ConfigureAwait(false))
                    {
                        while (inFlight.Reader.TryRead(out var firstItem))
                        {
                            ackedGroups.Clear();
                            var ackedCount = 0;
                            var currentItem = firstItem;
                            var processingBatch = true;

                            try
                            {
                                while (processingBatch)
                                {
                                    while (buffered - consumed < ConstantsV2.AckFrameSize)
                                    {
                                        if (consumed > 0)
                                        {
                                            var rem = buffered - consumed;
                                            if (rem > 0)
                                                Buffer.BlockCopy(ackBuf, consumed, ackBuf, 0, rem);
                                            buffered = rem;
                                            consumed = 0;
                                        }

                                        ackTimeoutCts.CancelAfter(_sendTimeout);
                                        int read;
                                        try
                                        {
                                            read = await stream.ReadAsync(ackBuf.AsMemory(buffered, ackBufSize - buffered), ackTimeoutCts.Token).ConfigureAwait(false);
                                        }
                                        finally
                                        {
                                            if (!ackTimeoutCts.IsCancellationRequested)
                                                ackTimeoutCts.CancelAfter(Timeout.Infinite);
                                        }

                                        if (read == 0)
                                            throw new ProtocolViolationException("Connection closed before V2 ack was received");
                                        buffered += read;
                                    }

                                    var ackSeqId = BinaryPrimitives.ReadInt32LittleEndian(ackBuf.AsSpan(consumed));
                                    var status = ackBuf[consumed + 4];
                                    consumed += ConstantsV2.AckFrameSize;

                                    if (ackSeqId != currentItem.SeqId)
                                    {
                                        currentItem.Group.Dispose();
                                        throw new ProtocolViolationException($"V2 ack sequence mismatch: expected {currentItem.SeqId}, got {ackSeqId}");
                                    }

                                    if (status == ConstantsV2.StatusReceived)
                                    {
                                        ackedGroups.Add(currentItem.Group);
                                        if (ackedCount < ackedIdBatches.Length)
                                            ackedIdBatches[ackedCount] = currentItem.Group.FlatMessageIdsMemory;
                                        ackedCount++;

                                        if (buffered - consumed >= ConstantsV2.AckFrameSize
                                            && ackedCount < ackedIdBatches.Length
                                            && inFlight.Reader.TryRead(out var nextItem))
                                        {
                                            currentItem = nextItem;
                                            continue;
                                        }
                                        processingBatch = false;
                                    }
                                    else
                                    {
                                        FlushAckedGroups(messageStore, lmdbStore, ackedGroups, ackedIdBatches, ackedCount);
                                        ackedCount = 0;
                                        ackedGroups.Clear();

                                        try
                                        {
                                            if (status == ConstantsV2.StatusQueueDoesNotExist)
                                            {
                                                _logger.SenderQueueDoesNotExistError(uri, new QueueDoesNotExistException("Destination queue does not exist."));
                                                await RecordFailureAsync(currentItem.Group, shouldRetry: true, splitByQueue: true, shutdownToken).ConfigureAwait(false);
                                            }
                                            else
                                            {
                                                Protocol.V2.SendingProtocol.ThrowIfAckError(status);
                                            }
                                        }
                                        finally
                                        {
                                            currentItem.Group.Dispose();
                                        }

                                        processingBatch = false;
                                    }
                                }

                                if (ackedCount > 0)
                                {
                                    FlushAckedGroups(messageStore, lmdbStore, ackedGroups, ackedIdBatches, ackedCount);
                                    ackedGroups.Clear();
                                }
                            }
                            catch
                            {
                                for (var i = 0; i < ackedGroups.Count; i++)
                                    ackedGroups[i].Dispose();
                                ackedGroups.Clear();
                                throw;
                            }
                        }
                    }
                }
                catch (Exception ex) when (!shutdownToken.IsCancellationRequested)
                {
                    connectionHealthy = false;
                    worker.Failed = true;
                    _logger.SenderSendingError(uri, ex);
                    await pipeCts.CancelAsync().ConfigureAwait(false);

                    while (inFlight.Reader.TryRead(out var remaining))
                        remaining.Group.Dispose();
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(ackBuf);
                    ReturnAckScratch(ackScratch);
                }
            }, CancellationToken.None);

            using var writeTimeoutCts = new CancellationTokenSource();
            using var writePipeReg = pipeCts.Token.UnsafeRegister(
                static state => ((CancellationTokenSource)state!).Cancel(),
                writeTimeoutCts);
            try
            {
                while (!pipeCts.IsCancellationRequested && await inputReader.WaitToReadAsync(pipeCts.Token).ConfigureAwait(false))
                {
                    while (!pipeCts.IsCancellationRequested && inputReader.TryRead(out var nextGroup))
                    {
                        try
                        {
                            if (!await inFlight.Writer.WaitToWriteAsync(pipeCts.Token).ConfigureAwait(false))
                            {
                                nextGroup.Dispose();
                                break;
                            }

                            writeTimeoutCts.CancelAfter(_sendTimeout);
                            int seqId;
                            try
                            {
                                seqId = await v2Protocol.WritePipelinedFrameAsync(stream, nextGroup, writeTimeoutCts.Token).ConfigureAwait(false);
                            }
                            finally
                            {
                                if (!writeTimeoutCts.IsCancellationRequested)
                                    writeTimeoutCts.CancelAfter(Timeout.Infinite);
                            }

                            inFlight.Writer.TryWrite((seqId, nextGroup));
                            nextGroup = null!;
                        }
                        catch
                        {
                            nextGroup?.Dispose();
                            connectionHealthy = false;
                            worker.Failed = true;
                            await pipeCts.CancelAsync().ConfigureAwait(false);
                            break;
                        }
                    }
                }
            }
            catch (OperationCanceledException) when (pipeCts.IsCancellationRequested)
            {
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
            worker.Failed = true;
            _logger.SenderSendingError(uri, ex);
            if (firstGroup is not null)
                await RecordFailureAsync(firstGroup, shouldRetry: false, splitByQueue: false, shutdownToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (!shutdownToken.IsCancellationRequested)
        {
            worker.Failed = true;
            _logger.SenderSendingError(uri, ex);
            if (firstGroup is not null)
                await RecordFailureAsync(firstGroup, shouldRetry: true, splitByQueue: false, shutdownToken).ConfigureAwait(false);
        }
        finally
        {
            firstGroup?.Dispose();
            pooledClient?.Dispose();
            // Drain any remaining queued groups so pooled buffers are never leaked
            while (inputReader.TryRead(out var leftover))
                leftover.Dispose();
        }
    }

    private async Task<bool> SendPipelinedV2Async(
        Protocol.V2.SendingProtocol v2Protocol,
        IMessageStore messageStore,
        LmdbMessageStore? lmdbStore,
        PooledOutgoingGroup firstGroup,
        byte[] lastKey,
        byte[] targetDestBuf,
        byte[] targetQueueBuf,
        List<PooledOutgoingGroup> nextGroups,
        List<PooledOutgoingGroup> ackedGroups,
        ReadOnlyMemory<byte>[] ackedIdBatches,
        int batchSize,
        CancellationToken shutdownToken)
    {
        var switchedRoute = false;
        var endpointInfo = GetOrAddEndpointInfo(firstGroup.DestinationUtf8);
        var uri = endpointInfo.Uri;
        var targetDestLen = firstGroup.DestinationUtf8Length;
        var targetQueueLen = firstGroup.QueueUtf8Length;
        firstGroup.DestinationUtf8.CopyTo(targetDestBuf);
        firstGroup.QueueUtf8.CopyTo(targetQueueBuf);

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

            // Concurrent buffered ack reader: reads 1..K coalesced 5-byte binary acks in a single syscall
            // and deletes all confirmed batches in ONE LMDB write transaction (and 1 fsync in durable mode!).
            var ackReaderTask = Task.Run(async () =>
            {
                const int ackBufSize = ConstantsV2.AckFrameSize * 32;
                var ackBuf = ArrayPool<byte>.Shared.Rent(ackBufSize);
                var buffered = 0;
                var consumed = 0;
                ackedGroups.Clear();

                using var ackTimeoutCts = new CancellationTokenSource();
                using var ackPipeReg = pipeCts.Token.UnsafeRegister(
                    static state => ((CancellationTokenSource)state!).Cancel(),
                    ackTimeoutCts);

                try
                {
                    while (await inFlight.Reader.WaitToReadAsync(pipeCts.Token).ConfigureAwait(false))
                    {
                        while (inFlight.Reader.TryRead(out var firstItem))
                        {
                            ackedGroups.Clear();
                            var ackedCount = 0;
                            var currentItem = firstItem;
                            var processingBatch = true;

                            try
                            {
                                while (processingBatch)
                                {
                                    // Ensure at least 5 bytes (1 ack) are buffered; single ReadAsync pulls all ready coalesced acks
                                    while (buffered - consumed < ConstantsV2.AckFrameSize)
                                    {
                                        if (consumed > 0)
                                        {
                                            var rem = buffered - consumed;
                                            if (rem > 0)
                                                Buffer.BlockCopy(ackBuf, consumed, ackBuf, 0, rem);
                                            buffered = rem;
                                            consumed = 0;
                                        }

                                        ackTimeoutCts.CancelAfter(_sendTimeout);
                                        int read;
                                        try
                                        {
                                            read = await stream.ReadAsync(ackBuf.AsMemory(buffered, ackBufSize - buffered), ackTimeoutCts.Token).ConfigureAwait(false);
                                        }
                                        finally
                                        {
                                            if (!ackTimeoutCts.IsCancellationRequested)
                                                ackTimeoutCts.CancelAfter(Timeout.Infinite);
                                        }

                                        if (read == 0)
                                            throw new ProtocolViolationException("Connection closed before V2 ack was received");
                                        buffered += read;
                                    }

                                    var ackSeqId = BinaryPrimitives.ReadInt32LittleEndian(ackBuf.AsSpan(consumed));
                                    var status = ackBuf[consumed + 4];
                                    consumed += ConstantsV2.AckFrameSize;

                                    if (ackSeqId != currentItem.SeqId)
                                    {
                                        currentItem.Group.Dispose();
                                        throw new ProtocolViolationException($"V2 ack sequence mismatch: expected {currentItem.SeqId}, got {ackSeqId}");
                                    }

                                    if (status == ConstantsV2.StatusReceived)
                                    {
                                        ackedGroups.Add(currentItem.Group);
                                        if (ackedCount < ackedIdBatches.Length)
                                            ackedIdBatches[ackedCount] = currentItem.Group.FlatMessageIdsMemory;
                                        ackedCount++;

                                        // Opportunistically coalesce any additional acks ALREADY present in ackBuf
                                        if (buffered - consumed >= ConstantsV2.AckFrameSize
                                            && ackedCount < ackedIdBatches.Length
                                            && inFlight.Reader.TryRead(out var nextItem))
                                        {
                                            currentItem = nextItem;
                                            continue;
                                        }
                                        processingBatch = false;
                                    }
                                    else
                                    {
                                        // Flush any already-confirmed batches before handling this error ack
                                        FlushAckedGroups(messageStore, lmdbStore, ackedGroups, ackedIdBatches, ackedCount);
                                        ackedCount = 0;
                                        ackedGroups.Clear();

                                        try
                                        {
                                            if (status == ConstantsV2.StatusQueueDoesNotExist)
                                            {
                                                _logger.SenderQueueDoesNotExistError(uri, new QueueDoesNotExistException("Destination queue does not exist."));
                                                await RecordFailureAsync(currentItem.Group, shouldRetry: true, splitByQueue: true, shutdownToken).ConfigureAwait(false);
                                            }
                                            else
                                            {
                                                Protocol.V2.SendingProtocol.ThrowIfAckError(status);
                                            }
                                        }
                                        finally
                                        {
                                            currentItem.Group.Dispose();
                                        }

                                        processingBatch = false;
                                    }
                                }

                                if (ackedCount > 0)
                                {
                                    FlushAckedGroups(messageStore, lmdbStore, ackedGroups, ackedIdBatches, ackedCount);
                                    ackedGroups.Clear();
                                }
                            }
                            catch
                            {
                                // Dispose any acked-but-unflushed groups on unexpected exception
                                for (var i = 0; i < ackedGroups.Count; i++)
                                    ackedGroups[i].Dispose();
                                ackedGroups.Clear();
                                throw;
                            }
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
            nextGroups.Clear();
            using var writeTimeoutCts = new CancellationTokenSource();
            using var writePipeReg = pipeCts.Token.UnsafeRegister(
                static state => ((CancellationTokenSource)state!).Cancel(),
                writeTimeoutCts);
            try
            {
                while (!pipeCts.IsCancellationRequested)
                {
                    nextGroups.Clear();
                    var nextGen = lmdbStore is not null ? lmdbStore.CaptureOutgoingWriteGeneration() : -1;
                    var nextCount = messageStore.ReadOutgoingGroups(
                        nextGroups,
                        batchSize,
                        _maxBatchBytes,
                        ConstantsV2.FrameHeaderSize,
                        lastKey,
                        lastKey,
                        out var hasMore);

                    if (nextCount == 0)
                        break;

                    if (nextGroups.Count != 1
                        || !nextGroups[0].MatchesRoute(targetDestBuf.AsSpan(0, targetDestLen), targetQueueBuf.AsSpan(0, targetQueueLen)))
                    {
                        switchedRoute = true;
                        for (var i = 0; i < nextGroups.Count; i++)
                            nextGroups[i].Dispose();
                        nextGroups.Clear();
                        break;
                    }

                    var nextGroup = nextGroups[0];
                    nextGroups.Clear();
                    if (nextGen >= 0)
                        nextGroup.OutgoingWriteGeneration = nextGen;

                    try
                    {
                        if (!await inFlight.Writer.WaitToWriteAsync(pipeCts.Token).ConfigureAwait(false))
                        {
                            nextGroup.Dispose();
                            break;
                        }

                        writeTimeoutCts.CancelAfter(_sendTimeout);
                        int seqId;
                        try
                        {
                            seqId = await v2Protocol.WritePipelinedFrameAsync(stream, nextGroup, writeTimeoutCts.Token).ConfigureAwait(false);
                        }
                        finally
                        {
                            if (!writeTimeoutCts.IsCancellationRequested)
                                writeTimeoutCts.CancelAfter(Timeout.Infinite);
                        }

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

                    if (!hasMore)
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

        return switchedRoute;
    }

    private static void FlushAckedGroups(
        IMessageStore messageStore,
        LmdbMessageStore? lmdbStore,
        List<PooledOutgoingGroup> ackedGroups,
        ReadOnlyMemory<byte>[] ackedIdBatches,
        int ackedCount)
    {
        if (ackedCount <= 0)
            return;

        try
        {
            if (ackedCount == 1)
            {
                var g = ackedGroups[0];
                if (lmdbStore is not null && g.OutgoingWriteGeneration >= 0)
                    lmdbStore.SuccessfullySentByFlatIdsFast(g.FlatMessageIds, g.StorageKeyCount, g.OutgoingWriteGeneration);
                else
                    messageStore.SuccessfullySentByFlatIds(g.FlatMessageIds, g.StorageKeyCount);
            }
            else if (lmdbStore is not null)
            {
                var gen = ackedGroups[0].OutgoingWriteGeneration;
                lmdbStore.SuccessfullySentByFlatIdBatchesFast(ackedIdBatches.AsSpan(0, ackedCount), gen);
            }
            else
            {
                messageStore.SuccessfullySentByFlatIdBatches(ackedIdBatches.AsSpan(0, ackedCount));
            }
        }
        finally
        {
            for (var i = 0; i < ackedGroups.Count; i++)
                ackedGroups[i].Dispose();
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
