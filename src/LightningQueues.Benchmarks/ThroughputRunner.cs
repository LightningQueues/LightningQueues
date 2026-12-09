using System.Buffers;
using System.Diagnostics;
using System.Net;
using System.Net.Security;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using LightningDB;
using LightningQueues.Net.Security;
using LightningQueues.Serialization;
using LightningQueues.Serialization.V2;
using LightningQueues.Storage.LMDB;

namespace LightningQueues.Benchmarks;

/// <summary>
/// Fast, repeatable Release-mode throughput harness for end-to-end and serialization measurements.
/// Run with: dotnet run -c Release -- --throughput
/// </summary>
public static class ThroughputRunner
{
    private static string _baseTempRoot = Path.Combine(Path.GetTempPath(), "lq-throughput");

    public static async Task RunAsync(string[] args)
    {
        var quick = args.Contains("--quick");
        var ack = !args.Contains("--no-ack");
        var diskMode = args.Contains("--disk");
        var diskDirIdx = Array.IndexOf(args, "--disk-dir");
        string? customDiskDir = diskDirIdx >= 0 && diskDirIdx + 1 < args.Length ? args[diskDirIdx + 1] : null;
        if (customDiskDir is not null)
            diskMode = true;

        if (diskMode)
        {
            await RunRealDiskDurableSuiteAsync(customDiskDir ?? Path.Combine(Directory.GetCurrentDirectory(), ".lq-disk-bench"), quick);
            return;
        }

        _baseTempRoot = Path.Combine(Path.GetTempPath(), "lq-throughput");
        var ackLabel = ack ? "ack" : "no-ack";
        Console.WriteLine($"LightningQueues Throughput Harness (.NET {Environment.Version}, {Environment.ProcessorCount} cores)");
        Console.WriteLine(new string('=', 96));
        Console.WriteLine($"{"Scenario",-42} | {"Msgs/sec",11} | {"MB/s",8} | {"Elapsed",9} | {"B/msg",9} | {"GC 0/1/2"}");
        Console.WriteLine(new string('-', 96));

        // 1. Serialization micro-benchmarks (V1 vs V2)
        RunSerializationBench(quick ? 50_000 : 100_000, 64);
        RunSerializationBench(quick ? 20_000 : 50_000, 1024);
        RunV2SerializationBench(quick ? 50_000 : 100_000, 64);
        RunV2SerializationBench(quick ? 20_000 : 50_000, 1024);

        // 1b. Storage MDB_RESERVE vs Copy micro-benchmarks (64B, 1KB, 16KB)
        RunLmdbReserveBench(quick ? 10_000 : 50_000, 64);
        RunLmdbReserveBench(quick ? 5_000 : 20_000, 1024);
        RunLmdbReserveBench(quick ? 1_000 : 5_000, 16384);

        // 2. End-to-end Batch Send (MaxThroughput)
        await RunEndToEndAsync(
            name: $"E2E Batch 64B (MaxThroughput, {ackLabel})",
            messageCount: quick ? 10_000 : 50_000,
            payloadSize: 64,
            options: LmdbStorageOptions.MaxThroughput(),
            batchSend: true,
            useTls: false,
            ackMessages: ack);

        await RunEndToEndAsync(
            name: $"E2E Batch 1KB (MaxThroughput, {ackLabel})",
            messageCount: quick ? 10_000 : 30_000,
            payloadSize: 1024,
            options: LmdbStorageOptions.MaxThroughput(),
            batchSend: true,
            useTls: false,
            ackMessages: ack);

        // 3. End-to-end Single Send loop (MaxThroughput)
        await RunEndToEndAsync(
            name: $"E2E SingleSend 64B (MaxThroughput, {ackLabel})",
            messageCount: quick ? 5_000 : 20_000,
            payloadSize: 64,
            options: LmdbStorageOptions.MaxThroughput(),
            batchSend: false,
            useTls: false,
            ackMessages: ack);

        // 4. End-to-end Durable Default mode (Batch Send)
        await RunEndToEndAsync(
            name: $"E2E Batch 64B (Default durable, {ackLabel})",
            messageCount: quick ? 2_000 : 5_000,
            payloadSize: 64,
            options: null,
            batchSend: true,
            useTls: false,
            ackMessages: ack);

        // 5. End-to-end TLS (Batch Send, MaxThroughput)
        await RunEndToEndAsync(
            name: $"E2E TLS Batch 64B (MaxThroughput, {ackLabel})",
            messageCount: quick ? 10_000 : 30_000,
            payloadSize: 64,
            options: LmdbStorageOptions.MaxThroughput(),
            batchSend: true,
            useTls: true,
            ackMessages: ack);

        // 6. End-to-end Batch Send + ReceiveBatch (batched consumer ack!)
        await RunEndToEndBatchReceiveAsync(
            name: "E2E BatchSend+ReceiveBatch 64B (Max)",
            messageCount: quick ? 20_000 : 100_000,
            payloadSize: 64,
            options: LmdbStorageOptions.MaxThroughput());

        await RunEndToEndBatchReceiveAsync(
            name: "E2E BatchSend+ReceiveBatch 1KB (Max)",
            messageCount: quick ? 20_000 : 50_000,
            payloadSize: 1024,
            options: LmdbStorageOptions.MaxThroughput());

        await RunEndToEndBatchReceiveAsync(
            name: "E2E Batch+RecvBatch 1KB (Max, pooled)",
            messageCount: quick ? 20_000 : 50_000,
            payloadSize: 1024,
            options: LmdbStorageOptions.MaxThroughput(),
            poolPayloads: true);

        await RunEndToEndBatchReceiveAsync(
            name: "E2E BatchSend+ReceiveBatch 64B (Durable)",
            messageCount: quick ? 5_000 : 20_000,
            payloadSize: 64,
            options: null);

        // 7. Concurrent multi-producer single-Send durable group commit
        await RunConcurrentProducersAsync(
            name: "E2E 8-Producer SingleSend 64B (Durable)",
            producerCount: 8,
            messagesPerProducer: quick ? 250 : 500,
            payloadSize: 64,
            options: null);

        // 8. End-to-end Zero-Copy MVCC Mmap Consumer API (ProcessBatchesAsync)
        await RunEndToEndProcessBatchesAsync(
            name: "E2E ProcessBatches 64B (Max, 0-copy)",
            messageCount: quick ? 20_000 : 100_000,
            payloadSize: 64,
            options: LmdbStorageOptions.MaxThroughput());

        await RunEndToEndProcessBatchesAsync(
            name: "E2E ProcessBatches 1KB (Max, 0-copy)",
            messageCount: quick ? 20_000 : 50_000,
            payloadSize: 1024,
            options: LmdbStorageOptions.MaxThroughput());

        await RunEndToEndProcessBatchesAsync(
            name: "E2E ProcessBatches 64B (Durable)",
            messageCount: quick ? 5_000 : 20_000,
            payloadSize: 64,
            options: null);

        // 9. End-to-end Pipelined Multi-Destination Fan-Out (4 concurrent receivers)
        await RunMultiDestinationFanOutAsync(
            name: "E2E 4-Dest FanOut 64B (Max, 0-copy)",
            destinationCount: 4,
            messagesPerDestination: quick ? 5_000 : 25_000,
            payloadSize: 64,
            options: LmdbStorageOptions.MaxThroughput());

        Console.WriteLine(new string('=', 96));
    }

    private static async Task RunRealDiskDurableSuiteAsync(string diskRoot, bool quick)
    {
        _baseTempRoot = diskRoot;
        Directory.CreateDirectory(diskRoot);
        Console.WriteLine($"LightningQueues Real-Disk Strict-ACID Suite (.NET {Environment.Version}, {Environment.ProcessorCount} cores)");
        Console.WriteLine($"Storage: {diskRoot} | LMDB Flags: Default (NoThreadLocalStorage only, full fsync, 0 message loss)");
        Console.WriteLine(new string('=', 96));
        Console.WriteLine($"{"Scenario",-42} | {"Msgs/sec",11} | {"MB/s",8} | {"Elapsed",9} | {"B/msg",9} | {"GC 0/1/2"}");
        Console.WriteLine(new string('-', 96));

        try
        {
            // 1. Strict-ACID LMDB StoreOutgoing (batch + concurrent single-send + async group commit)
            RunRealDiskStoreBatchBench("Disk ACID StoreOutgoing 64B (1k/tx)", quick ? 5 : 10, 1000, 64);
            RunRealDiskStoreBatchBench("Disk ACID StoreOutgoing 1KB (500/tx)", quick ? 5 : 10, 500, 1024);
            RunRealDiskStoreThreadsBench("Disk ACID StoreOutgoing 16-Thread 1-msg", 16, quick ? 100 : 200, 64);
            RunRealDiskStoreThreadsBench("Disk ACID StoreOutgoing 32-Thread 1-msg", 32, quick ? 75 : 150, 64);
            await RunRealDiskStoreAsyncBench("Disk ACID StoreOutgoingAsync 200-Async", 200, quick ? 25 : 50, 64);

            // 2. Strict-ACID End-to-End BatchSend + ReceiveBatch / ProcessBatchesAsync
            await RunEndToEndBatchReceiveAsync(
                name: "Disk ACID E2E ReceiveBatch 64B (512)",
                messageCount: quick ? 10_000 : 20_000,
                payloadSize: 64,
                options: null);

            await RunEndToEndProcessBatchesAsync(
                name: "Disk ACID E2E ProcessBatch 64B (512)",
                messageCount: quick ? 10_000 : 20_000,
                payloadSize: 64,
                options: null,
                maxBatchSize: 512);

            await RunEndToEndProcessBatchesAsync(
                name: "Disk ACID E2E ProcessBatch 64B (4096)",
                messageCount: quick ? 20_000 : 50_000,
                payloadSize: 64,
                options: null,
                maxBatchSize: 4096);

            await RunEndToEndProcessBatchesAsync(
                name: "Disk ACID E2E ProcessBatch 1KB (512)",
                messageCount: quick ? 10_000 : 20_000,
                payloadSize: 1024,
                options: null,
                maxBatchSize: 512);

            await RunEndToEndProcessBatchesAsync(
                name: "Disk ACID E2E ProcessBatch 1KB (4096)",
                messageCount: quick ? 10_000 : 20_000,
                payloadSize: 1024,
                options: null,
                maxBatchSize: 4096);

            await RunEndToEndProcessBatchesAsync(
                name: "Disk ACID E2E TLS ProcessBatch 64B",
                messageCount: quick ? 10_000 : 20_000,
                payloadSize: 64,
                options: null,
                maxBatchSize: 4096,
                useTls: true);

            // 3. Strict-ACID Multi-Destination Fan-Out
            await RunMultiDestinationFanOutAsync(
                name: "Disk ACID E2E 4-Dest FanOut 64B (4096)",
                destinationCount: 4,
                messagesPerDestination: quick ? 5_000 : 10_000,
                payloadSize: 64,
                options: null,
                maxBatchSize: 4096);

            // 4. Strict-ACID Concurrent Producers SingleSend E2E (sync threads + high-concurrency async)
            await RunConcurrentProducersAsync(
                name: "Disk ACID E2E 16-Thread SingleSend 64B",
                producerCount: 16,
                messagesPerProducer: quick ? 100 : 150,
                payloadSize: 64,
                options: null,
                useDedicatedThreads: true);

            await RunConcurrentAsyncProducersAsync(
                name: "Disk ACID E2E 200-Async SendAsync 64B",
                producerCount: 200,
                messagesPerProducer: quick ? 25 : 50,
                payloadSize: 64,
                options: null);

            Console.WriteLine(new string('=', 96));
        }
        finally
        {
            try { Directory.Delete(diskRoot, true); } catch { }
        }
    }

    private static void RunRealDiskStoreBatchBench(string name, int commits, int batchSize, int payloadSize)
    {
        var dir = Path.Combine(_baseTempRoot, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        try
        {
            using var env = new LightningEnvironment(dir, new EnvironmentConfiguration { MapSize = 1024L * 1024 * 512, MaxDatabases = 4 });
            using var store = new LmdbMessageStore(env, new V2MessageSerializer(), null);
            var payload = new byte[payloadSize];
            new Random(42).NextBytes(payload);
            var batches = new Message[commits][];
            for (var c = 0; c < commits; c++)
            {
                batches[c] = new Message[batchSize];
                for (var i = 0; i < batchSize; i++)
                    batches[c][i] = Message.Create(data: payload, queue: "receiver", destinationUri: "lq.tcp://127.0.0.1:5050");
            }
            // Warm
            store.StoreOutgoing(Message.Create(data: payload, queue: "receiver", destinationUri: "lq.tcp://127.0.0.1:5050"));

            MeasureSync(name, commits * batchSize, payloadSize, () =>
            {
                for (var c = 0; c < commits; c++)
                    store.StoreOutgoing(batches[c].AsSpan());
            });
        }
        finally
        {
            try { Directory.Delete(dir, true); } catch { }
        }
    }

    private static void RunRealDiskStoreThreadsBench(string name, int threadCount, int perThread, int payloadSize)
    {
        var dir = Path.Combine(_baseTempRoot, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        try
        {
            using var env = new LightningEnvironment(dir, new EnvironmentConfiguration { MapSize = 1024L * 1024 * 512, MaxDatabases = 4 });
            using var store = new LmdbMessageStore(env, new V2MessageSerializer(), null);
            var payload = new byte[payloadSize];
            new Random(42).NextBytes(payload);
            var perP = new Message[threadCount][];
            for (var p = 0; p < threadCount; p++)
            {
                perP[p] = new Message[perThread];
                for (var i = 0; i < perThread; i++)
                    perP[p][i] = Message.Create(data: payload, queue: "receiver", destinationUri: "lq.tcp://127.0.0.1:5050");
            }
            store.StoreOutgoing(Message.Create(data: payload, queue: "receiver", destinationUri: "lq.tcp://127.0.0.1:5050"));

            GC.Collect(2, GCCollectionMode.Forced, blocking: true);
            var g0 = GC.CollectionCount(0);
            var g1 = GC.CollectionCount(1);
            var g2 = GC.CollectionCount(2);
            var a0 = GC.GetTotalAllocatedBytes(precise: true);

            using var barrier = new Barrier(threadCount);
            var sw = new Stopwatch();
            var threads = new Thread[threadCount];
            for (var p = 0; p < threadCount; p++)
            {
                var idx = p;
                var msgs = perP[p];
                threads[p] = new Thread(() =>
                {
                    barrier.SignalAndWait();
                    if (idx == 0) sw.Start();
                    for (var i = 0; i < msgs.Length; i++)
                        store.StoreOutgoing(msgs[i]);
                });
                threads[p].Start();
            }
            foreach (var t in threads) t.Join();
            sw.Stop();

            var a1 = GC.GetTotalAllocatedBytes(precise: true);
            PrintRow(name, threadCount * perThread, payloadSize, sw.Elapsed, a1 - a0,
                GC.CollectionCount(0) - g0, GC.CollectionCount(1) - g1, GC.CollectionCount(2) - g2);
        }
        finally
        {
            try { Directory.Delete(dir, true); } catch { }
        }
    }

    private static async Task RunRealDiskStoreAsyncBench(string name, int asyncCallers, int perCaller, int payloadSize)
    {
        var dir = Path.Combine(_baseTempRoot, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        try
        {
            using var env = new LightningEnvironment(dir, new EnvironmentConfiguration { MapSize = 1024L * 1024 * 512, MaxDatabases = 4 });
            using var store = new LmdbMessageStore(env, new V2MessageSerializer(), null);
            var payload = new byte[payloadSize];
            new Random(42).NextBytes(payload);
            var perC = new Message[asyncCallers][];
            for (var c = 0; c < asyncCallers; c++)
            {
                perC[c] = new Message[perCaller];
                for (var i = 0; i < perCaller; i++)
                    perC[c][i] = Message.Create(data: payload, queue: "receiver", destinationUri: "lq.tcp://127.0.0.1:5050");
            }
            await store.StoreOutgoingAsync(Message.Create(data: payload, queue: "receiver", destinationUri: "lq.tcp://127.0.0.1:5050"));

            GC.Collect(2, GCCollectionMode.Forced, blocking: true);
            var g0 = GC.CollectionCount(0);
            var g1 = GC.CollectionCount(1);
            var g2 = GC.CollectionCount(2);
            var a0 = GC.GetTotalAllocatedBytes(precise: true);

            var sw = Stopwatch.StartNew();
            var tasks = new Task[asyncCallers];
            for (var c = 0; c < asyncCallers; c++)
            {
                var msgs = perC[c];
                tasks[c] = RunCallerAsync(store, msgs);
            }
            await Task.WhenAll(tasks);
            sw.Stop();

            var a1 = GC.GetTotalAllocatedBytes(precise: true);
            PrintRow(name, asyncCallers * perCaller, payloadSize, sw.Elapsed, a1 - a0,
                GC.CollectionCount(0) - g0, GC.CollectionCount(1) - g1, GC.CollectionCount(2) - g2);
        }
        finally
        {
            try { Directory.Delete(dir, true); } catch { }
        }

        static async Task RunCallerAsync(LmdbMessageStore s, Message[] msgs)
        {
            for (var i = 0; i < msgs.Length; i++)
                await s.StoreOutgoingAsync(msgs[i]).ConfigureAwait(false);
        }
    }

    private static void RunSerializationBench(int count, int payloadSize)
    {
        var serializer = new MessageSerializer();
        var payload = new byte[payloadSize];
        new Random(42).NextBytes(payload);
        var msg = Message.Create(
            data: payload,
            queue: "receiver",
            destinationUri: "lq.tcp://127.0.0.1:5050",
            headers: new Dictionary<string, string> { ["type"] = "order.created" });

        // Warmup
        for (var i = 0; i < 1000; i++)
        {
            var span = serializer.AsSpan(msg);
            _ = serializer.ToMessage(span);
        }

        // Measure Serialize (AsSpan)
        MeasureSync($"Serialize {payloadSize}B (AsSpan)", count, payloadSize, () =>
        {
            long totalBytes = 0;
            for (var i = 0; i < count; i++)
            {
                totalBytes += serializer.AsSpan(msg).Length;
            }
            if (totalBytes == 0) throw new InvalidOperationException();
        });

        // Measure Deserialize (ToMessage)
        var serialized = serializer.AsSpan(msg).ToArray();
        MeasureSync($"Deserialize {payloadSize}B (ToMessage)", count, payloadSize, () =>
        {
            long totalLen = 0;
            for (var i = 0; i < count; i++)
            {
                totalLen += serializer.ToMessage(serialized).Data.Length;
            }
            if (totalLen == 0) throw new InvalidOperationException();
        });

        // Measure WireFormatReader (Outgoing routing)
        MeasureSync($"WireFormatReader {payloadSize}B", count, payloadSize, () =>
        {
            long totalLen = 0;
            for (var i = 0; i < count; i++)
            {
                var raw = WireFormatReader.ReadOutgoingMessage(serialized, 0, serialized.Length);
                totalLen += raw.DestinationUriBytes.Length;
            }
            if (totalLen == 0) throw new InvalidOperationException();
        });
    }

    private static void RunV2SerializationBench(int count, int payloadSize)
    {
        var serializer = new V2MessageSerializer();
        var payload = new byte[payloadSize];
        new Random(42).NextBytes(payload);
        var msg = Message.Create(
            data: payload,
            queue: "receiver",
            destinationUri: "lq.tcp://127.0.0.1:5050",
            headers: new Dictionary<string, string> { ["type"] = "order.created" });

        for (var i = 0; i < 1000; i++)
        {
            var span = serializer.AsSpan(msg);
            _ = serializer.ToMessage(span);
        }

        MeasureSync($"V2 Serialize {payloadSize}B (AsSpan)", count, payloadSize, () =>
        {
            long totalBytes = 0;
            for (var i = 0; i < count; i++)
            {
                totalBytes += serializer.AsSpan(msg).Length;
            }
            if (totalBytes == 0) throw new InvalidOperationException();
        });

        var serialized = serializer.AsSpan(msg).ToArray();
        MeasureSync($"V2 Deserialize {payloadSize}B (ToMessage)", count, payloadSize, () =>
        {
            long totalLen = 0;
            for (var i = 0; i < count; i++)
            {
                totalLen += serializer.ToMessage(serialized).Data.Length;
            }
            if (totalLen == 0) throw new InvalidOperationException();
        });

        MeasureSync($"V2 O(1) Routing {payloadSize}B", count, payloadSize, () =>
        {
            long totalLen = 0;
            for (var i = 0; i < count; i++)
            {
                MessageFormatV2.TryReadRoutingSpans(serialized, out _, out _, out var dest);
                totalLen += dest.Length;
            }
            if (totalLen == 0) throw new InvalidOperationException();
        });
    }

    private static void RunLmdbReserveBench(int count, int payloadSize)
    {
        var basePath = Path.Combine(Path.GetTempPath(), "lq-reserve", Guid.NewGuid().ToString("N"));
        var pathCopy = Path.Combine(basePath, "copy");
        var pathReserve = Path.Combine(basePath, "reserve");
        Directory.CreateDirectory(pathCopy);
        Directory.CreateDirectory(pathReserve);

        var envConfig = new EnvironmentConfiguration { MapSize = 1024L * 1024 * 1024, MaxDatabases = 5 };
        var optsCopy = LmdbStorageOptions.MaxThroughput();
        optsCopy.UseReserveSpace = false;
        var optsReserve = LmdbStorageOptions.MaxThroughput();
        optsReserve.UseReserveSpace = true;
        optsReserve.ReserveSpaceThresholdBytes = 0; // Force MDB_RESERVE for direct comparison

        var serializer = new V2MessageSerializer();
        using var envCopy = new LightningEnvironment(pathCopy, envConfig);
        using var storeCopy = new LmdbMessageStore(envCopy, serializer, optsCopy);
        using var envReserve = new LightningEnvironment(pathReserve, envConfig);
        using var storeReserve = new LmdbMessageStore(envReserve, serializer, optsReserve);

        var payload = new byte[payloadSize];
        new Random(42).NextBytes(payload);
        var (msgs, _) = BuildMessages("lq.tcp://127.0.0.1:5050", payload, count);

        try
        {
            // Warmup
            storeCopy.StoreOutgoing(msgs.AsSpan(0, Math.Min(100, count)));
            storeCopy.ClearAllStorage();
            storeReserve.StoreOutgoing(msgs.AsSpan(0, Math.Min(100, count)));
            storeReserve.ClearAllStorage();

            MeasureSync($"LMDB StoreOutgoing {payloadSize}B (Copy)", count, payloadSize, () =>
            {
                storeCopy.StoreOutgoing(msgs.AsSpan());
            });

            MeasureSync($"LMDB StoreOutgoing {payloadSize}B (MDB_RESERVE)", count, payloadSize, () =>
            {
                storeReserve.StoreOutgoing(msgs.AsSpan());
            });
        }
        finally
        {
            storeCopy.Dispose();
            storeReserve.Dispose();
            try { Directory.Delete(basePath, true); } catch { }
        }
    }

    private static async Task RunEndToEndAsync(
        string name,
        int messageCount,
        int payloadSize,
        LmdbStorageOptions? options,
        bool batchSend,
        bool useTls,
        bool ackMessages)
    {
        var basePath = Path.Combine(_baseTempRoot, Guid.NewGuid().ToString("N"));
        var senderPath = Path.Combine(basePath, "sender");
        var receiverPath = Path.Combine(basePath, "receiver");
        Directory.CreateDirectory(senderPath);
        Directory.CreateDirectory(receiverPath);

        var envConfig = new EnvironmentConfiguration { MapSize = 1024L * 1024 * 512, MaxDatabases = 5 };
        using var cert = useTls ? CreateSelfSignedCert() : null;

        var senderConfig = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(senderPath, envConfig, options);
        var receiverConfig = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(receiverPath, envConfig, options);

        if (useTls && cert != null)
        {
            var clientSec = new TlsStreamSecurity(async (uri, stream) =>
            {
                var ssl = new SslStream(stream, leaveInnerStreamOpen: true, (_, _, _, _) => true);
                await ssl.AuthenticateAsClientAsync(uri.Host).ConfigureAwait(false);
                return ssl;
            });
            var serverSec = new TlsStreamSecurity(async (_, stream) =>
            {
                var ssl = new SslStream(stream, leaveInnerStreamOpen: false);
                await ssl.AuthenticateAsServerAsync(cert, clientCertificateRequired: false,
                    checkCertificateRevocation: false, enabledSslProtocols: SslProtocols.Tls12 | SslProtocols.Tls13).ConfigureAwait(false);
                return ssl;
            });
            senderConfig.SecureTransportWith(clientSec, serverSec);
            receiverConfig.SecureTransportWith(clientSec, serverSec);
        }

        using var sender = senderConfig.BuildQueue();
        using var receiver = receiverConfig.BuildQueue();
        sender.CreateQueue("sender");
        receiver.CreateQueue("receiver");
        sender.Start();
        receiver.Start();

        var destUri = $"lq.tcp://{receiver.Endpoint}";
        var payload = new byte[payloadSize];
        new Random(42).NextBytes(payload);

        try
        {
            // Warmup run (small burst)
            var (warmMsgs, warmIds) = BuildMessages(destUri, payload, 100);
            await RunSinglePassAsync(sender, receiver, warmMsgs, warmIds, batchSend, ackMessages);

            // Prepare timed pass messages outside measured region
            var (timedMsgs, timedIds) = BuildMessages(destUri, payload, messageCount);

            // Force GC before timed run
            GC.Collect(2, GCCollectionMode.Forced, blocking: true);
            var gen0Before = GC.CollectionCount(0);
            var gen1Before = GC.CollectionCount(1);
            var gen2Before = GC.CollectionCount(2);
            var allocBefore = GC.GetTotalAllocatedBytes(precise: true);

            var sw = Stopwatch.StartNew();
            await RunSinglePassAsync(sender, receiver, timedMsgs, timedIds, batchSend, ackMessages);
            sw.Stop();

            var allocAfter = GC.GetTotalAllocatedBytes(precise: true);
            var gen0 = GC.CollectionCount(0) - gen0Before;
            var gen1 = GC.CollectionCount(1) - gen1Before;
            var gen2 = GC.CollectionCount(2) - gen2Before;

            PrintRow(name, messageCount, payloadSize, sw.Elapsed, allocAfter - allocBefore, gen0, gen1, gen2);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"{name,-42} | FAILED: {ex.GetType().Name}: {ex.Message}");
        }
        finally
        {
            sender.Dispose();
            receiver.Dispose();
            try { Directory.Delete(basePath, true); } catch { }
        }
    }

    private static (Message[] Messages, HashSet<Guid> ExpectedIds) BuildMessages(string destUri, byte[] payload, int messageCount)
    {
        var messages = new Message[messageCount];
        var expectedIds = new HashSet<Guid>(messageCount);
        for (var i = 0; i < messageCount; i++)
        {
            var msg = Message.Create(
                data: payload,
                queue: "receiver",
                destinationUri: destUri);
            messages[i] = msg;
            expectedIds.Add(msg.Id.MessageIdentifier);
        }
        return (messages, expectedIds);
    }

    private static async Task RunSinglePassAsync(
        Queue sender,
        Queue receiver,
        Message[] messages,
        HashSet<Guid> expectedIds,
        bool batchSend,
        bool ackMessages)
    {
        var messageCount = messages.Length;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));

        var receiveTask = Task.Run(async () =>
        {
            var remaining = messageCount;
            await foreach (var ctx in receiver.Receive("receiver", pollIntervalInMilliseconds: 10, cancellationToken: cts.Token))
            {
                if (ackMessages)
                {
                    ctx.QueueContext.SuccessfullyReceived();
                    ctx.QueueContext.CommitChanges();
                }

                if (expectedIds.Remove(ctx.Message.Id.MessageIdentifier))
                {
                    if (--remaining == 0)
                        break;
                }
            }
        }, cts.Token);

        if (batchSend)
        {
            sender.Send(messages.AsSpan());
        }
        else
        {
            for (var i = 0; i < messageCount; i++)
            {
                sender.Send(messages[i]);
            }
        }

        await receiveTask;
    }

    private static async Task RunEndToEndBatchReceiveAsync(
        string name,
        int messageCount,
        int payloadSize,
        LmdbStorageOptions? options,
        bool poolPayloads = false)
    {
        var basePath = Path.Combine(_baseTempRoot, Guid.NewGuid().ToString("N"));
        var senderPath = Path.Combine(basePath, "sender");
        var receiverPath = Path.Combine(basePath, "receiver");
        Directory.CreateDirectory(senderPath);
        Directory.CreateDirectory(receiverPath);

        var envConfig = new EnvironmentConfiguration { MapSize = 1024L * 1024 * 512, MaxDatabases = 5 };
        using var sender = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(senderPath, envConfig, options)
            .BuildQueue();
        using var receiver = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(receiverPath, envConfig, options)
            .BuildQueue();

        sender.CreateQueue("sender");
        receiver.CreateQueue("receiver");
        sender.Start();
        receiver.Start();

        var destUri = $"lq.tcp://{receiver.Endpoint}";
        var payload = new byte[payloadSize];
        new Random(42).NextBytes(payload);

        try
        {
            var (warmMsgs, warmIds) = BuildMessages(destUri, payload, 200);
            await RunBatchReceivePassAsync(sender, receiver, warmMsgs, warmIds, poolPayloads);

            var (timedMsgs, timedIds) = BuildMessages(destUri, payload, messageCount);

            GC.Collect(2, GCCollectionMode.Forced, blocking: true);
            var gen0Before = GC.CollectionCount(0);
            var gen1Before = GC.CollectionCount(1);
            var gen2Before = GC.CollectionCount(2);
            var allocBefore = GC.GetTotalAllocatedBytes(precise: true);

            var sw = Stopwatch.StartNew();
            await RunBatchReceivePassAsync(sender, receiver, timedMsgs, timedIds, poolPayloads);
            sw.Stop();

            var allocAfter = GC.GetTotalAllocatedBytes(precise: true);
            PrintRow(name, messageCount, payloadSize, sw.Elapsed, allocAfter - allocBefore,
                GC.CollectionCount(0) - gen0Before,
                GC.CollectionCount(1) - gen1Before,
                GC.CollectionCount(2) - gen2Before);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"{name,-42} | FAILED: {ex.GetType().Name}: {ex.Message}");
        }
        finally
        {
            sender.Dispose();
            receiver.Dispose();
            try { Directory.Delete(basePath, true); } catch { }
        }
    }

    private static async Task RunBatchReceivePassAsync(Queue sender, Queue receiver, Message[] messages, HashSet<Guid> expectedIds, bool poolPayloads = false)
    {
        var remaining = messages.Length;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));

        var receiveTask = Task.Run(async () =>
        {
            await foreach (var batch in receiver.ReceiveBatch("receiver", maxBatchSize: 512, pollIntervalInMilliseconds: 10, poolPayloads: poolPayloads, cancellationToken: cts.Token))
            {
                var span = batch.Messages.Span;
                for (var i = 0; i < span.Length; i++)
                {
                    if (expectedIds.Remove(span[i].Id.MessageIdentifier))
                        remaining--;
                }
                batch.SuccessfullyReceivedAll();
                batch.CommitChanges();

                if (remaining <= 0)
                    break;
            }
        }, cts.Token);

        sender.Send(messages.AsSpan());
        await receiveTask;
    }

    private static async Task RunConcurrentProducersAsync(
        string name,
        int producerCount,
        int messagesPerProducer,
        int payloadSize,
        LmdbStorageOptions? options,
        bool useDedicatedThreads = false)
    {
        var totalMessages = producerCount * messagesPerProducer;
        var basePath = Path.Combine(_baseTempRoot, Guid.NewGuid().ToString("N"));
        var senderPath = Path.Combine(basePath, "sender");
        var receiverPath = Path.Combine(basePath, "receiver");
        Directory.CreateDirectory(senderPath);
        Directory.CreateDirectory(receiverPath);

        var envConfig = new EnvironmentConfiguration { MapSize = 1024L * 1024 * 512, MaxDatabases = 5 };
        using var sender = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(senderPath, envConfig, options)
            .BuildQueue();
        using var receiver = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(receiverPath, envConfig, options)
            .BuildQueue();

        sender.CreateQueue("sender");
        receiver.CreateQueue("receiver");
        sender.Start();
        receiver.Start();

        var destUri = $"lq.tcp://{receiver.Endpoint}";
        var payload = new byte[payloadSize];
        new Random(42).NextBytes(payload);

        try
        {
            var (warmMsgs, warmIds) = BuildMessages(destUri, payload, 100);
            await RunBatchReceivePassAsync(sender, receiver, warmMsgs, warmIds);

            var perProducer = new Message[producerCount][];
            var expectedIds = new HashSet<Guid>(totalMessages);
            for (var p = 0; p < producerCount; p++)
            {
                var (msgs, ids) = BuildMessages(destUri, payload, messagesPerProducer);
                perProducer[p] = msgs;
                foreach (var id in ids) expectedIds.Add(id);
            }

            GC.Collect(2, GCCollectionMode.Forced, blocking: true);
            var gen0Before = GC.CollectionCount(0);
            var gen1Before = GC.CollectionCount(1);
            var gen2Before = GC.CollectionCount(2);
            var allocBefore = GC.GetTotalAllocatedBytes(precise: true);

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));
            var sw = Stopwatch.StartNew();

            var receiveTask = Task.Run(async () =>
            {
                var remaining = totalMessages;
                await foreach (var batch in receiver.ReceiveBatch("receiver", maxBatchSize: 512, pollIntervalInMilliseconds: 10, cancellationToken: cts.Token))
                {
                    var span = batch.Messages.Span;
                    for (var i = 0; i < span.Length; i++)
                    {
                        if (expectedIds.Remove(span[i].Id.MessageIdentifier))
                            remaining--;
                    }
                    batch.SuccessfullyReceivedAll();
                    batch.CommitChanges();
                    if (remaining <= 0)
                        break;
                }
            }, cts.Token);

            if (useDedicatedThreads)
            {
                using var barrier = new Barrier(producerCount);
                var threads = new Thread[producerCount];
                for (var p = 0; p < producerCount; p++)
                {
                    var msgs = perProducer[p];
                    threads[p] = new Thread(() =>
                    {
                        barrier.SignalAndWait();
                        for (var i = 0; i < msgs.Length; i++)
                            sender.Send(msgs[i]);
                    });
                    threads[p].Start();
                }
                foreach (var t in threads) t.Join();
            }
            else
            {
                var producerTasks = new Task[producerCount];
                for (var p = 0; p < producerCount; p++)
                {
                    var msgs = perProducer[p];
                    producerTasks[p] = Task.Run(() =>
                    {
                        for (var i = 0; i < msgs.Length; i++)
                            sender.Send(msgs[i]);
                    }, cts.Token);
                }

                await Task.WhenAll(producerTasks);
            }
            await receiveTask;
            sw.Stop();

            var allocAfter = GC.GetTotalAllocatedBytes(precise: true);
            PrintRow(name, totalMessages, payloadSize, sw.Elapsed, allocAfter - allocBefore,
                GC.CollectionCount(0) - gen0Before,
                GC.CollectionCount(1) - gen1Before,
                GC.CollectionCount(2) - gen2Before);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"{name,-42} | FAILED: {ex.GetType().Name}: {ex.Message}");
        }
        finally
        {
            sender.Dispose();
            receiver.Dispose();
            try { Directory.Delete(basePath, true); } catch { }
        }
    }

    private static async Task RunEndToEndProcessBatchesAsync(
        string name,
        int messageCount,
        int payloadSize,
        LmdbStorageOptions? options,
        int maxBatchSize = 512,
        bool useTls = false)
    {
        var basePath = Path.Combine(_baseTempRoot, Guid.NewGuid().ToString("N"));
        var senderPath = Path.Combine(basePath, "sender");
        var receiverPath = Path.Combine(basePath, "receiver");
        Directory.CreateDirectory(senderPath);
        Directory.CreateDirectory(receiverPath);

        X509Certificate2? cert = null;
        if (useTls)
            cert = CreateSelfSignedCert();

        var envConfig = new EnvironmentConfiguration { MapSize = 1024L * 1024 * 512, MaxDatabases = 5 };
        var senderConfig = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(senderPath, envConfig, options);
        var receiverConfig = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(receiverPath, envConfig, options);

        if (useTls && cert != null)
        {
            var clientSecurity = new TlsStreamSecurity(async (endpoint, stream) =>
            {
                var ssl = new SslStream(stream, leaveInnerStreamOpen: true, (_, _, _, _) => true);
                await ssl.AuthenticateAsClientAsync(endpoint.Host, null, SslProtocols.Tls12 | SslProtocols.Tls13, false).ConfigureAwait(false);
                return (Stream)ssl;
            });
            var serverSecurity = new TlsStreamSecurity(async (_, stream) =>
            {
                var ssl = new SslStream(stream, leaveInnerStreamOpen: true);
                await ssl.AuthenticateAsServerAsync(cert, false, SslProtocols.Tls12 | SslProtocols.Tls13, false).ConfigureAwait(false);
                return (Stream)ssl;
            });
            senderConfig.SecureTransportWith(clientSecurity, serverSecurity);
            receiverConfig.SecureTransportWith(clientSecurity, serverSecurity);
        }

        using var sender = senderConfig.BuildQueue();
        using var receiver = receiverConfig.BuildQueue();

        sender.CreateQueue("sender");
        receiver.CreateQueue("receiver");
        sender.Start();
        receiver.Start();

        var destUri = $"lq.tcp://{receiver.Endpoint}";
        var payload = new byte[payloadSize];
        new Random(42).NextBytes(payload);

        try
        {
            var (warmMsgs, warmIds) = BuildMessages(destUri, payload, 200);
            await RunProcessBatchesPassAsync(sender, receiver, warmMsgs, warmIds, maxBatchSize);

            var (timedMsgs, timedIds) = BuildMessages(destUri, payload, messageCount);

            GC.Collect(2, GCCollectionMode.Forced, blocking: true);
            var gen0Before = GC.CollectionCount(0);
            var gen1Before = GC.CollectionCount(1);
            var gen2Before = GC.CollectionCount(2);
            var allocBefore = GC.GetTotalAllocatedBytes(precise: true);

            var sw = Stopwatch.StartNew();
            await RunProcessBatchesPassAsync(sender, receiver, timedMsgs, timedIds, maxBatchSize);
            sw.Stop();

            var allocAfter = GC.GetTotalAllocatedBytes(precise: true);
            PrintRow(name, messageCount, payloadSize, sw.Elapsed, allocAfter - allocBefore,
                GC.CollectionCount(0) - gen0Before,
                GC.CollectionCount(1) - gen1Before,
                GC.CollectionCount(2) - gen2Before);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"{name,-42} | FAILED: {ex.GetType().Name}: {ex.Message}");
        }
        finally
        {
            sender.Dispose();
            receiver.Dispose();
            cert?.Dispose();
            try { Directory.Delete(basePath, true); } catch { }
        }
    }

    private static async Task RunConcurrentAsyncProducersAsync(
        string name,
        int producerCount,
        int messagesPerProducer,
        int payloadSize,
        LmdbStorageOptions? options)
    {
        var totalMessages = producerCount * messagesPerProducer;
        var basePath = Path.Combine(_baseTempRoot, Guid.NewGuid().ToString("N"));
        var senderPath = Path.Combine(basePath, "sender");
        var receiverPath = Path.Combine(basePath, "receiver");
        Directory.CreateDirectory(senderPath);
        Directory.CreateDirectory(receiverPath);

        var envConfig = new EnvironmentConfiguration { MapSize = 1024L * 1024 * 512, MaxDatabases = 5 };
        using var sender = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(senderPath, envConfig, options)
            .BuildQueue();
        using var receiver = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(receiverPath, envConfig, options)
            .BuildQueue();

        sender.CreateQueue("sender");
        receiver.CreateQueue("receiver");
        sender.Start();
        receiver.Start();

        var destUri = $"lq.tcp://{receiver.Endpoint}";
        var payload = new byte[payloadSize];
        new Random(42).NextBytes(payload);

        try
        {
            var (warmMsgs, warmIds) = BuildMessages(destUri, payload, 200);
            await RunProcessBatchesPassAsync(sender, receiver, warmMsgs, warmIds, 4096);

            var perProducer = new Message[producerCount][];
            var expectedIds = new HashSet<Guid>(totalMessages);
            for (var p = 0; p < producerCount; p++)
            {
                var (msgs, ids) = BuildMessages(destUri, payload, messagesPerProducer);
                perProducer[p] = msgs;
                foreach (var id in ids) expectedIds.Add(id);
            }

            GC.Collect(2, GCCollectionMode.Forced, blocking: true);
            var gen0Before = GC.CollectionCount(0);
            var gen1Before = GC.CollectionCount(1);
            var gen2Before = GC.CollectionCount(2);
            var allocBefore = GC.GetTotalAllocatedBytes(precise: true);

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));
            var sw = Stopwatch.StartNew();

            var receiveTask = Task.Run(() => receiver.ProcessBatchesAsync("receiver", batch =>
            {
                for (var i = 0; i < batch.Count; i++)
                    expectedIds.Remove(batch[i].Id.MessageIdentifier);
                batch.SuccessfullyReceivedAll();
                return expectedIds.Count > 0;
            }, maxBatchSize: 4096, pollIntervalInMilliseconds: 10, cancellationToken: cts.Token), cts.Token);

            var producerTasks = new Task[producerCount];
            for (var p = 0; p < producerCount; p++)
            {
                var msgs = perProducer[p];
                producerTasks[p] = RunSenderAsync(sender, msgs, cts.Token);
            }

            await Task.WhenAll(producerTasks);
            await receiveTask;
            sw.Stop();

            var allocAfter = GC.GetTotalAllocatedBytes(precise: true);
            PrintRow(name, totalMessages, payloadSize, sw.Elapsed, allocAfter - allocBefore,
                GC.CollectionCount(0) - gen0Before,
                GC.CollectionCount(1) - gen1Before,
                GC.CollectionCount(2) - gen2Before);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"{name,-42} | FAILED: {ex.GetType().Name}: {ex.Message}");
        }
        finally
        {
            sender.Dispose();
            receiver.Dispose();
            try { Directory.Delete(basePath, true); } catch { }
        }

        static async Task RunSenderAsync(Queue q, Message[] msgs, CancellationToken ct)
        {
            for (var i = 0; i < msgs.Length; i++)
                await q.SendAsync(msgs[i], ct).ConfigureAwait(false);
        }
    }

    private static async Task RunProcessBatchesPassAsync(Queue sender, Queue receiver, Message[] messages, HashSet<Guid> expectedIds, int maxBatchSize = 512)
    {
        var remaining = messages.Length;
        long checksum = 0;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));

        var receiveTask = Task.Run(() => receiver.ProcessBatchesAsync("receiver", batch =>
        {
            for (var i = 0; i < batch.Count; i++)
            {
                var view = batch[i];
                var data = view.Data;
                if (data.Length > 0)
                    checksum += data[0];
                if (expectedIds.Remove(view.Id.MessageIdentifier))
                    remaining--;
            }
            batch.SuccessfullyReceivedAll();
            return remaining > 0;
        }, maxBatchSize: maxBatchSize, pollIntervalInMilliseconds: 10, cancellationToken: cts.Token), cts.Token);

        sender.Send(messages.AsSpan());
        await receiveTask;
        GC.KeepAlive(checksum);
    }

    private static async Task RunMultiDestinationFanOutAsync(
        string name,
        int destinationCount,
        int messagesPerDestination,
        int payloadSize,
        LmdbStorageOptions? options,
        int maxBatchSize = 512)
    {
        var totalMessages = destinationCount * messagesPerDestination;
        var basePath = Path.Combine(_baseTempRoot, Guid.NewGuid().ToString("N"));
        var senderPath = Path.Combine(basePath, "sender");
        Directory.CreateDirectory(senderPath);

        var envConfig = new EnvironmentConfiguration { MapSize = 1024L * 1024 * 512, MaxDatabases = 5 };
        using var sender = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(senderPath, envConfig, options)
            .BuildQueue();
        sender.CreateQueue("sender");
        sender.Start();

        var receivers = new Queue[destinationCount];
        var destUris = new string[destinationCount];
        for (var d = 0; d < destinationCount; d++)
        {
            var rPath = Path.Combine(basePath, $"receiver-{d}");
            Directory.CreateDirectory(rPath);
            receivers[d] = new QueueConfiguration()
                .WithDefaults()
                .StoreWithLmdb(rPath, envConfig, options)
                .BuildQueue();
            receivers[d].CreateQueue("receiver");
            receivers[d].Start();
            destUris[d] = $"lq.tcp://{receivers[d].Endpoint}";
        }

        var payload = new byte[payloadSize];
        new Random(42).NextBytes(payload);

        try
        {
            // Warm up all destination connections
            for (var d = 0; d < destinationCount; d++)
            {
                var (wMsgs, wIds) = BuildMessages(destUris[d], payload, 200);
                await RunProcessBatchesPassAsync(sender, receivers[d], wMsgs, wIds);
            }

            // Build interleaved 500-message bursts across all destinations
            const int burst = 500;
            var burstsPerDest = messagesPerDestination / burst;
            var bursts = new List<Message[]>(burstsPerDest * destinationCount);
            var expectedPerDest = new HashSet<Guid>[destinationCount];
            for (var d = 0; d < destinationCount; d++)
                expectedPerDest[d] = new HashSet<Guid>(messagesPerDestination);

            for (var b = 0; b < burstsPerDest; b++)
            {
                for (var d = 0; d < destinationCount; d++)
                {
                    var (bMsgs, bIds) = BuildMessages(destUris[d], payload, burst);
                    bursts.Add(bMsgs);
                    foreach (var id in bIds)
                        expectedPerDest[d].Add(id);
                }
            }

            GC.Collect(2, GCCollectionMode.Forced, blocking: true);
            var gen0Before = GC.CollectionCount(0);
            var gen1Before = GC.CollectionCount(1);
            var gen2Before = GC.CollectionCount(2);
            var allocBefore = GC.GetTotalAllocatedBytes(precise: true);

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));
            var sw = Stopwatch.StartNew();

            var receiveTasks = new Task[destinationCount];
            for (var d = 0; d < destinationCount; d++)
            {
                var rec = receivers[d];
                var expected = expectedPerDest[d];
                receiveTasks[d] = Task.Run(() => rec.ProcessBatchesAsync("receiver", batch =>
                {
                    for (var i = 0; i < batch.Count; i++)
                        expected.Remove(batch[i].Id.MessageIdentifier);
                    batch.SuccessfullyReceivedAll();
                    return expected.Count > 0;
                }, maxBatchSize: maxBatchSize, pollIntervalInMilliseconds: 10, cancellationToken: cts.Token), cts.Token);
            }

            for (var i = 0; i < bursts.Count; i++)
                sender.Send(bursts[i].AsSpan());

            await Task.WhenAll(receiveTasks);
            sw.Stop();

            var allocAfter = GC.GetTotalAllocatedBytes(precise: true);
            PrintRow(name, totalMessages, payloadSize, sw.Elapsed, allocAfter - allocBefore,
                GC.CollectionCount(0) - gen0Before,
                GC.CollectionCount(1) - gen1Before,
                GC.CollectionCount(2) - gen2Before);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"{name,-42} | FAILED: {ex.GetType().Name}: {ex.Message}");
        }
        finally
        {
            sender.Dispose();
            for (var d = 0; d < destinationCount; d++)
                receivers[d].Dispose();
            try { Directory.Delete(basePath, true); } catch { }
        }
    }

    private static void MeasureSync(string name, int count, int payloadSize, Action action)
    {
        GC.Collect(2, GCCollectionMode.Forced, blocking: true);
        var gen0Before = GC.CollectionCount(0);
        var gen1Before = GC.CollectionCount(1);
        var gen2Before = GC.CollectionCount(2);
        var allocBefore = GC.GetTotalAllocatedBytes(precise: true);

        var sw = Stopwatch.StartNew();
        action();
        sw.Stop();

        var allocAfter = GC.GetTotalAllocatedBytes(precise: true);
        var gen0 = GC.CollectionCount(0) - gen0Before;
        var gen1 = GC.CollectionCount(1) - gen1Before;
        var gen2 = GC.CollectionCount(2) - gen2Before;

        PrintRow(name, count, payloadSize, sw.Elapsed, allocAfter - allocBefore, gen0, gen1, gen2);
    }

    private static void PrintRow(string name, int count, int payloadSize, TimeSpan elapsed, long allocatedBytes, int gen0, int gen1, int gen2)
    {
        var seconds = elapsed.TotalSeconds;
        var msgsPerSec = seconds > 0 ? count / seconds : 0;
        var mbPerSec = seconds > 0 ? (count * (double)payloadSize / (1024.0 * 1024.0)) / seconds : 0;
        var bytesPerMsg = count > 0 ? (double)allocatedBytes / count : 0;
        Console.WriteLine($"{name,-42} | {msgsPerSec,11:N0} | {mbPerSec,8:F2} | {elapsed.TotalMilliseconds,7:F1}ms | {bytesPerMsg,8:F0}B | {gen0}/{gen1}/{gen2}");
    }

    private static X509Certificate2 CreateSelfSignedCert()
    {
        var sanBuilder = new SubjectAlternativeNameBuilder();
        sanBuilder.AddIpAddress(IPAddress.Loopback);
        sanBuilder.AddDnsName("localhost");

        using var rsa = RSA.Create(2048);
        var request = new CertificateRequest(
            new X500DistinguishedName("CN=LightningQueuesBench"),
            rsa,
            HashAlgorithmName.SHA256,
            RSASignaturePadding.Pkcs1);
        request.CertificateExtensions.Add(sanBuilder.Build());
        using var cert = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(30));
        return X509CertificateLoader.LoadPkcs12(cert.Export(X509ContentType.Pfx, "bench"), "bench");
    }
}
