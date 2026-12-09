using BenchmarkDotNet.Attributes;
using LightningDB;
using LightningQueues.Storage.LMDB;

namespace LightningQueues.Benchmarks;

/// <summary>
/// Storage configuration options for benchmarking
/// </summary>
public enum StorageMode
{
    /// <summary>Default: MapAsync + NoLock</summary>
    Default,
    /// <summary>AppendData enabled for faster sequential inserts</summary>
    AppendData,
    /// <summary>NoSync + WriteMap for maximum throughput (data loss risk on crash)</summary>
    NoSync,
    /// <summary>NoSync + WriteMap + AppendData - maximum performance</summary>
    MaxThroughput
}

[MemoryDiagnoser]
public class SendAndReceive
{
    private Queue? _sender;
    private Queue? _receiver;
    private string _basePath = null!;
    private byte[][]? _payloads;
    private string _destinationUri = null!;

    [Params(500)]
    public int MessageCount { get; set; }

    [Params(64)]
    public int MessageDataSize { get; set; }

    [Params(StorageMode.Default, StorageMode.MaxThroughput)]
    public StorageMode Mode { get; set; }

    [GlobalSetup]
    public void GlobalSetup()
    {
        _basePath = Path.Combine(Path.GetTempPath(), "lq-bench-sr", Guid.NewGuid().ToString());
        var senderPath = Path.Combine(_basePath, "sender");
        var receiverPath = Path.Combine(_basePath, "receiver");
        Directory.CreateDirectory(senderPath);
        Directory.CreateDirectory(receiverPath);

        var envConfig = new EnvironmentConfiguration { MapSize = 1024L * 1024 * 512, MaxDatabases = 5 };

        var storageOptions = Mode switch
        {
            StorageMode.Default => null,
            StorageMode.AppendData => LmdbStorageOptions.WithAppendData(),
            StorageMode.NoSync => LmdbStorageOptions.HighPerformance(),
            StorageMode.MaxThroughput => LmdbStorageOptions.MaxThroughput(),
            _ => null
        };

        _sender = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(senderPath, envConfig, storageOptions)
            .BuildQueue();
        _sender.CreateQueue("sender");

        _receiver = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(receiverPath, envConfig, storageOptions)
            .BuildQueue();
        _receiver.CreateQueue("receiver");

        _sender.Start();
        _receiver.Start();

        _destinationUri = $"lq.tcp://{_receiver.Endpoint}";
        _payloads = new byte[MessageCount][];
        var random = new Random(42);
        for (var i = 0; i < MessageCount; ++i)
        {
            var data = new byte[MessageDataSize];
            random.NextBytes(data);
            _payloads[i] = data;
        }
    }

    [GlobalCleanup]
    public void GlobalCleanup()
    {
        _sender?.Dispose();
        _receiver?.Dispose();
        try
        {
            if (Directory.Exists(_basePath))
                Directory.Delete(_basePath, true);
        }
        catch
        {
            // Ignore cleanup errors
        }
    }

    [Benchmark]
    public async Task RunBatchSend()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var messages = new Message[MessageCount];
        for (var i = 0; i < MessageCount; ++i)
        {
            messages[i] = Message.Create(
                data: _payloads![i],
                queue: "receiver",
                destinationUri: _destinationUri
            );
        }

        var receiveTask = Task.Run(async () =>
        {
            var count = 0;
            await foreach (var ctx in _receiver!.Receive("receiver", cancellationToken: cts.Token))
            {
                ctx.QueueContext.SuccessfullyReceived();
                ctx.QueueContext.CommitChanges();
                if (++count >= MessageCount)
                    break;
            }
        }, cts.Token);

        _sender!.Send(messages.AsSpan());
        await receiveTask;
    }
}
