<p align="center">
  <img src="logo.png" alt="LightningQueues Logo" width="140" />
</p>

<h1 align="center">LightningQueues</h1>

<p align="center">
  <strong>Ultra-fast, strict-ACID, store-and-forward persistent message queues for .NET — zero broker required.</strong>
</p>

<p align="center">
  <a href="https://github.com/LightningQueues/LightningQueues/actions"><img src="https://github.com/LightningQueues/LightningQueues/workflows/.NET%20Tests/badge.svg" alt=".NET Tests" /></a>
  <a href="https://www.nuget.org/packages/LightningQueues/"><img src="https://img.shields.io/nuget/v/LightningQueues.svg" alt="NuGet Version" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MIT License" /></a>
</p>

---

**LightningQueues** is a lightweight, embedded, **store-and-forward message queue** for .NET powered by **LightningDB (LMDB)**. Messages are durably persisted locally before transmission, streamed over persistent pipelined TCP/TLS connections, and delivered with at-least-once guarantees — achieving **>1.2M msg/s end-to-end with full `fsync` ACID durability on real encrypted SSDs** and **>4.7M msg/s in max-throughput mode**.

---

## Why LightningQueues?

- **Zero Broker, Zero Administration:** Embedded directly in your .NET process — no MSMQ, RabbitMQ, or external server to install, cluster, or manage.
- **XCopy Deployable & Cross-Platform:** Runs on Linux, Windows, and macOS (.NET 11+).
- **Strict-ACID Zero-Message-Loss Default:** Defaults to LMDB `MDB_NOTLS` with synchronous `fsync` on every commit — verified against mid-flight `SIGKILL` crash-recovery tests with zero lost messages.
- **Unified Wire == Storage Format (V2):** Messages are serialized **once** directly into LMDB pages via `MDB_RESERVE`, forwarded zero-deserialize over pipelined TCP/TLS frames, and optionally consumed **zero-copy** directly from LMDB's MVCC memory-mapped pages (`MessageBatchView` / `MessageView`).
- **Real-Disk Write Coalescing:** Non-blocking `SendAsync`, `EnqueueAsync`, `SuccessfullyReceivedAsync`, and `CommitChangesAsync` coalesce hundreds of concurrent async callers into a single synchronous `fsync` on one writer thread while maintaining strict LMDB single-thread transaction affinity.
- **Built-in Modern TLS & Testability:** One-line TLS 1.2/1.3 setup (`SecureTransportWithTls`), zero-TOCTOU port-0 binding, graceful `DrainOutgoingAsync`, and injectable `TimeProvider` for deterministic tests.
- **Protocol V1 Compatibility:** V2 is the default; legacy V1 deployments remain fully supported via `.UseProtocolV1()`.

---

## Performance Highlights

Measured on `.NET 11.0`, Linux ARM64 (8 cores) using the built-in [ThroughputRunner](src/LightningQueues.Benchmarks/ThroughputRunner.cs).

### Strict-ACID on Real Encrypted SSD (Default `DurabilityMode.StrictAcid` — Full `fsync`, 0 Message Loss)

*Every commit calls `fsync` to a LUKS-encrypted `btrfs` SSD. All rows achieved `0/0/0` GC collections.*

| Scenario | Throughput | Bandwidth | Alloc / msg |
|---|---:|---:|---:|
| **E2E `ProcessBatchesAsync` 64B** *(zero-copy, 4096 batch)* | **1,117,000 – 1,242,000 msg/s** | 68 – 76 MB/s | **8 B** |
| **E2E `ProcessBatchesAsync` 1KB** *(zero-copy, 4096 batch)* | **281,000 – 320,000 msg/s** | **274 – 312 MB/s** | 20 – 224 B |
| **E2E TLS `ProcessBatchesAsync` 64B** *(persistent TLS)* | **366,000 – 405,000 msg/s** | 22 – 25 MB/s | **8 – 16 B** |
| **E2E `ReceiveBatch` 64B** *(512 batch)* | **341,000 – 374,000 msg/s** | 21 – 23 MB/s | 491 B |
| **E2E 4-Destination Fan-Out 64B** *(5 disk LMDB envs)* | **419,000 – 467,000 msg/s** | 26 – 28 MB/s | 337 B |
| **E2E 200 Concurrent `SendAsync` 64B** *(single-msg coalesced)* | **186,000 – 189,000 msg/s** | 11.5 MB/s | **64 – 68 B** |
| **Sustained 500k-Msg Soak** *(25 × 20k waves)* | **1,140,000 msg/s** *(wave median)* | — | Heap flat (`35.4 → 35.6 MB`), 0 lost |

> **Coalescing impact:** Under 200 concurrent async single-message producers on real disk, non-blocking `SendAsync` achieves **~186k msg/s** (35×+ faster than blocking ThreadPool threads on individual sync `fsync`s).

### Maximum Throughput (`DurabilityMode.MaxThroughput` / `tmpfs` — `NoSync + WriteMap + AppendData`)

*Best for ultra-high-volume workloads where process-restart durability (or upstream replay) is sufficient and OS-crash sync is not required.*

| Scenario | Throughput | Bandwidth | Alloc / msg | GC (0/1/2) |
|---|---:|---:|---:|---|
| **E2E `ProcessBatchesAsync` 64B** *(zero-copy)* | **4,743,000 msg/s** | 289 MB/s | **0 B** | **0/0/0** |
| **E2E `ProcessBatchesAsync` 1KB** *(zero-copy)* | **1,541,000 msg/s** | **1.51 GB/s** | **2 B** | **0/0/0** |
| **E2E `ReceiveBatch` 64B** | **3,621,000 msg/s** | 221 MB/s | 65 B | 1/0/0 |
| **E2E `ReceiveBatch` 1KB** *(`poolPayloads: true`)* | **1,299,000 msg/s** | **1.27 GB/s** | **0 B** | **0/0/0** |
| **E2E 4-Destination Fan-Out 64B** *(zero-copy)* | **3,607,000 – 4,026,000 msg/s** | 220 – 246 MB/s | **1 B** | **0/0/0** |
| **LMDB `StoreOutgoing` 64B / 1KB / 16KB** *(`MDB_RESERVE`)* | **9.49M / 4.89M / 518k msg/s** | **579 MB/s / 4.78 GB/s / 8.10 GB/s** | **0 B** | **0/0/0** |
| **Sustained 5M-Msg Soak** *(50 × 100k waves)* | **9,470,000 msg/s** *(wave median)* | — | Heap flat (`23.3 → 25.6 MB`), 0 lost | **0/0/0** |

---

## Installation

```bash
dotnet add package LightningQueues
```

---

## Quick Start

### 1. Create and Start a Queue

```csharp
using System.Net;
using LightningQueues;
using LightningQueues.Storage.LMDB;

await using var queue = new QueueConfiguration()
    .WithDefaults()
    .ReceiveMessagesAt(new IPEndPoint(IPAddress.Loopback, 5050))
    .StoreWithLmdb("./queue-data", durability: DurabilityMode.StrictAcid)
    .BuildAndStart("orders", "dead-letter");
```

*Tip: Omit `ReceiveMessagesAt(...)` to bind an OS-assigned ephemeral loopback port (port `0`) with zero port-collision races, available immediately via `queue.Endpoint`.*

### 2. Send Messages

```csharp
var destination = new MessageDestination("lq.tcp://127.0.0.1:5050", "orders");

// Single message (non-blocking async group-commit — ideal for concurrent producers on real disk)
await queue.SendAsync(destination, "hello"u8.ToArray());

// Batch send (single LMDB transaction + chunked V2 storage)
Message[] batch =
[
    destination.CreateMessage("order-1"u8.ToArray()),
    destination.CreateMessage("order-2"u8.ToArray())
];
queue.Send(batch.AsSpan());

// Optional: wait for all outgoing messages to be delivered before shutdown
await queue.DrainOutgoingAsync(cancellationToken);
```

### 3. Receive Messages

Choose the consumer style that fits your workload:

#### Option A: Zero-Copy High-Throughput (`ProcessBatchesAsync`) — *Fastest*

Reads messages directly from LMDB's MVCC memory-mapped pages with zero payload copies and commits completion of the entire batch in a single write transaction:

```csharp
await queue.ProcessBatchesAsync("orders", batch =>
{
    foreach (var msg in batch)
    {
        ReadOnlySpan<byte> payload = msg.Data;
        if (msg.TryGetHeader("tenant", out var tenant))
        {
            // Zero-copy metadata & payload processing
        }
    }

    batch.SuccessfullyReceivedAll();
}, cancellationToken: cancellationToken);
```

#### Option B: Batched Async Consumption (`ReceiveBatch`)

Best when your consumer needs `await` inside the processing loop while still amortizing LMDB commits across a batch:

```csharp
await foreach (var batch in queue.ReceiveBatch("orders", maxBatchSize: 512, cancellationToken: cancellationToken))
{
    foreach (var msg in batch.Messages.Span)
    {
        await ProcessOrderAsync(msg.Data, cancellationToken);
    }

    await batch.SuccessfullyReceivedAllAsync(cancellationToken);
}
```

#### Option C: Per-Message Unit of Work (`Receive`)

Best when each message needs atomic multi-action commits (receive + send reply + move/defer in one LMDB transaction):

```csharp
await foreach (var ctx in queue.Receive("orders", cancellationToken: cancellationToken))
{
    // Fast single-message async completion:
    // await ctx.SuccessfullyReceivedAsync(cancellationToken);

    // Or atomic multi-action unit of work:
    ctx.QueueContext.Send(replyMessage);
    ctx.QueueContext.MoveTo("audit");          // or SuccessfullyReceived() / ReceiveLater(...) / Enqueue(...)
    ctx.QueueContext.CommitChanges();          // All actions committed in ONE LMDB transaction
}
```

---

## Durability Modes

Configure the exact durability vs. throughput tradeoff via `DurabilityMode` on `StoreWithLmdb(...)`:

| Mode | LMDB Flags | Crash Safety | Best For |
|---|---|---|---|
| **`DurabilityMode.StrictAcid`** *(default)* | `NoThreadLocalStorage` | **0 message loss** on process crash or power loss (full `fsync`) | Production store-and-forward, financial/order workflows |
| **`DurabilityMode.NoMetaSync`** | `NoThreadLocalStorage \| NoMetaSync` | DB always consistent; at most the last committed tx may be lost on OS crash | High throughput with strong integrity |
| **`DurabilityMode.NoSync`** | `NoThreadLocalStorage \| WriteMap \| MapAsync \| NoSync \| NoMemoryInitialization` | Survives process restarts; buffered commits may be lost on OS crash | Fast integration tests, replayable streams |
| **`DurabilityMode.MaxThroughput`** | `NoSync` + `UseAppendData` | Same as `NoSync`, optimized for ascending COMB keys | Maximum throughput pipelines |

---

## Transport Security (TLS)

Enable TLS 1.2/1.3 in one line with `SecureTransportWithTls`:

```csharp
var certificate = LoadYourCertificate();

var queue = new QueueConfiguration()
    .WithDefaults()
    .StoreWithLmdb("./queue-data")
    .SecureTransportWithTls(certificate)
    .BuildAndStart("orders");
```

For custom client/server certificate validation or mutual TLS, pass a `RemoteCertificateValidationCallback` or use `TlsStreamSecurity.CreateClient(...)` / `TlsStreamSecurity.CreateServer(...)` (or implement `IStreamSecurity` directly).

---

## Protocol V1 Compatibility

Protocol V2 (unified wire/storage format + pipelined binary framing) is enabled by default. To interoperate with existing V1 peers or legacy V1 LMDB databases, opt in explicitly:

```csharp
var queue = new QueueConfiguration()
    .WithDefaults()
    .StoreWithLmdb("./legacy-v1-data")
    .UseProtocolV1()
    .BuildAndStart("orders");
```

---

## Deterministic Testing (`TimeProvider`)

Inject a custom or fake `TimeProvider` via `.WithTimeProvider(clock)` to test `ReceiveLater(...)` and `SendingErrorPolicy` retry backoffs without wall-clock sleeps:

```csharp
var queue = new QueueConfiguration()
    .WithDefaults()
    .WithTimeProvider(fakeTimeProvider)
    .StoreWithLmdb(tempDir, durability: DurabilityMode.NoSync)
    .BuildAndStart("orders");
```

---

## Building, Testing & Benchmarking

```bash
# Build solution
dotnet build LightningQueues.slnx -c Release

# Run unit, integration, and SIGKILL crash-recovery tests
dotnet test LightningQueues.slnx -c Release

# Run sustained throughput suite (tmpfs / MaxThroughput)
dotnet run --project src/LightningQueues.Benchmarks -c Release -- --throughput

# Run real-disk strict-ACID throughput suite (full fsync, 0 message loss)
dotnet run --project src/LightningQueues.Benchmarks -c Release -- --throughput --disk

# Run BenchmarkDotNet microbenchmarks
dotnet run --project src/LightningQueues.Benchmarks -c Release
```

---

Licensed under the [MIT License](LICENSE).
