using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using LightningDB;
using LightningQueues.Serialization.V2;
using LightningQueues.Storage;
using LightningQueues.Storage.LMDB;
using Shouldly;

namespace LightningQueues.Tests;

public class CrashRecoveryTests : TestBase
{
    private static string ResolveDotnetHostPath()
    {
        if (Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") is { Length: > 0 } hostPath && File.Exists(hostPath))
            return hostPath;
        if (Environment.ProcessPath is { Length: > 0 } procPath
            && Path.GetFileNameWithoutExtension(procPath).Equals("dotnet", StringComparison.OrdinalIgnoreCase))
            return procPath;
        if (Environment.GetEnvironmentVariable("DOTNET_ROOT") is { Length: > 0 } root)
        {
            var candidate = Path.Combine(root, OperatingSystem.IsWindows() ? "dotnet.exe" : "dotnet");
            if (File.Exists(candidate))
                return candidate;
        }
        return "dotnet";
    }

    internal static async Task RunCrashWorkerAsync(string senderDir, string destUri, string queueName)
    {
        var envConfig = new EnvironmentConfiguration { MapSize = 1024L * 1024 * 64, MaxDatabases = 5 };
        using var sender = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(senderDir, envConfig, storageOptions: null) // Default strict-ACID (NOTLS, full fsync)
            .BuildQueue();
        sender.CreateQueue("sender");
        sender.Start();

        var seq = 0;
        var stdoutLock = new Lock();

        void ReportCommitted(Message[] batch)
        {
            lock (stdoutLock)
            {
                for (var i = 0; i < batch.Length; i++)
                    System.Console.WriteLine($"COMMITTED:{batch[i].Id.MessageIdentifier:N}");
                System.Console.Out.Flush();
            }
        }

        void ReportCommittedOne(Guid id)
        {
            lock (stdoutLock)
            {
                System.Console.WriteLine($"COMMITTED:{id:N}");
                System.Console.Out.Flush();
            }
        }

        // Mix chunked batch sends AND concurrent async single-message sends continuously until SIGKILL!
        var batchTask = Task.Run(() =>
        {
            while (true)
            {
                var batch = new Message[150];
                for (var i = 0; i < batch.Length; i++)
                {
                    var s = Interlocked.Increment(ref seq);
                    batch[i] = Message.Create(
                        data: BitConverter.GetBytes(s),
                        queue: queueName,
                        destinationUri: destUri);
                }
                sender.Send(batch.AsSpan());
                ReportCommitted(batch);
                Thread.Sleep(5);
            }
        });

        var asyncTasks = Enumerable.Range(0, 12).Select(_ => Task.Run(async () =>
        {
            while (true)
            {
                var s = Interlocked.Increment(ref seq);
                var msg = Message.Create(
                    data: BitConverter.GetBytes(s),
                    queue: queueName,
                    destinationUri: destUri);
                await sender.SendAsync(msg).ConfigureAwait(false);
                ReportCommittedOne(msg.Id.MessageIdentifier);
            }
        })).ToArray();

        await Task.WhenAll(asyncTasks.Append(batchTask));
    }

    public async Task sigkill_mid_flight_recovers_all_committed_chunked_and_async_messages_with_zero_loss()
    {
        // Use AppContext.BaseDirectory (real persistent disk, not tmpfs /tmp) for authentic fsync + SIGKILL verification
        var baseDir = Path.Combine(AppContext.BaseDirectory, ".lq-sigkill-test", Guid.NewGuid().ToString("N"));
        var senderDir = Path.Combine(baseDir, "sender");
        var receiverDir = Path.Combine(baseDir, "receiver");
        Directory.CreateDirectory(senderDir);
        Directory.CreateDirectory(receiverDir);

        var envConfig = new EnvironmentConfiguration { MapSize = 1024L * 1024 * 64, MaxDatabases = 5 };
        using var receiver = new QueueConfiguration()
            .WithDefaults()
            .StoreWithLmdb(receiverDir, envConfig, storageOptions: null) // Strict ACID default
            .BuildQueue();
        receiver.CreateQueue("crash_receiver");
        receiver.Start();

        var receivedIds = new ConcurrentDictionary<Guid, byte>();
        using var recvCts = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var recvTask = Task.Run(() => receiver.ProcessBatchesAsync("crash_receiver", batch =>
        {
            for (var i = 0; i < batch.Count; i++)
                receivedIds.TryAdd(batch[i].Id.MessageIdentifier, 0);
            batch.SuccessfullyReceivedAll();
            return !recvCts.IsCancellationRequested;
        }, maxBatchSize: 512, pollIntervalInMilliseconds: 10, cancellationToken: recvCts.Token), recvCts.Token);

        var committedIds = new HashSet<Guid>();
        var testDll = typeof(CrashRecoveryTests).Assembly.Location;
        var dotnetPath = ResolveDotnetHostPath();

        var psi = new ProcessStartInfo
        {
            FileName = dotnetPath,
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true
        };
        psi.ArgumentList.Add("exec");
        psi.ArgumentList.Add(testDll);
        // Prevent child Fixie host from attaching to parent vstest named pipe
        psi.Environment.Remove("FIXIE_NAMED_PIPE");
        psi.Environment["LQ_CRASH_WORKER_DIR"] = senderDir;
        psi.Environment["LQ_CRASH_WORKER_DEST"] = $"lq.tcp://localhost:{receiver.Endpoint.Port}";
        psi.Environment["LQ_CRASH_WORKER_QUEUE"] = "crash_receiver";

        try
        {
            using var child = Process.Start(psi);
            child.ShouldNotBeNull();
            _ = child.StandardError.ReadToEndAsync();

            // Collect confirmed-committed IDs until at least 500 messages are committed mid-flight, then SIGKILL!
            var killDeadline = DateTime.UtcNow.AddSeconds(15);
            while (committedIds.Count < 500 && DateTime.UtcNow < killDeadline)
            {
                var line = await child.StandardOutput.ReadLineAsync(recvCts.Token);
                if (line is null)
                    break;
                if (line.StartsWith("COMMITTED:", StringComparison.Ordinal)
                    && Guid.TryParseExact(line.AsSpan(10), "N", out var id))
                {
                    committedIds.Add(id);
                }
            }

            // Hard ungraceful kill (SIGKILL) while batch & async writes + TCP sends are mid-flight!
            if (!child.HasExited)
                child.Kill(entireProcessTree: true);

            // Drain any remaining buffered stdout lines that were already written before SIGKILL
            while (await child.StandardOutput.ReadLineAsync(recvCts.Token) is { } tail)
            {
                if (tail.StartsWith("COMMITTED:", StringComparison.Ordinal)
                    && Guid.TryParseExact(tail.AsSpan(10), "N", out var id))
                {
                    committedIds.Add(id);
                }
            }
            await child.WaitForExitAsync(recvCts.Token);

            committedIds.Count.ShouldBeGreaterThanOrEqualTo(500);

            // Recovery: reopen sender's LMDB store cleanly after SIGKILL and resume delivery!
            using var recoveredSender = new QueueConfiguration()
                .WithDefaults()
                .StoreWithLmdb(senderDir, envConfig, storageOptions: null)
                .BuildQueue();
            recoveredSender.CreateQueue("sender");
            recoveredSender.Start();

            // Wait until EVERY SINGLE committed message before SIGKILL has been received (0 message loss!)
            var recoverDeadline = DateTime.UtcNow.AddSeconds(15);
            while (DateTime.UtcNow < recoverDeadline)
            {
                var missing = 0;
                foreach (var id in committedIds)
                {
                    if (!receivedIds.ContainsKey(id))
                    {
                        missing++;
                        break;
                    }
                }
                if (missing == 0 && !recoveredSender.Store.PersistedOutgoing().Any())
                    break;
                await Task.Delay(25);
            }

            var lostCount = committedIds.Count(id => !receivedIds.ContainsKey(id));
            lostCount.ShouldBe(0,
                $"Expected 0 lost messages after SIGKILL recovery out of {committedIds.Count} committed " +
                $"(received={receivedIds.Count}, incomingLeft={receiver.Store.GetPendingIncomingCount("crash_receiver")}, " +
                $"outgoingLeft={recoveredSender.Store.GetPendingOutgoingCount()})");
            recoveredSender.Store.PersistedOutgoing().Any().ShouldBeFalse();
        }
        finally
        {
            await recvCts.CancelAsync();
            try { await recvTask; } catch (OperationCanceledException) { }
            try { Directory.Delete(baseDir, true); } catch { }
        }
    }

    public void reopened_lmdb_store_supports_get_message_move_and_delete_on_persisted_v2_chunks()
    {
        var dir = Path.Combine(Path.GetTempPath(), "lq-reopen-chunk", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        var envConfig = new EnvironmentConfiguration { MapSize = 1024L * 1024 * 32, MaxDatabases = 5 };

        // Include non-monotonic random Guid.NewGuid() IDs inside a V2 batch chunk to verify reopened lookup scan
        var messages = Enumerable.Range(0, 32)
            .Select(i => new Message(
                id: new MessageId { SourceInstanceId = Guid.NewGuid(), MessageIdentifier = Guid.NewGuid() },
                data: BitConverter.GetBytes(i).AsMemory(),
                queue: "work".AsMemory(),
                destinationUri: "lq.tcp://127.0.0.1:5050".AsMemory()))
            .ToArray();

        try
        {
            // Phase 1: Write chunked V2 batch record and close environment cleanly
            using (var env1 = new LightningEnvironment(dir, envConfig))
            using (var store1 = new LmdbMessageStore(env1, new V2MessageSerializer()))
            {
                store1.CreateQueue("work");
                store1.CreateQueue("moved");
                store1.StoreOutgoing(messages.AsSpan());
            }

            // Phase 2: Reopen from disk as a brand-new LmdbMessageStore instance
            using (var env2 = new LightningEnvironment(dir, envConfig))
            using (var store2 = new LmdbMessageStore(env2, new V2MessageSerializer()))
            {
                store2.CreateQueue("work");
                store2.CreateQueue("moved");

                // Point lookup on first, middle, and last non-monotonic IDs inside reopened chunk
                var first = store2.GetMessage("outgoing", messages[0].Id);
                first.ShouldNotBeNull();
                BitConverter.ToInt32(first.Value.Data.Span).ShouldBe(0);

                var mid = store2.GetMessage("outgoing", messages[17].Id);
                mid.ShouldNotBeNull();
                BitConverter.ToInt32(mid.Value.Data.Span).ShouldBe(17);

                var last = store2.GetMessage("outgoing", messages[31].Id);
                last.ShouldNotBeNull();
                BitConverter.ToInt32(last.Value.Data.Span).ShouldBe(31);

                // Delete an interior message from reopened chunk without losing siblings
                store2.SuccessfullySent([messages[17]]);
                store2.PersistedOutgoing().Count().ShouldBe(31);
                store2.GetMessage("outgoing", messages[17].Id).ShouldBeNull();
                store2.GetMessage("outgoing", messages[0].Id).ShouldNotBeNull();
            }
        }
        finally
        {
            try { Directory.Delete(dir, true); } catch { }
        }
    }

    public void incoming_chunk_redelivery_with_same_first_message_never_overwrites_or_loses_new_siblings()
    {
        var serializer = new V2MessageSerializer();
        using var env = LightningEnvironment();
        using var store = new LmdbMessageStore(env, serializer, LmdbStorageOptions.HighPerformance());
        store.CreateQueue("q");

        var batch1 = Enumerable.Range(0, 12)
            .Select(i => Message.Create(BitConverter.GetBytes(i).AsMemory(), "q", "lq.tcp://127.0.0.1:5050"))
            .ToArray();
        var batch2New = Enumerable.Range(12, 12)
            .Select(i => Message.Create(BitConverter.GetBytes(i).AsMemory(), "q", "lq.tcp://127.0.0.1:5050"))
            .ToArray();

        static RawV2FrameSlice BuildFrame(Message[] msgs)
        {
            var total = msgs.Sum(m => V2MessageSerializer.GetSerializedSize(in m));
            var buf = new byte[total];
            var pos = 0;
            for (var i = 0; i < msgs.Length; i++)
                pos += V2MessageSerializer.WriteMessage(buf.AsSpan(pos), in msgs[i]);
            return new RawV2FrameSlice(buf, 0, total, msgs.Length, allSameQueue: true);
        }

        // 1. Initial delivery of [0..11]
        store.StoreRawIncomingV2Frames([BuildFrame(batch1)], serializer);

        // 2. Consumer reads chunk 1 ([0..11]) and captures its storage key + writeGen, BEFORE deleting it
        var readGen = store.CaptureWriteGeneration();
        var msgBuf = new Message[64];
        var keyBuf = new byte[64 * 16];
        var firstKey = new byte[16];
        var lastKey = new byte[16];
        byte[]? unusedSlab = null;
        var readCount = store.ReadIncomingBatchWithKeys(
            "q", msgBuf, ReadOnlySpan<byte>.Empty, ReadOnlySpan<byte>.Empty,
            firstKey, lastKey, keyBuf, out var storageKeyCount, out _, usePooledSlab: false, ref unusedSlab);
        readCount.ShouldBe(12);
        storageKeyCount.ShouldBe(1);

        // 3. Before consumer deletes chunk 1, crash redelivery arrives bundling [0..11] + new [12..23]!
        var redeliveredWithNew = batch1.Concat(batch2New).ToArray();
        store.StoreRawIncomingV2Frames([BuildFrame(redeliveredWithNew)], serializer);

        // 4. Now consumer's delayed delete of chunk 1 runs — MUST NOT delete the redelivered chunk containing [12..23]!
        store.DeleteIncomingByStorageKeysFast("q", keyBuf.AsSpan(0, storageKeyCount * 16), storageKeyCount, readGen);

        // 5. All 12 new messages [12..23] must still be intact in LMDB!
        var remainingValues = store.PersistedIncoming("q")
            .Select(m => BitConverter.ToInt32(m.Data.Span))
            .ToHashSet();

        for (var i = 12; i < 24; i++)
            remainingValues.ShouldContain(i, $"New message {i} must survive concurrent redelivery + consumer ack");
    }
}
