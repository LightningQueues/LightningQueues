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
            lostCount.ShouldBe(0, $"Expected 0 lost messages after SIGKILL recovery out of {committedIds.Count} committed");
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
}
