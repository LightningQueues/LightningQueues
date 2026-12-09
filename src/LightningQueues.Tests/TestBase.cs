using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using LightningDB;
using LightningQueues.Serialization;
using LightningQueues.Storage.LMDB;

namespace LightningQueues.Tests;

public class TestBase
{
   private static readonly string _tempPath = Path.Combine(Path.GetTempPath(), $"lightningqueuestests-{Environment.Version.ToString()}");
   internal TextWriter? Console { get; set; }

   protected static Task DeterministicDelay(int delayMs, CancellationToken token)
   {
       if (token.IsCancellationRequested)
           return Task.FromCanceled(token);

       int actualDelay = Math.Max(delayMs, 10);
            
       var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
       
       var timer = new Timer(_ => tcs.TrySetResult(), null, actualDelay, Timeout.Infinite);
       
       token.Register(() => 
       {
           timer.Dispose();
           tcs.TrySetCanceled(token);
       }, useSynchronizationContext: false);
       
       tcs.Task.ContinueWith(_ => timer.Dispose(), TaskContinuationOptions.ExecuteSynchronously);
       
       return tcs.Task;
   }
   
   protected static Task DeterministicDelay(TimeSpan delay, CancellationToken token)
   {
       return DeterministicDelay((int)delay.TotalMilliseconds, token);
   }

   protected static async Task<bool> WaitUntilAsync(
       Func<bool> condition,
       TimeSpan timeout,
       CancellationToken token = default,
       int pollIntervalMs = 15)
   {
       if (condition())
           return true;

       var deadline = DateTime.UtcNow + timeout;
       while (DateTime.UtcNow < deadline && !token.IsCancellationRequested)
       {
           await Task.Delay(pollIntervalMs, token);
           if (condition())
               return true;
       }

       return condition();
   }

   protected async Task QueueScenario(Action<QueueConfiguration> queueBuilder,
      Func<Queue, CancellationToken, Task> scenario, TimeSpan timeout, string queueName = "test")
   {
      using var cancellation = new CancellationTokenSource(timeout);
      using var env = LightningEnvironment();
      var queueConfiguration = new QueueConfiguration()
         .WithDefaultsForTest(Console)
         .StoreWithLmdb(() => env, LmdbStorageOptions.HighPerformance());
      queueBuilder(queueConfiguration);
      using var queue = queueConfiguration.BuildAndStartQueue(queueName);
      await scenario(queue, cancellation.Token);
      await cancellation.CancelAsync();
   }
   
   protected Task QueueScenario(Action<QueueConfiguration> queueBuilder,
      Func<Queue, CancellationToken, Task> scenario, string queueName = "test")
   {
      return QueueScenario(queueBuilder, scenario, TimeSpan.FromSeconds(10), queueName);
   }

   protected Task QueueScenario(Func<Queue, CancellationToken, Task> scenario, TimeSpan timeout,
      string queueName = "test")
   {
      return QueueScenario(config => { }, scenario, timeout, queueName);
   }

   protected Task QueueScenario(Func<Queue, CancellationToken, Task> scenario, string queueName = "test")
   {
      return QueueScenario(scenario, TimeSpan.FromSeconds(10), queueName);
   }
   
   protected void StorageScenario(Action<LmdbMessageStore> action)
   {
      using var env = LightningEnvironment();
      using var store = new LmdbMessageStore(env, new MessageSerializer(), LmdbStorageOptions.HighPerformance());
      store.CreateQueue("test");
      action(store);
   }

   protected LightningEnvironment LightningEnvironment(string? path = null)
   {
      return new LightningEnvironment(path ?? TempPath(), new EnvironmentConfiguration { MaxDatabases = 5, MapSize = 1024 * 1024 * 32 });
   }

   protected static Message NewMessage(string queueName = "test", string payload = "hello")
   {
      return Message.Create(
         data: Encoding.UTF8.GetBytes(payload),
         queue: queueName
      );
   }

   public static string TempPath()
   {
      var path = Path.Combine(_tempPath, Guid.NewGuid().ToString());
      Directory.CreateDirectory(path);
      return path;
   }
   
   public static void CleanupSession()
   {
      try
      {
         if (Directory.Exists(_tempPath))
            Directory.Delete(_tempPath, true);
      }
      catch
      {
         // Best-effort cleanup on platforms with delayed file-handle release
      }
   }
}