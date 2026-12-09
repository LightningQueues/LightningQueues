using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Fixie;
using LightningQueues.Tests;

namespace LightningDB.Tests;

class TestProject : ITestProject
{
    public void Configure(TestConfiguration configuration, TestEnvironment environment)
    {
        configuration.Conventions.Add(new DefaultDiscovery(), new ParallelExecutionWithCleanup(environment));
    }
}

class ParallelExecutionWithCleanup(TestEnvironment environment) : IExecution
{
    public async Task Run(TestSuite testSuite)
    {
        if (Environment.GetEnvironmentVariable("LQ_CRASH_WORKER_DIR") is { } workerDir)
        {
            var dest = Environment.GetEnvironmentVariable("LQ_CRASH_WORKER_DEST")!;
            var queueName = Environment.GetEnvironmentVariable("LQ_CRASH_WORKER_QUEUE")!;
            await CrashRecoveryTests.RunCrashWorkerAsync(workerDir, dest, queueName);
            return;
        }

        //await RunTestsSynchronous(testSuite);
        await RunTestsInParallel(testSuite);
        TestBase.CleanupSession();
    }

    private async Task RunTestsInParallel(TestSuite testSuite)
    {
        var allTests = new List<(TestClass TestClass, Test Test)>();
        foreach (var testClass in testSuite.TestClasses)
        {
            foreach (var test in testClass.Tests)
                allTests.Add((testClass, test));
        }

        var options = new ParallelOptions
        {
            MaxDegreeOfParallelism = Math.Clamp(Environment.ProcessorCount, 2, 4)
        };

        await Parallel.ForEachAsync(allTests, options, async (item, _) =>
        {
            await ActualRunTest(item.TestClass, item.Test);
        });
    }

    private async Task ActualRunTest(TestClass testClass, Test test)
    {
        var instance = testClass.Construct();
        if (instance is TestBase baseTest)
        {
            baseTest.Console = environment.Console;
        }
        environment.Console.WriteLine($"Running {test.Name}");
        await test.Run(instance);
        environment.Console.WriteLine($"Finished {test.Name}");
    }

    private async Task RunTestsSynchronous(TestSuite testSuite)
    {
        foreach (var testClass in testSuite.TestClasses)
        {
            foreach (var test in testClass.Tests)
            {
                await ActualRunTest(testClass, test);
            }
        }
    }
}