using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using Sparrow.Server;
using Sparrow.Threading;
using Sparrow.Utils;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Sparrow;

// Stress for PR 24178. Drop into test/FastTests/Sparrow and run with --filter ByteStringSegmentPoolStressTests.
// Contexts are created on one thread and disposed on another, so segments keep moving between per-thread pools.
// At the end every context is disposed and every pool is released, so every worker must be charged 0 bytes.
public class ByteStringSegmentPoolStressTests(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    private static readonly ByteStringSegmentPool.TestingStuff Testing = ByteStringSegmentPool.ForTestingPurposesOnly();

    [RavenFact(RavenTestCategory.Memory)]
    public void NoCleaner_Control() => AssertNothingStaysCharged(cleaners: 0, seconds: 10);

    [RavenFact(RavenTestCategory.Memory)]
    public void CleanerRunningAllTheTime() => AssertNothingStaysCharged(cleaners: Environment.ProcessorCount, seconds: 30);

    private static void AssertNothingStaysCharged(int cleaners, int seconds)
    {
        const int workers = 12;
        var queue = new ConcurrentQueue<ByteStringContext>();
        var residual = new long[workers];
        long cycles = 0;
        Exception error = null;

        using var stop = new CancellationTokenSource();
        using var cleanersDone = new ManualResetEventSlim();
        using var barrier = new Barrier(workers);

        var workerThreads = Enumerable.Range(0, workers).Select(i => new Thread(() =>
        {
            try
            {
                long local = 0;
                while (stop.IsCancellationRequested == false)
                {
                    queue.Enqueue(new ByteStringContext(SharedMultipleUseFlag.None));
                    if (queue.TryDequeue(out var other))
                        other.Dispose();
                    local++;
                }
                Interlocked.Add(ref cycles, local);

                cleanersDone.Wait();
                while (queue.TryDequeue(out var left))
                    left.Dispose();

                if (barrier.SignalAndWait(TimeSpan.FromMinutes(1)) == false)
                    throw new TimeoutException("drain");

                ThreadLocalCleanup.Run(); // releases the pool of this thread

                if (barrier.SignalAndWait(TimeSpan.FromMinutes(1)) == false)
                    throw new TimeoutException("cleanup");

                residual[i] = NativeMemory.CurrentThreadStats.TotalAllocated;
            }
            catch (Exception e)
            {
                Interlocked.CompareExchange(ref error, e, null);
            }
        })).ToList();

        var cleanerThreads = Enumerable.Range(0, cleaners).Select(_ => new Thread(() =>
        {
            try
            {
                while (stop.IsCancellationRequested == false)
                    Testing.ReleaseUnusedSegments();
            }
            catch (Exception e)
            {
                Interlocked.CompareExchange(ref error, e, null);
            }
        })).ToList();

        workerThreads.ForEach(x => x.Start());
        cleanerThreads.ForEach(x => x.Start());

        Thread.Sleep(TimeSpan.FromSeconds(seconds));
        stop.Cancel();

        cleanerThreads.ForEach(x => x.Join());
        cleanersDone.Set();
        workerThreads.ForEach(x => x.Join());

        Assert.Null(error);
        Assert.True(cycles > 1000, $"only {cycles} cycles");
        Assert.True(residual.All(x => x == 0),
            $"residual per worker [{string.Join(", ", residual)}], sum {residual.Sum()}, cycles {cycles:N0}, cleaners {cleaners}");
    }
}
