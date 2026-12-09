using System;
using System.Collections.Generic;
using System.Runtime.ExceptionServices;
using System.Threading;
using Sparrow.LowMemory;
using Sparrow.Server;
using Sparrow.Threading;
using Sparrow.Utils;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Sparrow;

// The pool is per thread, so each test runs on a thread of its own
public class ByteStringMemoryCacheTests(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    private static readonly ByteStringSegmentPool.TestingStuff Testing = ByteStringSegmentPool.ForTestingPurposesOnly();

    [RavenFact(RavenTestCategory.Memory)]
    public void ContextThatGrowsReusesItsSegments()
    {
        RunOnNewThread(() =>
        {
            UseGrowingContext();
            var allocated = NativeMemory.CurrentThreadStats.Allocations;

            for (var i = 0; i < 100; i++)
                UseGrowingContext();

            Assert.Equal(allocated, NativeMemory.CurrentThreadStats.Allocations);
        });
    }

    [RavenFact(RavenTestCategory.Memory)]
    public void SmallContextDoesNotTakeBiggerSegments()
    {
        RunOnNewThread(() =>
        {
            UseGrowingContext();

            using var context = new ByteStringContext(SharedMultipleUseFlag.None);
            Assert.Equal(2 * ByteStringContext.DefaultAllocationBlockSizeInBytes, context._totalAllocated);
        });
    }

    [RavenFact(RavenTestCategory.Memory)]
    public void ThreadPoolsNoMoreThanItsLimit()
    {
        RunOnNewThread(() =>
        {
            const int limit = 64 * 1024;
            Testing.SetMaxPooledBytesOfCurrentThread(limit);

            var contexts = new List<ByteStringContext>();
            for (var i = 0; i < 32; i++)
            {
                var context = new ByteStringContext(SharedMultipleUseFlag.None);
                Grow(context);
                contexts.Add(context);
            }

            foreach (var context in contexts)
                context.Dispose();

            Assert.InRange(Testing.PooledBytesOfCurrentThread, 1, limit);
        });
    }

    [RavenFact(RavenTestCategory.Memory)]
    public void SegmentsReturnedOnAnotherThreadAreChargedToItAndReusedThere()
    {
        ByteStringContext context = null;
        NativeMemory.ThreadStats creatingThread = null;
        long creatingThreadAllocated = 0;
        RunOnNewThread(() =>
        {
            creatingThread = NativeMemory.CurrentThreadStats;
            creatingThreadAllocated = creatingThread.TotalAllocated;
            context = new ByteStringContext(SharedMultipleUseFlag.None);
        });

        RunOnNewThread(() =>
        {
            var allocated = NativeMemory.CurrentThreadStats.TotalAllocated;
            context.Dispose();

            var pooled = Testing.PooledBytesOfCurrentThread;
            Assert.Equal(2 * ByteStringContext.DefaultAllocationBlockSizeInBytes, pooled);
            Assert.Equal(allocated + pooled, NativeMemory.CurrentThreadStats.TotalAllocated);
            Assert.Equal(creatingThreadAllocated, creatingThread.TotalAllocated);

            using (new ByteStringContext(SharedMultipleUseFlag.None))
            {
                Assert.Equal(0, Testing.PooledBytesOfCurrentThread);
                Assert.Equal(allocated + pooled, NativeMemory.CurrentThreadStats.TotalAllocated);
            }
        });
    }

    [RavenFact(RavenTestCategory.Memory)]
    public void SegmentsNotTakenDuringPeriodAreReleased()
    {
        RunOnNewThread(() =>
        {
            UseGrowingContext();
            Assert.True(Testing.PooledBytesOfCurrentThread > 0);

            Testing.ReleaseUnusedSegments(); // starts the period
            Testing.ReleaseUnusedSegments();
            Assert.Equal(0, Testing.PooledBytesOfCurrentThread);

            // the next free takes the released segments out of the stacks
            UseGrowingContext();
            Assert.True(Testing.PooledBytesOfCurrentThread > 0);
            Assert.Equal(Testing.PooledBytesOfCurrentThread, Testing.CountedPooledBytesOfCurrentThread);
        });
    }

    [RavenFact(RavenTestCategory.Memory)]
    public void SegmentsTakenDuringPeriodAreKept()
    {
        RunOnNewThread(() =>
        {
            UseGrowingContext();
            var pooled = Testing.PooledBytesOfCurrentThread;

            Testing.ReleaseUnusedSegments(); // starts the period
            UseGrowingContext();
            Testing.ReleaseUnusedSegments();

            Assert.Equal(pooled, Testing.PooledBytesOfCurrentThread);
        });
    }

    [RavenFact(RavenTestCategory.Memory)]
    public void SegmentReleasedThroughStaleReferenceIsDroppedByThePoolThatHoldsIt()
    {
        RunOnNewThread(() =>
        {
            const int size = ByteStringContext.MinBlockSizeInBytes;
            var segment = ByteStringSegmentPool.Allocate(size);
            ByteStringSegmentPool.Free(segment);

            // what the cleaner does when it reaches the segment through the stack of another thread
            Assert.True(segment.InUse.Raise());
            segment.Dispose();
            Assert.Equal(size, Testing.CountedPooledBytesOfCurrentThread);

            Testing.ReleaseUnusedSegments(); // starts the period
            Testing.ReleaseUnusedSegments();

            // a free in another size class takes the released segment out of the stack
            ByteStringSegmentPool.Free(ByteStringSegmentPool.Allocate(2 * size));
            Assert.Equal(2 * size, Testing.CountedPooledBytesOfCurrentThread);
        });
    }

    [RavenFact(RavenTestCategory.Memory)]
    public void PoolOfThreadThatEndedIsReleased()
    {
        Thread thread = null;
        RunOnNewThread(() =>
        {
            thread = Thread.CurrentThread;
            UseGrowingContext();
        });

        Assert.True(Testing.HasPool(thread));

        Testing.ReleaseUnusedSegments();

        Assert.False(Testing.HasPool(thread));
    }

    [RavenFact(RavenTestCategory.Memory)]
    public void ExtremelyLowMemoryReleasesPooledSegments()
    {
        RunOnNewThread(() =>
        {
            UseGrowingContext();
            Assert.True(Testing.PooledBytesOfCurrentThread > 0);

            Testing.LowMemoryHandler.LowMemory(LowMemorySeverity.ExtremelyLow);
            Assert.Equal(0, Testing.PooledBytesOfCurrentThread);

            UseGrowingContext();
            Assert.True(Testing.PooledBytesOfCurrentThread > 0);
        });
    }

    // 4 KB, 8 KB and 16 KB internal segments, and a 4 KB external one
    private static void UseGrowingContext()
    {
        using var context = new ByteStringContext(SharedMultipleUseFlag.None);
        Grow(context);
    }

    private static void Grow(ByteStringContext context)
    {
        for (var i = 0; i < 48; i++)
            context.Allocate(500, out _);
    }

    private static void RunOnNewThread(Action action)
    {
        ExceptionDispatchInfo error = null;
        var thread = new Thread(() =>
        {
            try
            {
                action();
            }
            catch (Exception e)
            {
                error = ExceptionDispatchInfo.Capture(e);
            }
        });
        thread.Start();
        thread.Join();
        error?.Throw();
    }
}
