using System;
using System.Threading;
using FastTests;
using Sparrow.Compression;
using Sparrow.Utils;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public unsafe class RavenDB_28535(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    [RavenFact(RavenTestCategory.Core, Skip = "Manual: forces a GC to run the finalizer that frees the context, run it locally")]
    public void ThreadsThatCompressedAndExitedLeaveNoUnmanagedMemoryBehind()
    {
        const int threads = 8;
        const int attempts = 3; // the counter is process wide

        Compress(); // warm up this thread's context

        long leaked = 0;
        for (int attempt = 0; attempt < attempts; attempt++)
        {
            long before = NativeMemory.TotalAllocatedMemory;

            for (int i = 0; i < threads; i++)
            {
                var thread = new Thread(Compress);
                thread.Start();
                thread.Join();
            }

            // the context is freed by a finalizer, after the dead thread's statics are collected
            GC.Collect();
            GC.WaitForPendingFinalizers();

            leaked = NativeMemory.TotalAllocatedMemory - before;
            if (leaked < threads * 8 * 1024L)
                return;
        }

        Assert.Fail($"{threads} exited threads left {leaked:#,#} bytes of unmanaged memory ({leaked / threads:#,#} bytes per thread)");
    }

    private static void Compress()
    {
        const int size = 64;
        byte* input = stackalloc byte[size];
        int maxOutput = (int)LZ4.MaximumOutputLength(size);
        byte* compressed = stackalloc byte[maxOutput];
        LZ4.Encode64(input, compressed, size, maxOutput);
    }
}
