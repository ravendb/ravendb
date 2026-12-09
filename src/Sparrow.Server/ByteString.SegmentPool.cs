using System;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Threading;
using Sparrow.Collections;
using Sparrow.LowMemory;
using Sparrow.Utils;

using static Sparrow.PortableExceptions;

namespace Sparrow.Server
{
    /// <summary>
    /// Pools the segments of ByteStringContexts per thread, so taking and returning a segment touches no shared state.
    /// </summary>
    /// <remarks>
    /// Each thread has one LIFO stack per power-of-two size class, from <see cref="ByteStringContext.MinBlockSizeInBytes"/> to
    /// <see cref="ByteStringContext.MaxSegmentSizeInBytes"/>. Free puts a segment under floor(log2(size)) and Allocate looks
    /// under ceil(log2(size)), so every segment found fits and a small request never takes a big segment. A thread pools up to
    /// <see cref="MaxPooledBytesPerThread"/>, and a pooled segment is charged to the thread whose pool holds it.
    ///
    /// Only the owner thread changes its stacks. Once a minute the cleaner releases, per class, the segments below the
    /// low-water mark (the ones the thread did not take during the minute) and the pools of threads that ended.
    /// Extremely low memory releases every pooled segment.
    /// </remarks>
    internal static class ByteStringSegmentPool
    {
        private static readonly int MinSizeClass = BitOperations.Log2(ByteStringContext.MinBlockSizeInBytes);
        private static readonly int MaxSizeClass = BitOperations.Log2(ByteStringContext.MaxSegmentSizeInBytes);
        private static readonly int SizeClasses = MaxSizeClass - MinSizeClass + 1;
        private static readonly TimeSpan CleanupPeriod = TimeSpan.FromMinutes(1);

        internal static readonly long MaxPooledBytesPerThread = Math.Clamp(
            Sparrow.Server.LowMemory.MemoryInformation.TotalPhysicalMemory.GetValue(SizeUnit.Bytes) / 1024,
            2 * Sparrow.Global.Constants.Size.Megabyte, 8 * Sparrow.Global.Constants.Size.Megabyte);

        private sealed class ThreadSegments
        {
            public readonly Thread Owner = Thread.CurrentThread;

            public readonly UnmanagedGlobalSegment[][] Stacks = new UnmanagedGlobalSegment[SizeClasses][];
            public readonly int[] Counts = new int[SizeClasses];
            // how many segments of each size class have been taken from the pool since the last cleanup.
            public readonly int[] LowWater = new int[SizeClasses];

            public long PooledBytes;

            // set by the cleaner when it releases a segment of this thread, so the owner looks for them only then
            public volatile bool HasReleasedSegments;

            public long MaxPooledBytes = MaxPooledBytesPerThread;
        }

        [ThreadStatic]
        private static ThreadSegments _current;

        private static readonly ConcurrentSet<ThreadSegments> AllThreads = new ConcurrentSet<ThreadSegments>();
        private static readonly LowMemoryHandler LowMemoryHandlerInstance = new LowMemoryHandler();
        // ReSharper disable once NotAccessedField.Local - holds the timer, so the GC does not collect it and stop the cleanup
        private static readonly Timer _cleaner;

        private sealed class LowMemoryHandler : ILowMemoryHandler
        {
            // Pooling should work on small machines (which often run Low for extended period). 
            // Extremely low memory re-triggers every 0.5 sec, so will do the cleanup each time
            public void LowMemory(LowMemorySeverity lowMemorySeverity)
            {
                if (lowMemorySeverity == LowMemorySeverity.ExtremelyLow)
                    ReleaseAllSegments();
            }

            public void LowMemoryOver()
            {
            }
        }

        static ByteStringSegmentPool()
        {
            _cleaner = new Timer(_ => ReleaseUnusedSegments(), null, CleanupPeriod, CleanupPeriod);

            ThreadLocalCleanup.ReleaseThreadLocalState += ReleaseSegmentsOfCurrentThread;
            LowMemoryNotification.Instance.RegisterLowMemoryHandler(LowMemoryHandlerInstance);
        }

        public static UnmanagedGlobalSegment Allocate(int size)
        {
            // every segment in this class is at least as big as the request
            var sizeClass = size <= 1 << MinSizeClass ? MinSizeClass : BitOperations.Log2((uint)size - 1) + 1;
            if (sizeClass > MaxSizeClass)
                goto ALLOCATE;
                
            var segments = _current ?? Register();
            var index = sizeClass - MinSizeClass;
            var stack = segments.Stacks[index];
            while (segments.Counts[index] > 0)
            {
                var position = --segments.Counts[index];
                if (position < segments.LowWater[index])
                    segments.LowWater[index] = position;

                var segment = stack[position];
                stack[position] = null;
                segments.PooledBytes -= segment.Size;
                if (segment.InUse.Raise() == false)
                    continue; // released by the cleaner

                return segment;
            }

            ALLOCATE:
            return new UnmanagedGlobalSegment(size);
        }

        public static unsafe void Free(UnmanagedGlobalSegment memory)
        {
            ThrowIfNull<InvalidOperationException>(memory.Segment, "Attempt to return a memory segment that has already been disposed");

            if (memory.InUse.IsRaised() == false)
                ThrowSegmentStillInUse();

            var segments = _current ?? Register();
            if (segments.HasReleasedSegments)
                DropReleasedSegments(segments);

            var sizeClass = BitOperations.Log2((uint)memory.Size);
            if (sizeClass < MinSizeClass || sizeClass > MaxSizeClass || segments.PooledBytes + memory.Size > segments.MaxPooledBytes)
            {
                memory.Dispose();
                return;
            }

            var index = sizeClass - MinSizeClass;
            var stack = segments.Stacks[index];
            var count = segments.Counts[index];
            if (stack == null || count == stack.Length)
            {
                var bigger = new UnmanagedGlobalSegment[stack == null ? 4 : stack.Length * 2];
                stack?.CopyTo(bigger, 0);
                segments.Stacks[index] = stack = bigger;
            }

            memory.ChargeToCurrentThread();
            segments.PooledBytes += memory.Size;
            stack[count] = memory;
            segments.Counts[index] = count + 1;

            memory.InUse.Lower();
        }

        private static void DropReleasedSegments(ThreadSegments segments)
        {
            segments.HasReleasedSegments = false;
            for (var i = 0; i < SizeClasses; i++)
            {
                var stack = segments.Stacks[i];
                if (stack == null)
                    continue;

                var count = segments.Counts[i];
                var kept = 0;
                for (var j = 0; j < count; j++)
                {
                    var segment = stack[j];
                    if (segment.InUse.IsRaised())
                        segments.PooledBytes -= segment.Size;
                    else
                        stack[kept++] = segment;
                }

                Array.Clear(stack, kept, count - kept);
                segments.Counts[i] = kept;
                segments.LowWater[i] = kept; // the segments moved down, so the period starts again
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static ThreadSegments Register()
        {
            var segments = new ThreadSegments();
            AllThreads.TryAdd(segments);
            _current = segments;
            return segments;
        }

        private static void ReleaseUnusedSegments()
        {
            foreach (var segments in AllThreads)
            {
                if (segments.Owner.IsAlive == false)
                {
                    ReleaseAll(segments);
                    AllThreads.TryRemove(segments);
                    continue;
                }

                for (var i = 0; i < SizeClasses; i++)
                {
                    var count = segments.Counts[i];
                    var unused = Math.Min(segments.LowWater[i], count);
                    segments.LowWater[i] = count;

                    var stack = segments.Stacks[i];
                    for (var j = 0; j < unused; j++)
                    {
                        Release(stack[j]);
                    }
                    if (unused > 0)
                        segments.HasReleasedSegments = true;
                }
            }
        }

        private static void ReleaseAllSegments()
        {
            foreach (var segments in AllThreads)
                ReleaseAll(segments);
        }

        private static void ReleaseAll(ThreadSegments segments)
        {
            foreach (var stack in segments.Stacks)
            {
                if (stack == null)
                    continue;

                foreach (var segment in stack)
                {
                    Release(segment);
                }
            }

            segments.HasReleasedSegments = true;
        }

        private static void ReleaseSegmentsOfCurrentThread()
        {
            var segments = _current;
            if (segments == null)
                return;

            _current = null;
            AllThreads.TryRemove(segments);

            for (var i = 0; i < SizeClasses; i++)
            {
                var stack = segments.Stacks[i];
                for (var j = 0; j < segments.Counts[i]; j++)
                {
                    Release(stack[j]);
                    stack[j] = null;
                }
                segments.Counts[i] = 0;
            }
            segments.PooledBytes = 0;
        }

        private static void Release(UnmanagedGlobalSegment segment)
        {
            if (segment == null || segment.InUse.Raise() == false)
                return; // taken by its thread, or already released

            segment.Dispose();
        }

        private static TestingStuff _forTestingPurposes;

        internal static TestingStuff ForTestingPurposesOnly() => _forTestingPurposes ??= new TestingStuff();

        internal sealed class TestingStuff
        {
            internal ILowMemoryHandler LowMemoryHandler => LowMemoryHandlerInstance;

            internal void ReleaseUnusedSegments() => ByteStringSegmentPool.ReleaseUnusedSegments();

            internal void SetMaxPooledBytesOfCurrentThread(long bytes) => (_current ?? Register()).MaxPooledBytes = bytes;

            internal bool HasPool(Thread thread)
            {
                foreach (var segments in AllThreads)
                {
                    if (segments.Owner == thread)
                        return true;
                }
                return false;
            }

            // what the thread counts against its limit, released segments it did not drop yet included
            internal long CountedPooledBytesOfCurrentThread => _current?.PooledBytes ?? 0;

            // the pooled segments of the current thread that the cleaner did not release
            internal long PooledBytesOfCurrentThread
            {
                get
                {
                    var segments = _current;
                    if (segments == null)
                        return 0;

                    long total = 0;
                    for (var i = 0; i < SizeClasses; i++)
                    {
                        for (var j = 0; j < segments.Counts[i]; j++)
                        {
                            var segment = segments.Stacks[i][j];
                            if (segment.InUse.IsRaised() == false)
                                total += segment.Size;
                        }
                    }
                    return total;
                }
            }
        }

        [DoesNotReturn]
        private static void ThrowSegmentStillInUse()
        {
            throw new InvalidOperationException("Attempt to return a memory segment that it is still in use");
        }
    }
}
