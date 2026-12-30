using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Sparrow.Server;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Sparrow
{
    public class ReaderDrainLockTests : NoDisposalNeeded
    {
        public ReaderDrainLockTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Core)]
        public void TryEnterRead_GrantsWhenIdle()
        {
            using ReaderDrainLock l = new ReaderDrainLock();

            Assert.True(l.TryEnterRead(out ReaderDrainLock.ReadHandle h));
            h.Dispose();
        }

        [RavenFact(RavenTestCategory.Core)]
        public void TryEnterRead_ManyReadersConcurrently()
        {
            using ReaderDrainLock l = new ReaderDrainLock();

            ReaderDrainLock.ReadHandle h1, h2, h3;
            Assert.True(l.TryEnterRead(out h1));
            Assert.True(l.TryEnterRead(out h2));
            Assert.True(l.TryEnterRead(out h3));

            h1.Dispose();
            h2.Dispose();
            h3.Dispose();
        }

        [RavenFact(RavenTestCategory.Core)]
        public void TryEnterRead_FailsWhileWriterPending()
        {
            using ReaderDrainLock l = new ReaderDrainLock();

            // Hold a reader so the writer must wait.
            Assert.True(l.TryEnterRead(out ReaderDrainLock.ReadHandle reader));

            ManualResetEventSlim writerPending = new ManualResetEventSlim();
            Task writerTask = Task.Run(() =>
            {
                using CancellationTokenSource cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                // Set the flag *before* entering the wait by doing a tiny pre-step:
                // EnterWrite publishes the pending bit before waiting on drain.
                writerPending.Set();
                using IDisposable _ = l.EnterWrite(cts.Token);
            });

            // Give the writer a moment to publish the pending bit.
            writerPending.Wait();
            SpinWait.SpinUntil(() =>
            {
                if (l.TryEnterRead(out ReaderDrainLock.ReadHandle h) == false)
                    return true;
                h.Dispose();
                return false;
            }, TimeSpan.FromSeconds(1));

            // While the writer is pending, new readers must be blocked.
            Assert.False(l.TryEnterRead(out ReaderDrainLock.ReadHandle blocked));

            reader.Dispose();
            writerTask.Wait(TimeSpan.FromSeconds(5));
            Assert.True(writerTask.IsCompletedSuccessfully);

            // Once the writer is gone, readers proceed.
            Assert.True(l.TryEnterRead(out ReaderDrainLock.ReadHandle after));
            after.Dispose();
        }


        [RavenFact(RavenTestCategory.Core)]
        public void EnterWrite_WaitsForActiveReaderThenAcquires()
        {
            using ReaderDrainLock l = new ReaderDrainLock();

            Assert.True(l.TryEnterRead(out ReaderDrainLock.ReadHandle reader));

            ManualResetEventSlim writerEntered = new ManualResetEventSlim();
            Task writerTask = Task.Run(() =>
            {
                using CancellationTokenSource cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                using IDisposable _ = l.EnterWrite(cts.Token);
                writerEntered.Set();
            });

            // Wait until the writer has actually published the pending bit;
            // otherwise a delayed Task schedule could make this test pass without
            // proving that the writer is blocked by the active reader.
            Assert.True(SpinWait.SpinUntil(l.HasWriterPendingForTesting, TimeSpan.FromSeconds(1)));

            // Writer should not enter while reader holds.
            Assert.False(writerEntered.Wait(TimeSpan.FromMilliseconds(150)));

            reader.Dispose();
            Assert.True(writerEntered.Wait(TimeSpan.FromSeconds(5)));
            writerTask.Wait(TimeSpan.FromSeconds(5));
        }

        [RavenFact(RavenTestCategory.Core)]
        public void EnterWrite_NoActiveReaders_AcquiresImmediately()
        {
            using ReaderDrainLock l = new ReaderDrainLock();
            using CancellationTokenSource cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

            using IDisposable w = l.EnterWrite(cts.Token);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void EnterWrite_TimeoutRollsBackPendingBit()
        {
            using ReaderDrainLock l = new ReaderDrainLock();

            Assert.True(l.TryEnterRead(out ReaderDrainLock.ReadHandle reader));

            using (CancellationTokenSource cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(100)))
            {
                Assert.Throws<OperationCanceledException>(() => l.EnterWrite(cts.Token));
            }

            reader.Dispose();

            // After rollback, readers can proceed and a fresh writer can enter.
            Assert.True(l.TryEnterRead(out ReaderDrainLock.ReadHandle after));
            after.Dispose();

            using CancellationTokenSource cts2 = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            using IDisposable w = l.EnterWrite(cts2.Token);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void EnterWrite_HonorsCancellationWhileAnotherWriterHolds()
        {
            using ReaderDrainLock l = new ReaderDrainLock();

            using (l.EnterWrite(CancellationToken.None))
            {
                Task secondWriter = Task.Run(() =>
                {
                    using CancellationTokenSource cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
                    using IDisposable _ = l.EnterWrite(cts.Token);
                });

                // The holder waits for the second writer, so only the second writer's token can break the cycle.
                Assert.Equal(0, Task.WaitAny(new[] { secondWriter }, TimeSpan.FromSeconds(10)));
                Assert.IsAssignableFrom<OperationCanceledException>(secondWriter.Exception?.InnerException);

                // The cancelled writer must not release the holder's exclusion.
                Assert.True(l.HasWriterPendingForTesting());
                Assert.False(l.TryEnterRead(out ReaderDrainLock.ReadHandle blocked));
            }

            Assert.True(l.TryEnterRead(out ReaderDrainLock.ReadHandle after));
            after.Dispose();

            using CancellationTokenSource cts2 = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            using IDisposable w = l.EnterWrite(cts2.Token);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void EnterRead_HonorsCancellation()
        {
            using ReaderDrainLock l = new ReaderDrainLock();
            using CancellationTokenSource writerToken = new CancellationTokenSource(TimeSpan.FromSeconds(5));

            Assert.True(l.TryEnterRead(out ReaderDrainLock.ReadHandle longReader));

            // Background writer that publishes the pending bit and then blocks
            // on the drain. While it is blocked, a fresh reader call must
            // wait, and we cancel that wait.
            ManualResetEventSlim writerPublishedPending = new ManualResetEventSlim();
            Task writerTask = Task.Run(() =>
            {
                writerPublishedPending.Set();
                using IDisposable _ = l.EnterWrite(writerToken.Token);
            });

            writerPublishedPending.Wait();
            Assert.True(SpinWait.SpinUntil(l.HasWriterPendingForTesting, TimeSpan.FromSeconds(1)));

            using CancellationTokenSource readerToken = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
            Assert.Throws<OperationCanceledException>(() => l.EnterRead(readerToken.Token));

            longReader.Dispose();
            writerTask.Wait(TimeSpan.FromSeconds(5));
        }

#if DEBUG
        [RavenFact(RavenTestCategory.Core)]
        public void EnterWrite_IgnoresStaleDrainSignalFromPreviousWriter()
        {
            using ReaderDrainLock l = new ReaderDrainLock();
            using ManualResetEventSlim readerParked = new ManualResetEventSlim(false);
            using ManualResetEventSlim releaseReaderPark = new ManualResetEventSlim(false);
            using ManualResetEventSlim firstWriterEntered = new ManualResetEventSlim(false);
            using ManualResetEventSlim firstWriterMayExit = new ManualResetEventSlim(false);

            l.AcquireRead(CancellationToken.None);

            Task firstWriter = Task.Run(() =>
            {
                using IDisposable w = l.EnterWrite(CancellationToken.None);
                firstWriterEntered.Set();
                firstWriterMayExit.Wait();
            });

            Assert.True(SpinWait.SpinUntil(l.HasWriterPendingForTesting, TimeSpan.FromSeconds(5)));

            // Park the releasing reader after it decided the count reached zero
            // but before it signals the drain.
            l.OnZeroCrossingForTesting = () =>
            {
                l.OnZeroCrossingForTesting = null;
                readerParked.Set();
                releaseReaderPark.Wait();
            };

            Task parkedRelease = Task.Run(() => l.ReleaseRead());
            Assert.True(readerParked.Wait(TimeSpan.FromSeconds(5)));

            // A rejected reader's rollback signal lets the first writer through
            // while the parked signal is still undelivered.
            Assert.False(l.TryAcquireRead());
            Assert.True(firstWriterEntered.Wait(TimeSpan.FromSeconds(5)));
            firstWriterMayExit.Set();
            Assert.True(firstWriter.Wait(TimeSpan.FromSeconds(5)));

            // Held for the rest of the test, so the second writer must never acquire.
            l.AcquireRead(CancellationToken.None);

            bool secondWriterAcquired = false;
            Task secondWriter = Task.Run(() =>
            {
                try
                {
                    using CancellationTokenSource cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                    using IDisposable w = l.EnterWrite(cts.Token);
                    secondWriterAcquired = true;
                }
                catch (OperationCanceledException)
                {
                }
            });

            Assert.True(SpinWait.SpinUntil(l.HasWriterPendingForTesting, TimeSpan.FromSeconds(5)));

            releaseReaderPark.Set();
            Assert.True(parkedRelease.Wait(TimeSpan.FromSeconds(5)));
            Assert.True(secondWriter.Wait(TimeSpan.FromSeconds(10)));

            l.ReleaseRead();

            Assert.False(secondWriterAcquired);
        }
#endif

        [RavenFact(RavenTestCategory.Core)]
        public void Readers_AndWriters_NeverOverlap()
        {
            using ReaderDrainLock l = new ReaderDrainLock();

            int activeReaders = 0;
            int activeWriters = 0;
            int violations = 0;

            // The loops block their threads for the whole run. On x86 the tests cap the pool minimum at 25 threads,
            // so on the pool they can starve every other work item, including the timer of a CancellationTokenSource.
            // Hence dedicated threads, and a clock instead of a token to end the run.
            Stopwatch clock = Stopwatch.StartNew();
            TimeSpan runFor = TimeSpan.FromSeconds(2);

            int readerThreads = Math.Max(2, Environment.ProcessorCount);
            Task[] tasks = new Task[readerThreads + 1];

            for (int i = 0; i < readerThreads; i++)
            {
                tasks[i] = Task.Factory.StartNew(() =>
                {
                    while (clock.Elapsed < runFor)
                    {
                        try
                        {
                            using CancellationTokenSource cts = new CancellationTokenSource(TimeSpan.FromSeconds(1));
                            using ReaderDrainLock.ReadHandle h = l.EnterRead(cts.Token);
                            Interlocked.Increment(ref activeReaders);
                            if (Volatile.Read(ref activeWriters) != 0)
                                Interlocked.Increment(ref violations);
                            Interlocked.Decrement(ref activeReaders);
                        }
                        catch (OperationCanceledException)
                        {
                        }
                    }
                }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            }

            tasks[readerThreads] = Task.Factory.StartNew(() =>
            {
                while (clock.Elapsed < runFor)
                {
                    try
                    {
                        using CancellationTokenSource cts = new CancellationTokenSource(TimeSpan.FromSeconds(1));
                        using IDisposable w = l.EnterWrite(cts.Token);
                        Interlocked.Increment(ref activeWriters);
                        if (Volatile.Read(ref activeReaders) != 0)
                            Interlocked.Increment(ref violations);
                        Thread.SpinWait(50);
                        Interlocked.Decrement(ref activeWriters);
                    }
                    catch (OperationCanceledException)
                    {
                    }
                }
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

            Assert.True(Task.WaitAll(tasks, TimeSpan.FromSeconds(10)));
            Assert.Equal(0, violations);
        }
    }
}
