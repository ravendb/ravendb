using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Sparrow.Binary;
using Sparrow.Server.Threading;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Sparrow
{
    public class PerCoreValueTests : NoDisposalNeeded
    {
        public PerCoreValueTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Core)]
        public void SumIsTheSumOfAllTheCores()
        {
            var sum = new PerCoreValue<PerCoreSum>();

            Parallel.For(0, 64, new ParallelOptions { MaxDegreeOfParallelism = 16 }, _ =>
            {
                for (int j = 0; j < 1000; j++)
                    sum.Apply(1);
            });

            Assert.Equal(64_000, sum.Value);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void SlotAppliesToTheSameSlotFromAnotherThread()
        {
            var sum = new PerCoreValue<PerCoreSum>();

            var slots = new PerCoreValue<PerCoreSum>.Slot[64];
            Parallel.For(0, slots.Length, new ParallelOptions { MaxDegreeOfParallelism = 16 }, i => slots[i] = sum.Apply(1));
            Assert.Equal(slots.Length, sum.Value);

            // undone on other threads, so the decrement must go to the slot that was incremented, not the current one
            Parallel.For(0, slots.Length, new ParallelOptions { MaxDegreeOfParallelism = 16 }, i => slots[slots.Length - 1 - i].Apply(-1));
            Assert.Equal(0, sum.Value);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void IsZeroUntilAnySlotIsNot()
        {
            var sum = new PerCoreValue<PerCoreSum>();
            Assert.True(sum.IsZero);

            var slot = sum.Apply(1);
            Assert.False(sum.IsZero);

            slot.Apply(-1);
            Assert.True(sum.IsZero);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void MaxRaisesButDoesNotLower()
        {
            var max = new PerCoreValue<PerCoreMax>(10);
            Assert.Equal(10, max.Value);

            max.Apply(5);
            Assert.Equal(10, max.Value);

            max.Apply(20);
            Assert.Equal(20, max.Value);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void ResetCanLower()
        {
            var max = new PerCoreValue<PerCoreMax>(10);
            max.Apply(20);

            max.Reset(long.MinValue);
            Assert.Equal(long.MinValue, max.Value);

            max.Apply(3);
            Assert.Equal(3, max.Value);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void MaxIsTheMaximumOfAllTheCores()
        {
            var max = new PerCoreValue<PerCoreMax>();

            // one writer per slot: PerCoreMax is racy on purpose, two threads that share a slot can lose the larger value
            int cores = Bits.PowerOf2(Environment.ProcessorCount);
            Parallel.For(0, cores, core =>
            {
                var slot = new PerCoreValue<PerCoreMax>.Slot(max, core);
                for (int j = 1; j <= 1000; j++)
                    slot.Apply(core * 1000 + j);
            });

            Assert.Equal(cores * 1000, max.Value);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void SlotOfACorePastTheLastOneWrapsAround()
        {
            var sum = new PerCoreValue<PerCoreSum>();

            int cores = Bits.PowerOf2(Environment.ProcessorCount);
            new PerCoreValue<PerCoreSum>.Slot(sum, cores).Apply(5);

            Assert.Equal(5, sum.SlotOf(0));
            Assert.Equal(5, sum.Value);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void EachCoreHasItsOwnAlignedCacheLine()
        {
            const int cacheLine = 64;
            var sum = new PerCoreValue<PerCoreSum>();

            int cores = Bits.PowerOf2(Environment.ProcessorCount);
            nuint[] slots = AddressesOf(sum, cores);

            for (int core = 0; core < cores; core++)
            {
                Assert.Equal((nuint)0, slots[core] % cacheLine);
                if (core > 0)
                    Assert.Equal(slots[core - 1] + cacheLine, slots[core]);
            }

            // the alignment is computed once, so the lines must never move
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
            Assert.Equal(slots, AddressesOf(sum, cores));
        }

        [RavenFact(RavenTestCategory.Core)]
        public void SharedValuesTakeTheNextSlotsOfTheLineOfEachCore()
        {
            var shared = new PerCoreValue<PerCoreSum>[PerCoreValue<PerCoreSum>.SlotsPerCacheLine];
            shared[0] = new PerCoreValue<PerCoreSum>();
            for (int i = 1; i < shared.Length; i++)
                shared[i] = shared[i - 1].CreateShared<PerCoreSum>();

            int cores = Bits.PowerOf2(Environment.ProcessorCount);
            nuint[] lines = AddressesOf(shared[0], cores);
            for (int i = 1; i < shared.Length; i++)
            {
                nuint[] slots = AddressesOf(shared[i], cores);
                for (int core = 0; core < cores; core++)
                    Assert.Equal(lines[core] + (nuint)(i * sizeof(long)), slots[core]);
            }
        }

        [RavenFact(RavenTestCategory.Core)]
        public void NoMoreValuesThanSlotsShareTheCacheLines()
        {
            var shared = new PerCoreValue<PerCoreMax>[PerCoreValue<PerCoreMax>.SlotsPerCacheLine];
            shared[0] = new PerCoreValue<PerCoreMax>();
            // each starts at its index, so a value that took the slot of another one would show
            for (int i = 1; i < shared.Length; i++)
                shared[i] = shared[i - 1].CreateShared<PerCoreMax>(i);

            Assert.Throws<InvalidOperationException>(() => shared[^1].CreateShared<PerCoreSum>());

            for (int i = 0; i < shared.Length; i++)
                Assert.Equal(i, shared[i].Value);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void SharingFromTheSameValueTwiceTakesTwoSlots()
        {
            PerCoreValue<PerCoreSum> first = new();
            PerCoreValue<PerCoreSum> second = first.CreateShared<PerCoreSum>();
            second.Apply(5);

            // in the same slot as the second one, it would reset it
            PerCoreValue<PerCoreSum> third = first.CreateShared<PerCoreSum>();
            third.Apply(3);

            Assert.Equal(0, first.Value);
            Assert.Equal(5, second.Value);
            Assert.Equal(3, third.Value);

            int cores = Bits.PowerOf2(Environment.ProcessorCount);
            Assert.NotEqual(AddressesOf(second, cores), AddressesOf(third, cores));
        }

        [RavenFact(RavenTestCategory.Core)]
        public void NoMoreValuesThanSlotsShareTheCacheLinesWhicheverValueSharesThem()
        {
            PerCoreValue<PerCoreMax>[] shared = new PerCoreValue<PerCoreMax>[PerCoreValue<PerCoreMax>.SlotsPerCacheLine];
            shared[0] = new PerCoreValue<PerCoreMax>();

            // shared from different values, most of them twice. Each starts at its index, so a value that took the slot of
            // another one would show
            for (int i = 1; i < shared.Length; i++)
                shared[i] = shared[i / 2].CreateShared<PerCoreMax>(i);

            foreach (PerCoreValue<PerCoreMax> value in shared)
                Assert.Throws<InvalidOperationException>(() => value.CreateShared<PerCoreSum>());

            for (int i = 0; i < shared.Length; i++)
                Assert.Equal(i, shared[i].Value);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void ValuesSharedConcurrentlyTakeDifferentSlots()
        {
            PerCoreValue<PerCoreSum> first = new();
            PerCoreValue<PerCoreSum>[] shared = new PerCoreValue<PerCoreSum>[PerCoreValue<PerCoreSum>.SlotsPerCacheLine - 1];

            // threads, not the thread pool, so that all of them reach the barrier and share at the same time
            Thread[] threads = new Thread[shared.Length];
            using (Barrier start = new(threads.Length))
            {
                for (int i = 0; i < threads.Length; i++)
                {
                    int index = i;
                    threads[i] = new Thread(() =>
                    {
                        start.SignalAndWait();
                        shared[index] = first.CreateShared<PerCoreSum>();
                    });
                    threads[i].Start();
                }

                foreach (Thread thread in threads)
                    thread.Join();
            }

            int cores = Bits.PowerOf2(Environment.ProcessorCount);
            HashSet<nuint> slots = [AddressesOf(first, cores)[0]];
            foreach (PerCoreValue<PerCoreSum> value in shared)
                Assert.True(slots.Add(AddressesOf(value, cores)[0]));

            Assert.Throws<InvalidOperationException>(() => first.CreateShared<PerCoreSum>());
        }

        [RavenFact(RavenTestCategory.Core)]
        public void ResettingEverySlotKeepsTheSlotsTaken()
        {
            PerCoreValue<PerCoreSum>[] shared = new PerCoreValue<PerCoreSum>[PerCoreValue<PerCoreSum>.SlotsPerCacheLine];
            shared[0] = new PerCoreValue<PerCoreSum>();
            for (int i = 1; i < shared.Length; i++)
                shared[i] = shared[0].CreateShared<PerCoreSum>();

            // the count of the shared values is after the lines of the cores, a write to a slot must not reach it
            foreach (PerCoreValue<PerCoreSum> value in shared)
                value.Reset(0);

            Assert.Throws<InvalidOperationException>(() => shared[0].CreateShared<PerCoreSum>());
        }

        [RavenFact(RavenTestCategory.Core)]
        public void ValuesThatShareTheCacheLinesAreIndependent()
        {
            var first = new PerCoreValue<PerCoreSum>();
            var second = first.CreateShared<PerCoreSum>();
            var third = second.CreateShared<PerCoreSum>();

            Parallel.For(0, 64, new ParallelOptions { MaxDegreeOfParallelism = 16 }, _ =>
            {
                for (int j = 0; j < 1000; j++)
                {
                    first.Apply(1);
                    second.Apply(2);
                    third.Apply(-1);
                }
            });

            Assert.Equal(64_000, first.Value);
            Assert.Equal(128_000, second.Value);
            Assert.Equal(-64_000, third.Value);

            second.Reset(0);
            Assert.True(second.IsZero);
            Assert.Equal(64_000, first.Value);
            Assert.Equal(-64_000, third.Value);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void SumAndMaxShareTheCacheLines()
        {
            var sum = new PerCoreValue<PerCoreSum>();
            var max = sum.CreateShared<PerCoreMax>(10);
            var otherSum = max.CreateShared<PerCoreSum>();
            Assert.Equal(10, max.Value);

            int cores = Bits.PowerOf2(Environment.ProcessorCount);
            Parallel.For(0, cores, core =>
            {
                // one writer per slot of max, it is racy on purpose
                var maxSlot = new PerCoreValue<PerCoreMax>.Slot(max, core);
                for (int j = 1; j <= 1000; j++)
                {
                    sum.Apply(1);
                    maxSlot.Apply(core * 1000 + j);
                    otherSum.Apply(-2);
                }
            });

            Assert.Equal(cores * 1000, sum.Value);
            Assert.Equal(cores * 1000, max.Value);
            Assert.Equal(-2 * cores * 1000, otherSum.Value);
        }

        private static unsafe nuint[] AddressesOf<TOp>(PerCoreValue<TOp> value, int cores) where TOp : struct, IPerCoreOp
        {
            var addresses = new nuint[cores];
            for (int core = 0; core < cores; core++)
                addresses[core] = (nuint)Unsafe.AsPointer(ref value.SlotOf(core));

            return addresses;
        }
    }
}
