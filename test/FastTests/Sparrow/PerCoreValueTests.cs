using System;
using System.Runtime.CompilerServices;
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
            PerCoreValue<PerCoreSum> v0, v1, v2, v3, v4, v5, v6, v7;
            (v0, v1, v2, v3, v4, v5, v6, v7) = PerCoreValue<PerCoreSum>.CreateShared();
            PerCoreValue<PerCoreSum>[] shared = [v0, v1, v2, v3, v4, v5, v6, v7];
            Assert.Equal(PerCoreValue<PerCoreSum>.SlotsPerCacheLine, shared.Length);

            // the first value at the start of the aligned line of each core, the others a slot further each
            int cores = Bits.PowerOf2(Environment.ProcessorCount);
            nuint[] lines = AddressesOf(v0, cores);
            foreach (nuint line in lines)
                Assert.Equal((nuint)0, line % 64);

            for (int i = 1; i < shared.Length; i++)
            {
                nuint[] slots = AddressesOf(shared[i], cores);
                for (int core = 0; core < cores; core++)
                    Assert.Equal(lines[core] + (nuint)(i * sizeof(long)), slots[core]);
            }
        }

        [RavenFact(RavenTestCategory.Core)]
        public void DeconstructingTwiceGivesTheSameValues()
        {
            PerCoreValue<PerCoreSum>.Shared shared = PerCoreValue<PerCoreSum>.CreateShared();

            // created on deconstruction, the second one would put two values in one slot
            PerCoreValue<PerCoreSum> first, second, again, secondAgain, third;
            (first, second) = shared;
            (again, secondAgain, third) = shared;

            Assert.Same(first, again);
            Assert.Same(second, secondAgain);
            Assert.NotSame(second, third);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void ValuesThatShareTheCacheLinesAreIndependent()
        {
            PerCoreValue<PerCoreSum> first, second, third;
            (first, second, third) = PerCoreValue<PerCoreSum>.CreateShared();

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

        private static unsafe nuint[] AddressesOf<TOp>(PerCoreValue<TOp> value, int cores) where TOp : struct, IPerCoreOp
        {
            var addresses = new nuint[cores];
            for (int core = 0; core < cores; core++)
                addresses[core] = (nuint)Unsafe.AsPointer(ref value.SlotOf(core));

            return addresses;
        }
    }
}
