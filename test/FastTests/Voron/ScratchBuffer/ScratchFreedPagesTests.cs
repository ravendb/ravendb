using System;
using System.Linq;
using Tests.Infrastructure;
using Voron;
using Voron.Global;
using Voron.Impl.Scratch;
using Xunit;

namespace FastTests.Voron.ScratchBuffer
{
    public class ScratchFreedPagesTests : StorageTest
    {
        private ScratchMemoryBudget _budget;

        public ScratchFreedPagesTests(ITestOutputHelper output) : base(output)
        {
        }

        protected override void Configure(StorageEnvironmentOptions options)
        {
            options.ManualFlushing = true;
            options.ScratchMemoryBudget = _budget;
            base.Configure(options);
        }

        // A scratch copy that a transaction took and frees again may be taken by its next allocation, so its page number is
        // overwritten on the free: a read of it after the free fails instead of freeing the wrong pages.
        [RavenMultiplatformTheory(RavenTestCategory.Voron, RavenArchitecture.AllX64)]
        [InlineData(true)]
        [InlineData(false)]
        public void Freeing_an_overflow_value_reads_nothing_from_its_freed_scratch_copy(bool inMemory)
        {
            _budget = new ScratchMemoryBudget(limit: inMemory ? 256 * Constants.Size.Megabyte : 0);
            RequireFileBasedPager();

            using (var tx = Env.WriteTransaction())
            {
                var tree = tx.CreateTree("t");
                tree.Add("small", new byte[100]);
                tx.Commit();
            }

            long overflowPagesBefore;
            using (var tx = Env.WriteTransaction())
            {
                var tree = tx.ReadTree("t");
                overflowPagesBefore = tree.ReadHeader().OverflowPages;

                // written and deleted in the same transaction: its overflow pages are freed at once
                tree.Add("big", new byte[3 * Constants.Storage.PageSize]);
                tree.Delete("big");

                Assert.Equal(overflowPagesBefore, tree.ReadHeader().OverflowPages);
                tx.Commit();
            }

            Assert.Equal(inMemory == false, Env.ScratchBufferPool.InfoForDebug(Env.PossibleOldestReadTransaction(null)).MemorySegments == 0);

            RestartDatabase();

            using (var tx = Env.ReadTransaction())
            {
                var tree = tx.ReadTree("t");
                Assert.Null(tree.Read("big"));
                Assert.Equal(100, tree.Read("small").Reader.Length);
                Assert.Equal(overflowPagesBefore, tree.ReadHeader().OverflowPages);
            }
        }
    }
}
