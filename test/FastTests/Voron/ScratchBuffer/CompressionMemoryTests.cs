using System;
using Tests.Infrastructure;
using Voron;
using Voron.Global;
using Voron.Impl.Paging;
using Voron.Impl.Scratch;
using Xunit;

namespace FastTests.Voron.ScratchBuffer
{
    public class CompressionMemoryTests : StorageTest
    {
        private const long Mb = Constants.Size.Megabyte;

        // not the global budget: tests that run at the same time would see each other's memory
        private readonly ScratchMemoryBudget _budget = new(limit: 256 * Mb);

        public CompressionMemoryTests(ITestOutputHelper output) : base(output)
        {
        }

        protected override void Configure(StorageEnvironmentOptions options)
        {
            options.ManualFlushing = true;
            options.CompressionMemoryBudget = _budget;
            base.Configure(options);
        }

        [RavenMultiplatformFact(RavenTestCategory.Voron, RavenArchitecture.AllX64)]
        public void Commits_take_the_compression_buffer_from_its_budget_and_give_it_back_when_disposed()
        {
            WriteValues("k", count: 50, size: 1000);
            Assert.True(_budget.Used > 0);

            StopDatabase();
            Assert.Equal(0, _budget.Used);
        }

        [RavenMultiplatformFact(RavenTestCategory.Voron, RavenArchitecture.AllX64)]
        public void Cleanup_gives_back_all_but_the_smallest_reservation()
        {
            WriteValues("k", count: 20, size: 100_000);
            Assert.True(_budget.Used > Pager.AnonymousGranularity);

            Env.Cleanup();
            Assert.Equal(Pager.AnonymousGranularity, _budget.Used);

            WriteValues("j", count: 5, size: 1000);
            AssertValues("k", count: 20, size: 100_000);
            AssertValues("j", count: 5, size: 1000);
        }

        [RavenMultiplatformFact(RavenTestCategory.Voron, RavenArchitecture.AllX64)]
        public void Without_a_budget_commits_go_through_a_temporary_file()
        {
            _budget.Limit = 0;

            WriteValues("k", count: 20, size: 100_000);
            Assert.Equal(0, _budget.Used);

            RestartDatabase();
            AssertValues("k", count: 20, size: 100_000);
        }

        [RavenMultiplatformFact(RavenTestCategory.Voron, RavenArchitecture.AllX64)]
        public void A_commit_bigger_than_the_scratch_buffer_goes_through_a_temporary_file_and_the_next_one_comes_back_to_memory()
        {
            Options.MaxScratchBufferSize = 1 * Mb;

            WriteValues("big", count: 20, size: 100_000);
            Assert.Equal(0, _budget.Used);

            WriteValues("small", count: 5, size: 1000);
            Assert.True(_budget.Used > 0);

            RestartDatabase();
            AssertValues("big", count: 20, size: 100_000);
            AssertValues("small", count: 5, size: 1000);
        }

        private void WriteValues(string prefix, int count, int size)
        {
            using (var tx = Env.WriteTransaction())
            {
                var tree = tx.CreateTree("t");
                for (int i = 0; i < count; i++)
                    tree.Add(prefix + i, Value(i, size));
                tx.Commit();
            }
        }

        private void AssertValues(string prefix, int count, int size)
        {
            using (var tx = Env.ReadTransaction())
            {
                var tree = tx.ReadTree("t");
                for (int i = 0; i < count; i++)
                    Assert.Equal(Value(i, size), tree.Read(prefix + i).Reader.AsSpan().ToArray());
            }
        }

        private static byte[] Value(int i, int size)
        {
            var value = new byte[size];
            new Random(i * 397).NextBytes(value);
            return value;
        }
    }
}
