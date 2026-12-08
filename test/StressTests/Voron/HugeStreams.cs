using FastTests.Voron;
using SlowTests.Client.Attachments;
using Tests.Infrastructure;
using Voron;
using Voron.Data.BTrees;
using Xunit;

namespace StressTests.Voron
{
    public class HugeStreams : StorageTest
    {
        public HugeStreams(ITestOutputHelper output) : base(output)
        {
        }

        [NightlyBuildMultiplatformTheory(RavenArchitecture.AllX64)]
        [InlineData(256L * 1024 * 1024, false)]
        [InlineData(4L * 1024 * 1024 * 1024, true)]
        public unsafe void StreamSizeMatchesStreamInfoOnBothSidesOfTheChunkLimit(long size, bool aboveChunkLimit)
        {
            RequireFileBasedPager();

            using (var tx = Env.WriteTransaction())
            {
                tx.CreateTree("Files").AddStream("stream", new BigDummyStream(size));
                tx.Commit();
            }

            using (var tx = Env.ReadTransaction())
            using (Slice.From(tx.Allocator, "stream", out Slice key))
            {
                Tree tree = tx.ReadTree("Files");

                Assert.Equal(aboveChunkLimit, tree.GetStreamChunksTree(key).NumberOfEntries > Tree.MaxNumberOfChunksToSumForStreamSize);
                Assert.Equal(size, tree.GetStreamInfo(key, writable: false)->TotalSize);
                Assert.Equal(size, tree.GetStreamSize(key));
            }
        }
    }
}
