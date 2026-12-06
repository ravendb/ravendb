using Sparrow.Utils;
using Voron;
using Voron.Global;
using Voron.Impl;
using Voron.Impl.Paging;
using Voron.Impl.Scratch;
using Xunit;
using Tests.Infrastructure;

namespace FastTests.Voron.ScratchBuffer
{
    public class ActivelyUsedBytesTracking : NoDisposalNeeded
    {
        public ActivelyUsedBytesTracking(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Voron)]
        public unsafe void Scratch_file_is_aware_of_potentialy_active_readers()
        {
            var numberOfPages = 20;
            var handle = NativeMemory.AllocateMemory(numberOfPages * Constants.Storage.PageSize);


            using (var options = StorageEnvironmentOptions.CreateMemoryOnlyForTests())
            using (var env = new StorageEnvironment(options))
            {
                var (pager, state) = options.CreateTemporaryBufferPager("temp", 65 * 1024, encrypted: false);
                using var _ = pager;
                using (var file = new ScratchBufferFile(pager, state, 0))
                using (var tx = env.WriteTransaction())
                {
                    Assert.False(file.HasActivelyUsedBytes(2));

                    var p0 = file.Allocate(tx.LowLevelTransaction, 1, 1, 8, default);
                    var p1 = file.Allocate(tx.LowLevelTransaction, 1, 1, 9, default);
                    var p2 = file.Allocate(tx.LowLevelTransaction, 1, 1, 10, default);
                    var p3 = file.Allocate(tx.LowLevelTransaction, 1, 1, 11, default);
                    var p4 = file.Allocate(tx.LowLevelTransaction, 1, 1, 12, default);

                    file.Free(tx.LowLevelTransaction, 1, p0);
                    file.Free(tx.LowLevelTransaction, 3, p1);
                    file.Free(tx.LowLevelTransaction, 4, p2);
                    file.Free(tx.LowLevelTransaction, 7, p3);
                    file.Free(tx.LowLevelTransaction, 9, p4);

                    for (int i = 0; i <= 9; i++)
                    {
                        bool hasActivelyUsedBytes = file.HasActivelyUsedBytes(i);
                        Assert.True(hasActivelyUsedBytes, "hasActivelyUsedBytes on " + i);
                    }

                    Assert.False(file.HasActivelyUsedBytes(10));
                    Assert.False(file.HasActivelyUsedBytes(20));
                }
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void The_lowest_free_page_is_reused_first_and_the_free_end_is_trimmed()
        {
            using (var options = StorageEnvironmentOptions.CreateMemoryOnlyForTests())
            using (var env = new StorageEnvironment(options))
            {
                var (pager, state) = options.CreateTemporaryBufferPager("temp", 65 * 1024, encrypted: false);
                using var _ = pager;
                using (var file = new ScratchBufferFile(pager, state, 0))
                using (var tx = env.WriteTransaction())
                {
                    var llt = tx.LowLevelTransaction;
                    var pages = new PageFromScratchBuffer[8];
                    for (int i = 0; i < pages.Length; i++)
                        pages[i] = file.Allocate(llt, 1, 1, 100 + i, default);

                    // freed out of position order, so 1 would be reused before 0, and 2 freed later than the others
                    file.Free(llt, 0, pages[6]);
                    file.Free(llt, 0, pages[7]);
                    file.Free(llt, 0, pages[1]);
                    file.Free(llt, 0, pages[0]);
                    file.Free(llt, 100, pages[2]);

                    // a transaction may still read all of them
                    Assert.Equal(8, file.TrimFreeEnd(oldestActiveTransaction: 0));

                    // 3, 4 and 5 are allocated, so only 6 and 7 are free at the end, and 2 is the lowest but still visible
                    Assert.Equal(6, file.TrimFreeEnd(oldestActiveTransaction: 50));
                    Assert.Equal(0, Reuse(file, llt));
                    Assert.Equal(6, file.TrimFreeEnd(oldestActiveTransaction: 50));
                    Assert.Equal(1, Reuse(file, llt));

                    // 6 and 7 are gone and 2 is not reusable yet, so new pages come from the end, which is 6 again
                    Assert.False(file.TryGettingFromAllocatedBuffer(llt, 1, 1, 200, default, out PageFromScratchBuffer _));
                    Assert.Equal(6, file.Allocate(llt, 1, 1, 201, default).PositionInScratchBuffer);
                }
            }
        }

        private static long Reuse(ScratchBufferFile file, LowLevelTransaction llt)
        {
            Assert.True(file.TryGettingFromAllocatedBuffer(llt, 1, 1, 200, default, out var page));
            return page.PositionInScratchBuffer;
        }
    }
}
