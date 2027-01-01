using System;
using Tests.Infrastructure;
using Voron;
using Voron.Data.Fixed;
using Xunit;

namespace FastTests.Voron.FixedSize
{
    public class LeafPageNumber(ITestOutputHelper output) : StorageTest(output)
    {
        [RavenFact(RavenTestCategory.Voron)]
        public void TheLeafPageNumberIsTheLeafThatHoldsTheKey()
        {
            Slice.From(Allocator, "etags", out Slice treeId);
            using (var tx = Env.WriteTransaction())
            {
                var fst = tx.FixedTreeFor(treeId, valSize: 8);
                for (long i = 1; i <= 100_000; i++)
                    fst.Add(i * 3, new byte[8]);
                tx.Commit();
            }

            using (var tx = Env.ReadTransaction())
            {
                var fst = tx.FixedTreeFor(treeId, valSize: 8);
                Assert.True(fst.Depth >= 2);
                var random = new Random(1);
                for (var i = 0; i < 1_000; i++)
                {
                    var key = 3 * random.NextInt64(1, 100_001);
                    Assert.Equal(FixedSizeTree.LeafLookup.NotRead, fst.LookupLeaf(key, out var pageNumber, out var nextLeafFirstKey));
                    Assert.True(key < nextLeafFirstKey);
                    var page = fst.GetReadOnlyPage(pageNumber);
                    Assert.True(page.IsLeaf);
                    var found = false;
                    for (var entry = 0; entry < page.NumberOfEntries && found == false; entry++)
                        found = page.GetKey(entry) == key;
                    Assert.True(found, $"key {key} is not in leaf page {pageNumber}");
                }
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void ASinglePageTreeHasNoLeafToRead()
        {
            Slice.From(Allocator, "small", out Slice treeId);
            using (var tx = Env.WriteTransaction())
            {
                var fst = tx.FixedTreeFor(treeId, valSize: 8);
                for (long i = 1; i <= 10; i++)
                    fst.Add(i, new byte[8]);
                Assert.Equal(FixedSizeTree.LeafLookup.InParent, fst.LookupLeaf(5, out _, out _));

                for (long i = 11; i <= 200; i++)
                    fst.Add(i, new byte[8]);
                Assert.Equal(FixedSizeTree.LeafLookup.Root, fst.LookupLeaf(5, out _, out _));
                tx.Commit();
            }
        }
    }
}
