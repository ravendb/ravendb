using System;
using System.Collections.Generic;
using System.Linq;
using Tests.Infrastructure;
using Voron;
using Xunit;

namespace FastTests.Voron.FixedSize
{
    public class CountRange(ITestOutputHelper output) : StorageTest(output)
    {
        [RavenTheory(RavenTestCategory.Voron)]
        [InlineData(50)] // embedded
        [InlineData(500)] // the root is the leaf
        [InlineData(50_000)] // branches and leaves
        public void CountsTheLiveKeysInTheRange(int numberOfKeys)
        {
            var random = new Random(numberOfKeys);
            var reference = new SortedSet<long>();
            Slice.From(Allocator, "keys", out Slice treeId);

            using (var tx = Env.WriteTransaction())
            {
                var fst = tx.FixedTreeFor(treeId, valSize: 0);
                while (reference.Count < numberOfKeys)
                {
                    long key = random.Next(1, numberOfKeys * 4);
                    if (reference.Add(key))
                        fst.Add(key);
                }

                // deletes leave tombstones in the leaves
                foreach (long key in reference.Where(_ => random.Next(4) == 0).ToList())
                {
                    Assert.True(fst.Delete(key));
                    reference.Remove(key);
                }

                for (int i = 0; i < 500; i++)
                {
                    long from = random.Next(0, numberOfKeys * 4 + 2);
                    long to = from + random.Next(0, numberOfKeys * 2);
                    Assert.Equal(reference.GetViewBetween(from, to).Count, fst.CountRange(from, to));
                }

                Assert.Equal(reference.Count, fst.CountRange(long.MinValue, long.MaxValue));
                Assert.Equal(0, fst.CountRange(10, 9));
                tx.Commit();
            }
        }
    }
}
