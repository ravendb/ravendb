using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using Tests.Infrastructure;
using Voron;
using Voron.Data.Fixed;
using Voron.Exceptions;
using Voron.Impl;
using Xunit;

namespace FastTests.Voron.FixedSize
{
    public unsafe class UnbalancedTrees(ITestOutputHelper output) : StorageTest(output)
    {
        // a leaf holds 8 entries with values of 1,000 bytes, so a few adds split it
        private const ushort ValueSize = 1_000;
        private const long FirstKey = 1_000_000;

        // trees written before RavenDB-27533 were seen with leaves 20 levels below the root
        private const int DeepLeafLevel = 20;

        [RavenFact(RavenTestCategory.Voron)]
        public void LeafFarBelowTheOtherLeavesCanBeReadWrittenAndIterated()
        {
            Slice.From(Allocator, "etags", out Slice treeName);
            var model = new SortedSet<long>();

            using (var tx = Env.WriteTransaction())
            {
                BuildTreeWithDeepLeftmostLeaf(tx, tx.FixedTreeFor(treeName, ValueSize), model);
                tx.Commit();
            }

            using (var tx = Env.ReadTransaction())
            {
                var fst = tx.FixedTreeFor(treeName, ValueSize);
                fst.ValidateTree_Forced();
                Assert.Equal(DeepLeafLevel, LeftmostLeaf(fst, out _));
                Assert.True(fst.Contains(model.Min));
                AssertValue(fst, model.Min, model.Min);
                AssertTree(tx, treeName, model);
            }

            using (var tx = Env.WriteTransaction())
            {
                var fst = tx.FixedTreeFor(treeName, ValueSize);
                fst.Add(model.Min, ValueFor(-model.Min));
                AssertValue(fst, model.Min, -model.Min);

                // emptying the deepest leaf removes it and collapses its parent, all on the deep path
                while (LeftmostLeaf(fst, out _) == DeepLeafLevel)
                {
                    long key = model.Min;
                    Assert.Equal(1, fst.Delete(key).NumberOfEntriesDeleted);
                    model.Remove(key);
                    Assert.False(fst.Contains(key));
                }

                Assert.Equal(DeepLeafLevel - 1, LeftmostLeaf(fst, out _));
                fst.ValidateTree_Forced();
                AssertTree(tx, treeName, model);
                tx.Commit();
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void BranchThatPointsBackToTheRootIsReportedAsCorrupted()
        {
            Slice.From(Allocator, "etags", out Slice treeName);
            var model = new SortedSet<long>();

            using (var tx = Env.WriteTransaction())
            {
                var fst = tx.FixedTreeFor(treeName, ValueSize);
                for (long key = FirstKey; key < FirstKey + 64; key++)
                    Add(fst, model, key);

                long rootPage = RootPage(fst);
                tx.LowLevelTransaction.ModifyPage(rootPage);
                fst.GetReadOnlyPage(rootPage).GetEntry(0)->PageNumber = rootPage;

                var e = Assert.Throws<InvalidFixedSizeTree>(() => fst.Contains(FirstKey));
                Assert.Contains($"page {rootPage}", e.Message);

                using (var it = fst.Iterate())
                    Assert.Throws<InvalidFixedSizeTree>(() => it.Seek(FirstKey));
            }
        }

        /// <summary>
        /// Before RavenDB-27533 a branch that collapsed into its parent left its leaf next to branches, and every later root split pushed
        /// the subtree on the left of that leaf one level further down. A leaf that owes a level is wrapped in a branch on its next split,
        /// which pushes it down the same way, so marking the leftmost leaf again and again builds that shape.
        /// </summary>
        private static void BuildTreeWithDeepLeftmostLeaf(Transaction tx, FixedSizeTree fst, SortedSet<long> model)
        {
            for (long key = FirstKey; key < FirstKey + 64; key++)
                Add(fst, model, key);

            long next = FirstKey - 1;
            int level = LeftmostLeaf(fst, out long leaf);
            Assert.Equal(1, level);

            while (level < DeepLeafLevel)
            {
                ((FixedSizeTreePageHeader*)tx.LowLevelTransaction.ModifyPage(leaf).Pointer)->CollapsedLevels = 1;

                // a key below all others goes to the leftmost leaf, so it splits within a few adds
                int levelBefore = level;
                while (level == levelBefore)
                {
                    Add(fst, model, next--);
                    level = LeftmostLeaf(fst, out leaf);
                }

                Assert.Equal(levelBefore + 1, level);
            }

            Assert.Equal(1, LeafLevelOf(fst, model.Max));
        }

        // each check opens the tree again, so its path and the path of its iterator start from the inline capacity
        private static void AssertTree(Transaction tx, Slice treeName, SortedSet<long> model)
        {
            var fst = tx.FixedTreeFor(treeName, ValueSize);
            Assert.Equal(model.Count, fst.NumberOfEntries);
            Assert.True(fst.TryGetFirstKey(out long first));
            Assert.Equal(model.Min, first);
            Assert.True(fst.TryGetLastKey(out long last));
            Assert.Equal(model.Max, last);

            fst = tx.FixedTreeFor(treeName, ValueSize);
            Assert.Equal(model.Count - 1, fst.GetNumberOfEntriesAfter(model.Min, out _, Stopwatch.StartNew(), EstimationAccuracy.Exact));

            fst = tx.FixedTreeFor(treeName, ValueSize);
            using (var it = fst.Iterate())
            {
                var forward = new List<long>();
                Assert.True(it.Seek(long.MinValue));
                do
                {
                    forward.Add(it.CurrentKey);
                } while (it.MoveNext());

                Assert.Equal(model.ToList(), forward);

                Assert.True(it.Seek(long.MinValue));
                Assert.True(it.Skip(model.Count - 1));
                Assert.Equal(model.Max, it.CurrentKey);
            }

            fst = tx.FixedTreeFor(treeName, ValueSize);
            using (var it = fst.Iterate())
            {
                var backward = new List<long>();
                Assert.True(it.SeekToLast());
                do
                {
                    backward.Add(it.CurrentKey);
                } while (it.MovePrev());

                Assert.Equal(model.Reverse().ToList(), backward);
            }

            fst = tx.FixedTreeFor(treeName, ValueSize);
            using (var it = fst.Iterate())
            {
                Assert.True(it.SeekToLast());
                Assert.True(it.Skip(-(model.Count - 1)));
                Assert.Equal(model.Min, it.CurrentKey);
            }
        }

        private static void AssertValue(FixedSizeTree fst, long key, long expected)
        {
            using (fst.Read(key, out Slice value))
            {
                Assert.Equal(ValueSize, value.Size);
                Assert.Equal(expected, *(long*)value.Content.Ptr);
            }
        }

        private static void Add(FixedSizeTree fst, SortedSet<long> model, long key)
        {
            fst.Add(key, ValueFor(key));
            model.Add(key);
        }

        private static byte[] ValueFor(long marker)
        {
            var value = new byte[ValueSize];
            BitConverter.TryWriteBytes(value, marker);
            return value;
        }

        private static long RootPage(FixedSizeTree fst)
        {
            return ((FixedSizeTreeHeader.Large*)fst.Parent.DirectRead(fst.Name))->RootPageNumber;
        }

        private static int LeftmostLeaf(FixedSizeTree fst, out long leaf)
        {
            leaf = RootPage(fst);
            int level = 0;
            for (var page = fst.GetReadOnlyPage(leaf); page.IsBranch; page = fst.GetReadOnlyPage(leaf), level++)
                leaf = page.GetEntry(0)->PageNumber;

            return level;
        }

        private static int LeafLevelOf(FixedSizeTree fst, long key)
        {
            var page = fst.GetReadOnlyPage(RootPage(fst));
            int level = 0;
            for (; page.IsBranch; level++)
            {
                int position = page.NumberOfEntries - 1;
                while (position > 0 && page.GetKey(position) > key)
                    position--;

                page = fst.GetReadOnlyPage(page.GetEntry(position)->PageNumber);
            }

            return level;
        }
    }
}
