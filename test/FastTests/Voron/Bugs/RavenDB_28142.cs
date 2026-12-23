using System;
using System.Collections.Generic;
using System.Linq;
using Tests.Infrastructure;
using Voron;
using Voron.Data.BTrees;
using Voron.Data.Tables;
using Raven.Server.Storage.Schema.Updates.Documents;
using Sparrow.Server;
using Voron.Impl;
using Xunit;

namespace FastTests.Voron.Bugs;

public unsafe class RavenDB_28142(ITestOutputHelper output) : StorageTest(output)
{
    private const string TreeName = "entries";

    [RavenTheory(RavenTestCategory.Voron)]
    [InlineData(false)]
    [InlineData(true)]
    public void DeletesInKeyOrderInTheMiddleRebalanceRarely(bool reverse)
    {
        const int count = 5_000;
        CreateTwoLevelTree(count);

        using (var tx = Env.WriteTransaction())
        {
            var tree = tx.ReadTree(TreeName);

            int rebalances = 0, deletes = 0;
            var before = RootSnapshot(tree);
            for (int i = count / 5; i < count * 4 / 5; i++, deletes++)
            {
                tree.Delete(Key(reverse ? count - 1 - i : i, 10));

                var after = RootSnapshot(tree);
                if (after != before)
                    rebalances++;
                before = after;
            }

            // moving a single key from a full sibling rebalances on about 2 of every 3 deletes (in reverse order here, ~2,000)
            Assert.True(rebalances < deletes / 20, $"{rebalances} rebalances for {deletes} deletes in key order");

            tx.Commit();
        }
    }

    [RavenTheory(RavenTestCategory.Voron)]
    [InlineData(false)]
    [InlineData(true)]
    public void DeletesInKeyOrderAtTheEdgesRebalanceOnlyWhenTheLeafIsEmpty(bool reverse)
    {
        const int count = 5_000;
        CreateTwoLevelTree(count);

        using (var tx = Env.WriteTransaction())
        {
            var tree = tx.ReadTree(TreeName);

            var before = RootSnapshot(tree);
            for (int i = 0; i < count / 2; i++)
            {
                tree.Delete(Key(reverse ? count - 1 - i : i, 10));

                // the root changes only when the edge leaf is emptied and removed, no separator moves
                var after = RootSnapshot(tree);
                if (after != before)
                    Assert.Equal(before.Entries - 1, after.Entries);
                before = after;
            }

            tx.Commit();
        }
    }

    [RavenFact(RavenTestCategory.Voron)]
    public void TwoLeavesAreMerged()
    {
        var value = new byte[64];

        using (var tx = Env.WriteTransaction())
        {
            var tree = tx.CreateTree(TreeName);

            // in random order the leaf splits in the middle, so both leaves are about half full
            var added = new List<int>();
            foreach (var i in Enumerable.Range(0, 1_000).OrderBy(i => (i * 7919) % 1_000))
            {
                tree.Add(Key(i, 10), value);
                added.Add(i);
                if (tree.State.Header.LeafPages == 2)
                    break;
            }

            // both leaves are edges, they still merge once they fit in one page
            foreach (var i in added.Where(i => i % 10 != 0))
                tree.Delete(Key(i, 10));

            Assert.Equal(1, tree.State.Header.LeafPages);
            Assert.Equal(1, tree.State.Header.Depth);
        }
    }

    [RavenFact(RavenTestCategory.Voron)]
    public void RebalanceEvensOutThePageAndItsSibling()
    {
        CreateTwoLevelTree(1_000);

        using (var tx = Env.WriteTransaction())
        {
            var tree = tx.ReadTree(TreeName);

            var root = tree.GetReadOnlyTreePage(tree.State.Header.RootPageNumber);
            var leftPageNumber = root.GetNode(0)->PageNumber;
            var rightPageNumber = root.GetNode(1)->PageNumber;
            var keysInLeft = tree.GetReadOnlyTreePage(leftPageNumber).NumberOfEntries;
            var keysInRight = tree.GetReadOnlyTreePage(rightPageNumber).NumberOfEntries;

            // drain the second leaf (not an edge) until it is rebalanced, it then takes nodes from the first leaf and its separator changes
            var separator = SeparatorOf(tree, 1);
            int deleted = 0;
            while (SeparatorOf(tree, 1) == separator)
            {
                tree.Delete(Key(keysInLeft + deleted, 10));
                deleted++;
            }

            var left = tree.GetReadOnlyTreePage(leftPageNumber);
            var right = tree.GetReadOnlyTreePage(rightPageNumber);
            Assert.Equal(keysInLeft + keysInRight - deleted, left.NumberOfEntries + right.NumberOfEntries);

            var nodeSize = left.CalcSizeUsed() / left.NumberOfEntries;
            Assert.True(Math.Abs(left.CalcSizeUsed() - right.CalcSizeUsed()) <= nodeSize,
                $"left: {left.NumberOfEntries} keys ({left.CalcSizeUsed()} bytes), right: {right.NumberOfEntries} keys ({right.CalcSizeUsed()} bytes)");
            Assert.True(right.UseMoreSizeThan(tx.LowLevelTransaction.DataPager.PageMinSpace));
        }
    }

    [RavenTheory(RavenTestCategory.Voron)]
    // a 2 KB key with a 4 KB value stays inline (only the value size sends it to an overflow page): the 6 KB node does not fit next
    // to the 2.6 KB left in the first leaf, and the two leaves do not fit in one page, so the first leaf is left below the minimum
    [InlineData(4_000, 10, 2)]
    // moving the 4.8 KB node would leave 0.3 KB in the second leaf, below the minimum, so the two leaves are merged instead
    [InlineData(2_800, 300, 1)]
    public void RebalanceNextToABigNodeOfTheSibling(int bigValueSize, int lastValueSize, int expectedLeaves)
    {
        var model = new SortedDictionary<long, (int KeySize, int ValueSize)>();

        using (var tx = Env.WriteTransaction())
        {
            var tree = tx.CreateTree(TreeName);
            for (int i = 0; i < 30; i++)
                Add(tree, i, keySize: 10, valueSize: 100);

            // the big node is the first one of the second leaf
            Add(tree, 30, keySize: 2_000, valueSize: bigValueSize);
            Add(tree, 31, keySize: 10, valueSize: lastValueSize);
            Assert.Equal(2, tree.State.Header.LeafPages);

            for (int i = 0; i < 12; i++)
            {
                tree.Delete(Key(i, model[i].KeySize));
                model.Remove(i);
            }

            Assert.Equal(expectedLeaves, tree.State.Header.LeafPages);
            tx.Commit();
        }

        AssertTree(model);

        void Add(Tree tree, long id, int keySize, int valueSize)
        {
            model[id] = (keySize, valueSize);
            tree.Add(Key(id, keySize), Value(id, valueSize));
        }
    }

    // An older version created some global index trees (Docs, CounterGroupKeys and five more) with CreateTree(name), so their first
    // page is outside the global page allocator. Splits keep that page on the left edge: the root, then the first leaf.
    [RavenTheory(RavenTestCategory.Voron)]
    [InlineData(10, 1)]
    [InlineData(5_000, 2)]
    [InlineData(150_000, 3)]
    public void SchemaUpgradeMovesTheFirstPageOfALegacyTreeIntoTheAllocator(int count, int depth)
    {
        var legacyPage = CreateLegacyGlobalIndexTree(count);

        using (var tx = Env.WriteTransaction())
        {
            var tree = tx.ReadTree(Name(TreeName), isIndexTree: true, newPageAllocator: GlobalAllocator(tx));
            From72003.MoveLeftEdgePagesIntoAllocator(tree, GlobalAllocator(tx));

            Assert.Equal(depth, tree.State.Header.Depth);
            Assert.NotEqual(legacyPage, FirstLeaf(tree));
            AssertLeftEdgeInAllocator(tree, GlobalAllocator(tx));

            tx.Commit();
        }

        // deletes in key order drain the first leaf, and every freed page goes back to the allocator
        using (var tx = Env.WriteTransaction())
        {
            var tree = tx.ReadTree(Name(TreeName), isIndexTree: true, newPageAllocator: GlobalAllocator(tx));
            for (var i = 0; i < count; i++)
                tree.Delete(Key(i, 10));

            Assert.Equal(0, tree.State.Header.NumberOfEntries);
            tx.Commit();
        }
    }

    [RavenFact(RavenTestCategory.Voron)]
    public void DrainingTheFirstLeafOfALegacyGlobalIndexTreeWithoutTheRepairThrows()
    {
        const int count = 5_000;
        CreateLegacyGlobalIndexTree(count);

        using (var tx = Env.WriteTransaction())
        {
            var tree = tx.ReadTree(Name(TreeName), isIndexTree: true, newPageAllocator: GlobalAllocator(tx));
            var e = Assert.Throws<InvalidOperationException>(() =>
            {
                for (var i = 0; i < count; i++)
                    tree.Delete(Key(i, 10));
            });
            Assert.Contains("allocation section", e.Message);
        }
    }

    [RavenFact(RavenTestCategory.Voron)]
    public void SchemaUpgradeLeavesATreeWithAllItsPagesInTheAllocatorAsItIs()
    {
        const int count = 5_000;
        long root, firstLeaf;

        using (var tx = Env.WriteTransaction())
        {
            var tree = TableSchema.CreateGlobalIndexTree(tx, Name(TreeName));
            for (var i = 0; i < count; i++)
                tree.Add(Key(i, 10), Value(i, 64));

            root = tree.State.Header.RootPageNumber;
            firstLeaf = FirstLeaf(tree);
            AssertLeftEdgeInAllocator(tree, GlobalAllocator(tx));
            tx.Commit();
        }

        using (var tx = Env.WriteTransaction())
        {
            var tree = tx.ReadTree(Name(TreeName), isIndexTree: true, newPageAllocator: GlobalAllocator(tx));
            From72003.MoveLeftEdgePagesIntoAllocator(tree, GlobalAllocator(tx));
            Assert.Equal(root, tree.State.Header.RootPageNumber);
            Assert.Equal(firstLeaf, FirstLeaf(tree));
        }
    }

    // returns the first page of the tree, which is outside the allocator
    private long CreateLegacyGlobalIndexTree(int count)
    {
        long firstPage;
        using (var tx = Env.WriteTransaction())
        {
            firstPage = tx.CreateTree(TreeName).State.Header.RootPageNumber; // what an older version did
            tx.Commit();
        }

        // the table adds the entries with the global page allocator
        using (var tx = Env.WriteTransaction())
        {
            var tree = tx.ReadTree(Name(TreeName), isIndexTree: true, newPageAllocator: GlobalAllocator(tx));
            for (var i = 0; i < count; i++)
                tree.Add(Key(i, 10), Value(i, 64));

            var allocator = GlobalAllocator(tx);
            Assert.Equal(firstPage, FirstLeaf(tree));
            Assert.False(allocator.IsInSection(firstPage));
            tx.Commit();
        }

        return firstPage;
    }

    private static NewPageAllocator GlobalAllocator(Transaction tx)
    {
        var allocator = new NewPageAllocator(tx.LowLevelTransaction, tx.LowLevelTransaction.RootObjects);
        allocator.Create();
        return allocator;
    }

    private static void AssertLeftEdgeInAllocator(Tree tree, NewPageAllocator allocator)
    {
        Assert.True(IsLeftEdgeInAllocator(tree, allocator), "a page on the left edge is outside the allocator");
    }

    // whether the allocator holds every page from the root down to the first leaf
    public static bool IsLeftEdgeInAllocator(Tree tree, NewPageAllocator allocator)
    {
        var pageNumber = tree.State.Header.RootPageNumber;
        while (true)
        {
            if (allocator.IsInSection(pageNumber) == false)
                return false;

            var page = tree.GetReadOnlyTreePage(pageNumber);
            if (page.IsLeaf)
                return true;

            pageNumber = page.GetNode(0)->PageNumber;
        }
    }

    private static long FirstLeaf(Tree tree)
    {
        var page = tree.GetReadOnlyTreePage(tree.State.Header.RootPageNumber);
        while (page.IsLeaf == false)
            page = tree.GetReadOnlyTreePage(page.GetNode(0)->PageNumber);
        return page.PageNumber;
    }

    private Slice Name(string name)
    {
        Slice.From(Allocator, name, ByteStringType.Immutable, out Slice slice);
        return slice;
    }

    private void CreateTwoLevelTree(int count)
    {
        var value = new byte[64];

        using (var tx = Env.WriteTransaction())
        {
            var tree = tx.CreateTree(TreeName);
            for (int i = 0; i < count; i++)
                tree.Add(Key(i, 10), value);

            Assert.Equal(2, tree.State.Header.Depth);
            tx.Commit();
        }
    }

    public enum DeleteOrder
    {
        KeyOrder,
        ReverseKeyOrder,
        Random,
        RangesInTheMiddle
    }

    [RavenTheory(RavenTestCategory.Voron)]
    [InlineData(DeleteOrder.KeyOrder, 1)]
    [InlineData(DeleteOrder.ReverseKeyOrder, 2)]
    [InlineData(DeleteOrder.Random, 3)]
    [InlineData(DeleteOrder.RangesInTheMiddle, 4)]
    public void DeletesKeepTheTreeConsistent(DeleteOrder order, int seed)
    {
        var random = new Random(seed);
        var model = new SortedDictionary<long, (int KeySize, int ValueSize)>();

        // keys up to 1 KB give branch pages of a few dozen entries, so the tree has branch levels that are rebalanced too,
        // values up to 6 KB include overflow values
        const int count = 6_000;
        var ids = Enumerable.Range(0, count).Select(i => (long)i).OrderBy(_ => random.Next()).ToArray();

        using (var tx = Env.WriteTransaction())
        {
            var tree = tx.CreateTree(TreeName);
            foreach (var id in ids)
            {
                var keySize = random.Next(10) == 0 ? random.Next(200, 1024) : random.Next(12, 64);
                var valueSize = random.Next(50) == 0 ? random.Next(2_000, 6_000) : random.Next(0, 200);
                model[id] = (keySize, valueSize);
                tree.Add(Key(id, keySize), Value(id, valueSize));
            }

            Assert.True(tree.State.Header.Depth >= 3, $"depth: {tree.State.Header.Depth}");
            tx.Commit();
        }

        AssertTree(model);

        var toDelete = order switch
        {
            DeleteOrder.KeyOrder => model.Keys.ToArray(),
            DeleteOrder.ReverseKeyOrder => model.Keys.Reverse().ToArray(),
            DeleteOrder.Random => model.Keys.OrderBy(_ => random.Next()).ToArray(),
            DeleteOrder.RangesInTheMiddle => Ranges(),
            _ => throw new ArgumentOutOfRangeException(nameof(order))
        };

        const int deletesPerTransaction = 500;
        for (int start = 0; start < toDelete.Length; start += deletesPerTransaction)
        {
            using (var tx = Env.WriteTransaction())
            {
                var tree = tx.ReadTree(TreeName);
                foreach (var id in toDelete.Skip(start).Take(deletesPerTransaction))
                {
                    tree.Delete(Key(id, model[id].KeySize));
                    model.Remove(id);
                }

                tx.Commit();
            }

            AssertTree(model);

            if (order == DeleteOrder.RangesInTheMiddle)
            {
                // add some of the range back, the pages around it then split again
                using (var tx = Env.WriteTransaction())
                {
                    var tree = tx.ReadTree(TreeName);
                    foreach (var id in toDelete.Skip(start).Take(deletesPerTransaction / 4))
                    {
                        var sizes = (KeySize: random.Next(12, 64), ValueSize: random.Next(0, 200));
                        model[id] = sizes;
                        tree.Add(Key(id, sizes.KeySize), Value(id, sizes.ValueSize));
                    }

                    tx.Commit();
                }

                AssertTree(model);
            }
        }

        long[] Ranges()
        {
            var keys = model.Keys.ToArray();
            var ranges = new List<long>();
            for (int i = 0; i < 6; i++)
            {
                var from = random.Next(keys.Length - 800);
                ranges.AddRange(keys.Skip(from).Take(random.Next(200, 800)));
            }

            return ranges.Distinct().ToArray();
        }
    }

    private void AssertTree(SortedDictionary<long, (int KeySize, int ValueSize)> model)
    {
        using (var tx = Env.ReadTransaction())
        {
            var tree = tx.ReadTree(TreeName);
            Assert.Equal(model.Count, tree.State.Header.NumberOfEntries);

            tree.ValidateTree_Forced(tree.State.Header.RootPageNumber);
            AssertSeparators(tree, tree.GetReadOnlyTreePage(tree.State.Header.RootPageNumber), lowerBound: null, upperBound: null);

            using (var it = tree.Iterate(prefetch: false))
            using (var expected = model.GetEnumerator())
            {
                if (it.Seek(Slices.BeforeAllKeys))
                {
                    do
                    {
                        Assert.True(expected.MoveNext());
                        Assert.Equal(KeyString(expected.Current.Key, expected.Current.Value.KeySize), it.CurrentKey.ToString());

                        var reader = it.CreateReaderForCurrent();
                        Assert.Equal(expected.Current.Value.ValueSize, reader.Length);
                        if (reader.Length > 0)
                            Assert.Equal((byte)expected.Current.Key, reader.Base[reader.Length - 1]);
                    } while (it.MoveNext());
                }

                Assert.False(expected.MoveNext());
            }
        }
    }

    // every key under a branch node is at least its separator, and below the separator of the next node
    private static void AssertSeparators(Tree tree, TreePage page, string lowerBound, string upperBound)
    {
        if (page.IsLeaf)
        {
            if (page.NumberOfEntries == 0)
                return;

            var first = NodeKey(page, 0);
            var last = NodeKey(page, page.NumberOfEntries - 1);
            Assert.True(lowerBound == null || string.CompareOrdinal(first, lowerBound) >= 0, $"leaf {page.PageNumber}: '{first}' is below its separator '{lowerBound}'");
            Assert.True(upperBound == null || string.CompareOrdinal(last, upperBound) < 0, $"leaf {page.PageNumber}: '{last}' is not below the next separator '{upperBound}'");
            return;
        }

        for (int i = 0; i < page.NumberOfEntries; i++)
        {
            var childLowerBound = i == 0 ? lowerBound : NodeKey(page, i);
            var childUpperBound = i == page.NumberOfEntries - 1 ? upperBound : NodeKey(page, i + 1);
            Assert.True(i == 0 || lowerBound == null || string.CompareOrdinal(childLowerBound, lowerBound) >= 0);

            AssertSeparators(tree, tree.GetReadOnlyTreePage(page.GetNode(i)->PageNumber), childLowerBound, childUpperBound);
        }
    }

    private static string NodeKey(TreePage page, int index)
    {
        var node = page.GetNode(index);
        return new string(new ReadOnlySpan<byte>((byte*)node + global::Voron.Global.Constants.Tree.NodeHeaderSize, node->KeySize).ToArray().Select(b => (char)b).ToArray());
    }

    private static (int Entries, string Separators) RootSnapshot(Tree tree)
    {
        var root = tree.GetReadOnlyTreePage(tree.State.Header.RootPageNumber);
        var separators = Enumerable.Range(1, Math.Max(0, root.NumberOfEntries - 1)).Select(i => NodeKey(root, i));
        return (root.NumberOfEntries, string.Join("|", separators));
    }

    private static string SeparatorOf(Tree tree, int index) => NodeKey(tree.GetReadOnlyTreePage(tree.State.Header.RootPageNumber), index);

    private Slice Key(long id, int size)
    {
        Slice.From(Allocator, KeyString(id, size), out Slice key);
        return key;
    }

    private static string KeyString(long id, int size) => $"k/{id:D8}/".PadRight(Math.Max(size, 11), 'x');

    private static byte[] Value(long id, int size)
    {
        var value = new byte[size];
        if (size > 0)
            value[^1] = (byte)id;
        return value;
    }
}
