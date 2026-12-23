using System;
using Tests.Infrastructure;
using Voron;
using Voron.Data.BTrees;
using Voron.Impl;
using Xunit;

namespace FastTests.Voron.Trees
{
    // The current key of an iterator points into the leaf page, or into the decompressed copy of a compressed leaf. A write by such a key
    // changes that memory: the removal of a node zeroes it, a defrag, a compression or a split moves the nodes, and the decompressed copy
    // is released when the leaf is modified. The tree must not read the key after that.
    public class KeysThatPointIntoTheTree(ITestOutputHelper output) : StorageTest(output)
    {
        private const int NumberOfKeys = 2_000;

        [RavenTheory(RavenTestCategory.Voron)]
        [InlineData(0, NumberOfKeys)] // the first leaf, until the tree is empty
        [InlineData(1_000, 500)] // the middle leaves, each delete can rebalance
        [InlineData(1_500, 500)] // until the last leaf is empty
        public void CanDeleteByTheCurrentKeyOfAnIterator(int start, int count)
        {
            using (var tx = Env.WriteTransaction())
            {
                var tree = tx.CreateTree("test");
                var value = new byte[100];
                for (int i = 0; i < NumberOfKeys; i++)
                    tree.Add(Key(i), value);

                using (Slice.From(tx.Allocator, Key(start), out Slice startKey))
                {
                    for (int i = 0; i < count; i++)
                    {
                        using (var it = tree.Iterate(prefetch: false))
                        {
                            Assert.True(it.Seek(startKey));
                            tree.Delete(it.CurrentKey);
                        }
                    }
                }

                tree.ValidateTree_Forced(tree.State.Header.RootPageNumber);
                Assert.Equal(NumberOfKeys - count, tree.State.Header.NumberOfEntries);
                for (int i = 0; i < NumberOfKeys; i++)
                    Assert.Equal(i < start || i >= start + count, tree.Exists(Key(i)));
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public unsafe void CanDeleteByTheKeyOfAPageNode()
        {
            using (var tx = Env.WriteTransaction())
            {
                var tree = tx.CreateTree("test");
                var value = new byte[100];
                for (int i = 0; i < NumberOfKeys; i++)
                    tree.Add(Key(i), value);

                for (int i = 0; i < NumberOfKeys; i++)
                {
                    using (Slice.From(tx.Allocator, Key(Scattered(i, NumberOfKeys)), out Slice key)) // scattered, so the deletes rebalance the middle leaves
                    {
                        var leaf = tree.FindPageFor(key, out _);
                        using (leaf.GetNodeKey(tx.LowLevelTransaction, leaf.LastSearchPosition, out Slice keyInPage))
                            tree.Delete(keyInPage);
                    }
                }

                tree.ValidateTree_Forced(tree.State.Header.RootPageNumber);
                Assert.Equal(0, tree.State.Header.NumberOfEntries);
            }
        }

        [RavenTheory(RavenTestCategory.Voron)]
        [InlineData(50)] // the page has space for the new node
        [InlineData(300)] // the pages split
        public void CanUpdateByTheCurrentKeyOfAnIterator(int newValueSize)
        {
            using (var tx = Env.WriteTransaction())
            {
                var tree = tx.CreateTree("test");
                var value = new byte[100];
                for (int i = 0; i < NumberOfKeys; i++)
                    tree.Add(Key(i), value);

                var newValue = new byte[newValueSize];
                newValue.AsSpan().Fill(1);
                for (int i = 0; i < NumberOfKeys; i++)
                {
                    using (Slice.From(tx.Allocator, Key(i), out Slice key))
                    using (var it = tree.Iterate(prefetch: false))
                    {
                        Assert.True(it.Seek(key));
                        tree.Add(it.CurrentKey, newValue);
                    }
                }

                tree.ValidateTree_Forced(tree.State.Header.RootPageNumber);
                Assert.Equal(NumberOfKeys, tree.State.Header.NumberOfEntries);
                for (int i = 0; i < NumberOfKeys; i++)
                {
                    Assert.True(tree.TryRead(Key(i), out var reader));
                    Assert.Equal(newValueSize, reader.Length);
                }
            }
        }

        [RavenTheory(RavenTestCategory.Voron)]
        [InlineData(false)]
        [InlineData(true)]
        public void CanMultiAddByTheCurrentKeyOfAnIterator(bool multiBulkAdd)
        {
            const int numberOfKeys = 500;
            const int valuesPerKey = 17;

            using (var tx = Env.WriteTransaction())
            {
                var tree = tx.CreateTree("test");
                for (int i = 0; i < numberOfKeys; i++)
                    tree.MultiAdd(Key(i), Value(0));

                // a nested page that is full is moved to a bigger node, by a delete and an add of the key
                for (int v = 1; v < valuesPerKey; v += 2)
                {
                    using (Slice.From(tx.Allocator, Value(v), out Slice value))
                    using (Slice.From(tx.Allocator, Value(v + 1), out Slice nextValue))
                    {
                        for (int i = 0; i < numberOfKeys; i++)
                        {
                            using (Slice.From(tx.Allocator, Key(i), out Slice key))
                            using (var it = tree.Iterate(prefetch: false))
                            {
                                Assert.True(it.Seek(key));
                                if (multiBulkAdd)
                                {
                                    tree.MultiBulkAdd(it.CurrentKey, [value, nextValue]);
                                }
                                else
                                {
                                    tree.MultiAdd(it.CurrentKey, value);
                                    Assert.True(it.Seek(key));
                                    tree.MultiAdd(it.CurrentKey, nextValue);
                                }
                            }
                        }
                    }
                }

                tree.ValidateTree_Forced(tree.State.Header.RootPageNumber);
                Assert.Equal(numberOfKeys, tree.State.Header.NumberOfEntries);
                for (int i = 0; i < numberOfKeys; i++)
                {
                    using (Slice.From(tx.Allocator, Key(i), out Slice key))
                        Assert.Equal(valuesPerKey, tree.MultiCount(key));
                }
            }
        }

        [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Compression)]
        public void CanDeleteByTheCurrentKeyOfAnIteratorOnCompressedLeaves()
        {
            const int numberOfKeys = 5_000;
            const int count = numberOfKeys / 2;

            using (var tx = Env.WriteTransaction())
            {
                var tree = tx.CreateTree("test", flags: TreeFlags.LeafsCompressed);
                AddCompressibleValues(tx, tree, numberOfKeys);

                // the current key is in the decompressed copy of the leaf, the deletes decompress the leaves again once the tombstones fill them
                for (int i = 0; i < count; i++)
                {
                    using (Slice.From(tx.Allocator, Key(Scattered(i, numberOfKeys)), out Slice key))
                    using (var it = tree.Iterate(prefetch: false))
                    {
                        Assert.True(it.Seek(key));
                        tree.Delete(it.CurrentKey);
                    }
                }

                for (int i = 0; i < numberOfKeys; i++)
                {
                    using (Slice.From(tx.Allocator, Key(Scattered(i, numberOfKeys)), out Slice key))
                    using (var result = tree.ReadDecompressed(key))
                        Assert.Equal(i >= count, result != null);
                }
            }
        }

        [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Compression)]
        public void CanUpdateByTheCurrentKeyOfAnIteratorOnCompressedLeaves()
        {
            const int numberOfKeys = 5_000;
            const int count = numberOfKeys / 2;
            var newValue = new byte[64];
            newValue.AsSpan().Fill(1);

            using (var tx = Env.WriteTransaction())
            {
                var tree = tx.CreateTree("test", flags: TreeFlags.LeafsCompressed);
                AddCompressibleValues(tx, tree, numberOfKeys);

                // the current key is in the decompressed copy of the leaf, the updates compress and split the leaves once they are full
                for (int i = 0; i < count; i++)
                {
                    using (Slice.From(tx.Allocator, Key(Scattered(i, numberOfKeys)), out Slice key))
                    using (var it = tree.Iterate(prefetch: false))
                    {
                        Assert.True(it.Seek(key));
                        tree.Add(it.CurrentKey, newValue);
                    }
                }

                for (int i = 0; i < numberOfKeys; i++)
                {
                    using (Slice.From(tx.Allocator, Key(Scattered(i, numberOfKeys)), out Slice key))
                    using (var result = tree.ReadDecompressed(key))
                    {
                        Assert.NotNull(result);
                        Assert.Equal(i < count ? newValue.Length : 128, result.Reader.Length);
                    }
                }
            }
        }

        [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Compression)]
        public unsafe void CanDeleteByTheKeyOfANodeOnACompressedLeaf()
        {
            const int numberOfKeys = 5_000;
            var newValue = new byte[64];

            using (var tx = Env.WriteTransaction())
            {
                var tree = tx.CreateTree("test", flags: TreeFlags.LeafsCompressed);
                AddCompressibleValues(tx, tree, numberOfKeys);

                // the leaves are full, an update splits one and leaves room in the halves
                tree.Add(Key(numberOfKeys / 2), newValue);

                // a key in the compressed part of a leaf with room for an uncompressed node, the search of a compressed leaf sees only its uncompressed nodes
                int k = numberOfKeys / 2;
                while (true)
                {
                    k++;
                    Assert.True(k < numberOfKeys, "no key in the compressed part of a leaf with room");

                    using (Slice.From(tx.Allocator, Key(k), out Slice key))
                    {
                        var leaf = tree.FindPageFor(key, out _, allowCompressed: true);
                        if (leaf.IsCompressed && leaf.LastMatch != 0 && leaf.SizeLeft > 2 * leaf.GetRequiredSpace(key, newValue.Length))
                            break;
                    }
                }

                using (Slice.From(tx.Allocator, Key(k), out Slice key))
                {
                    // the update is a node in the uncompressed part of the leaf, the compressed part keeps the old value
                    tree.Add(key, newValue);

                    var leaf = tree.FindPageFor(key, out _, allowCompressed: true);
                    Assert.True(leaf.IsCompressed);
                    Assert.Equal(0, leaf.LastMatch);

                    // the delete removes the node and adds a compression tombstone, which hides the old value
                    using (leaf.GetNodeKey(tx.LowLevelTransaction, leaf.LastSearchPosition, out Slice keyInPage))
                        tree.Delete(keyInPage);

                    using (var result = tree.ReadDecompressed(key))
                        Assert.Null(result);
                }
            }
        }

        [RavenTheory(RavenTestCategory.Voron)]
        [InlineData(false)]
        [InlineData(true)]
        public void AnIteratorIsInvalidAfterAWriteByItsKeyAndOnlyANewSeekMovesIt(bool compressedLeaves)
        {
            int numberOfKeys = compressedLeaves ? 5_000 : NumberOfKeys;

            using (var tx = Env.WriteTransaction())
            {
                Tree tree;
                if (compressedLeaves)
                {
                    tree = tx.CreateTree("test", flags: TreeFlags.LeafsCompressed);
                    AddCompressibleValues(tx, tree, numberOfKeys);
                }
                else
                {
                    tree = tx.CreateTree("test");
                    var value = new byte[100];
                    for (int i = 0; i < numberOfKeys; i++)
                        tree.Add(Key(i), value);
                }

                int middle = numberOfKeys / 2;
                using (Slice.From(tx.Allocator, Key(middle), out Slice startKey))
                using (var it = tree.Iterate(prefetch: false))
                {
                    Assert.True(it.Seek(startKey));
                    tree.Delete(it.CurrentKey);

                    if (compressedLeaves)
                    {
                        using (var result = tree.ReadDecompressed(startKey))
                            Assert.Null(result);
                    }
                    else
                    {
                        Assert.False(tree.Exists(startKey));
                    }

                    // the key and the position of the iterator are in the pages that the write changed
                    Assert.Throws<InvalidOperationException>(() => it.CurrentKey);
                    Assert.Throws<InvalidOperationException>(() => it.MoveNext());
                    Assert.Throws<InvalidOperationException>(() => it.MovePrev());
                    Assert.Throws<InvalidOperationException>(() => it.CreateReaderForCurrent());
                    Assert.Throws<InvalidOperationException>(() => it.GetCurrentDataSize());

                    Assert.True(it.Seek(startKey));
                    Assert.Equal(Key(middle + 1), it.CurrentKey.ToString());
                    Assert.True(it.MoveNext());
                    Assert.Equal(Key(middle + 2), it.CurrentKey.ToString());
                }
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void AnIteratorStopsAfterAPageOfItsTreeIsModifiedByNumber()
        {
            using (var tx = Env.WriteTransaction())
            {
                var tree = tx.CreateTree("test");
                var value = new byte[100];
                for (int i = 0; i < 10; i++)
                    tree.Add(Key(i), value);

                using (var it = tree.Iterate(prefetch: false))
                {
                    Assert.True(it.Seek(Slices.BeforeAllKeys));

                    // as a schema update does, without going through the page instance of a write
                    tree.ModifyPage(tree.State.Header.RootPageNumber);

                    Assert.Throws<InvalidOperationException>(() => it.MoveNext());
                }
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void CanMultiDeleteByTheCurrentValueOfAnIteratorOverANestedPage()
        {
            using (var tx = Env.WriteTransaction())
            {
                var tree = tx.CreateTree("test");
                for (int i = 0; i < 20; i++)
                    tree.MultiAdd("key", Value(i));

                using (Slice.From(tx.Allocator, "key", out Slice key))
                {
                    using (var it = tree.MultiRead(key))
                    {
                        Assert.IsType<TreePageIterator>(it); // the values are in a page nested in the leaf of the tree
                        Assert.True(it.Seek(Slices.BeforeAllKeys));

                        tree.MultiDelete(key, it.CurrentKey);

                        Assert.Throws<InvalidOperationException>(() => it.CurrentKey);
                        Assert.Throws<InvalidOperationException>(() => it.MoveNext());
                    }

                    Assert.Equal(19, tree.MultiCount(key));
                }
            }
        }

        // the iterator reads the nested page that MultiRead found, so a write to the parent tree after that invalidates it, before its first seek too
        [RavenFact(RavenTestCategory.Voron)]
        public void AnIteratorOverANestedPageIsInvalidAfterAWriteToItsParentBeforeItsSeek()
        {
            using (var tx = Env.WriteTransaction())
            {
                var tree = tx.CreateTree("test");
                for (int i = 0; i < 20; i++)
                    tree.MultiAdd("key", Value(i));

                using (Slice.From(tx.Allocator, "key", out Slice key))
                using (var it = tree.MultiRead(key))
                {
                    Assert.IsType<TreePageIterator>(it);

                    tree.MultiAdd("key", Value(20));

                    Assert.Throws<InvalidOperationException>(() => it.Seek(Slices.BeforeAllKeys));
                }
            }
        }

        private static void AddCompressibleValues(Transaction tx, Tree tree, int numberOfKeys)
        {
            var value = new byte[128];
            for (int i = 0; i < numberOfKeys; i++)
            {
                value.AsSpan().Fill((byte)'v'); // compresses well, so the leaves get compressed
                BitConverter.TryWriteBytes(value, i);
                using (Slice.From(tx.Allocator, Key(i), out Slice key))
                using (Slice.From(tx.Allocator, value, out Slice slice))
                    tree.Add(key, slice);
            }
        }

        private static string Key(int i) => i.ToString("D19");

        // a stride that is coprime with the number of keys, so the keys are visited once each, on different leaves
        private static int Scattered(int i, int numberOfKeys) => (int)((long)i * 997 % numberOfKeys);

        private static string Value(int v) => "value/" + v.ToString("D4");
    }
}
