using System;
using System.Collections.Generic;
using System.Linq;
using Sparrow.Binary;
using Tests.Infrastructure;
using Voron;
using Voron.Data.Tables;
using Voron.Impl;
using Xunit;

namespace FastTests.Voron.Tables
{
    public class EtagTreeDeleteBuffer : StorageTest
    {
        private const string TableName = "docs";

        private readonly TableSchema _schema;
        private readonly TableSchema.FixedSizeKeyIndexDef _globalEtags;
        private readonly TableSchema.FixedSizeKeyIndexDef _localEtags;
        private readonly Random _random = new(1234);
        private readonly byte[] _payload = new byte[200];
        private long[] _etags = Array.Empty<long>(); // the current etag of each document, -1 for a deleted one
        private long _lastEtag;

        public EtagTreeDeleteBuffer(ITestOutputHelper output) : base(output)
        {
            Slice.From(Allocator, "AllEtags", out var globalName);
            Slice.From(Allocator, "CollectionEtags", out var localName);
            _globalEtags = new TableSchema.FixedSizeKeyIndexDef { Name = globalName, IsGlobal = true, StartIndex = 1 };
            _localEtags = new TableSchema.FixedSizeKeyIndexDef { Name = localName, IsGlobal = false, StartIndex = 1 };
            _schema = new TableSchema()
                .DefineKey(new TableSchema.IndexDef { StartIndex = 0, Count = 1 })
                .DefineFixedSizeIndex(_globalEtags)
                .DefineFixedSizeIndex(_localEtags);
            _random.NextBytes(_payload);
        }

        protected override void Configure(StorageEnvironmentOptions options)
        {
            base.Configure(options);
            options.ManualFlushing = true;
        }

        // the limit is per thread, and the test methods run on the thread that sets it
        private static IDisposable LimitBufferPages(long pages)
        {
            EtagTree.MaxPagesForTesting = pages;
            return new global::Voron.Util.DisposableAction(() => EtagTree.MaxPagesForTesting = null);
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void BufferedDeletesAreSkippedByAllReaders()
        {
            CreateDocuments(20_000);
            Env.FlushLogToDataFile(); // the index leaves are cold now

            using (var tx = Env.WriteTransaction())
            {
                var table = tx.OpenTable(_schema, TableName);
                for (int i = 0; i < 500; i++)
                    Update(table, 1_000 + _random.Next(_etags.Length - 1_000));
                for (int i = 0; i < 100; i++)
                    Delete(table, 1_000 + _random.Next(_etags.Length - 1_000));

                Assert.True(table.GetEtagTree(_localEtags).NumberOfBufferedDeletes > 0);
                Assert.True(table.GetEtagTree(_globalEtags).NumberOfBufferedDeletes > 0);
                AssertReadersMatch(tx, table);
                tx.Commit();
            }

            using (var tx = Env.ReadTransaction())
                AssertReadersMatch(tx, tx.OpenTable(_schema, TableName));
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void LastEtagSkipsBufferedNewestEntries()
        {
            CreateDocuments(20_000);
            Env.FlushLogToDataFile();

            using (var tx = Env.WriteTransaction())
            {
                var table = tx.OpenTable(_schema, TableName);
                foreach (int doc in Enumerable.Range(0, _etags.Length).OrderByDescending(d => _etags[d]).Take(10).ToList())
                    Delete(table, doc);

                Assert.True(table.GetEtagTree(_globalEtags).NumberOfBufferedDeletes > 0);
                tx.Commit();
            }

            using (var tx = Env.ReadTransaction())
            {
                var expectedLast = _etags.Max();
                var table = tx.OpenTable(_schema, TableName);
                Assert.True(table.ReadLast(_localEtags, out var last));
                Assert.Equal(expectedLast, EtagOf(last));

                using (var it = tx.EtagTreeFor(_globalEtags).Iterate())
                {
                    Assert.True(it.SeekToLast());
                    Assert.Equal(expectedLast, it.CurrentKey);
                }

                AssertReadersMatch(tx, table);
            }
        }

        [RavenTheory(RavenTestCategory.Voron)]
        [InlineData(3)]
        [InlineData(40)] // the buffer has many leaves, and the scan before a drain runs while a split is pending
        public void DrainsKeepTheReadersConsistentAndSurviveRestart(int maxBufferPagesLimit)
        {
            RequireFileBasedPager();
            using var _ = LimitBufferPages(maxBufferPagesLimit);
            CreateDocuments(20_000);

            long maxBufferPages = 0;
            for (int round = 0; round < 20; round++)
            {
                Env.FlushLogToDataFile();
                using (var tx = Env.WriteTransaction())
                {
                    var table = tx.OpenTable(_schema, TableName);
                    for (int i = 0; i < 3_000; i++)
                    {
                        int doc = _random.Next(_etags.Length);
                        if (_etags[doc] == -1 || i % 10 == 0)
                            Upsert(table, doc);
                        else if (i % 7 == 0)
                            Delete(table, doc);
                        else
                            Update(table, doc);
                    }

                    maxBufferPages = Math.Max(maxBufferPages, table.GetEtagTree(_localEtags).DeleteBuffer.PageCount);
                    table.GetEtagTree(_localEtags).ValidateTree_Forced();
                    table.GetEtagTree(_globalEtags).ValidateTree_Forced();
                    AssertReadersMatch(tx, table);
                    tx.Commit();
                }

                using (var tx = Env.ReadTransaction())
                    AssertReadersMatch(tx, tx.OpenTable(_schema, TableName));
            }

            Assert.True(maxBufferPages <= maxBufferPagesLimit, $"the buffer grew to {maxBufferPages} pages");

            RestartDatabase();
            using (var tx = Env.ReadTransaction())
                AssertReadersMatch(tx, tx.OpenTable(_schema, TableName));
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void KeysInFewColdLeavesAreAppliedInsteadOfGrowingTheBuffer()
        {
            CreateDocuments(20_000);
            Env.FlushLogToDataFile();

            using (var tx = Env.WriteTransaction())
            {
                var table = tx.OpenTable(_schema, TableName);
                // 200 consecutive etags are in at most two index leaves, and not in the first one
                for (int doc = 5_000; doc < 5_200; doc++)
                    Update(table, doc);

                // the embedded buffer holds 128 keys; at the 129th they were applied, not moved to a page
                var buffer = table.GetEtagTree(_localEtags);
                Assert.True(buffer.NumberOfBufferedDeletes < 128, $"{buffer.NumberOfBufferedDeletes} buffered deletes");
                Assert.Equal(0, buffer.DeleteBuffer.PageCount > 1 ? buffer.DeleteBuffer.PageCount : 0);
                AssertReadersMatch(tx, table);
                tx.Commit();
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void DrainOfABufferWithOneKeyRemovesIt()
        {
            CreateDocuments(20_000);
            Env.FlushLogToDataFile();

            using (var tx = Env.WriteTransaction())
            {
                var table = tx.OpenTable(_schema, TableName);
                Delete(table, 8_000);

                var etagTree = table.GetEtagTree(_localEtags);
                Assert.Equal(1, etagTree.NumberOfBufferedDeletes);

                // half of one key is zero keys, the drain must still take that key, or a full buffer would never shrink
                var upTo = etagTree.PrepareDrain();
                Assert.Equal(1, etagTree.Apply(upTo));

                Assert.Equal(0, etagTree.NumberOfBufferedDeletes);
                AssertReadersMatch(tx, table);
                tx.Commit();
            }

            using (var tx = Env.ReadTransaction())
                AssertReadersMatch(tx, tx.OpenTable(_schema, TableName));
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void ReadTransactionKeepsItsSnapshotAcrossDrains()
        {
            using var _ = LimitBufferPages(3);
            CreateDocuments(20_000);
            Env.FlushLogToDataFile();

            var snapshot = (long[])_etags.Clone();
            using (var read = Env.ReadTransaction())
            {
                for (int round = 0; round < 3; round++)
                {
                    using (var tx = Env.WriteTransaction())
                    {
                        var table = tx.OpenTable(_schema, TableName);
                        for (int i = 0; i < 3_000; i++)
                            Update(table, _random.Next(_etags.Length));
                        tx.Commit();
                    }
                }

                var current = _etags;
                _etags = snapshot;
                AssertReadersMatch(read, read.OpenTable(_schema, TableName));
                _etags = current;
            }

            using (var tx = Env.ReadTransaction())
                AssertReadersMatch(tx, tx.OpenTable(_schema, TableName));
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void RangeDeletesInEtagOrderDoNotUseTheBuffer()
        {
            CreateDocuments(20_000);
            Env.FlushLogToDataFile();

            using (var tx = Env.WriteTransaction())
            {
                var table = tx.OpenTable(_schema, TableName);
                var upTo = _etags[10_000];
                var deleted = table.DeleteBackwardFrom(_localEtags, upTo, long.MaxValue);
                Assert.Equal(10_001, deleted);
                for (int doc = 0; doc <= 10_000; doc++)
                    _etags[doc] = -1;

                Assert.Equal(0, table.GetEtagTree(_localEtags).NumberOfBufferedDeletes);
                Assert.Equal(0, table.GetEtagTree(_globalEtags).NumberOfBufferedDeletes);
                AssertReadersMatch(tx, table);
                tx.Commit();
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void BufferedKeyCanBeAddedAgain()
        {
            CreateDocuments(20_000);
            Env.FlushLogToDataFile();

            long reused;
            using (var tx = Env.WriteTransaction())
            {
                var table = tx.OpenTable(_schema, TableName);
                reused = _etags[8_000];
                Delete(table, 8_000);
                Assert.Equal(1, table.GetEtagTree(_localEtags).NumberOfBufferedDeletes);

                Write(table, 8_000, reused); // the same etag, so the buffered key comes back
                _etags[8_000] = reused;
                Assert.Equal(0, table.GetEtagTree(_localEtags).NumberOfBufferedDeletes);
                AssertReadersMatch(tx, table);
                tx.Commit();
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void PageOwnersReportAndDeleteTableAccountForTheBuffer()
        {
            using var _ = LimitBufferPages(3);
            CreateDocuments(20_000);
            Env.FlushLogToDataFile();

            using (var tx = Env.WriteTransaction())
            {
                var table = tx.OpenTable(_schema, TableName);
                for (int i = 0; i < 2_000; i++)
                    Update(table, 1_000 + _random.Next(_etags.Length - 1_000));
                Assert.True(table.GetEtagTree(_localEtags).DeleteBuffer.PageCount > 1);
                tx.Commit();
            }

            using (var tx = Env.ReadTransaction())
            {
                var owners = Env.GetPageOwners(tx);
                Assert.Contains(owners.Values, v => v.Contains(EtagTreeSuffix));

                var report = tx.OpenTable(_schema, TableName).GetReport(includeDetails: false);
                Assert.Contains(report.Structure.Select(s => s.Name).Concat(report.Indexes.Select(i => i.Name)), n => n.EndsWith(EtagTreeSuffix));
            }

            using (var tx = Env.WriteTransaction())
            {
                tx.DeleteTable(TableName);
                tx.Commit();
            }

            using (var tx = Env.ReadTransaction())
                Env.GetPageOwners(tx); // every page still has exactly one owner
        }

        private const string EtagTreeSuffix = "/DeleteBuffer";

        private void CreateDocuments(int count)
        {
            _etags = new long[count];
            using (var tx = Env.WriteTransaction())
            {
                _schema.Create(tx, TableName, 16);
                tx.Commit();
            }

            for (int start = 0; start < count; start += 5_000)
            {
                using (var tx = Env.WriteTransaction())
                {
                    var table = tx.OpenTable(_schema, TableName);
                    for (int doc = start; doc < Math.Min(start + 5_000, count); doc++)
                        Upsert(table, doc);
                    tx.Commit();
                }
            }
        }

        private void Update(Table table, int doc)
        {
            if (_etags[doc] == -1)
                return;
            Upsert(table, doc);
        }

        private void Upsert(Table table, int doc)
        {
            var etag = ++_lastEtag;
            Write(table, doc, etag);
            _etags[doc] = etag;
        }

        private unsafe void Write(Table table, int doc, long etag)
        {
            using (table.Allocate(out TableValueBuilder builder))
            using (Slice.From(Allocator, $"docs/{doc:D8}", out var id))
            {
                builder.Add(id);
                builder.Add(Bits.SwapBytes(etag));
                fixed (byte* p = _payload)
                {
                    builder.Add(p, 100 + _random.Next(100));
                    table.Set(builder);
                }
            }
        }

        private void Delete(Table table, int doc)
        {
            if (_etags[doc] == -1)
                return;
            using (Slice.From(Allocator, $"docs/{doc:D8}", out var id))
                Assert.True(table.DeleteByKey(id));
            _etags[doc] = -1;
        }

        private static unsafe long EtagOf(in TableValueReader reader) => Bits.SwapBytes(*(long*)reader.Read(1, out _));

        private void AssertReadersMatch(Transaction tx, Table table)
        {
            var expected = _etags.Where(e => e != -1).OrderBy(e => e).ToList();
            var deleted = Enumerable.Range(1, (int)_lastEtag).Select(e => (long)e).Except(expected).Take(50).ToList();

            foreach (var index in new[] { _localEtags, _globalEtags })
            {
                var etagTree = index.IsGlobal ? tx.EtagTreeFor(index) : table.GetEtagTree(index);
                Assert.Equal(expected.Count, etagTree.NumberOfEntries);
                Assert.Equal(expected.Count, table.GetNumberOfEntriesFor(index));

                Assert.Equal(expected, table.SeekForwardFrom(index, 0, 0).Select(r => EtagOf(r)).ToList());
                Assert.Equal(Enumerable.Reverse(expected).ToList(), table.SeekBackwardFromLast(index).Select(r => EtagOf(r)).ToList());

                for (int i = 0; i < 20; i++)
                {
                    int pos = _random.Next(expected.Count);
                    int skip = _random.Next(1, 600);

                    var forward = table.SeekForwardFrom(index, expected[pos], skip).Select(r => EtagOf(r)).FirstOrDefault(-1);
                    Assert.Equal(pos + skip < expected.Count ? expected[pos + skip] : -1, forward);

                    var backward = table.SeekBackwardFrom(index, expected[pos], skip).Select(r => EtagOf(r)).FirstOrDefault(-1);
                    Assert.Equal(pos - skip >= 0 ? expected[pos - skip] : -1, backward);

                    var lastSkipped = table.SeekBackwardFromLast(index, skip).Select(r => EtagOf(r)).FirstOrDefault(-1);
                    Assert.Equal(expected.Count - 1 - skip >= 0 ? expected[expected.Count - 1 - skip] : -1, lastSkipped);
                }

                Assert.True(table.ReadFirst(index, out var first));
                Assert.Equal(expected[0], EtagOf(first));
                Assert.True(table.ReadLast(index, out var last));
                Assert.Equal(expected[^1], EtagOf(last));

                foreach (var etag in deleted)
                {
                    Assert.False(table.FindByIndex(index, etag, out _), $"deleted etag {etag} found in {index.Name}");
                    Assert.False(etagTree.Contains(etag));
                    using (etagTree.Read(etag, out var value))
                        Assert.False(value.HasValue);
                }

                var probe = expected[_random.Next(expected.Count)];
                Assert.True(table.FindByIndex(index, probe, out var found));
                Assert.Equal(probe, EtagOf(found));
                Assert.Equal(expected.Count(e => e > probe), table.GetNumberOfEntriesAfter(index, probe, out var total, new System.Diagnostics.Stopwatch()));
                Assert.Equal(expected.Count, total);
                Assert.Equal(expected.Count(e => e > probe) > 0, table.HasEntriesGreaterThanStartAndLowerThanOrEqualToEnd(index, probe, long.MaxValue));
            }
        }
    }
}
