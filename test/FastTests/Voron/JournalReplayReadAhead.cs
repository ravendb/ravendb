using System;
using System.Collections.Generic;
using System.Linq;
using Tests.Infrastructure;
using Voron;
using Voron.Impl.Journal;
using Xunit;

namespace FastTests.Voron;

public class JournalReplayReadAhead(ITestOutputHelper output) : StorageTest(output)
{
    protected override void Configure(StorageEnvironmentOptions options)
    {
        base.Configure(options);

        options.ManualFlushing = true;
        options.ManualSyncing = true;
    }

    [RavenTheory(RavenTestCategory.Voron)]
    [InlineData(1)]
    [InlineData(7)]
    public void ReplayRestoresEveryPageWhenTheNextTransactionIsReadAhead(int seed)
    {
        RequireFileBasedPager();

        var random = new Random(seed);
        var expected = new Dictionary<string, byte[]>();

        // the first state is in the data file, so replaying the later transactions patches pages that are on disk
        using (var tx = Env.WriteTransaction())
        {
            var tree = tx.CreateTree("items");
            for (var i = 0; i < 4_000; i++)
                Put(tree, $"items/{i:D6}", 64 + random.Next(256));
            for (var i = 0; i < 16; i++)
                Put(tree, $"big/{i:D2}", 8192 * (2 + random.Next(4)) + random.Next(8192));
            tx.Commit();
        }

        Env.FlushLogToDataFile();
        using (var sync = new WriteAheadJournal.JournalApplicator.SyncOperation(Env.Journal.Applicator))
            Assert.True(sync.SyncDataFile());

        // small transactions that update existing pages (diffs read their page), add pages (new diffs) and free pages
        var nextKey = 4_000;
        for (var round = 0; round < 300; round++)
        {
            using var tx = Env.WriteTransaction();
            var tree = tx.ReadTree("items");

            for (var i = 0; i < 1 + random.Next(20); i++)
                Put(tree, $"items/{random.Next(nextKey):D6}", 64 + random.Next(256));

            for (var i = 0; i < random.Next(10); i++)
                Put(tree, $"items/{nextKey++:D6}", 64 + random.Next(256));

            if (round % 7 == 0)
                Put(tree, $"big/{random.Next(16):D2}", 8192 * (1 + random.Next(5)) + random.Next(8192));

            if (round % 5 == 0)
            {
                var key = $"items/{random.Next(nextKey):D6}";
                tree.Delete(key);
                expected.Remove(key);
            }

            tx.Commit();
        }

        RestartDatabase();

        using (var tx = Env.ReadTransaction())
        {
            var tree = tx.ReadTree("items");
            Assert.Equal(expected.Count, tree.ReadHeader().NumberOfEntries);

            foreach (var (key, value) in expected)
            {
                var read = tree.Read(key);
                Assert.True(read != null, $"{key} is missing after the replay");
                Assert.True(value.AsSpan().SequenceEqual(read.Reader.AsSpan()), $"{key} has a different value after the replay");
            }
        }

        void Put(global::Voron.Data.BTrees.Tree tree, string key, int size)
        {
            var value = new byte[size];
            random.NextBytes(value);
            tree.Add(key, value);
            expected[key] = value;
        }
    }
}
