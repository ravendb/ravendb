using System;
using FastTests.Voron;
using Tests.Infrastructure;
using Voron;
using Voron.Impl.Journal;
using Xunit;

namespace SlowTests.Voron.Issues;

public class RavenDB_27842(ITestOutputHelper output) : StorageTest(output)
{
    protected override void Configure(StorageEnvironmentOptions options)
    {
        base.Configure(options);
        options.ManualFlushing = true;
    }

    [RavenFact(RavenTestCategory.Voron)]
    public void CurrentJournalWithUnflushedCommitMustNotBeDeleted()
    {
        RequireFileBasedPager();

        Put("a");
        Env.FlushLogToDataFile();
        Put("b"); // committed to the current journal, but not flushed

        using (var sync = new WriteAheadJournal.JournalApplicator.SyncOperation(Env.Journal.Applicator))
            Assert.True(sync.SyncDataFile());

        Assert.Throws<InvalidOperationException>(() => Env.Journal.Applicator.DeleteCurrentAlreadyFlushedJournal());

        RestartDatabase();
        Assert.True(Exists("b"));
    }

    private void Put(string key)
    {
        using var tx = Env.WriteTransaction();
        tx.CreateTree("t").Add(key, new byte[100]);
        tx.Commit();
    }

    private bool Exists(string key)
    {
        using var tx = Env.ReadTransaction();
        using (Slice.From(tx.Allocator, key, out var slice))
            return tx.ReadTree("t").TryRead(slice, out _);
    }
}
