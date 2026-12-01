using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using FastTests.Voron.SharedJournal;
using Raven.Server.Config;
using Sparrow;
using Tests.Infrastructure;
using Voron;
using Xunit;

namespace SlowTests.Voron.Issues;

public class RavenDB_27841(ITestOutputHelper output) : RavenTestBase(output)
{
    [RavenFact(RavenTestCategory.Voron)]
    public async Task MaxJournalSizeMustRespectThe32BitsPagerCap()
    {
        using var server = GetNewServer(new ServerCreationOptions
        {
            RunInMemory = false,
            CustomSettings = new Dictionary<string, string> { [RavenConfiguration.GetKey(x => x.Storage.ForceUsing32BitsPager)] = "true" }
        });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });

        var database = await Databases.GetDocumentDatabaseInstanceFor(server, store);
        Assert.Equal(32 * 1024 * 1024, database.DocumentsStorage.Environment.Options.MaxLogFileSize);
    }

    [RavenMultiplatformFact(RavenTestCategory.Voron | RavenTestCategory.Configuration, RavenArchitecture.AllX64)]
    public async Task OnlySharedJournalsGetTheLargeMaxJournalSizeByDefault()
    {
        using var store = GetDocumentStore();
        var database = await Databases.GetDocumentDatabaseInstanceFor(store);

        Assert.Equal(256L * 1024 * 1024, database.DocumentsStorage.Environment.Options.MaxLogFileSize);
        Assert.Equal(2048L * 1024 * 1024, database.IndexStore.SharedJournals.Env.Options.MaxLogFileSize);
    }

    [RavenFact(RavenTestCategory.Voron)]
    public void MergedBranchCommitsMustNotCreateJournalAboveMaxLogFileSize()
    {
        using var rootOptions = StorageEnvironmentOptions.ForPathForTests(NewDataPath(suffix: "root"));
        rootOptions.ManualFlushing = true;
        rootOptions.ManualSyncing = true;
        rootOptions.MaxLogFileSize = 3 * 4096; // fits one small transaction, not a batch of them

        using var root = new StorageEnvironment(rootOptions);
        using var _ = root.Journal.SharedJournalsScope();

        var mre = new ManualResetEventSlim(false);
        root.Journal.BranchJournalMerger = new SharedJournalTests.MyJournalMerger(mre);
        var createBranches = Task.Run(() => Enumerable.Range(0, 5)
            .Select(i => SharedJournalTests.CreateBranchEnv(NewDataPath(suffix: $"branch{i}"), root))
            .ToArray());
        createBranches.ContinueWith(_ => mre.Set());
        SharedJournalTests.WaitForTaskAndExecuteBranchTransactions(createBranches, mre, root);

        StorageEnvironment[] branches = createBranches.Result;
        try
        {
            // queue one commit per branch while the root writes, so the root merges them in a single batch
            var branchCommits = new List<Task>();
            root.Journal.ForTestingPurposesOnly().OnWriteBuffersToJournal += q =>
            {
                if (branchCommits.Count > 0)
                    return;

                int before = q.Count;
                foreach (StorageEnvironment branch in branches)
                {
                    branchCommits.Add(Task.Run(() =>
                    {
                        using var tx = branch.WriteTransaction();
                        tx.CreateTree(Guid.NewGuid().ToString());
                        tx.Commit();
                    }));
                }
                WaitForValue(() => q.Count, before + branches.Length);
            };

            long lastJournalBefore = root.Journal.Files.Max(f => f.Number);

            using (var rootTx = root.WriteTransaction())
            {
                rootTx.CreateTree("rootTree");
                rootTx.Commit();
            }

            Assert.True(Task.WaitAll(branchCommits.ToArray(), TimeSpan.FromSeconds(30)));

            var newJournals = root.Journal.Files
                .Where(f => f.Number > lastJournalBefore)
                .Select(f => (f.Number, Size: f.JournalSize.GetValue(SizeUnit.Bytes)))
                .ToList();
            // a new shared journal may be extended by one 4 KB linked-journals record when the branches link to it
            long allowedSize = rootOptions.MaxLogFileSize + 4096;
            Assert.NotEmpty(newJournals);
            Assert.True(newJournals.All(j => j.Size <= allowedSize),
                $"allowed is {allowedSize:#,#}, new journals: {string.Join(", ", newJournals.Select(j => $"{j.Number}={j.Size:#,#}"))}");
        }
        finally
        {
            foreach (StorageEnvironment branch in branches)
                branch.Dispose();
        }
    }
}
