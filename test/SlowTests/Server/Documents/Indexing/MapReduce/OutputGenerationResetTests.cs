using System;
using System.Linq;
using System.Threading.Tasks;
using FastTests;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Server.Config;
using Raven.Server.Config.Categories;
using Raven.Server.Documents;
using Raven.Server.Documents.Indexes.MapReduce.Static;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Server.Documents.Indexing.MapReduce;

public class OutputGenerationResetTests : RavenTestBase
{
    private const string Name = "Invoices/Generation";
    private const string Collection = "GenerationResults";
    private const string Pending = Constants.Documents.Indexing.SideBySideIndexNamePrefix + Name;

    public OutputGenerationResetTests(ITestOutputHelper output) : base(output)
    {
    }

    private sealed class Invoice
    {
        public decimal Amount { get; set; }
        public DateTime IssuedAt { get; set; }
    }

    private static Options IndexingOptions(int mapBatchSize, bool autoReset = false)
    {
        var options = new Options { RunInMemory = false };
        options.ModifyDatabaseRecord = record =>
        {
            record.Settings[RavenConfiguration.GetKey(i => i.Indexing.MapBatchSize)] = mapBatchSize.ToString();

            if (autoReset)
                record.Settings[RavenConfiguration.GetKey(i => i.Indexing.ErrorIndexStartupBehavior)] = IndexingConfiguration.ErrorIndexStartupBehaviorType.ResetAndStart.ToString();
        };

        return options;
    }

    private static async Task Deploy(IDocumentStore store, string expression, string filter = "", string pattern = null)
    {
        await store.Maintenance.SendAsync(new PutIndexesOperation(new IndexDefinition
        {
            Name = Name,
            Maps = { $"from i in docs.Invoices {filter} select new {{ Day = i.IssuedAt, Total = {expression} }}" },
            Reduce = "from r in results group r by r.Day into g select new { Day = g.Key, Total = g.Sum(x => x.Total) }",
            OutputReduceToCollection = Collection,
            PatternForOutputReduceToCollectionReferences = pattern
        }));
    }

    private static async Task Seed(IDocumentStore store, int n)
    {
        using var session = store.OpenAsyncSession();

        for (int i = 0; i < n; i++)
            await session.StoreAsync(new Invoice { Amount = i + 1, IssuedAt = new DateTime(2000, 1, 1).AddDays(i) }, $"invoices/{i}");

        await session.SaveChangesAsync();
    }

    private static string[] Ids(IDocumentStore store, string prefix = Collection + "/")
    {
        using var session = store.OpenSession();

        return session.Advanced.LoadStartingWith<object>(prefix, pageSize: 10000)
            .Select(x => session.Advanced.GetDocumentId(x)).ToArray();
    }

    private static MapReduceIndex Index(DocumentDatabase db, string name = Name) => (MapReduceIndex)db.IndexStore.GetIndex(name);

    private static string Prefix(MapReduceIndex index) => $"{Collection}/{index.Definition.ReduceOutputIndex}/";

    private static bool Queued(MapReduceIndex index, string prefix) =>
        index.OutputReduceToCollection.GetPrefixesOfDocumentsToDelete().ContainsKey(prefix);

    // Use real index notifications as timing barriers; never modify the deletion queue.
    private static async Task PauseAt(IDocumentStore store, DocumentDatabase db, bool afterSwap)
    {
        var index = Index(db, Pending);
        var stopped = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        void Stop()
        {
            if (stopped.Task.IsCompleted) return;

            try { index.Stop(); stopped.TrySetResult(true); }
            catch (Exception e) { stopped.TrySetException(e); }
        }

        void Batch((string IndexName, bool DidWork) batch)
        {
            if (batch.DidWork && batch.IndexName == (afterSwap ? Name : Pending) && ReferenceEquals(Index(db, batch.IndexName), index))
                Stop();
        }

        db.IndexStore.IndexBatchCompleted += Batch;
        try
        {
            await store.Maintenance.SendAsync(new StartIndexingOperation());
            await stopped.Task.WaitAsync(TimeSpan.FromSeconds(45));
            await store.Maintenance.SendAsync(new StopIndexingOperation());

            Assert.Same(index, Index(db, afterSwap ? Name : Pending));
        }
        finally
        {
            db.IndexStore.IndexBatchCompleted -= Batch;
        }
    }

    [RavenTheory(RavenTestCategory.Indexes)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ResetDuringReplacementOrCleanup(bool afterSwap)
    {
        // Leave enough outputs for more than one cleanup batch.
        const int count = 1536;
        using var store = GetDocumentStore(IndexingOptions(mapBatchSize: 128));

        await Seed(store, count);
        await Deploy(store, "i.Amount");
        await Indexes.WaitForIndexingAsync(store);

        var db = await GetDatabase(store.Database);
        var old = Prefix(Index(db));
        var originalIds = Ids(store, old);
        Assert.Equal(count, originalIds.Length);

        await store.Maintenance.SendAsync(new StopIndexingOperation());
        await Deploy(store, "i.Amount * 2");
        var current = Prefix(Index(db, Pending));
        Assert.NotEqual(old, current);

        await PauseAt(store, db, afterSwap);
        var target = afterSwap ? Name : Pending;
        var previous = Index(db, target);
        Assert.True(Queued(previous, old));

        if (afterSwap)
        {
            Assert.InRange(Ids(store, old).Length, 1, count - 1);
            Assert.Equal(count, Ids(store, current).Length);
        }
        else
        {
            Assert.Equal(count, Ids(store, old).Length);
            Assert.InRange(Ids(store, current).Length, 1, count - 1);
        }

        await store.Maintenance.SendAsync(new ResetIndexOperation(target));
        Assert.NotSame(previous, Index(db, target));

        await store.Maintenance.SendAsync(new StartIndexingOperation());
        await Indexes.WaitForIndexingAsync(store);

        var stats = await store.Maintenance.SendAsync(new GetIndexStatisticsOperation(Name));
        Assert.Equal(count, stats.EntriesCount);
        Assert.False(stats.IsStale);
        Assert.Equal(0, stats.ErrorsCount);

        // The map changes the amount, not the reduce keys.
        Assert.Equal(originalIds.Select(id => current + id.Substring(old.Length)), Ids(store, current));
        Assert.Equal(0, Ids(store, old).Length);
    }

    [RavenFact(RavenTestCategory.Indexes)]
    public async Task ResetOfConfigurationOnlyReplacementDoesNotDeleteReusedPrefix()
    {
        using var store = GetDocumentStore();

        await Seed(store, 8);
        await Deploy(store, "i.Amount");
        await Indexes.WaitForIndexingAsync(store);

        var db = await GetDatabase(store.Database);
        var current = Prefix(Index(db));
        var ids = Ids(store);
        Assert.Equal(8, ids.Length);

        await store.Maintenance.SendAsync(new StopIndexingOperation());
        var definition = await store.Maintenance.SendAsync(new GetIndexOperation(Name));
        definition.Configuration[RavenConfiguration.GetKey(i => i.Indexing.IndexMissingFieldsAsNull)] = true.ToString();
        await store.Maintenance.SendAsync(new PutIndexesOperation(definition));

        Assert.Equal(current, Prefix(Index(db, Pending)));
        Assert.True(Queued(Index(db, Pending), current));

        await store.Maintenance.SendAsync(new ResetIndexOperation(Pending));
        await store.Maintenance.SendAsync(new StartIndexingOperation());
        await Indexes.WaitForIndexingAsync(store);

        Assert.Equal(current, Prefix(Index(db)));
        Assert.Equal(ids, Ids(store));
    }

    [RavenFact(RavenTestCategory.Indexes)]
    public async Task ResetWithoutPendingCleanupDoesNotQueueCurrentGeneration()
    {
        using var store = GetDocumentStore();

        await Seed(store, 8);
        await Deploy(store, "i.Amount");
        await Indexes.WaitForIndexingAsync(store);

        var db = await GetDatabase(store.Database);
        var current = Prefix(Index(db));
        var ids = Ids(store);
        Assert.Equal(8, ids.Length);

        await store.Maintenance.SendAsync(new StopIndexingOperation());
        await store.Maintenance.SendAsync(new ResetIndexOperation(Name));
        Assert.Empty(Index(db).OutputReduceToCollection.GetPrefixesOfDocumentsToDelete());

        await store.Maintenance.SendAsync(new StartIndexingOperation());
        await Indexes.WaitForIndexingAsync(store);

        Assert.Equal(current, Prefix(Index(db)));
        Assert.Equal(ids, Ids(store));
    }

    [RavenFact(RavenTestCategory.Indexes)]
    public async Task ResetOfSecondReplacementCleansBothGenerationsAndTheirOriginalReferences()
    {
        using var store = GetDocumentStore(IndexingOptions(mapBatchSize: 128));

        const int n = 256;
        await Seed(store, n);
        await Deploy(store, "i.Amount", pattern: "first/{Day:yyyy-MM-dd}");
        await Indexes.WaitForIndexingAsync(store);

        var db = await GetDatabase(store.Database);
        var first = Prefix(Index(db));
        Assert.Equal(n, Ids(store, "first/").Length);

        await store.Maintenance.SendAsync(new StopIndexingOperation());
        await Deploy(store, "i.Amount * 2", pattern: "second/{Day:yyyy-MM-dd}");
        await PauseAt(store, db, false);

        var second = Prefix(Index(db, Pending));
        Assert.InRange(Ids(store, "second/").Length, 1, n - 1);

        await Deploy(store, "i.Amount * 3", pattern: "third/{Day:yyyy-MM-dd}");
        var current = Prefix(Index(db, Pending));
        Assert.True(Queued(Index(db, Pending), first));
        Assert.True(Queued(Index(db, Pending), second));

        await store.Maintenance.SendAsync(new ResetIndexOperation(Pending));
        Assert.Equal(n, Ids(store, first).Length);
        Assert.False(Queued(Index(db, Pending), current));

        await store.Maintenance.SendAsync(new StartIndexingOperation());
        await Indexes.WaitForIndexingAsync(store);

        Assert.Equal(current, Prefix(Index(db)));
        Assert.Equal(n, Ids(store, current).Length);
        Assert.Equal(n, Ids(store, "third/").Length);

        Assert.Equal(new[] { 0, 0, 0, 0 }, new[]
        {
            Ids(store, first).Length, Ids(store, second).Length,
            Ids(store, "first/").Length, Ids(store, "second/").Length
        });
    }

    [RavenTheory(RavenTestCategory.Indexes)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ErrorOnStartup(bool autoReset)
    {
        using var store = GetDocumentStore(IndexingOptions(mapBatchSize: 2048, autoReset: autoReset));

        await Seed(store, 4096);
        await Deploy(store, "i.Amount");
        await Indexes.WaitForIndexingAsync(store);

        var db = await GetDatabase(store.Database);
        var old = Prefix(Index(db));
        Assert.Equal(4096, Ids(store).Length);

        await store.Maintenance.SendAsync(new StopIndexingOperation());
        await Deploy(store, "1000m / (decimal)i.Amount", "where i.Amount <= 128");
        await PauseAt(store, db, true);

        var current = Prefix(Index(db));
        Assert.NotEqual(old, current);
        Assert.True(Queued(Index(db), old));

        // Temporary invalid input drives the normal indexing failure policy.
        using (var session = store.OpenAsyncSession())
        {
            for (int i = 0; i < 1024; i++)
                await session.StoreAsync(new Invoice { Amount = 0, IssuedAt = new DateTime(2020, 1, 1) }, $"invoices/bad-{i}");

            await session.SaveChangesAsync();
        }

        await store.Maintenance.SendAsync(new StartIndexingOperation());
        var state = await WaitForValueAsync(() => Index(db).State, IndexState.Error, 15000);
        var stats = await store.Maintenance.SendAsync(new GetIndexStatisticsOperation(Name));

        Assert.Equal(IndexState.Error, state);
        Assert.True(stats.MapErrors > 0);
        Assert.True(Queued(Index(db), old));
        Assert.NotEmpty(Ids(store, old));

        using (var session = store.OpenAsyncSession())
        {
            for (int i = 0; i < 1024; i++)
                session.Delete($"invoices/bad-{i}");

            await session.SaveChangesAsync();
        }

        Assert.True(Server.ServerStore.DatabasesLandlord.UnloadDirectly(store.Database));
        await store.Maintenance.SendAsync(new GetStatisticsOperation());
        var reopened = await GetDatabase(store.Database);
        Assert.NotSame(db, reopened);

        if (!autoReset)
        {
            Assert.Equal(IndexState.Error, Index(reopened).State);
            Assert.True(Queued(Index(reopened), old));
            return;
        }

        await Indexes.WaitForIndexingAsync(store);
        var final = await store.Maintenance.SendAsync(new GetIndexStatisticsOperation(Name));
        var ids = Ids(store);
        int oldCount = ids.Count(id => id.StartsWith(old));

        Assert.NotEqual(stats.CreatedTimestamp, final.CreatedTimestamp);
        Assert.Equal(current, Prefix(Index(reopened)));
        Assert.False(final.IsStale);
        Assert.Equal(0, final.ErrorsCount);
        Assert.Equal(128, final.EntriesCount);

        Assert.Equal(128, ids.Count(x => x.StartsWith(current)));
        Assert.Equal(0, oldCount);
    }
}
