using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.CompareExchange;
using Raven.Client.Documents.Session;
using Raven.Client.Exceptions;
using Raven.Client.Util;
using Raven.Server.Config;
using Raven.Server.ServerWide.Context;
using Raven.Tests.Core.Utils.Entities;
using SlowTests.Utils;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;
using static Raven.Client.Exceptions.ClusterTransactionConcurrencyException;

namespace SlowTests.Issues;

public class RavenDB_26781(ITestOutputHelper output) : RavenTestBase(output)
{
    private static readonly SessionOptions ClusterWide = new() { TransactionMode = TransactionMode.ClusterWide };

    [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.ClientApi)]
    [RavenData(true, DatabaseMode = RavenDatabaseMode.All)]
    [RavenData(false, DatabaseMode = RavenDatabaseMode.All)]
    public async Task ReadAfterDocumentConflict_ShouldWaitForTheWinningDocument(Options options, bool useAsyncSession)
    {
        const string id = "users/1";

        using var store = GetDocumentStore(options);
        using var allowDocumentWrite = new ManualResetEventSlim();
        var writePaused = await PauseDocumentWritesAsync(store, options, id, allowDocumentWrite);

        try
        {
            var winnerSave = SaveUserAsync(store, id, "winner");
            await writePaused.WaitAsync(TimeSpan.FromSeconds(30));

            var conflict = useAsyncSession
                ? await Assert.ThrowsAsync<ClusterTransactionConcurrencyException>(() => SaveUserAsync(store, id, "loser"))
                : Assert.Throws<ClusterTransactionConcurrencyException>(() => SaveUser(store, id, "loser"));

            var violation = Assert.Single(conflict.ConcurrencyViolations);
            Assert.Equal(ViolationOnType.Document, violation.Type);

            var user = await ReadWhileWritesArePausedAsync(store, id, allowDocumentWrite);
            await winnerSave;

            Assert.Equal("winner", user?.Name);
        }
        finally
        {
            allowDocumentWrite.Set();
        }
    }

    [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.ClientApi)]
    [RavenData(DatabaseMode = RavenDatabaseMode.All)]
    public async Task ReadAfterTheWinnerDeletedTheDocument_ShouldReturnNull(Options options)
    {
        const string id = "users/1";

        using var store = GetDocumentStore(options);
        await SaveUserAsync(store, id, "old");

        using var loser = store.OpenAsyncSession(ClusterWide);
        var loserUser = await loser.LoadAsync<User>(id);
        loserUser.Name = "loser";

        using var allowDocumentWrite = new ManualResetEventSlim();
        var writePaused = await PauseDocumentWritesAsync(store, options, id, allowDocumentWrite);

        try
        {
            var winnerDelete = DeleteAsync(store, id);
            await writePaused.WaitAsync(TimeSpan.FromSeconds(30));

            var conflict = await Assert.ThrowsAsync<ClusterTransactionConcurrencyException>(() => loser.SaveChangesAsync());
            var violation = Assert.Single(conflict.ConcurrencyViolations);
            Assert.Equal(ViolationOnType.Document, violation.Type);

            var user = await ReadWhileWritesArePausedAsync(store, id, allowDocumentWrite);
            var deleteIndex = await winnerDelete;

            Assert.Equal(deleteIndex, violation.Actual);
            Assert.Contains($"the value was deleted at index: {deleteIndex}", conflict.Message);
            Assert.Null(user);
        }
        finally
        {
            allowDocumentWrite.Set();
        }
    }

    [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.ClientApi)]
    [RavenData(DatabaseMode = RavenDatabaseMode.All)]
    public async Task ReadAfterCompareExchangeConflict_ShouldReturnTheWinningDocument(Options options)
    {
        using var store = GetDocumentStore(options);
        using var allowDocumentWrite = new ManualResetEventSlim();
        var writePaused = await PauseDocumentWritesAsync(store, options, "users/1", allowDocumentWrite);

        try
        {
            var winnerSave = RegisterAsync(store, "users/1", "winner");
            await writePaused.WaitAsync(TimeSpan.FromSeconds(30));

            // The loser saves a different document with the same email, so only the email conflicts.
            var conflict = await Assert.ThrowsAsync<ClusterTransactionConcurrencyException>(() => RegisterAsync(store, "users/2", "loser"));
            var violation = Assert.Single(conflict.ConcurrencyViolations);
            Assert.Equal(ViolationOnType.CompareExchange, violation.Type);

            var user = await ReadWhileWritesArePausedAsync(store, "users/1", allowDocumentWrite);
            await winnerSave;

            Assert.Equal("winner", user?.Name);
        }
        finally
        {
            allowDocumentWrite.Set();
        }
    }

    [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.ClientApi)]
    [RavenData(DatabaseMode = RavenDatabaseMode.All)]
    public async Task ReadAfterConflictOnDirectlySavedCompareExchangeValue_ShouldNotHang(Options options)
    {
        using var store = GetDocumentStore(options);
        // Unlike a cluster-wide SaveChanges, this operation doesn't wake the database's cluster transaction worker.
        await store.Operations.SendAsync(new PutCompareExchangeValueOperation<string>("key", "winner", index: 0));

        using (var loser = store.OpenAsyncSession(ClusterWide))
        {
            loser.Advanced.ClusterTransaction.CreateCompareExchangeValue("key", "loser");
            await Assert.ThrowsAsync<ClusterTransactionConcurrencyException>(() => loser.SaveChangesAsync());
        }

        await AssertReadDoesNotHangAsync(store, "users/1");
    }

    [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.ClientApi)]
    [RavenData(true, DatabaseMode = RavenDatabaseMode.All)]
    [RavenData(false, DatabaseMode = RavenDatabaseMode.All)]
    public async Task ReadAfterConflictOnDirectlyModifiedAtomicGuard_ShouldNotHang(Options options, bool deleteGuard)
    {
        const string id = "users/1";

        using var store = GetDocumentStore(options);
        await SaveUserAsync(store, id, "old");

        using (var loser = store.OpenAsyncSession(ClusterWide))
        {
            var user = await loser.LoadAsync<User>(id);
            user.Name = "loser";

            var guardKey = ClusterWideTransactionHelper.GetAtomicGuardKey(id);
            var guard = await store.Operations.SendAsync(new GetCompareExchangeValueOperation<object>(guardKey));
            if (deleteGuard)
                await store.Operations.SendAsync(new DeleteCompareExchangeValueOperation<object>(guardKey, guard.Index));
            else
                await store.Operations.SendAsync(new PutCompareExchangeValueOperation<object>(guardKey, guard.Value, guard.Index));

            var conflict = await Assert.ThrowsAsync<ClusterTransactionConcurrencyException>(() => loser.SaveChangesAsync());
            var violation = Assert.Single(conflict.ConcurrencyViolations);
            Assert.Equal(ViolationOnType.Document, violation.Type);
        }

        await AssertReadDoesNotHangAsync(store, id);
    }

    [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.ClientApi)]
    [RavenData(DatabaseMode = RavenDatabaseMode.All)]
    public async Task Conflict_ShouldRememberTheHighestIndex(Options options)
    {
        using var winnerStore = GetDocumentStore(options);
        await SaveUserAsync(winnerStore, "users/1", "winner");
        await SaveUserAsync(winnerStore, "users/2", "winner");

        using var loserStore = new DocumentStore();
        loserStore.Urls = winnerStore.Urls;
        loserStore.Database = winnerStore.Database;
        loserStore.Initialize();
        using var loser = loserStore.OpenAsyncSession(ClusterWide);
        await loser.StoreAsync(new User { Name = "loser" }, "users/1");
        await loser.StoreAsync(new User { Name = "loser" }, "users/2");
        var conflict = await Assert.ThrowsAsync<ClusterTransactionConcurrencyException>(() => loser.SaveChangesAsync());

        Assert.Equal(2, conflict.ConcurrencyViolations.Length);
        var highestIndex = conflict.ConcurrencyViolations.Max(x => x.Actual);
        Assert.True(conflict.ConcurrencyViolations[0].Actual < highestIndex);

        Assert.Equal(highestIndex, loserStore.GetLastTransactionIndex(loserStore.Database));
        Assert.Equal(highestIndex, loser.Advanced.SessionInfo.LastClusterTransactionIndex);

        // A later conflict with a lower index doesn't lower it.
        loser.Advanced.Clear();
        await loser.StoreAsync(new User { Name = "loser" }, "users/1");
        conflict = await Assert.ThrowsAsync<ClusterTransactionConcurrencyException>(() => loser.SaveChangesAsync());

        Assert.True(Assert.Single(conflict.ConcurrencyViolations).Actual < highestIndex);
        Assert.Equal(highestIndex, loser.Advanced.SessionInfo.LastClusterTransactionIndex);

        // A regular save doesn't clear the remembered index.
        using var regular = loserStore.OpenAsyncSession();
        await regular.StoreAsync(new User { Name = "regular" }, "users/3");
        await regular.SaveChangesAsync();

        Assert.Equal(highestIndex, regular.Advanced.SessionInfo.LastClusterTransactionIndex);
    }

    [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.CompareExchange | RavenTestCategory.ClientApi)]
    [RavenData(true, DatabaseMode = RavenDatabaseMode.All)]
    [RavenData(false, DatabaseMode = RavenDatabaseMode.All)]
    public async Task ReadAfterTombstoneCleanupAndDatabaseReload_ShouldNotHang(Options options, bool conflict)
    {
        const string key = "emails/a@example.com";

        using var server = GetNewServer();
        options.Server = server;
        options.RunInMemory = false;
        using var store = GetDocumentStore(options);
        Cluster.WaitForFirstCompareExchangeTombstonesClean(server);

        await store.Operations.SendAsync(new PutCompareExchangeValueOperation<string>(key, "users/1", index: 0));

        using (var session = store.OpenAsyncSession(ClusterWide))
        {
            var value = await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<string>(key);
            if (conflict)
            {
                value.Value = "users/2";
                await store.Operations.SendAsync(new DeleteCompareExchangeValueOperation<string>(key, value.Index));
                await Assert.ThrowsAsync<ClusterTransactionConcurrencyException>(() => session.SaveChangesAsync());
            }
            else
            {
                session.Advanced.ClusterTransaction.DeleteCompareExchangeValue(value);
                await session.SaveChangesAsync();
            }
        }

        Assert.NotNull(store.GetLastTransactionIndex(store.Database));

        await CompareExchangeTombstoneCleanerTestHelper.Clean([server], store.Database, ignoreClustrTrx: true);

        using (server.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (context.OpenReadTransaction())
            Assert.Equal(0, server.ServerStore.Cluster.GetNumberOfCompareExchangeTombstones(context, store.Database));

        var database = await GetDocumentDatabaseInstanceForAsync(store, options.DatabaseMode, "users/1", server);
        Assert.True(server.ServerStore.DatabasesLandlord.UnloadDirectly(database.Name));

        await AssertReadDoesNotHangAsync(store, "users/1");
    }

    [RavenFact(RavenTestCategory.ClusterTransactions | RavenTestCategory.Sharding)]
    public async Task DocumentBehindACommandOfAnotherShard_ShouldBeWritten()
    {
        // The worker of each shard reads one command at a time.
        var options = Options.ForMode(RavenDatabaseMode.Sharded);
        options.ModifyDatabaseRecord += record => record.Settings[RavenConfiguration.GetKey(x => x.Cluster.MaxClusterTransactionsBatchSize)] = "1";
        using var store = GetDocumentStore(options);

        var sharding = await Sharding.GetShardingConfigurationAsync(store);
        var shards = sharding.Shards.Keys.ToArray();
        var first = Sharding.GetRandomIdForShard(sharding, shards[0]);
        var other = Sharding.GetRandomIdForShard(sharding, shards[1]);
        var last = Sharding.GetRandomIdForShard(sharding, shards[0]);

        using var allowDocumentWrite = new ManualResetEventSlim();
        var writePaused = await PauseDocumentWritesAsync(store, options, first, allowDocumentWrite);
        var saves = new List<Task>();

        try
        {
            saves.Add(SaveUserAsync(store, first, "first"));
            await writePaused.WaitAsync(TimeSpan.FromSeconds(30));

            foreach (var id in new[] { other, last })
            {
                saves.Add(SaveUserAsync(store, id, id));
                var guard = new GetCompareExchangeValueOperation<object>(ClusterWideTransactionHelper.GetAtomicGuardKey(id));
                await AssertWaitForNotNullAsync(() => store.Operations.SendAsync(guard));
            }
        }
        finally
        {
            allowDocumentWrite.Set();
        }

        await Task.WhenAll(saves).WaitAsync(TimeSpan.FromSeconds(15));

        using var session = store.OpenAsyncSession();
        Assert.Equal(last, (await session.LoadAsync<User>(last))?.Name);
    }

    // Holds the server just before it writes the documents. The returned task completes when the server gets there.
    private async Task<Task> PauseDocumentWritesAsync(IDocumentStore store, Options options, string id, ManualResetEventSlim allowDocumentWrite)
    {
        var writePaused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var database = await GetDocumentDatabaseInstanceForAsync(store, options.DatabaseMode, id);
        var testing = database.ForTestingPurposesOnly();
        testing.BeforeExecutingClusterTransactions = () =>
        {
            testing.BeforeExecutingClusterTransactions = null;
            writePaused.TrySetResult();
            allowDocumentWrite.Wait(TimeSpan.FromSeconds(60));
        };
        return writePaused.Task;
    }

    // Gives the read a second to return too early, and only then lets the server write the documents.
    private static async Task<User> ReadWhileWritesArePausedAsync(IDocumentStore store, string id, ManualResetEventSlim allowDocumentWrite)
    {
        using var session = store.OpenAsyncSession();
        var read = session.LoadAsync<User>(id);
        await Task.WhenAny(read, Task.Delay(TimeSpan.FromSeconds(1)));
        allowDocumentWrite.Set();
        return await read;
    }

    private static async Task AssertReadDoesNotHangAsync(IDocumentStore store, string id)
    {
        using var session = store.OpenAsyncSession();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var exception = await Record.ExceptionAsync(() => session.LoadAsync<User>(id, timeout.Token));

        Assert.True(exception == null, $"The read didn't finish within 15 seconds: {exception}");
    }

    private static async Task RegisterAsync(IDocumentStore store, string id, string name)
    {
        using var session = store.OpenAsyncSession(ClusterWide);
        session.Advanced.ClusterTransaction.CreateCompareExchangeValue("emails/a@example.com", id);
        await session.StoreAsync(new User { Name = name }, id);
        await session.SaveChangesAsync();
    }

    private static async Task<long?> DeleteAsync(IDocumentStore store, string id)
    {
        using var session = store.OpenAsyncSession(ClusterWide);
        session.Delete(await session.LoadAsync<User>(id));
        await session.SaveChangesAsync();
        return session.Advanced.SessionInfo.LastClusterTransactionIndex;
    }

    private static async Task SaveUserAsync(IDocumentStore store, string id, string name)
    {
        using var session = store.OpenAsyncSession(ClusterWide);
        await session.StoreAsync(new User { Name = name }, id);
        await session.SaveChangesAsync();
    }

    private static void SaveUser(IDocumentStore store, string id, string name)
    {
        using var session = store.OpenSession(ClusterWide);
        session.Store(new User { Name = name }, id);
        session.SaveChanges();
    }
}
