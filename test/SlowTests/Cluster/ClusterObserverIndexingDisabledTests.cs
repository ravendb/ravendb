using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Conventions;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Client.Util;
using Raven.Server;
using Raven.Server.Config;
using Raven.Server.Documents;
using Raven.Server.ServerWide.Commands;
using Raven.Server.ServerWide.Maintenance;
using SlowTests.Core.Utils.Entities;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;
using QueryOperationContext = Raven.Server.Documents.Indexes.QueryOperationContext;

namespace SlowTests.Cluster
{
    public class ClusterObserverIndexingDisabledTests : ClusterTestBase
    {
        private const string IndexName = "Users/ByName";

        public ClusterObserverIndexingDisabledTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Cluster | RavenTestCategory.Indexes)]
        public async Task Node_is_promoted_back_from_rehab_when_indexing_is_disabled_for_the_database()
        {
            var settings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Cluster.StabilizationTime)] = "1",
                [RavenConfiguration.GetKey(x => x.Cluster.MoveToRehabGraceTime)] = "5",
            };

            // not in memory: the database is unloaded and reloaded on the nodes
            var (nodes, leader) = await CreateRaftCluster(3, shouldRunInMemory: false, leaderIndex: 0, customSettings: settings);

            using (var store = GetDocumentStore(new Options
            {
                Server = leader,
                ReplicationFactor = 3,
                RunInMemory = false
            }))
            {
                var dbName = store.Database;

                await store.Maintenance.SendAsync(new PutIndexesOperation(new IndexDefinition
                {
                    Name = IndexName,
                    Maps = { "from u in docs.Users select new { u.Name }" }
                }));

                // writes go to the leader only, so nothing waits on the node we take down
                using var writer = new DocumentStore
                {
                    Urls = new[] { leader.WebUrl },
                    Database = dbName,
                    Conventions = new DocumentConventions { DisableTopologyUpdates = true }
                }.Initialize();

                await StoreUsersAsync(writer, from: 0, count: 10);
                WaitForIndexingInTheCluster(store, dbName, TimeSpan.FromMinutes(1));

                // what Studio's "Disable indexing" on the databases view does: sets Indexing.Disable in the database record
                var (raftIndex, _) = await leader.ServerStore.ToggleDatabasesStateAsync(
                    ToggleDatabasesStateCommand.Parameters.ToggleType.Indexes, new[] { dbName }, disable: true, RaftIdGenerator.NewId());
                await Cluster.WaitForRaftIndexToBeAppliedInClusterAsync(raftIndex, nodes: nodes);

                // the setting is read when the database loads
                foreach (var node in nodes)
                {
                    var landlord = node.ServerStore.DatabasesLandlord;
                    (await landlord.UnloadAndLockDatabase(dbName, "test"))?.Dispose();
                    var database = await landlord.TryGetOrCreateResourceStore(dbName);
                    Assert.True(database.Configuration.Indexing.Disabled);
                }

                Assert.True(await WaitForValueAsync(async () => (await GetTopologyAsync(store)).Members.Count, 3) == 3,
                    Describe(await GetTopologyAsync(store)));

                // take the database down on a follower long enough for the observer to move it to rehab
                var rehabNode = nodes.First(n => n != leader);
                var rehabTag = rehabNode.ServerStore.NodeTag;
                var rehabLandlord = rehabNode.ServerStore.DatabasesLandlord;

                var hangingLoad = new TaskCompletionSource<DocumentDatabase>(TaskCreationOptions.RunContinuationsAsynchronously);
                var replaced = await rehabLandlord.DatabasesCache.ForTestingPurposesOnly().Replace(dbName, hangingLoad.Task);
                replaced.Dispose();

                var movedToRehab = await WaitForValueAsync(async () => (await GetTopologyAsync(store)).Rehabs.Contains(rehabTag), true, timeout: 60_000, interval: 200);
                Assert.True(movedToRehab, Describe(await GetTopologyAsync(store)));

                // documents written meanwhile reach the node after it comes back, and its index never indexes them
                await StoreUsersAsync(writer, from: 10, count: 10);

                // in the first observer round after the database loads, the node's previous report is the 'Loading' one (last etag 0),
                // so the index check passes if replication happens to finish by then. Hold promotion until the observer
                // has seen the node loaded and caught up, which is where the node stays after a real restart.
                leader.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().PreventNodePromotion = true;

                if (rehabLandlord.DatabasesCache.TryRemove(dbName, hangingLoad.Task))
                    hangingLoad.TrySetCanceled();

                var reloaded = await rehabLandlord.TryGetOrCreateResourceStore(dbName);
                Assert.True(reloaded.Configuration.Indexing.Disabled);

                var replicated = await WaitForValueAsync(() => reloaded.DocumentsStorage.GetNumberOfDocuments(), 20L, timeout: 60_000, interval: 200);
                Assert.Equal(20L, replicated);

                AssertIndexIsStaleAndNotRunning(reloaded);

                await AllowPromotionOnceTheObserverSeesTheStaleIndexAsync(leader, store, rehabTag);

                var topology = await WaitForMemberAsync(store, rehabTag);
                Assert.Empty(topology.Rehabs);
            }
        }

        [RavenFact(RavenTestCategory.Cluster | RavenTestCategory.Indexes)]
        public async Task New_replica_is_promoted_when_indexing_is_disabled_for_the_database()
        {
            var settings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Cluster.StabilizationTime)] = "1",
            };

            var (nodes, leader) = await CreateRaftCluster(3, leaderIndex: 0, customSettings: settings);

            var newNode = nodes.First(n => n != leader);
            var newTag = newNode.ServerStore.NodeTag;
            var members = nodes.Where(n => n != newNode).Select(n => n.ServerStore.NodeTag).ToList();

            using (var store = GetDocumentStore(new Options
            {
                Server = leader,
                ReplicationFactor = 2,
                ModifyDatabaseRecord = r =>
                {
                    r.Topology = new DatabaseTopology { Members = members, ReplicationFactor = 2 };
                    r.Settings[RavenConfiguration.GetKey(x => x.Indexing.Disabled)] = "true";
                }
            }))
            {
                var dbName = store.Database;

                await store.Maintenance.SendAsync(new PutIndexesOperation(new IndexDefinition
                {
                    Name = IndexName,
                    Maps = { "from u in docs.Users select new { u.Name }" }
                }));

                await StoreUsersAsync(store, from: 0, count: 10);

                // see the rehab test: the first observer round can pass the index check by chance
                leader.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().PreventNodePromotion = true;

                var added = await store.Maintenance.Server.SendAsync(new AddDatabaseNodeOperation(dbName, newTag));
                await Cluster.WaitForRaftIndexToBeAppliedInClusterAsync(added.RaftCommandIndex, nodes: nodes);

                var database = await newNode.ServerStore.DatabasesLandlord.TryGetOrCreateResourceStore(dbName);
                Assert.True(database.Configuration.Indexing.Disabled);

                var replicated = await WaitForValueAsync(() => database.DocumentsStorage.GetNumberOfDocuments(), 10L, timeout: 60_000, interval: 200);
                Assert.Equal(10L, replicated);

                AssertIndexIsStaleAndNotRunning(database);

                await AllowPromotionOnceTheObserverSeesTheStaleIndexAsync(leader, store, newTag);

                var topology = await WaitForMemberAsync(store, newTag);
                Assert.Empty(topology.Promotables);
            }
        }

        private static void AssertIndexIsStaleAndNotRunning(DocumentDatabase database)
        {
            var index = database.IndexStore.GetIndex(IndexName);
            Assert.NotNull(index);
            Assert.Equal(IndexState.Normal, index.State);
            Assert.Equal(IndexRunningStatus.Disabled, index.Status);

            using (var context = QueryOperationContext.Allocate(database, index))
            using (context.OpenReadTransaction())
                Assert.True(index.IsStale(context));
        }

        private async Task AllowPromotionOnceTheObserverSeesTheStaleIndexAsync(RavenServer leader, IDocumentStore store, string nodeTag)
        {
            var dbName = store.Database;

            var observerSeesStaleIndex = await WaitForValueAsync(() =>
            {
                var stats = leader.ServerStore.ClusterMaintenanceSupervisor?.GetStats();
                if (stats == null || stats.TryGetValue(nodeTag, out var nodeReport) == false || nodeReport?.Report == null ||
                    nodeReport.Report.TryGetValue(dbName, out var dbReport) == false ||
                    dbReport.LastIndexStats.TryGetValue(IndexName, out var indexReport) == false)
                    return false;

                return dbReport.Status is DatabaseStatus.Loaded or DatabaseStatus.NoChange &&
                       indexReport.IsStale &&
                       dbReport.LastEtag > indexReport.LastIndexedEtag;
            }, true, timeout: 60_000, interval: 200);
            Assert.True(observerSeesStaleIndex);

            // a few more observer rounds, so the previous report the observer compares against is a loaded one too
            await Task.Delay(TimeSpan.FromSeconds(3));
            Output.WriteLine($"before allowing promotion: {Describe(await GetTopologyAsync(store))}");
            leader.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().PreventNodePromotion = false;
        }

        private async Task<DatabaseTopology> WaitForMemberAsync(IDocumentStore store, string nodeTag)
        {
            var promoted = await WaitForValueAsync(async () => (await GetTopologyAsync(store)).Members.Contains(nodeTag), true, timeout: 30_000, interval: 500);

            var topology = await GetTopologyAsync(store);
            Output.WriteLine(Describe(topology));
            Assert.True(promoted, $"Node {nodeTag} was not promoted: {Describe(topology)}");
            return topology;
        }

        private static async Task StoreUsersAsync(IDocumentStore store, int from, int count)
        {
            using (var session = store.OpenAsyncSession())
            {
                for (var i = from; i < from + count; i++)
                    await session.StoreAsync(new User { Name = $"user-{i}" }, $"users/{i}");

                await session.SaveChangesAsync();
            }
        }

        private static async Task<DatabaseTopology> GetTopologyAsync(IDocumentStore store)
        {
            var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
            return record.Topology;
        }

        private static string Describe(DatabaseTopology t) =>
            $"Members=[{string.Join(",", t.Members)}] Promotables=[{string.Join(",", t.Promotables)}] Rehabs=[{string.Join(",", t.Rehabs)}] " +
            $"DemotionReasons={{{string.Join("; ", t.DemotionReasons.Select(x => $"{x.Key}: {x.Value.ReplaceLineEndings(" | ")}"))}}}";
    }
}
