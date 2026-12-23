using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Server;
using Raven.Server.Config;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Replication
{
    public class SenderLastEtagWithoutRowTests : ReplicationTestBase
    {
        public SenderLastEtagWithoutRowTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Cluster | RavenTestCategory.Replication)]
        public async Task NewNodeBecomesMember_WhenTheMentorsLastEtagHasNoRow()
        {
            var settings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Cluster.StabilizationTime)] = "1"
            };
            var (nodes, leader) = await CreateRaftCluster(2, leaderIndex: 0, customSettings: settings);
            var mentorTag = leader.ServerStore.NodeTag;
            RavenServer newNode = nodes[0] == leader ? nodes[1] : nodes[0];
            var newTag = newNode.ServerStore.NodeTag;

            using (var source = GetDocumentStore(OnNodeOnly(leader, mentorTag)))
            using (var store = GetDocumentStore(OnNodeOnly(leader, mentorTag)))
            {
                var mentor = await leader.ServerStore.DatabasesLandlord.TryGetOrCreateResourceStore(store.Database);

                // The documents and the delete of the last one arrive by replication, so the change vector entries
                // are the source's and the mentor has no entry of its own for its last etag.
                for (int i = 1; i <= 5; i++)
                    await PutUser(source, "users/" + i);

                var replication = await SetupReplicationAsync(source, store);
                Assert.True(WaitForDocument(store, "users/5"));

                using (var session = source.OpenAsyncSession())
                {
                    session.Delete("users/5");
                    await session.SaveChangesAsync();
                }
                Assert.True(WaitForDocumentDeletion(store, "users/5"));

                await source.Maintenance.SendAsync(new DeleteOngoingTaskOperation(replication[0].TaskId, OngoingTaskType.Replication));

                // Purging the tombstone leaves the mentor's last etag without a row.
                Assert.Equal(1, await mentor.TombstoneCleaner.ExecuteCleanup());

                var added = await store.Maintenance.Server.SendAsync(new AddDatabaseNodeOperation(store.Database, newTag));
                await Cluster.WaitForRaftIndexToBeAppliedInClusterAsync(added.RaftCommandIndex, nodes: nodes);

                // No further write: the mentor's sender must still reach its last etag, or the new node stays Promotable.
                Assert.True(await IsMemberWithin(store, newTag, TimeSpan.FromSeconds(30)));
            }
        }

        private static Options OnNodeOnly(RavenServer server, string nodeTag)
        {
            return new Options
            {
                Server = server,
                ReplicationFactor = 1,
                ModifyDatabaseRecord = record => record.Topology = new DatabaseTopology { Members = new List<string> { nodeTag }, ReplicationFactor = 1 }
            };
        }

        private static async Task PutUser(IDocumentStore store, string id)
        {
            using (var session = store.OpenAsyncSession())
            {
                await session.StoreAsync(new User { Name = id }, id);
                await session.SaveChangesAsync();
            }
        }

        private static async Task<bool> IsMemberWithin(IDocumentStore store, string nodeTag, TimeSpan timeout)
        {
            var sw = Stopwatch.StartNew();
            while (sw.Elapsed < timeout)
            {
                var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
                if (record.Topology.Members.Contains(nodeTag))
                    return true;

                await Task.Delay(250);
            }

            return false;
        }

        private class User
        {
            public string Name { get; set; }
        }
    }
}
