using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client.ServerWide.Operations;
using Raven.Client.Util;
using Raven.Server;
using Raven.Server.Config;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;
using static SlowTests.ExtensionPoints.DatabaseEventExecTestHelper;

namespace SlowTests.ExtensionPoints
{
    public class DatabaseEventExecClusterTests : ClusterTestBase
    {
        public DatabaseEventExecClusterTests(ITestOutputHelper output) : base(output)
        {
        }

        // bash passes the '--' sentinel through to the script, so the database name is $3 and the deletion
        // kind $4; PowerShell's binder consumes it, so they bind to the second and third parameters
        private static string EchoNameAndKindScript => Script(
            posix: "#!/bin/bash\necho \"$3 $4\" >> \"$1\"\nexit 0\n",
            windows: @"
param([string]$outputPath, [string]$dbName, [string]$kind)
Add-Content $outputPath ""$dbName $kind""
exit 0");

        private static (string ScriptFile, string[] OutputFiles) NewTempPaths(int numberOfNodes)
        {
            return (NewScriptPath(), Enumerable.Range(0, numberOfNodes).Select(_ => NewOutputPath()).ToArray());
        }

        private static string[] ReadLines(string outputFile)
        {
            return File.ReadAllLines(outputFile).Select(x => x.Trim()).Where(x => string.IsNullOrEmpty(x) == false).ToArray();
        }

        private static string[] WhoRan(List<RavenServer> nodes, string[] outputFiles)
        {
            return outputFiles
                .Select((file, index) => (file, index))
                .Where(x => File.Exists(x.file))
                .Select(x => $"node {nodes[x.index].ServerStore.NodeTag}")
                .ToArray();
        }

        /// <summary>
        /// One settings dictionary per node, each pointing the hook at its own output file so we can tell
        /// which node ran it. NOTE: when customSettingsList is supplied, DefaultClusterSettings and the
        /// election timeout are NOT merged in for us - each dictionary must carry them itself.
        /// </summary>
        private List<IDictionary<string, string>> BuildPerNodeSettings(string scriptFile, string[] outputFiles)
        {
            List<IDictionary<string, string>> customSettingsList = new List<IDictionary<string, string>>();

            for (int i = 0; i < outputFiles.Length; i++)
            {
                Dictionary<string, string> settings = new Dictionary<string, string>(DefaultClusterSettings)
                {
                    [RavenConfiguration.GetKey(x => x.Cluster.ElectionTimeout)] = "300"
                };

                ConfigureHook(settings, scriptFile, outputFiles[i]);
                customSettingsList.Add(settings);
            }

            return customSettingsList;
        }

        [RavenFact(RavenTestCategory.Cluster | RavenTestCategory.Configuration)]
        public async Task OnDatabaseDelete_FiresOnceOnTheLeaderOnly()
        {
            const int numberOfNodes = 3;
            (string scriptFile, string[] outputFiles) = NewTempPaths(numberOfNodes);

            try
            {
                File.WriteAllText(scriptFile, EchoNameAndKindScript);

                (List<RavenServer> nodes, RavenServer leader) = await CreateRaftCluster(
                    numberOfNodes, leaderIndex: 0, customSettingsList: BuildPerNodeSettings(scriptFile, outputFiles), watcherCluster: true);

                int leaderIndex = nodes.IndexOf(leader);
                Assert.True(leaderIndex >= 0, "Could not identify the leader among the cluster nodes.");

                using (var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = numberOfNodes }))
                {
                    string databaseName = store.Database;

                    await store.Maintenance.Server.SendAsync(new DeleteDatabasesOperation(databaseName, hardDelete: true));

                    bool leaderRanTheHook = await WaitForValueAsync(() => File.Exists(outputFiles[leaderIndex]), true, timeout: 30_000);
                    Assert.True(leaderRanTheHook, "The leader did not run the deletion hook.");

                    // give any other node that was going to run it a fair chance to do so
                    await Task.Delay(TimeSpan.FromSeconds(3));

                    string[] whoRan = WhoRan(nodes, outputFiles);

                    Assert.Equal(new[] { $"node {leader.ServerStore.NodeTag}" }, whoRan);

                    // and exactly one invocation on that node, not one per replica
                    Assert.Equal(new[] { $"{databaseName} hard" }, ReadLines(outputFiles[leaderIndex]));
                }
            }
            finally
            {
                TryDelete(outputFiles.Append(scriptFile).ToArray());
            }
        }

        [RavenFact(RavenTestCategory.Cluster | RavenTestCategory.Configuration)]
        public async Task OnDatabaseDelete_WhenRemovingOneNodeAndOthersRemain_HookDoesNotFire()
        {
            const int numberOfNodes = 3;
            (string scriptFile, string[] outputFiles) = NewTempPaths(numberOfNodes);

            try
            {
                File.WriteAllText(scriptFile, EchoNameAndKindScript);

                (List<RavenServer> nodes, RavenServer leader) = await CreateRaftCluster(
                    numberOfNodes, leaderIndex: 0, customSettingsList: BuildPerNodeSettings(scriptFile, outputFiles), watcherCluster: true);

                using (var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = numberOfNodes }))
                {
                    string databaseName = store.Database;

                    // shrink the replication factor rather than delete the database. Two nodes still hold a
                    // copy, so this is not a whole-database deletion and the hook must stay silent.
                    RavenServer nodeToRemove = nodes.First(x => x != leader);
                    await store.Maintenance.Server.SendAsync(new DeleteDatabasesOperation(databaseName, hardDelete: true,
                        fromNode: nodeToRemove.ServerStore.NodeTag, timeToWaitForConfirmation: TimeSpan.FromSeconds(30)));

                    await Task.Delay(TimeSpan.FromSeconds(5));

                    string[] whoRan = WhoRan(nodes, outputFiles);

                    Assert.Empty(whoRan);

                    // the database itself is still there, just on fewer nodes
                    string[] names = await store.Maintenance.Server.SendAsync(new GetDatabaseNamesOperation(0, 1024));
                    Assert.Contains(databaseName, names);
                }
            }
            finally
            {
                TryDelete(outputFiles.Append(scriptFile).ToArray());
            }
        }

        [RavenFact(RavenTestCategory.Cluster | RavenTestCategory.Sharding | RavenTestCategory.Configuration)]
        public async Task OnDatabaseDelete_ShardedDatabase_FiresOnceOnTheLeaderOnlyWithTheBaseName()
        {
            const int numberOfNodes = 3;
            (string scriptFile, string[] outputFiles) = NewTempPaths(numberOfNodes);

            try
            {
                File.WriteAllText(scriptFile, EchoNameAndKindScript);

                (List<RavenServer> nodes, RavenServer leader) = await CreateRaftCluster(
                    numberOfNodes, leaderIndex: 0, customSettingsList: BuildPerNodeSettings(scriptFile, outputFiles), watcherCluster: true);

                int leaderIndex = nodes.IndexOf(leader);

                // shard replicas spread over every node, so each node holds and deletes several shard databases
                Options options = Sharding.GetOptionsForCluster(leader, shards: 3, shardReplicationFactor: 2, orchestratorReplicationFactor: numberOfNodes);

                using (var store = Sharding.GetDocumentStore(options))
                {
                    string databaseName = store.Database;

                    await store.Maintenance.Server.SendAsync(new DeleteDatabasesOperation(databaseName, hardDelete: true));

                    bool leaderRanTheHook = await WaitForValueAsync(() => File.Exists(outputFiles[leaderIndex]), true, timeout: 30_000);
                    Assert.True(leaderRanTheHook, "The leader did not run the deletion hook.");

                    // give a per-node or per-shard firing a fair chance to show up
                    await Task.Delay(TimeSpan.FromSeconds(3));

                    Assert.Equal(new[] { $"node {leader.ServerStore.NodeTag}" }, WhoRan(nodes, outputFiles));

                    // one invocation for the whole database, under its base name - not one per shard or per replica
                    Assert.Equal(new[] { $"{databaseName} hard" }, ReadLines(outputFiles[leaderIndex]));
                }
            }
            finally
            {
                TryDelete(outputFiles.Append(scriptFile).ToArray());
            }
        }

        [RavenFact(RavenTestCategory.Cluster | RavenTestCategory.Configuration)]
        public async Task OnDatabaseDelete_PerNodeDeleteWhileWholeDeletionIsPending_DoesNotFireAgain()
        {
            const int numberOfNodes = 3;
            (string scriptFile, string[] outputFiles) = NewTempPaths(numberOfNodes);

            try
            {
                File.WriteAllText(scriptFile, EchoNameAndKindScript);

                (List<RavenServer> nodes, RavenServer leader) = await CreateRaftCluster(
                    numberOfNodes, leaderIndex: 0, customSettingsList: BuildPerNodeSettings(scriptFile, outputFiles), watcherCluster: true);

                int leaderIndex = nodes.IndexOf(leader);

                using (var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = numberOfNodes, DeleteDatabaseOnDispose = false }))
                {
                    string databaseName = store.Database;

                    // with one node down its deletion is never confirmed, so the record stays pending deletion
                    RavenServer offlineNode = nodes.First(x => x != leader);
                    string offlineNodeTag = offlineNode.ServerStore.NodeTag;
                    await DisposeServerAndWaitForFinishOfDisposalAsync(offlineNode);

                    await leader.ServerStore.DeleteDatabaseAsync(databaseName, hardDelete: false, fromNodes: null, RaftIdGenerator.NewId());

                    bool leaderRanTheHook = await WaitForValueAsync(() => File.Exists(outputFiles[leaderIndex]), true, timeout: 30_000);
                    Assert.True(leaderRanTheHook, "The leader did not run the deletion hook.");

                    // a per-node hard delete arrives while the whole-database deletion is still pending - the way the
                    // observer removes a redundant replica. Here the state machine accepts it (the pending node is still in
                    // the topology); for a shard replica whose topology is already empty it rejects it. Either way it
                    // notifies about the change while the record is pending deletion, which must not fire the hook again.
                    await leader.ServerStore.DeleteDatabaseAsync(databaseName, hardDelete: true, fromNodes: new[] { offlineNodeTag }, RaftIdGenerator.NewId());

                    await Task.Delay(TimeSpan.FromSeconds(3));

                    // exactly the one whole-database deletion, still reported as soft
                    Assert.Equal(new[] { $"{databaseName} soft" }, ReadLines(outputFiles[leaderIndex]));
                }
            }
            finally
            {
                TryDelete(outputFiles.Append(scriptFile).ToArray());
            }
        }
    }
}
