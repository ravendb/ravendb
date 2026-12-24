using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Client.Exceptions;
using Raven.Client.Exceptions.Database;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Sharding;
using Raven.Client.Util;
using Raven.Server.Config;
using Raven.Server.Documents.Handlers.Processors.OngoingTasks;
using Raven.Server.Logging;
using Raven.Server.ServerWide.Commands.PeriodicBackup;
using Raven.Server.Utils;
using Sparrow.Logging;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_28473 : ClusterTestBase
{
    public RavenDB_28473(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding | RavenTestCategory.Cluster)]
    public async Task RefusedBackupNowOfShardedDatabaseMustNotStartBackupOnOtherShards()
    {
        var (nodes, _) = await CreateRaftCluster(numberOfNodes: 2, leaderIndex: 0, customSettings: new Dictionary<string, string>(DefaultClusterSettings)
        {
            [RavenConfiguration.GetKey(x => x.Backup.MaxNumberOfConcurrentBackups)] = "1"
        });
        var fullNode = nodes[0];
        var freeNode = nodes[1];

        using var regularStore = GetDocumentStore(new Options
        {
            Server = fullNode,
            ModifyDatabaseRecord = r => r.Topology = new DatabaseTopology { Members = [fullNode.ServerStore.NodeTag] }
        });
        using var shardedStore = Sharding.GetDocumentStore(new Options
        {
            Server = fullNode,
            ModifyDatabaseRecord = r => r.Sharding = new ShardingConfiguration
            {
                Orchestrator = new OrchestratorConfiguration
                {
                    Topology = new OrchestratorTopology { Members = [fullNode.ServerStore.NodeTag, freeNode.ServerStore.NodeTag] }
                }
            }
        }, shards: new Dictionary<int, DatabaseTopology>
        {
            [0] = new() { Members = [fullNode.ServerStore.NodeTag] },
            [1] = new() { Members = [fullNode.ServerStore.NodeTag, freeNode.ServerStore.NodeTag] }
        });

        var shardedBackupPath = NewDataPath(suffix: "ShardedBackup", forceCreateDir: true);
        var shardedTaskId = await Sharding.Backup.UpdateConfigAsync(fullNode, Backup.CreateBackupConfiguration(shardedBackupPath), shardedStore);

        var freeNodeRunner = freeNode.ServerStore.ServerBackupRunner;
        var freeShardName = ShardHelper.ToShardName(shardedStore.Database, 1);
        var (responsibleNodeIndex, _) = await fullNode.ServerStore.SendToLeaderAsync(new UpdateResponsibleNodeForTasksCommand(new UpdateResponsibleNodeForTasksCommand.Parameters
        {
            ResponsibleNodePerDatabase = new Dictionary<string, List<ResponsibleNodeInfo>>
            {
                [freeShardName] = [new ResponsibleNodeInfo { TaskId = shardedTaskId, ResponsibleNode = freeNode.ServerStore.NodeTag }]
            }
        }, RaftIdGenerator.NewId()));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(responsibleNodeIndex, nodes);

        var nextBackup = await AssertWaitForNotNullAsync(() => Task.FromResult(freeNodeRunner.GetDatabaseStateByTaskId(freeShardName, shardedTaskId)?.NextBackup));
        var freeShard = freeNodeRunner.GetDatabaseStateByTaskId(freeShardName, shardedTaskId);

        var holdRegularBackup = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        await Backup.HoldBackupExecutionIfNeededAndInvoke(regularStore.Database, fullNode.ServerStore.ServerBackupRunner.ForTestingPurposesOnly(), async () =>
        {
            await Backup.UpdateConfigAndRunBackupAsync(fullNode, Backup.CreateBackupConfiguration(NewDataPath(suffix: "RegularBackup")), regularStore,
                opStatus: OperationStatus.InProgress);

            var refused = await Assert.ThrowsAsync<ConcurrentBackupsLimitReachedException>(() => shardedStore.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: true, shardedTaskId)));
            Assert.Contains($"on node '{fullNode.ServerStore.NodeTag}'", refused.Message);
            Assert.DoesNotContain($"on node '{freeNode.ServerStore.NodeTag}'", refused.Message);

            Assert.Equal(0, freeNodeRunner.ConcurrentBackups.CurrentNumberOfRunningBackups);
            Assert.False(freeShard.Running);
            Assert.Same(nextBackup, freeShard.NextBackup);

            var logger = RavenLogManager.Instance.CreateNullLogger();
            freeNodeRunner.ConcurrentBackups.TakePlace("OtherDatabase", "OtherBackup", logger);
            try
            {
                var refusedByBoth = await Assert.ThrowsAsync<ConcurrentBackupsLimitReachedException>(() => shardedStore.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: true, shardedTaskId)));
                Assert.Contains($"on node '{fullNode.ServerStore.NodeTag}'", refusedByBoth.Message);
                Assert.Contains($"on node '{freeNode.ServerStore.NodeTag}'", refusedByBoth.Message);
            }
            finally
            {
                freeNodeRunner.ConcurrentBackups.FinishBackup("OtherDatabase", "OtherBackup", backupStatus: null, elapsed: null, logger);
            }

            Assert.Equal(0, freeNodeRunner.ConcurrentBackups.CurrentNumberOfRunningBackups);

            var otherOperationId = Sharding.GetOrchestrator(shardedStore.Database, fullNode).Operations.GetNextOperationId();
            freeNodeRunner.HoldPlaceForBackupNow(freeShardName, shardedTaskId, otherOperationId, ignoreConcurrencyLimit: false);
            try
            {
                var alreadyStarting = await Assert.ThrowsAsync<BackupAlreadyRunningException>(() => shardedStore.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: true, shardedTaskId)));
                Assert.Contains("a backup of this task is already starting", alreadyStarting.Message);
                Assert.True(freeShard.Running);
            }
            finally
            {
                freeNodeRunner.GiveBackHeldPlace(freeShardName, shardedTaskId, otherOperationId);
            }

            Assert.Equal(0, freeNodeRunner.ConcurrentBackups.CurrentNumberOfRunningBackups);

            var freeNodeTestingStuff = freeNode.ServerStore.ForTestingPurposesOnly();
            freeNodeTestingStuff.SimulateLowMemory = true;
            freeNodeTestingStuff.IgnoreHealthChecksBeforeBackup = false;
            try
            {
                var lowMemory = await Assert.ThrowsAnyAsync<RavenException>(() => shardedStore.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: true, shardedTaskId, ignoreConcurrencyLimit: true)));
                Assert.Contains("the server is in low memory state", lowMemory.Message);
                Assert.False(fullNode.ServerStore.ServerBackupRunner.GetDatabaseStateByTaskId(ShardHelper.ToShardName(shardedStore.Database, 0), shardedTaskId).Running);
                Assert.False(freeShard.Running);
            }
            finally
            {
                freeNodeTestingStuff.IgnoreHealthChecksBeforeBackup = true;
                freeNodeTestingStuff.SimulateLowMemory = false;
            }

            var operation = await shardedStore.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: true, shardedTaskId, ignoreConcurrencyLimit: true));
            await operation.WaitForCompletionAsync(TimeSpan.FromMinutes(1));
            Assert.Equal(2, Directory.GetDirectories(shardedBackupPath).Length);
        }, holdRegularBackup);

        await WaitAndAssertForValueAsync(() => fullNode.ServerStore.ServerBackupRunner.ConcurrentBackups.CurrentNumberOfRunningBackups, 0);

        var acceptedOperation = await shardedStore.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: true, shardedTaskId));
        await acceptedOperation.WaitForCompletionAsync(TimeSpan.FromMinutes(1));
        Assert.Equal(4, Directory.GetDirectories(shardedBackupPath).Length);
        Assert.Equal(0, freeNodeRunner.ConcurrentBackups.CurrentNumberOfRunningBackups);
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding)]
    public async Task PlaceHeldForBackupNowMustBeUsedByItsBackupOrGivenBackAfterTheTimeout()
    {
        using var server = GetNewServer(new ServerCreationOptions
        {
            CustomSettings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Backup.MaxNumberOfConcurrentBackups)] = "1",
                [RavenConfiguration.GetKey(x => x.Cluster.OperationTimeout)] = "10"
            }
        });
        using var store = Sharding.GetDocumentStore(new Options { Server = server });
        var taskId = await Sharding.Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder")), store);

        var shardName = ShardHelper.ToShardName(store.Database, 0);
        var shard = await Databases.GetDocumentDatabaseInstanceFor(server, store, shardName);
        var runner = server.ServerStore.ServerBackupRunner;
        var counter = runner.ConcurrentBackups;
        var orchestrator = Sharding.GetOrchestrator(store.Database, server);
        var nextBackup = await AssertWaitForNotNullAsync(() => Task.FromResult(runner.GetDatabaseStateByTaskId(shardName, taskId)?.NextBackup));
        var backupState = runner.GetDatabaseStateByTaskId(shardName, taskId);

        var heldFor = Stopwatch.StartNew();
        var expiredOperationId = orchestrator.Operations.GetNextOperationId();
        runner.HoldPlaceForBackupNow(shardName, taskId, expiredOperationId, ignoreConcurrencyLimit: false);
        Assert.True(backupState.Running);
        Assert.Equal(1, counter.CurrentNumberOfRunningBackups);

        await WaitAndAssertForValueAsync(() => counter.CurrentNumberOfRunningBackups, 0, timeout: 45_000);
        Assert.True(heldFor.Elapsed > TimeSpan.FromSeconds(15), $"The place was given back after {heldFor.Elapsed}.");
        Assert.False(backupState.Running);
        Assert.Same(nextBackup, backupState.NextBackup);

        runner.StartBackupNowTask(shard, taskId, isFullBackup: true, expiredOperationId);
        await WaitAndAssertForValueAsync(() => shard.Operations.GetOperation(expiredOperationId)?.State.Status, OperationStatus.Completed, timeout: 60_000);
        await WaitAndAssertForValueAsync(() => counter.CurrentNumberOfRunningBackups, 0);

        var operationId = orchestrator.Operations.GetNextOperationId();
        runner.HoldPlaceForBackupNow(shardName, taskId, operationId, ignoreConcurrencyLimit: false);

        var holdBackup = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        await Backup.HoldBackupExecutionIfNeededAndInvoke(shardName, runner.ForTestingPurposesOnly(), () =>
        {
            runner.StartBackupNowTask(shard, taskId, isFullBackup: true, operationId);
            runner.GiveBackHeldPlace(shardName, taskId, operationId);

            Assert.True(backupState.Running);
            Assert.Equal(1, counter.CurrentNumberOfRunningBackups);
            return Task.CompletedTask;
        }, holdBackup);

        await WaitAndAssertForValueAsync(() => shard.Operations.GetOperation(operationId)?.State.Status, OperationStatus.Completed, timeout: 60_000);
        await WaitAndAssertForValueAsync(() => counter.CurrentNumberOfRunningBackups, 0);
        Assert.False(backupState.Running);

        var disabledOperationId = orchestrator.Operations.GetNextOperationId();
        runner.HoldPlaceForBackupNow(shardName, taskId, disabledOperationId, ignoreConcurrencyLimit: false);
        await store.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(taskId, OngoingTaskType.Backup, disable: true));
        await WaitAndAssertForValueAsync(() => backupState.Configuration.Disabled, true);

        var disabled = Assert.Throws<InvalidOperationException>(() => runner.StartBackupNowTask(shard, taskId, isFullBackup: true, disabledOperationId));
        Assert.Contains("was disabled or removed while its backup was starting", disabled.Message);
        Assert.False(backupState.Running);
        Assert.Equal(0, counter.CurrentNumberOfRunningBackups);

        await store.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(taskId, OngoingTaskType.Backup, disable: false));
        await WaitAndAssertForValueAsync(() => backupState.Configuration.Disabled, false);

        var refusedOperationId = orchestrator.Operations.GetNextOperationId();
        runner.HoldPlaceForBackupNow(shardName, taskId, refusedOperationId, ignoreConcurrencyLimit: false);
        await store.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(taskId, OngoingTaskType.Backup, disable: true));
        await WaitAndAssertForValueAsync(() => backupState.Configuration.Disabled, true);
        using (var commands = store.Commands(shardName))
            await commands.ExecuteAsync(new GiveBackBackupPlaceCommand(taskId, refusedOperationId));
        Assert.False(backupState.Running);
        Assert.Equal(0, counter.CurrentNumberOfRunningBackups);

        await store.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(taskId, OngoingTaskType.Backup, disable: false));
        await WaitAndAssertForValueAsync(() => backupState.Configuration.Disabled, false);
        runner.HoldPlaceForBackupNow(shardName, taskId, orchestrator.Operations.GetNextOperationId(), ignoreConcurrencyLimit: false);
        await store.Maintenance.SendAsync(new DeleteOngoingTaskOperation(taskId, OngoingTaskType.Backup));
        await AssertWaitForNullAsync(() => Task.FromResult(runner.GetDatabaseStateByTaskId(shardName, taskId)));
        await WaitAndAssertForValueAsync(() => counter.CurrentNumberOfRunningBackups, 0, timeout: 45_000);
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding)]
    public async Task ShardThatDoesNotAnswerMustRefuseBackupNowOfShardedDatabase()
    {
        using var server = GetNewServer(new ServerCreationOptions
        {
            CustomSettings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Cluster.OperationTimeout)] = "10"
            }
        });
        using var store = Sharding.GetDocumentStore(new Options { Server = server });
        var backupPath = NewDataPath(suffix: "BackupFolder", forceCreateDir: true);
        var taskId = await Sharding.Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(backupPath), store);

        var runner = server.ServerStore.ServerBackupRunner;
        var answeringShard = await AssertWaitForNotNullAsync(() => Task.FromResult(runner.GetDatabaseStateByTaskId(ShardHelper.ToShardName(store.Database, 0), taskId)));
        var otherShard = await AssertWaitForNotNullAsync(() => Task.FromResult(runner.GetDatabaseStateByTaskId(ShardHelper.ToShardName(store.Database, 2), taskId)));
        var stuckShard = await AssertWaitForNotNullAsync(() => Task.FromResult(runner.GetDatabaseStateByTaskId(ShardHelper.ToShardName(store.Database, 1), taskId)));

        using var shardIsStuck = new ManualResetEventSlim();
        using var releaseShard = new ManualResetEventSlim();
        var stuckShardTask = Task.Run(() =>
        {
            lock (runner.BackupsPerDatabasePerTaskId[stuckShard.DatabaseName])
            {
                shardIsStuck.Set();
                releaseShard.Wait(TimeSpan.FromMinutes(1));
            }
        });

        try
        {
            Assert.True(shardIsStuck.Wait(TimeSpan.FromSeconds(15)));

            using (var closeRequest = new CancellationTokenSource())
            {
                var closedRequest = store.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: true, taskId), closeRequest.Token);
                await WaitAndAssertForValueAsync(() => answeringShard.Running.IsRaised() && otherShard.Running.IsRaised(), true);

                closeRequest.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => closedRequest);
                await WaitAndAssertForValueAsync(() => answeringShard.Running.IsRaised() == false && otherShard.Running.IsRaised() == false && runner.ConcurrentBackups.CurrentNumberOfRunningBackups == 0,
                    true, timeout: 5_000);
            }

            var refused = await Assert.ThrowsAsync<RavenTimeoutException>(() => store.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: true, taskId)));
            Assert.Contains("not all shards answered within", refused.Message);
            Assert.True(refused.FailImmediately);

            Assert.False(answeringShard.Running);
            Assert.False(otherShard.Running);
            Assert.Equal(0, runner.ConcurrentBackups.CurrentNumberOfRunningBackups);
        }
        finally
        {
            releaseShard.Set();
            await stuckShardTask;
        }

        await WaitAndAssertForValueAsync(() => stuckShard.Running.IsRaised(), true);
        await WaitAndAssertForValueAsync(() => stuckShard.Running.IsRaised(), false, timeout: 45_000);
        await WaitAndAssertForValueAsync(() => runner.ConcurrentBackups.CurrentNumberOfRunningBackups, 0);
        Assert.Empty(Directory.GetDirectories(backupPath));

        var operation = await store.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: true, taskId));
        await operation.WaitForCompletionAsync(TimeSpan.FromMinutes(1));
        Assert.Equal(3, Directory.GetDirectories(backupPath).Length);
    }
}
