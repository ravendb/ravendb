using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net.WebSockets;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.CompareExchange;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Client.Exceptions.Database;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Client.ServerWide.Operations.Configuration;
using Raven.Client.Util;
using Raven.Server;
using Raven.Server.Config;
using Raven.Server.Config.Settings;
using Raven.Server.Documents;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Logging;
using Raven.Server.NotificationCenter;
using Raven.Server.NotificationCenter.Notifications;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Backups;
using Raven.Server.ServerWide.Backups.Policies.Database;
using Raven.Server.ServerWide.Backups.Policies.Server;
using Raven.Server.ServerWide.Commands.PeriodicBackup;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Raven.Tests.Core.Utils.Entities;
using Sparrow.Logging;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.PeriodicBackup;

// Repros for the review findings on RavenDB-24994 (centralized backup runner).
// Every test asserts the expected behavior, so it fails while the defect exists.
public class ServerBackupRunnerTests : ClusterTestBase
{
    public ServerBackupRunnerTests(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task CpuCreditsHoldMustPauseTheRunnerUntilTheHoldEnds()
    {
        using var server = GetNewServer(new ServerCreationOptions { IgnoreHealthChecksBeforeBackup = false });
        using var store = GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);
        await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder")), store);

        var decisions = server.ServerStore.ServerBackupRunner.Decisions;
        var holdDelay = server.Configuration.Server.CpuCreditsExhaustionBackupDelay.AsTimeSpan;

        server.CpuCreditsBalance.BackgroundTasksAlertRaised.Raise();
        try
        {
            Assert.True(await WaitForValueAsync(() => GetCpuCreditsDecision(decisions) != null, true),
                "The runner never recorded the CPU credits hold.");

            await Task.Delay(server.Configuration.Backup.BackupRunnerFrequency.AsTimeSpan * 5);

            var decision = GetCpuCreditsDecision(decisions);
            Assert.True(decision.Count == 1,
                $"The runner kept checking the server policies during the CPU credits hold ({decision.Count} checks), instead of pausing until the hold ends.");

            var serverBlock = decisions.GetDecisionLogDetails(new BackupDecisionLogFilter { Take = 1 }, afterEtag: null).Summary.ServerBlock;
            Assert.NotNull(serverBlock);
            Assert.NotNull(serverBlock.Until);
            Assert.True(serverBlock.Until.Value > DateTime.UtcNow + holdDelay - TimeSpan.FromMinutes(1),
                $"The server block ends at '{serverBlock.Until}', expected about '{DateTime.UtcNow + holdDelay}'.");
        }
        finally
        {
            server.CpuCreditsBalance.BackgroundTasksAlertRaised.Lower();
        }

        static BackupDecisionLogEntry GetCpuCreditsDecision(BackupDecisionTracker decisions)
        {
            return decisions.GetDecisionLogDetails(new BackupDecisionLogFilter { Take = 100 }, afterEtag: null).Entries
                .SingleOrDefault(x => x.Source == BackupDecisionSource.Server && x.Detail == "CpuCredits");
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void Finding10_DecisionLogMustKeepTheNewestDecisionsWhenFull()
    {
        var log = new BackupDecisionLog(maxSize: 3);
        long lastId = 0;
        long lastEtag = 0;

        for (var i = 0; i < 5; i++)
            log.Add(BackupDecisionCategory.Waiting, $"detail {i}", reason: null, DateTime.UtcNow, () => ++lastId, () => ++lastEtag, out _);

        log.Add(BackupDecisionCategory.Waiting, "detail 4", reason: null, DateTime.UtcNow, () => ++lastId, () => ++lastEtag, out _);

        var decisions = log.GetDecisions();
        Assert.Equal(new[] { "detail 4", "detail 3", "detail 2" }, decisions.Select(x => x.Detail));
        Assert.Equal(2, decisions[0].Count);

        Assert.True(log.TryGetLatest(out var latest));
        Assert.Equal("detail 4", latest.Detail);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void DecisionLogMustKeepTheEtagOfARepeatedDecision()
    {
        var log = new BackupDecisionLog(maxSize: 3);
        long lastId = 0;
        long lastEtag = 0;

        log.Add(BackupDecisionCategory.Waiting, "detail", reason: null, DateTime.UtcNow, () => ++lastId, () => ++lastEtag, out _);
        log.Add(BackupDecisionCategory.Waiting, "detail", reason: null, DateTime.UtcNow, () => ++lastId, () => ++lastEtag, out _);

        var decisions = log.GetDecisions();
        Assert.Equal(2, decisions[0].Count);
        Assert.Equal(1, decisions[0].Etag);
        Assert.Empty(log.GetMatchingDecisions(afterEtag: 1, upToEtag: long.MaxValue, afterId: 0, upToId: long.MaxValue, new BackupDecisionLogFilter(), take: 10, out _));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void DecisionLogMustCountOnlyTheOutcomesItStillHolds()
    {
        var log = new BackupDecisionLog(maxSize: 3);
        long lastId = 0;
        long lastEtag = 0;

        Assert.True(AddAndGetOutcomesChanged(BackupDecisionCategory.Failed, detail: null, reason: "first failure"));
        Assert.True(AddAndGetOutcomesChanged(BackupDecisionCategory.Failed, detail: null, reason: "first failure"));
        Assert.True(AddAndGetOutcomesChanged(BackupDecisionCategory.Failed, detail: null, reason: "second failure"));
        AssertFailed(expectedCount: 3, expectedReason: "second failure");

        Assert.False(AddAndGetOutcomesChanged(BackupDecisionCategory.Waiting, detail: "first wait", reason: null));
        AssertFailed(expectedCount: 3, expectedReason: "second failure");

        Assert.True(AddAndGetOutcomesChanged(BackupDecisionCategory.Waiting, detail: "second wait", reason: null));
        AssertFailed(expectedCount: 1, expectedReason: "second failure");

        Assert.True(AddAndGetOutcomesChanged(BackupDecisionCategory.Waiting, detail: "third wait", reason: null));
        log.GetOutcomes(out var failed, out var completed);
        Assert.Equal(default, failed);
        Assert.Equal(default, completed);

        Assert.False(AddAndGetOutcomesChanged(BackupDecisionCategory.Waiting, detail: "fourth wait", reason: null));

        Assert.True(AddAndGetOutcomesChanged(BackupDecisionCategory.Failed, detail: null, reason: "third failure"));
        AssertFailed(expectedCount: 1, expectedReason: "third failure");

        Assert.False(AddAndGetOutcomesChanged(BackupDecisionCategory.Waiting, detail: "fifth wait", reason: null));
        Assert.False(AddAndGetOutcomesChanged(BackupDecisionCategory.Waiting, detail: "sixth wait", reason: null));

        Assert.True(AddAndGetOutcomesChanged(BackupDecisionCategory.Failed, detail: null, reason: "fourth failure"));
        AssertFailed(expectedCount: 1, expectedReason: "fourth failure");

        bool AddAndGetOutcomesChanged(BackupDecisionCategory category, string detail, string reason)
        {
            log.Add(category, detail, reason, DateTime.UtcNow, () => ++lastId, () => ++lastEtag, out var outcomesChanged);
            return outcomesChanged;
        }

        void AssertFailed(int expectedCount, string expectedReason)
        {
            log.GetOutcomes(out var failedOutcome, out var completedOutcome);
            Assert.Equal(expectedCount, failedOutcome.Count);
            Assert.Equal(expectedReason, failedOutcome.Reason);
            Assert.Equal(default, completedOutcome);
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    public async Task DecisionLogMustBeServedPerNodeAndWatchedLive()
    {
        var (nodes, leader) = await CreateRaftCluster(2, watcherCluster: true);
        using var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 2 });
        await StoreDocument(store);
        var taskId = await Backup.UpdateConfigAsync(leader, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder")), store);

        var other = nodes.Single(x => x != leader);
        Assert.True(WaitForValue(() => BackupTestBase.GetBackupState(other.ServerStore.ServerBackupRunner, store.Database, taskId) != null, true),
            "precondition: the other node tracks the task");
        Assert.True(WaitForValue(() => Decisions(other, store.Database, taskId).Count > 0, true, timeout: 30_000, interval: 250),
            "precondition: the other node logged a decision for the task");

        using (var otherWebSocket = new ClientWebSocket())
        using (var otherCts = new CancellationTokenSource(TimeSpan.FromMinutes(1)))
        {
            await otherWebSocket.ConnectAsync(new Uri($"{other.WebUrl.Replace("http", "ws")}/admin/periodic-backup/decision-log/watch?database={store.Database}&taskId={taskId}&take=10"), otherCts.Token);

            using var json = await ReceiveJsonAsync(otherWebSocket, otherCts.Token);
            var root = json.RootElement;

            Assert.Equal("Snapshot", root.GetProperty("Type").GetString());
            Assert.Equal(other.ServerStore.NodeTag, root.GetProperty("NodeTag").GetString());
            Assert.Contains(store.Database, root.GetProperty("Databases").EnumerateArray().Select(x => x.GetString()));

            var entries = root.GetProperty("Entries").EnumerateArray().ToList();
            Assert.Contains(entries, x => x.GetProperty("Source").GetString() == nameof(BackupDecisionSource.Task));

            foreach (var entry in entries)
            {
                Assert.Equal(other.ServerStore.NodeTag, entry.GetProperty("NodeTag").GetString());

                if (entry.GetProperty("Source").GetString() != nameof(BackupDecisionSource.Task))
                    continue;

                Assert.Equal(store.Database, entry.GetProperty("Database").GetString());
                Assert.Equal(taskId, entry.GetProperty("TaskId").GetInt64());
            }
        }

        var runner = leader.ServerStore.ServerBackupRunner;
        var database = await Databases.GetDocumentDatabaseInstanceFor(leader, store);
        var state = await WaitForStateAsync(runner, store.Database, taskId);
        Assert.False(WaitForValue(() => state.Running.IsRaised(), false, timeout: 60_000, interval: 100), "precondition: no backup is running");

        using var webSocket = new ClientWebSocket();
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await webSocket.ConnectAsync(new Uri($"{leader.WebUrl.Replace("http", "ws")}/admin/periodic-backup/decision-log/watch?database={store.Database}&take=10"), cts.Token);

        int snapshotTotal;
        using (var snapshot = await ReceiveJsonAsync(webSocket, cts.Token))
        {
            Assert.Equal("Snapshot", snapshot.RootElement.GetProperty("Type").GetString());
            Assert.Equal(leader.ServerStore.NodeTag, snapshot.RootElement.GetProperty("NodeTag").GetString());
            Assert.True(snapshot.RootElement.TryGetProperty("Summary", out _));
            snapshotTotal = snapshot.RootElement.GetProperty("TotalResults").GetInt32();
        }

        var hold = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        runner.ForTestingPurposesOnly().DatabaseTestingStuffInternals[store.Database] = new ServerBackupRunner.TestingStuffInternal { OnBackupTaskRunHoldBackupExecution = hold };

        try
        {
            var operationId = runner.StartBackupNowTask(database, taskId, isFullBackup: true, database.Operations.GetNextOperationId());
            Assert.True(WaitForValue(() => state.RunningTask != null, true, timeout: 15_000, interval: 50), "precondition: the backup is running");

            await database.Operations.KillOperationAsync(operationId, CancellationToken.None);
        }
        finally
        {
            hold.TrySetResult(null);
        }

        var sawStarted = false;
        string cancelDetail = null;
        var totalResults = snapshotTotal;
        while (cancelDetail == null)
        {
            using var update = await ReceiveJsonAsync(webSocket, cts.Token);
            Assert.Equal("Update", update.RootElement.GetProperty("Type").GetString());
            Assert.Equal(JsonValueKind.Object, update.RootElement.GetProperty("Summary").ValueKind);
            Assert.Equal(JsonValueKind.Null, update.RootElement.GetProperty("Databases").ValueKind);
            Assert.Equal(JsonValueKind.Null, update.RootElement.GetProperty("Tasks").ValueKind);
            totalResults = update.RootElement.GetProperty("TotalResults").GetInt32();

            foreach (var entry in update.RootElement.GetProperty("Entries").EnumerateArray())
            {
                var entryTaskId = entry.GetProperty("TaskId");
                if (entryTaskId.ValueKind != JsonValueKind.Number || entryTaskId.GetInt64() != taskId)
                    continue;

                var category = entry.GetProperty("Category").GetString();
                if (category == nameof(BackupDecisionCategory.Started))
                    sawStarted = true;
                else if (category == nameof(BackupDecisionCategory.Cancelled))
                    cancelDetail = entry.GetProperty("Detail").GetString();
            }
        }

        Assert.True(sawStarted, "The watch should send the Started decision of the backup");
        Assert.Equal(BackupDecisionTracker.CancelReasonUser, cancelDetail);
        Assert.True(totalResults >= snapshotTotal + 2,
            $"The update should count all matching entries, including the new Started and Cancelled ones (snapshot: {snapshotTotal}, last update: {totalResults})");
    }

    [RavenTheory(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task IdleDatabasesMustSaveSkippedIncrementalBackupsInBatchesAndBackUpCompareExchangeChanges(bool mixedVersionCluster)
    {
        var settings = new Dictionary<string, string>(IdleSettings())
        {
            [RavenConfiguration.GetKey(x => x.Backup.MaxStatusUpdatesPerBatch)] = "2"
        };

        if (mixedVersionCluster)
            settings[RavenConfiguration.GetKey(x => x.Cluster.MaximalAllowedClusterVersion)] = (ClusterCommandsVersionManager.ClusterCommandsVersions[nameof(UpdatePeriodicBackupStatusBatchCommand)] - 1).ToString();

        var (nodes, server) = await CreateRaftCluster(2, shouldRunInMemory: false, customSettings: settings);
        var other = nodes.Single(x => x != server);

        var batchSupported = mixedVersionCluster == false;
        Assert.True(WaitForValue(() => server.ServerStore.Engine.CommandsVersionManager.CanPutCommand(nameof(UpdatePeriodicBackupStatusBatchCommand)), batchSupported) == batchSupported,
            $"precondition: the batch command should {(mixedVersionCluster ? "not " : string.Empty)}be supported by the cluster");

        var stores = new List<(DocumentStore Store, long TaskId)>();

        try
        {
            for (var i = 0; i < 3; i++)
            {
                var store = GetDocumentStore(new Options
                {
                    Server = server,
                    RunInMemory = false,
                    ReplicationFactor = 1,
                    ModifyDatabaseRecord = record => record.Topology = new DatabaseTopology { Members = new List<string> { server.ServerStore.NodeTag } }
                });
                await StoreDocument(store);

                var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: $"BackupFolder{i}"), fullBackupFrequency: "0 0 1 1 *", incrementalBackupFrequency: "* * * * *");
                stores.Add((store, await Backup.UpdateConfigAndRunBackupAsync(server, config, store)));
            }

            var lastIncrementalBackups = stores.ToDictionary(x => x.Store.Database, x => GetClusterBackupStatus(server, x.Store.Database, x.TaskId).LastIncrementalBackup);

            server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().SkipIncreasingLastWorkTimeBasedOnDatabaseSize = true;
            Assert.True(WaitForValue(() => stores.All(x => server.ServerStore.IdleDatabases.ContainsKey(x.Store.Database)), true, timeout: 90_000, interval: 500),
                "precondition: all databases should become idle");

            foreach (var (store, taskId) in stores)
            {
                Assert.True(await WaitForValueAsync(() => Task.FromResult(GetClusterBackupStatus(server, store.Database, taskId).LastIncrementalBackup != lastIncrementalBackups[store.Database]), true,
                        timeout: 150_000, interval: 1000),
                    $"The skipped incremental backup of '{store.Database}' wasn't saved.{Environment.NewLine}{Dump(Decisions(server, store.Database, taskId))}");

                var status = GetClusterBackupStatus(server, store.Database, taskId);
                Assert.Null(status.Error);
                Assert.Equal(server.ServerStore.NodeTag, status.NodeTag);
                Assert.True(server.ServerStore.IdleDatabases.ContainsKey(store.Database), $"'{store.Database}' should still be idle");

                Assert.True(await WaitForValueAsync(() => Task.FromResult(GetClusterBackupStatus(other, store.Database, taskId).LastIncrementalBackup == status.LastIncrementalBackup), true),
                    $"The skipped incremental backup status of '{store.Database}' should reach node '{other.ServerStore.NodeTag}'");
            }

            var (changedStore, changedTaskId) = stores[0];

            await WaitForSecondOfMinuteBelow(40);
            var putUtc = DateTime.UtcNow;
            var put = await changedStore.Operations.SendAsync(new PutCompareExchangeValueOperation<User>("users/lock", new User { Name = "Grisha" }, 0));
            Assert.True(put.Successful, "precondition: compare exchange value should be saved");

            BackupDecision completed = null;
            Assert.True(await WaitForValueAsync(() =>
                {
                    completed = Decisions(server, changedStore.Database, changedTaskId).FirstOrDefault(d => d.Category == BackupDecisionCategory.Completed && d.LastTime >= putUtc);
                    return Task.FromResult(completed != null);
                }, true, timeout: 120_000, interval: 1000),
                $"The incremental backup after a compare exchange change was skipped.{Environment.NewLine}{Dump(Decisions(server, changedStore.Database, changedTaskId))}");

            var skipped = Decisions(server, changedStore.Database, changedTaskId).Where(d => d.Detail == "NoChanges" && d.LastTime >= putUtc && d.LastTime <= completed.LastTime).ToList();
            Assert.True(skipped.Count == 0, $"The incremental backup after a compare exchange change was skipped.{Environment.NewLine}{Dump(skipped)}");
        }
        finally
        {
            foreach (var (store, _) in stores)
                store.Dispose();
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    public async Task ScheduledBackupMustRunWhenTheNodeHasNoQuorum()
    {
        var settings = new Dictionary<string, string>
        {
            [RavenConfiguration.GetKey(x => x.Cluster.OperationTimeout)] = "1"
        };

        var (nodes, server) = await CreateRaftCluster(2, shouldRunInMemory: false, customSettings: settings);
        var other = nodes.Single(x => x != server);

        using var store = GetDocumentStore(new Options
        {
            Server = server,
            RunInMemory = false,
            ReplicationFactor = 1,
            DeleteDatabaseOnDispose = false,
            ModifyDatabaseRecord = record => record.Topology = new DatabaseTopology { Members = new List<string> { server.ServerStore.NodeTag } }
        });
        await StoreDocument(store);

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "* * * * *");
        var taskId = await Backup.UpdateConfigAndRunBackupAsync(server, config, store);
        var lastFullBackup = server.ServerStore.DatabaseInfoCache.BackupStatusStorage.GetBackupStatus(store.Database, taskId)?.LastFullBackup;

        await WaitForSecondOfMinuteBelow(30);
        await DisposeServerAndWaitForFinishOfDisposalAsync(other);
        await WaitAndAssertForValueAsync(() => server.ServerStore.Engine.CurrentState, RachisState.Candidate);
        var noQuorumUtc = DateTime.UtcNow;

        Assert.True(await WaitForValueAsync(() => Task.FromResult(Decisions(server, store.Database, taskId)
                    .Any(d => d.Category == BackupDecisionCategory.Completed && d.LastTime >= noQuorumUtc)), true, timeout: 180_000, interval: 1000),
            $"The scheduled backup didn't run while the node had no quorum.{Environment.NewLine}{Dump(Decisions(server, store.Database, taskId))}");

        var localStatus = server.ServerStore.DatabaseInfoCache.BackupStatusStorage.GetBackupStatus(store.Database, taskId);
        Assert.True(localStatus != null && localStatus.LastFullBackup > lastFullBackup,
            $"The status of the backup that ran without quorum wasn't saved locally. Before: '{lastFullBackup}', after: '{localStatus?.LastFullBackup}'.");
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    public async Task IdleDatabaseMustSaveSkippedIncrementalBackupLocallyWhenTheNodeHasNoQuorum()
    {
        var (nodes, server) = await CreateRaftCluster(2, shouldRunInMemory: false, customSettings: IdleSettings());
        var other = nodes.Single(x => x != server);

        using var store = GetDocumentStore(new Options
        {
            Server = server,
            RunInMemory = false,
            ReplicationFactor = 1,
            DeleteDatabaseOnDispose = false,
            ModifyDatabaseRecord = record => record.Topology = new DatabaseTopology { Members = new List<string> { server.ServerStore.NodeTag } }
        });
        await StoreDocument(store);

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "0 0 1 1 *", incrementalBackupFrequency: "* * * * *");
        var taskId = await Backup.UpdateConfigAndRunBackupAsync(server, config, store);

        server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().SkipIncreasingLastWorkTimeBasedOnDatabaseSize = true;
        Assert.True(WaitForValue(() => server.ServerStore.IdleDatabases.ContainsKey(store.Database), true, timeout: 90_000, interval: 500),
            "precondition: the database should become idle");

        await DisposeServerAndWaitForFinishOfDisposalAsync(other);
        await WaitAndAssertForValueAsync(() => server.ServerStore.Engine.CurrentState, RachisState.Candidate);
        var lastIncrementalBackup = server.ServerStore.DatabaseInfoCache.BackupStatusStorage.GetBackupStatus(store.Database, taskId)?.LastIncrementalBackup ?? DateTime.MinValue;

        Assert.True(await WaitForValueAsync(() => Task.FromResult((server.ServerStore.DatabaseInfoCache.BackupStatusStorage.GetBackupStatus(store.Database, taskId)?.LastIncrementalBackup ?? DateTime.MinValue) > lastIncrementalBackup), true,
                timeout: 150_000, interval: 1000),
            $"The skipped incremental backup status wasn't saved locally while the node had no quorum. Before: '{lastIncrementalBackup}'.{Environment.NewLine}{Dump(Decisions(server, store.Database, taskId))}");

        Assert.True(server.ServerStore.IdleDatabases.ContainsKey(store.Database), "The database should still be idle");
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task IdleDatabaseMustUnloadWhileACpuCreditsHoldHoldsItsBackup()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = false, IgnoreHealthChecksBeforeBackup = false, CustomSettings = IdleSettings() });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
        await StoreDocument(store);

        server.CpuCreditsBalance.BackgroundTasksAlertRaised.Raise();

        try
        {
            var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "* * * * *"), store);
            var state = await WaitForStateAsync(server.ServerStore.ServerBackupRunner, store.Database, taskId);
            Assert.True(WaitForValue(() => state.NextBackup != null, true), "precondition: the first backup is scheduled");

            server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().SkipIncreasingLastWorkTimeBasedOnDatabaseSize = true;

            Assert.True(WaitForValue(() => server.ServerStore.IdleDatabases.ContainsKey(store.Database), true, timeout: 150_000, interval: 500),
                $"The idle database stayed loaded although a CPU credits hold holds its backup. Next backup: '{state.NextBackup?.DateTime}'.{Environment.NewLine}{Dump(Decisions(server, store.Database, taskId))}");

            Assert.DoesNotContain(Decisions(server, store.Database, taskId), d => d.Category == BackupDecisionCategory.Started);
        }
        finally
        {
            server.CpuCreditsBalance.BackgroundTasksAlertRaised.Lower();
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task ScheduledBackupsMustWaitForTheServerStartupGracePeriod()
    {
        var gracePeriod = TimeSpan.FromSeconds(90);
        using var server = GetNewServer(new ServerCreationOptions
        {
            CustomSettings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Backup.ServerStartupGracePeriod)] = ((int)gracePeriod.TotalSeconds).ToString()
            }
        });
        using var store = GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);

        var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "* * * * *"), store);
        var graceEndUtc = server.Statistics.StartUpTime + gracePeriod;

        BackupDecisionLogSummary summary = null;
        Assert.True(await WaitForValueAsync(() =>
            {
                summary = GetSummary(server.ServerStore.ServerBackupRunner);
                return Task.FromResult(summary.HeldBack.Count == 1);
            }, true, timeout: (int)gracePeriod.TotalMilliseconds, interval: 250),
            "The due backup is not held back during the server startup grace period.");
        Assert.Equal(ServerStartupPolicy.Instance.Name, summary.ServerBlock?.Detail);

        BackupDecision started = null;
        Assert.True(await WaitForValueAsync(() =>
            {
                started = Decisions(server, store.Database, taskId).LastOrDefault(d => d.Category == BackupDecisionCategory.Started);
                return Task.FromResult(started != null);
            }, true, timeout: 180_000, interval: 1000),
            $"The scheduled backup didn't start after the server startup grace period.{Environment.NewLine}{Dump(Decisions(server, store.Database, taskId))}");

        Assert.True(started.FirstTime >= graceEndUtc,
            $"The scheduled backup started at '{started.FirstTime:HH:mm:ss.fff}', before the server startup grace period ended at '{graceEndUtc:HH:mm:ss.fff}'.");
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task DecisionLogUpdateMustCarryTheSummaryOfItsEntries()
    {
        using var server = GetNewServer(new ServerCreationOptions
        {
            CustomSettings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Backup.BackupRunnerFrequency)] = "60"
            }
        });
        using var store = GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);
        var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder")), store);

        using var webSocket = new ClientWebSocket();
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await webSocket.ConnectAsync(new Uri($"{server.WebUrl.Replace("http", "ws")}/admin/periodic-backup/decision-log/watch?database={store.Database}&take=10"), cts.Token);

        long completedBefore;
        using (var snapshot = await ReceiveJsonAsync(webSocket, cts.Token))
            completedBefore = snapshot.RootElement.GetProperty("Summary").GetProperty("Completed").GetProperty("Count").GetInt64();

        await Backup.RunBackupAsync(server, taskId, store);

        while (true)
        {
            using var update = await ReceiveJsonAsync(webSocket, cts.Token);
            var hasCompleted = update.RootElement.GetProperty("Entries").EnumerateArray()
                .Any(x => x.GetProperty("Category").GetString() == nameof(BackupDecisionCategory.Completed));

            if (hasCompleted == false)
                continue;

            var completedCount = update.RootElement.GetProperty("Summary").GetProperty("Completed").GetProperty("Count").GetInt64();
            Assert.True(completedCount == completedBefore + 1,
                $"The update that delivered the Completed entry should count it in its summary (before: {completedBefore}, in the update: {completedCount}).");
            break;
        }
    }

    [RavenTheory(RavenTestCategory.BackupExportImport)]
    [InlineData(BackupDecisionCategory.Completed)]
    [InlineData(BackupDecisionCategory.Failed)]
    public async Task DecisionLogSummaryMustCountOnlyTheOutcomesTheLogShows(BackupDecisionCategory outcome)
    {
        using var server = GetNewServer(new ServerCreationOptions
        {
            CustomSettings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Backup.BackupRunnerFrequency)] = "3600"
            }
        });
        using var store = GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);

        var runner = server.ServerStore.ServerBackupRunner;
        var opStatus = OperationStatus.Completed;

        if (outcome == BackupDecisionCategory.Failed)
        {
            runner.ForTestingPurposesOnly().DatabaseTestingStuffInternals[store.Database] = new ServerBackupRunner.TestingStuffInternal { SimulateFailedBackup = true };
            opStatus = OperationStatus.Faulted;
        }

        var keptTaskId = await Backup.UpdateConfigAndRunBackupAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder")), store, opStatus: opStatus);
        var deletedTaskId = await Backup.UpdateConfigAndRunBackupAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder")), store, opStatus: opStatus);

        Assert.Equal(deletedTaskId, GetOutcomeSummary(out _).Latest?.TaskId);

        using var webSocket = new ClientWebSocket();
        using (var connectCts = new CancellationTokenSource(TimeSpan.FromSeconds(15)))
        {
            await webSocket.ConnectAsync(new Uri($"{server.WebUrl.Replace("http", "ws")}/admin/periodic-backup/decision-log/watch?category={outcome}&take=10"), connectCts.Token);
            using (var snapshot = await ReceiveJsonAsync(webSocket, connectCts.Token))
            {
                Assert.Equal(2, snapshot.RootElement.GetProperty("Summary").GetProperty("WaitingForSchedule").GetProperty("Count").GetInt64());
            }
        }

        await store.Maintenance.SendAsync(new DeleteOngoingTaskOperation(deletedTaskId, OngoingTaskType.Backup));
        Assert.True(WaitForValue(() => BackupTestBase.GetBackupState(runner, store.Database, deletedTaskId) == null, true, timeout: 15_000, interval: 100),
            "precondition: the runner stopped tracking the deleted task");

        var summary = GetOutcomeSummary(out var shownInLog);

        Assert.Equal(1, summary.Count);
        Assert.Equal(shownInLog, summary.Count);
        Assert.Equal(keptTaskId, summary.Latest?.TaskId);
        Assert.True(await WaitForWatchedCountAsync(summary.Count, waitingForSchedule: 1),
            $"The watched page did not get the new {outcome} count after the task was deleted.");

        using var deletedStore = GetDocumentStore(new Options { Server = server, DeleteDatabaseOnDispose = false });
        await StoreDocument(deletedStore);

        if (outcome == BackupDecisionCategory.Failed)
            runner.ForTestingPurposesOnly().DatabaseTestingStuffInternals[deletedStore.Database] = new ServerBackupRunner.TestingStuffInternal { SimulateFailedBackup = true };

        var deletedDatabaseTaskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder")), deletedStore);
        Assert.True(await WaitForWatchedCountAsync(summary.Count, waitingForSchedule: 2),
            "The watched page did not count the added task as waiting for its schedule.");

        await Backup.RunBackupAsync(server, deletedDatabaseTaskId, deletedStore, opStatus: opStatus);
        Assert.Equal(deletedStore.Database, GetOutcomeSummary(out _).Latest?.Database);
        Assert.True(await WaitForWatchedCountAsync(2),
            $"precondition: the watched page counts the {outcome} outcome of the database to delete");

        await store.Maintenance.Server.SendAsync(new DeleteDatabasesOperation(deletedStore.Database, hardDelete: true));
        Assert.True(WaitForValue(() => BackupTestBase.GetBackupState(runner, deletedStore.Database, deletedDatabaseTaskId) == null, true, timeout: 15_000, interval: 100),
            "precondition: the runner stopped tracking the deleted database");

        summary = GetOutcomeSummary(out shownInLog);

        Assert.Equal(1, summary.Count);
        Assert.Equal(shownInLog, summary.Count);
        Assert.Equal(store.Database, summary.Latest?.Database);
        Assert.Equal(keptTaskId, summary.Latest?.TaskId);
        Assert.True(await WaitForWatchedCountAsync(summary.Count, waitingForSchedule: 1),
            $"The watched page did not get the new {outcome} count after the database was deleted.");

        var keptState = BackupTestBase.GetBackupState(runner, store.Database, keptTaskId);

        var reason = outcome == BackupDecisionCategory.Failed ? "repeated failure" : null;

        keptState.AddToDecisionLog(BackupDecisionCategory.Started, detail: null, reason: null, DateTime.UtcNow, LogLevel.Debug);
        keptState.AddToDecisionLog(outcome, detail: null, reason, DateTime.UtcNow, LogLevel.Debug);
        keptState.AddToDecisionLog(outcome, detail: null, reason, DateTime.UtcNow, LogLevel.Debug);
        Assert.Equal(2, keptState.GetDecisionLog()[0].Count);

        summary = GetOutcomeSummary(out shownInLog);

        Assert.Equal(3, summary.Count);
        Assert.Equal(shownInLog, summary.Count);
        Assert.True(await WaitForWatchedCountAsync(summary.Count),
            $"The watched page did not get the new {outcome} count after a repeated outcome.");

        for (var i = 0; i < BackupDecisionTracker.MaxDecisionLogSize; i++)
            keptState.AddToDecisionLog(BackupDecisionCategory.Waiting, $"detail {i}", reason: null, DateTime.UtcNow, LogLevel.Debug);

        summary = GetOutcomeSummary(out shownInLog);

        Assert.Equal(0, summary.Count);
        Assert.Equal(shownInLog, summary.Count);
        Assert.Null(summary.Latest);
        Assert.True(await WaitForWatchedCountAsync(0),
            $"The watched page did not get the new {outcome} count after the outcomes left the log.");

        Task<bool> WaitForWatchedCountAsync(long expected, long? waitingForSchedule = null)
        {
            return WaitForWatchedSummaryAsync(webSocket, x =>
                x.GetProperty(outcome.ToString()).GetProperty("Count").GetInt64() == expected &&
                (waitingForSchedule == null || x.GetProperty("WaitingForSchedule").GetProperty("Count").GetInt64() == waitingForSchedule));
        }

        BackupDecisionLogSummary.OutcomeSummary GetOutcomeSummary(out long shown)
        {
            var details = runner.Decisions.GetDecisionLogDetails(new BackupDecisionLogFilter
            {
                Categories = new HashSet<BackupDecisionCategory> { outcome },
                Take = BackupDecisionTracker.MaxDecisionLogSize
            }, afterEtag: null);

            shown = details.Entries.Sum(x => x.Count);
            return outcome == BackupDecisionCategory.Failed ? details.Summary.Failed : details.Summary.Completed;
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task DecisionLogWatchMustSendEachDecisionOnce()
    {
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);
        var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder")), store);

        var runner = server.ServerStore.ServerBackupRunner;
        var state = await WaitForStateAsync(runner, store.Database, taskId);

        using var webSocket = new ClientWebSocket();
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        await webSocket.ConnectAsync(new Uri($"{server.WebUrl.Replace("http", "ws")}/admin/periodic-backup/decision-log/watch?database={store.Database}&take=10"), cts.Token);

        using (await ReceiveJsonAsync(webSocket, cts.Token))
        {
        }

        var added = 0;
        runner.ForTestingPurposesOnly().BeforeReadingDecisionLogs = () =>
        {
            if (Interlocked.Exchange(ref added, 1) == 0)
                state.AddToDecisionLog(BackupDecisionCategory.Waiting, "AddedWhileReading", reason: null, DateTime.UtcNow, LogLevel.Debug);
        };

        state.AddToDecisionLog(BackupDecisionCategory.Waiting, "Trigger", reason: null, DateTime.UtcNow, LogLevel.Debug);

        var timesSent = 0;
        using var readCts = CancellationTokenSource.CreateLinkedTokenSource(cts.Token);
        readCts.CancelAfter(TimeSpan.FromSeconds(5));

        try
        {
            while (true)
            {
                using var update = await ReceiveJsonAsync(webSocket, readCts.Token);
                timesSent += update.RootElement.GetProperty("Entries").EnumerateArray().Count(x => x.GetProperty("Detail").GetString() == "AddedWhileReading");
            }
        }
        catch (Exception) when (readCts.IsCancellationRequested)
        {
        }

        Assert.Equal(1, timesSent);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task DecisionLogSnapshotMustReturnTheNewestEntriesAndCountAllMatches()
    {
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);

        var taskId1 = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder1")), store);
        var taskId2 = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder2")), store);

        for (var i = 0; i < 2; i++)
        {
            await Backup.RunBackupAsync(server, taskId1, store);
            await Backup.RunBackupAsync(server, taskId2, store);
        }

        var decisions = server.ServerStore.ServerBackupRunner.Decisions;
        var categories = new HashSet<BackupDecisionCategory> { BackupDecisionCategory.Started, BackupDecisionCategory.Completed };

        var all = decisions.GetDecisionLogDetails(new BackupDecisionLogFilter { Categories = categories, Take = BackupDecisionTracker.MaxDecisionLogSize }, afterEtag: null);
        Assert.Equal(8, all.TotalResults);
        Assert.Equal(8, all.Entries.Count);

        var newest = decisions.GetDecisionLogDetails(new BackupDecisionLogFilter { Categories = categories, Take = 3 }, afterEtag: null);
        Assert.Equal(8, newest.TotalResults);
        Assert.Equal(all.Entries.Take(3).Select(x => x.Id), newest.Entries.Select(x => x.Id));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupAlertMustGoToTheDatabaseNotificationCenterOnlyWhenTheDatabaseIsLoaded()
    {
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });
        var database = await Databases.GetDocumentDatabaseInstanceFor(server, store);
        var runner = server.ServerStore.ServerBackupRunner;

        var loadedAlert = AlertRaised.Create(store.Database, "Periodic Backup", "loaded", AlertReason.PeriodicBackup, NotificationSeverity.Info);
        runner.AddDatabaseAlert(store.Database, loadedAlert);
        Assert.True(WaitForValue(() => StoredMessage(database.NotificationCenter, loadedAlert.Id) == "loaded", true),
            "The backup alert of a loaded database should be raised in the database notification center.");

        var notLoadedDatabase = GetDatabaseName();
        var notLoadedAlert = AlertRaised.Create(notLoadedDatabase, "Periodic Backup", "not loaded", AlertReason.PeriodicBackup, NotificationSeverity.Info);
        runner.AddDatabaseAlert(notLoadedDatabase, notLoadedAlert);
        Assert.True(WaitForValue(() => StoredMessage(server.ServerStore.NotificationCenter, notLoadedAlert.Id) == "not loaded", true),
            "The backup alert of a database that isn't loaded should be raised in the server notification center.");
        Assert.Equal("loaded", StoredMessage(database.NotificationCenter, loadedAlert.Id));

        static string StoredMessage(AbstractNotificationCenter notificationCenter, string id)
        {
            using (notificationCenter.Storage.Read(id, out var stored))
                return stored != null && stored.Json.TryGet(nameof(AlertRaised.Message), out string message) ? message : null;
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void BackupAlertsOfDatabasesThatAreNotLoadedMustNotReplaceEachOther()
    {
        using var server = GetNewServer();
        var runner = server.ServerStore.ServerBackupRunner;
        var databases = new[] { GetDatabaseName(), GetDatabaseName() };

        foreach (var database in databases)
            runner.RaiseAllDestinationsDisabledAlert(database, taskId: 1);

        foreach (var database in databases)
        {
            var id = AlertRaised.GetKey(AlertReason.PeriodicBackup, database);
            using (server.ServerStore.NotificationCenter.Storage.Read(id, out var stored))
            {
                Assert.True(stored != null, $"The backup alert of '{database}' was replaced by the alert of another database in the server notification center.");
                Assert.True(stored.Json.TryGet(nameof(AlertRaised.Database), out string alertDatabase), $"The stored alert '{id}' has no database.");
                Assert.Equal(database, alertDatabase);
            }
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task ScheduledBackupMustStartAsSoonAsAConcurrentBackupPlaceFrees()
    {
        using var server = GetNewServer(new ServerCreationOptions
        {
            CustomSettings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Backup.MaxNumberOfConcurrentBackups)] = "1",
                [RavenConfiguration.GetKey(x => x.Backup.BackupRunnerFrequency)] = "60",
                [RavenConfiguration.GetKey(x => x.Backup.ConcurrentBackupsDelay)] = "60"
            }
        });
        using var store = GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);

        var counter = server.ServerStore.ServerBackupRunner.ConcurrentBackups;
        var logger = RavenLogManager.Instance.CreateNullLogger();
        counter.TakePlace("OtherDatabase", "OtherBackup", logger);
        var placeFreed = false;

        try
        {
            var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "* * * * *"), store);

            var runner = server.ServerStore.ServerBackupRunner;
            var state = await WaitForStateAsync(runner, store.Database, taskId);
            Assert.True(WaitForValue(() => state.NextBackup != null, true), "precondition: the first backup is scheduled");
            var dueUtc = state.NextBackup.DateTime;

            Assert.True(WaitForValue(() => runner.Decisions.GetDecisionLogDetails(new BackupDecisionLogFilter { Take = 50 }, afterEtag: null).Entries
                    .Any(x => x.Source == BackupDecisionSource.Server && x.Detail == "ConcurrentBackup" && x.LastTime > dueUtc), true, timeout: 150_000, interval: 250),
                "precondition: the due backup waits for a free concurrent backup place");

            Assert.Equal(1, WaitForValue(() => runner.Decisions.GetDecisionLogDetails(new BackupDecisionLogFilter { Take = 1 }, afterEtag: null).Summary.Running.WaitingForSlot, 1,
                timeout: 15_000, interval: 250));

            var freedUtc = DateTime.UtcNow;
            counter.FinishBackup("OtherDatabase", "OtherBackup", backupStatus: null, elapsed: null, logger);
            placeFreed = true;

            Assert.True(WaitForValue(() => Decisions(server, store.Database, taskId).Any(x => x.Category == BackupDecisionCategory.Started && x.FirstTime >= freedUtc), true,
                    timeout: 15_000, interval: 100),
                $"The waiting backup didn't start right after a concurrent backup place freed.{Environment.NewLine}{Dump(Decisions(server, store.Database, taskId))}");
        }
        finally
        {
            if (placeFreed == false)
                counter.FinishBackup("OtherDatabase", "OtherBackup", backupStatus: null, elapsed: null, logger);
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupNowAtTheConcurrentBackupsLimitMustBeRefusedAndMustRunWhenTheLimitIsIgnored()
    {
        using var server = GetNewServer(new ServerCreationOptions
        {
            CustomSettings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Backup.MaxNumberOfConcurrentBackups)] = "1"
            }
        });
        using var store = GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);
        var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder")), store);

        var counter = server.ServerStore.ServerBackupRunner.ConcurrentBackups;
        var logger = RavenLogManager.Instance.CreateNullLogger();
        counter.TakePlace("OtherDatabase", "OtherBackup", logger);

        try
        {
            var refused = await Assert.ThrowsAsync<ConcurrentBackupsLimitReachedException>(() => store.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: true, taskId)));
            Assert.Contains("maximum number of concurrent backup tasks", refused.Message);
            Assert.Contains($"on node '{server.ServerStore.NodeTag}'", refused.Message);
            Assert.Contains(BackupTestBase.GetDecisionLog(server.ServerStore.ServerBackupRunner, store.Database, taskId),
                d => d.Category == BackupDecisionCategory.Waiting && d.Detail == "ConcurrentBackup");
            Assert.Equal(1, counter.CurrentNumberOfRunningBackups);

            var operation = await store.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: true, taskId, ignoreConcurrencyLimit: true));
            await operation.WaitForCompletionAsync(TimeSpan.FromMinutes(1));

            Assert.Equal(1, WaitForValue(() => counter.CurrentNumberOfRunningBackups, 1));
        }
        finally
        {
            counter.FinishBackup("OtherDatabase", "OtherBackup", backupStatus: null, elapsed: null, logger);
        }

        Assert.Equal(0, counter.CurrentNumberOfRunningBackups);
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding)]
    public async Task ShardedBackupNowAtTheConcurrentBackupsLimitMustFailWithTheLimitErrorAndMustRunWhenTheLimitIsIgnored()
    {
        using var server = GetNewServer(new ServerCreationOptions
        {
            CustomSettings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Backup.MaxNumberOfConcurrentBackups)] = "1"
            }
        });
        using var store = Sharding.GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);
        var taskId = await Sharding.Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder")), store);

        var counter = server.ServerStore.ServerBackupRunner.ConcurrentBackups;
        var logger = RavenLogManager.Instance.CreateNullLogger();
        counter.TakePlace("OtherDatabase", "OtherBackup", logger);

        try
        {
            var refusedOperation = await store.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: true, taskId));
            var refused = await Assert.ThrowsAsync<ConcurrentBackupsLimitReachedException>(() => refusedOperation.WaitForCompletionAsync(TimeSpan.FromMinutes(1)));
            Assert.Contains("maximum number of concurrent backup tasks", refused.Message);
            Assert.Contains($"on node '{server.ServerStore.NodeTag}'", refused.Message);
            Assert.Equal(1, WaitForValue(() => counter.CurrentNumberOfRunningBackups, 1));

            var operation = await store.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: true, taskId, ignoreConcurrencyLimit: true));
            await operation.WaitForCompletionAsync(TimeSpan.FromMinutes(1));

            Assert.Equal(1, WaitForValue(() => counter.CurrentNumberOfRunningBackups, 1));
        }
        finally
        {
            counter.FinishBackup("OtherDatabase", "OtherBackup", backupStatus: null, elapsed: null, logger);
        }

        Assert.Equal(0, counter.CurrentNumberOfRunningBackups);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task IdleDatabaseChangedWhileUnloadingMustNotSkipItsNextIncrementalBackup()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = false, CustomSettings = IdleSettings() });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
        await StoreDocument(store);

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "0 0 1 1 *", incrementalBackupFrequency: "* * * * *");
        var taskId = await Backup.UpdateConfigAndRunBackupAsync(server, config, store);

        var changed = 0;
        server.ServerStore.ForTestingPurposesOnly().BeforeUnloadingIdleDatabase = database =>
        {
            if (database.Name != store.Database || Interlocked.Exchange(ref changed, 1) == 1)
                return;

            using (var session = store.OpenSession())
            {
                session.Store(new User { Name = "Changed while unloading" }, "users/changed");
                session.SaveChanges();
            }
        };

        server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().SkipIncreasingLastWorkTimeBasedOnDatabaseSize = true;

        Assert.True(WaitForValue(() => Volatile.Read(ref changed) == 1 && server.ServerStore.IdleDatabases.ContainsKey(store.Database), true, timeout: 90_000, interval: 250),
            "precondition: the database should be changed while it unloads, then unloaded");
        var unloadedUtc = DateTime.UtcNow;

        Assert.True(WaitForValue(() => Decisions(server, store.Database, taskId).Any(d => d.Category == BackupDecisionCategory.Completed && d.LastTime > unloadedUtc), true,
                timeout: 150_000, interval: 1000),
            $"The incremental backup after the change wasn't made.{Environment.NewLine}{Dump(Decisions(server, store.Database, taskId))}");

        var skipped = Decisions(server, store.Database, taskId).Where(d => d.Detail == "NoChanges" && d.LastTime > unloadedUtc).ToList();
        Assert.True(skipped.Count == 0, $"The incremental backup after the change was skipped.{Environment.NewLine}{Dump(skipped)}");
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task RunnerMustKeepSchedulingBackupsAfterAFailedPass()
    {
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);

        var runner = server.ServerStore.ServerBackupRunner;
        var failed = 0;
        runner.ForTestingPurposesOnly().BeforeRunnerPass = () =>
        {
            if (Interlocked.Exchange(ref failed, 1) == 0)
                throw new InvalidOperationException("Simulated runner pass failure");
        };

        var alertId = AlertRaised.GetKey(AlertReason.PeriodicBackup, nameof(ServerBackupRunner));
        Assert.True(await WaitForValueAsync(() =>
        {
            using (server.ServerStore.NotificationCenter.Storage.Read(alertId, out var stored))
                return Task.FromResult(stored != null && stored.Json.TryGet(nameof(AlertRaised.Message), out string message) && message.Contains("A pass of the server backup runner failed"));
        }, true, timeout: 15_000, interval: 100), "The failed pass didn't raise its alert.");

        var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "* * * * *"), store);

        Assert.True(WaitForValue(() => Decisions(server, store.Database, taskId).Any(d => d.Category == BackupDecisionCategory.Completed), true, timeout: 90_000, interval: 500),
            $"The runner didn't schedule backups after a failed pass.{Environment.NewLine}{Dump(Decisions(server, store.Database, taskId))}");
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task FailedBackupTaskTrackingMustBeRetriedOnTheNextPass()
    {
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);

        var runner = server.ServerStore.ServerBackupRunner;
        var failing = true;
        var failures = 0;
        runner.ForTestingPurposesOnly().BeforeUpdatingBackupTracking = databaseName =>
        {
            if (databaseName != store.Database || Volatile.Read(ref failing) == false)
                return;

            Interlocked.Increment(ref failures);
            throw new InvalidOperationException("Simulated backup task tracking failure");
        };

        var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder")), store);

        Assert.True(WaitForValue(() => Volatile.Read(ref failures) >= 1, true, timeout: 15_000, interval: 50), "precondition: tracking the new task fails");
        Assert.True(WaitForValue(() => Volatile.Read(ref failures) >= 3, true, timeout: 15_000, interval: 50),
            "The runner didn't retry tracking the task after the failure.");
        Assert.Null(BackupTestBase.GetBackupState(runner, store.Database, taskId));

        Volatile.Write(ref failing, false);

        await WaitForStateAsync(runner, store.Database, taskId);

        await Backup.RunBackupAsync(server, taskId, store);
    }

    [RavenTheory(RavenTestCategory.BackupExportImport)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DeletingOrDisablingATaskWhileItsBackupRunsMustCancelItAndFreeItsPlace(bool disable)
    {
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "0 0 1 1 *");
        var taskId = await Backup.UpdateConfigAsync(server, config, store);

        var runner = server.ServerStore.ServerBackupRunner;
        var state = await WaitForStateAsync(runner, store.Database, taskId);
        var database = await Databases.GetDocumentDatabaseInstanceFor(server, store);

        var hold = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        runner.ForTestingPurposesOnly().DatabaseTestingStuffInternals[store.Database] = new ServerBackupRunner.TestingStuffInternal { OnBackupTaskRunHoldBackupExecution = hold };

        try
        {
            runner.StartBackupNowTask(database, taskId, isFullBackup: true, database.Operations.GetNextOperationId());
            Assert.True(WaitForValue(() => state.RunningTask != null, true, timeout: 15_000, interval: 50), "precondition: the backup is running");

            if (disable)
            {
                config.TaskId = taskId;
                config.Disabled = true;
                await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
            }
            else
            {
                await store.Maintenance.SendAsync(new DeleteOngoingTaskOperation(taskId, OngoingTaskType.Backup));
            }

            Assert.True(WaitForValue(() => state.Stale.IsRaised(), true, timeout: 15_000, interval: 50), "precondition: the runner applied the change");
        }
        finally
        {
            hold.TrySetResult(null);
        }

        var expectedReason = disable ? BackupDecisionTracker.CancelReasonDisabled : BackupDecisionTracker.CancelReasonTaskDeleted;

        Assert.True(WaitForValue(() => state.Running.IsRaised() == false && server.ServerStore.ServerBackupRunner.ConcurrentBackups.CurrentNumberOfRunningBackups == 0, true, timeout: 30_000, interval: 100),
            $"The cancelled backup didn't give back its concurrent backup place.{Environment.NewLine}{Dump(state.GetDecisionLog())}");

        Assert.True(state.GetDecisionLog().Any(d => d.Category == BackupDecisionCategory.Cancelled && d.Detail == expectedReason),
            $"No Cancelled decision with '{expectedReason}'.{Environment.NewLine}{Dump(state.GetDecisionLog())}");
        if (disable)
        {
            Assert.Null(state.NextBackup);
            Assert.Same(state, BackupTestBase.GetBackupState(runner, store.Database, taskId));
        }
        else
        {
            Assert.Null(BackupTestBase.GetBackupState(runner, store.Database, taskId));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task DeletingATaskWhileItsDatabaseLoadsForTheBackupMustCancelItAndFreeItsPlace()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = false });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
        await StoreDocument(store);

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "* * * * *");
        var taskId = await Backup.UpdateConfigAsync(server, config, store);
        var runner = server.ServerStore.ServerBackupRunner;
        var landlord = server.ServerStore.DatabasesLandlord;
        var state = await WaitForStateAsync(runner, store.Database, taskId);

        await WaitUntilNoBackupRunsBeforeTheNextMinute(state);
        var unloadedUtc = DateTime.UtcNow;
        Assert.True(landlord.UnloadDirectly(store.Database), "precondition: unload database");

        using (BlockDatabaseLoading(landlord, TimeSpan.FromMinutes(2)))
        {
            Assert.True(WaitForValue(() => state.Running.IsRaised(), true, timeout: 75_000, interval: 50),
                "precondition: the scheduled backup waits for its database to load");
            Assert.Null(state.RunningTask);

            await server.ServerStore.DeleteOngoingTask(taskId, state.Configuration.Name, OngoingTaskType.Backup, store.Database, RaftIdGenerator.NewId());

            Assert.True(WaitForValue(() => BackupTestBase.GetBackupState(runner, store.Database, taskId) == null, true, timeout: 15_000, interval: 50),
                "precondition: the runner applied the delete");
        }

        Assert.True(WaitForValue(() => state.Running.IsRaised() == false && server.ServerStore.ServerBackupRunner.ConcurrentBackups.CurrentNumberOfRunningBackups == 0, true,
                timeout: 60_000, interval: 100),
            $"The backup of the deleted task didn't give back its concurrent backup place.{Environment.NewLine}{Dump(state.GetDecisionLog())}");

        Assert.True(state.GetDecisionLog().Any(d => d.Category == BackupDecisionCategory.Cancelled && d.Detail == BackupDecisionTracker.CancelReasonTaskDeleted),
            $"No Cancelled decision with '{BackupDecisionTracker.CancelReasonTaskDeleted}'.{Environment.NewLine}{Dump(state.GetDecisionLog())}");
        Assert.DoesNotContain(state.GetDecisionLog(), d => d.Category == BackupDecisionCategory.Started && d.LastTime > unloadedUtc);
        Assert.Null(state.RunningTask);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task ScheduledBackupMustWaitWhileTooManyDatabasesAreLoadingAndRunOnceLoadingIsFree()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = false });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
        await StoreDocument(store);

        var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "* * * * *"), store);
        var runner = server.ServerStore.ServerBackupRunner;
        var landlord = server.ServerStore.DatabasesLandlord;
        var state = await WaitForStateAsync(runner, store.Database, taskId);

        await WaitUntilNoBackupRunsBeforeTheNextMinute(state);
        Assert.True(landlord.UnloadDirectly(store.Database), "precondition: unload database");

        var blockedUtc = DateTime.UtcNow;

        using (BlockDatabaseLoading(landlord, TimeSpan.FromMilliseconds(100)))
        {
            Assert.True(WaitForValue(() => Decisions(server, store.Database, taskId).Any(d => d.Category == BackupDecisionCategory.Waiting &&
                                                                                            d.Detail == DatabaseLoadedPolicy.Instance.Name &&
                                                                                            d.LastTime > blockedUtc), true, timeout: 90_000, interval: 250),
                $"The backup didn't wait while too many databases were loading.{Environment.NewLine}{Dump(Decisions(server, store.Database, taskId))}");

            Assert.Null(state.BackupStatus?.Error);
            Assert.DoesNotContain(Decisions(server, store.Database, taskId), d => d.Category == BackupDecisionCategory.Failed);
        }

        var releasedUtc = DateTime.UtcNow;
        Assert.True(WaitForValue(() => Decisions(server, store.Database, taskId).Any(d => d.Category == BackupDecisionCategory.Completed && d.LastTime > releasedUtc), true,
                timeout: 90_000, interval: 250),
            $"The backup didn't run once loading was free.{Environment.NewLine}{Dump(Decisions(server, store.Database, taskId))}");
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task ScheduledBackupOfADatabaseThatFailsToLoadMustFailWithAnAlertAndBeRescheduled()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = false });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
        await StoreDocument(store);

        var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "* * * * *"), store);
        var runner = server.ServerStore.ServerBackupRunner;
        var landlord = server.ServerStore.DatabasesLandlord;
        var state = await WaitForStateAsync(runner, store.Database, taskId);

        await WaitUntilNoBackupRunsBeforeTheNextMinute(state);

        landlord.ForTestingPurposesOnly().OnBeforeDocumentDatabaseInitialization = database =>
        {
            if (database.Name == store.Database)
                throw new InvalidOperationException("Simulated database load failure");
        };

        try
        {
            Assert.True(landlord.UnloadDirectly(store.Database), "precondition: unload database");
            var unloadedUtc = DateTime.UtcNow;

            BackupDecision failed = null;
            Assert.True(WaitForValue(() => (failed = Decisions(server, store.Database, taskId).FirstOrDefault(d => d.Category == BackupDecisionCategory.Failed && d.LastTime > unloadedUtc)) != null,
                    true, timeout: 90_000, interval: 250),
                $"The backup of a database that fails to load didn't fail.{Environment.NewLine}{Dump(Decisions(server, store.Database, taskId))}");

            Assert.NotNull(state.BackupStatus?.Error);
            Assert.True(state.NextBackup != null && state.NextBackup.DateTime > failed.LastTime, $"The failed backup wasn't rescheduled. Next backup: '{state.NextBackup?.DateTime}'.");

            using (server.ServerStore.NotificationCenter.Storage.Read(AlertRaised.GetKey(AlertReason.PeriodicBackup, store.Database), out var stored))
            {
                Assert.True(stored != null, "No alert was raised for the backup that failed to start.");
                Assert.True(stored.Json.TryGet(nameof(AlertRaised.Title), out string title));
                Assert.Contains("Failed to start the backup task", title);
            }
        }
        finally
        {
            landlord.ForTestingPurposesOnly().OnBeforeDocumentDatabaseInitialization = null;
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task ScheduledBackupWithTheDisableOngoingTasksMarkerMustBeHeldBackUntilItsNextOccurrence()
    {
        var path = NewDataPath();
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = false });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false, Path = path });
        await StoreDocument(store);

        var backupPath = NewDataPath(suffix: "BackupFolder");
        var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "* * * * *"), store);
        var runner = server.ServerStore.ServerBackupRunner;
        var landlord = server.ServerStore.DatabasesLandlord;
        var state = await WaitForStateAsync(runner, store.Database, taskId);

        await WaitUntilNoBackupRunsBeforeTheNextMinute(state);

        await File.WriteAllTextAsync(Path.Combine(path, "disable.tasks.marker"), string.Empty);
        Assert.True(landlord.UnloadDirectly(store.Database), "precondition: unload database");
        var markedUtc = DateTime.UtcNow;

        BackupDecision heldBack = null;
        Assert.True(WaitForValue(() => (heldBack = Decisions(server, store.Database, taskId).FirstOrDefault(d => d.Detail == DisableOngoingTasksPolicy.Instance.Name && d.LastTime > markedUtc)) != null,
                true, timeout: 90_000, interval: 250),
            $"The scheduled backup wasn't held back by the marker.{Environment.NewLine}{Dump(Decisions(server, store.Database, taskId))}");

        Assert.Equal(BackupDecisionCategory.HeldBack, heldBack.Category);
        Assert.DoesNotContain(Decisions(server, store.Database, taskId), d => d.Category == BackupDecisionCategory.Started && d.LastTime > markedUtc);
        Assert.True(state.NextBackup != null && state.NextBackup.DateTime > heldBack.LastTime,
            $"The held backup should move to its next occurrence, not stay due. Next backup: '{state.NextBackup?.DateTime}'.");
    }

    [RavenTheory(RavenTestCategory.BackupExportImport)]
    [InlineData(true)]
    [InlineData(false)]
    public async Task MemoryHoldMustPauseTheRunnerAndRefuseBackupNow(bool lowMemory)
    {
        using var server = GetNewServer(new ServerCreationOptions { IgnoreHealthChecksBeforeBackup = false });
        using var store = GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);
        var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder")), store);

        var runner = server.ServerStore.ServerBackupRunner;
        var decisions = runner.Decisions;
        var holdDelay = server.Configuration.Backup.LowMemoryBackupDelay.AsTimeSpan;
        var testingStuff = server.ServerStore.ForTestingPurposesOnly();
        var policyName = lowMemory ? new ServerLowMemoryPolicy().Name : new ServerHighDirtyMemoryPolicy().Name;

        if (lowMemory)
            testingStuff.SimulateLowMemory = true;
        else
            testingStuff.SimulateHighDirtyMemory = true;

        try
        {
            Assert.True(await WaitForValueAsync(() => GetHoldDecision() != null, true), $"The runner never recorded the '{policyName}' hold.");

            await Task.Delay(server.Configuration.Backup.BackupRunnerFrequency.AsTimeSpan * 5);

            var decision = GetHoldDecision();
            Assert.True(decision.Category == BackupDecisionCategory.HeldBack, $"The '{policyName}' decision is '{decision.Category}'.");
            Assert.True(decision.Count == 1,
                $"The runner kept checking the server policies during the '{policyName}' hold ({decision.Count} checks), instead of pausing until the hold ends.");

            var serverBlock = decisions.GetDecisionLogDetails(new BackupDecisionLogFilter { Take = 1 }, afterEtag: null).Summary.ServerBlock;
            Assert.NotNull(serverBlock?.Until);
            Assert.True(serverBlock.Until.Value > DateTime.UtcNow + holdDelay - TimeSpan.FromMinutes(1),
                $"The server block ends at '{serverBlock.Until}', expected about '{DateTime.UtcNow + holdDelay}'.");

            var database = await Databases.GetDocumentDatabaseInstanceFor(server, store);
            Assert.Throws<BackupDelayException>(() => runner.StartBackupNowTask(database, taskId, isFullBackup: true, database.Operations.GetNextOperationId()));
            Assert.Contains(BackupTestBase.GetDecisionLog(runner, store.Database, taskId), d => d.Category == BackupDecisionCategory.HeldBack && d.Detail == policyName);
        }
        finally
        {
            testingStuff.SimulateLowMemory = false;
            testingStuff.SimulateHighDirtyMemory = false;
        }

        BackupDecisionLogEntry GetHoldDecision()
        {
            return decisions.GetDecisionLogDetails(new BackupDecisionLogFilter { Take = 100 }, afterEtag: null).Entries
                .SingleOrDefault(x => x.Source == BackupDecisionSource.Server && x.Detail == policyName);
        }
    }

    private static async Task<JsonDocument> ReceiveJsonAsync(ClientWebSocket socket, CancellationToken token)
    {
        var buffer = new byte[64 * 1024];
        using var ms = new MemoryStream();

        while (true)
        {
            ms.SetLength(0);

            while (true)
            {
                var result = await socket.ReceiveAsync(new ArraySegment<byte>(buffer), token);
                ms.Write(buffer, 0, result.Count);

                if (result.EndOfMessage)
                    break;
            }

            if (ms.ToArray().SequenceEqual(WebSocketHelper.Heartbeat))
                continue;

            ms.Position = 0;
            return await JsonDocument.ParseAsync(ms, cancellationToken: token);
        }
    }

    private static Dictionary<string, string> IdleSettings(int keepIdleDatabaseLoadedBeforeBackupInMin = 5)
    {
        return new Dictionary<string, string>
        {
            [RavenConfiguration.GetKey(x => x.Databases.MaxIdleTime)] = "10",
            [RavenConfiguration.GetKey(x => x.Databases.FrequencyToCheckForIdle)] = "3",
            [RavenConfiguration.GetKey(x => x.Backup.KeepIdleDatabaseLoadedBeforeBackup)] = keepIdleDatabaseLoadedBeforeBackupInMin.ToString()
        };
    }

    private static async Task StoreDocument(IDocumentStore store)
    {
        using (var session = store.OpenAsyncSession())
        {
            await session.StoreAsync(new User { Name = "Grisha" }, "users/1");
            await session.SaveChangesAsync();
        }
    }

    private static List<BackupDecision> Decisions(RavenServer server, string database, long taskId)
    {
        return BackupTestBase.GetDecisionLog(server.ServerStore.ServerBackupRunner, database, taskId) ?? new List<BackupDecision>();
    }

    private static string Dump(IEnumerable<BackupDecision> decisions, int take = 15)
    {
        return string.Join(Environment.NewLine, decisions.Take(take).Select(d => $"{d.LastTime:HH:mm:ss.fff} x{d.Count} {d.Category} {d.Detail} {d.Reason}"));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task DisabledBackupTaskMustBeCountedInTheDecisionLogSummary()
    {
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);

        var runner = server.ServerStore.ServerBackupRunner;
        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"));
        config.TaskId = await Backup.UpdateConfigAsync(server, config, store);
        Assert.True(await WaitForSummaryCountsAsync(runner, waitingForSchedule: 1), "The new task does not wait for its schedule.");

        config.Disabled = true;
        await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        Assert.True(await WaitForSummaryCountsAsync(runner, disabledTasks: 1), "The disabled task is not counted.");

        config.LocalSettings.Disabled = true;
        await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await store.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(config.TaskId, OngoingTaskType.Backup, disable: false));
        Assert.True(await WaitForValueAsync(() => Task.FromResult(Decisions(server, store.Database, config.TaskId).Any(x =>
                x.Category == BackupDecisionCategory.Waiting && x.Detail == BackupDisabledPolicy.Instance.Name && x.Reason == "All destinations of the task are disabled.")), true, timeout: 15_000, interval: 100),
            $"The decision log does not show the task without an enabled destination as waiting.{Environment.NewLine}{Dump(Decisions(server, store.Database, config.TaskId))}");
        Assert.True(await WaitForSummaryCountsAsync(runner, disabledTasks: 1), "The task without an enabled destination is not counted as disabled.");

        config.LocalSettings.Disabled = false;
        config.Disabled = false;
        await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        Assert.True(await WaitForSummaryCountsAsync(runner, waitingForSchedule: 1), "The enabled task is still counted as disabled.");

        var state = await WaitForStateAsync(runner, store.Database, config.TaskId);
        var database = await Databases.GetDocumentDatabaseInstanceFor(server, store);
        var hold = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        runner.ForTestingPurposesOnly().DatabaseTestingStuffInternals[store.Database] = new ServerBackupRunner.TestingStuffInternal { OnBackupTaskRunHoldBackupExecution = hold };

        try
        {
            runner.StartBackupNowTask(database, config.TaskId, isFullBackup: true, database.Operations.GetNextOperationId());

            config.Disabled = true;
            await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
            Assert.True(await WaitForValueAsync(() => Task.FromResult(state.Stale.IsRaised()), true, timeout: 15_000, interval: 50), "precondition: the runner applied the change");
            Assert.True(await WaitForSummaryCountsAsync(runner, running: 1), "The task disabled during its backup is counted twice.");
        }
        finally
        {
            hold.TrySetResult(null);
        }

        Assert.True(await WaitForSummaryCountsAsync(runner, disabledTasks: 1), "The task disabled during its backup is not counted after the backup stopped.");

        await store.Maintenance.SendAsync(new DeleteOngoingTaskOperation(config.TaskId, OngoingTaskType.Backup));
        Assert.True(await WaitForSummaryCountsAsync(runner), "The deleted task is still counted.");
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task OpenDecisionLogPageMustShowATaskThatIsDisabledEnabledOrWithoutAResponsibleNode()
    {
        using var server = GetNewServer(new ServerCreationOptions
        {
            CustomSettings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Backup.BackupRunnerFrequency)] = "3600"
            }
        });
        using var store = GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);

        using var webSocket = new ClientWebSocket();
        using (var connectCts = new CancellationTokenSource(TimeSpan.FromSeconds(15)))
        {
            await webSocket.ConnectAsync(new Uri($"{server.WebUrl.Replace("http", "ws")}/admin/periodic-backup/decision-log/watch?take=10"), connectCts.Token);
        }

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"));
        config.Disabled = true;

        Cluster.SuspendObserver(server);

        try
        {
            config.TaskId = (await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config))).TaskId;
            Assert.True(await WaitForWatchedSummaryAsync(webSocket, x => HasCounts(x, disabledTasks: 1)), "The watched page did not count the new disabled task.");

            await store.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(config.TaskId, OngoingTaskType.Backup, disable: false));
            Assert.True(await WaitForWatchedSummaryAsync(webSocket, x => HasCounts(x, heldBack: 1)), "The watched page did not count the task without a responsible node as held back.");

            var longest = GetSummary(server.ServerStore.ServerBackupRunner).HeldBack.Longest;
            Assert.Equal(store.Database, longest?.Database);
            Assert.Equal(config.TaskId, longest.TaskId);
            Assert.Equal(BackupShouldRunOnThisNodePolicy.Instance.Name, longest.Detail);
            Assert.Equal("No node is responsible for the task.", longest.Reason);
        }
        finally
        {
            server.ServerStore.Observer.Suspended = false;
        }

        Assert.True(await WaitForWatchedSummaryAsync(webSocket, x => HasCounts(x, waitingForSchedule: 1), timeout: 60_000), "The watched page did not count the task as waiting after a node became responsible.");

        await store.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(config.TaskId, OngoingTaskType.Backup, disable: true));
        Assert.True(await WaitForWatchedSummaryAsync(webSocket, x => HasCounts(x, disabledTasks: 1)), "The watched page did not count the disabled task.");

        await store.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(config.TaskId, OngoingTaskType.Backup, disable: false));
        Assert.True(await WaitForWatchedSummaryAsync(webSocket, x => HasCounts(x, waitingForSchedule: 1)), "The watched page still counts the enabled task as disabled.");

        static bool HasCounts(JsonElement summary, int waitingForSchedule = 0, int heldBack = 0, int disabledTasks = 0)
        {
            return summary.GetProperty("WaitingForSchedule").GetProperty("Count").GetInt32() == waitingForSchedule &&
                   summary.GetProperty("HeldBack").GetProperty("Count").GetInt32() == heldBack &&
                   summary.GetProperty("DisabledTasks").GetInt32() == disabledTasks;
        }
    }

    [RavenTheory(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster | RavenTestCategory.Sharding)]
    [RavenData(DatabaseMode = RavenDatabaseMode.All)]
    public async Task BackupTaskOfAnotherNodeMustBeCountedInTheDecisionLogSummary(Options options)
    {
        const int shards = 3;
        var sharded = options.DatabaseMode == RavenDatabaseMode.Sharded;
        var (nodes, leader) = await CreateRaftCluster(2, watcherCluster: true);

        if (sharded)
            options = Sharding.GetOptionsForCluster(leader, shards, shardReplicationFactor: 2, orchestratorReplicationFactor: 2);
        else
            options.ReplicationFactor = 2;

        options.Server = leader;
        using var store = GetDocumentStore(options);
        var databaseNames = sharded ? Enumerable.Range(0, shards).Select(x => ShardHelper.ToShardName(store.Database, x)).ToList() : new List<string> { store.Database };

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"));
        config.TaskId = (await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config))).TaskId;
        Assert.True(await WaitForValueAsync(() => Task.FromResult(databaseNames.All(x => BackupUtils.GetResponsibleNodeTag(leader.ServerStore, x, config.TaskId) != null)), true, timeout: 60_000, interval: 250),
            "precondition: the cluster chose a responsible node");

        foreach (var node in nodes)
        {
            var ownTasks = databaseNames.Count(x => BackupUtils.GetResponsibleNodeTag(leader.ServerStore, x, config.TaskId) == node.ServerStore.NodeTag);
            Assert.True(await WaitForSummaryCountsAsync(node.ServerStore.ServerBackupRunner, waitingForSchedule: ownTasks, tasksOnOtherNodes: databaseNames.Count - ownTasks),
                $"Node '{node.ServerStore.NodeTag}' does not count {ownTasks} waiting tasks and {databaseNames.Count - ownTasks} tasks on other nodes.");
        }

        config.Disabled = true;
        await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));

        foreach (var node in nodes)
            Assert.True(await WaitForSummaryCountsAsync(node.ServerStore.ServerBackupRunner, disabledTasks: databaseNames.Count), $"Node '{node.ServerStore.NodeTag}' does not count the disabled task.");
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task DueBackupMustBeCountedAsHeldBackDuringAServerHold()
    {
        using var server = GetNewServer(new ServerCreationOptions
        {
            CustomSettings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Backup.BackupRunnerFrequency)] = "1"
            }
        });
        using var store = GetDocumentStore(new Options { Server = server });
        await StoreDocument(store);
        await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder")), store);
        var dueTaskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder")), store);

        var runner = server.ServerStore.ServerBackupRunner;
        var testingStuff = server.ServerStore.ForTestingPurposesOnly();
        server.Configuration.Backup.LowMemoryBackupDelay = new TimeSetting(TimeSpan.FromSeconds(5));
        Assert.True(await WaitForSummaryCountsAsync(runner, waitingForSchedule: 2), "precondition: both backups wait for their schedule");

        testingStuff.SimulateLowMemory = true;
        testingStuff.IgnoreHealthChecksBeforeBackup = false;

        try
        {
            Assert.Equal(new ServerLowMemoryPolicy().Name, await WaitForValueAsync(() => Task.FromResult(GetSummary(runner).ServerBlock?.Detail), new ServerLowMemoryPolicy().Name, timeout: 15_000, interval: 100));
            Assert.True(await WaitForSummaryCountsAsync(runner, waitingForSchedule: 2), "Backups that are not due are held back.");

            var state = await WaitForStateAsync(runner, store.Database, dueTaskId);
            state.NextBackup = new NextBackup { DateTime = DateTime.UtcNow, IsFull = true, TaskId = dueTaskId };
            Assert.True(await WaitForSummaryCountsAsync(runner, waitingForSchedule: 1, heldBack: 1), "The due backup is not held back.");

            var longest = GetSummary(runner).HeldBack.Longest;
            Assert.Equal(dueTaskId, longest?.TaskId);
            Assert.Equal(new ServerLowMemoryPolicy().Name, longest.Detail);
            Assert.StartsWith("The server is low on memory.", longest.Reason);
            Assert.Equal(state.NextBackup.DateTime, longest.Since);

            Cluster.SuspendObserver(server);
            var newTaskId = (await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"))))).TaskId;
            var newState = await WaitForStateAsync(runner, store.Database, newTaskId);
            var activeWindow = server.Configuration.Backup.BackupRunnerFrequency.AsTimeSpan * 2;
            Assert.True(await WaitForValueAsync(() => Task.FromResult(newState.TryGetLatestDecision(out var latest) && latest.Detail == BackupShouldRunOnThisNodePolicy.Instance.Name && DateTime.UtcNow - latest.LastTime > activeWindow),
                true, timeout: 15_000, interval: 100), "precondition: the decision of the task without a responsible node is old");
            Assert.True(await WaitForSummaryCountsAsync(runner, waitingForSchedule: 1, heldBack: 2), "The task without a responsible node is not held back.");
        }
        finally
        {
            server.ServerStore.Observer.Suspended = false;
            testingStuff.IgnoreHealthChecksBeforeBackup = true;
            testingStuff.SimulateLowMemory = false;
        }

        Assert.True(await WaitForSummaryCountsAsync(runner, waitingForSchedule: 3, timeout: 60_000), "The held backups did not return to waiting for their schedule after the hold ended.");
        Assert.True(WaitForValue(() => Decisions(server, store.Database, dueTaskId).Any(x => x.Category == BackupDecisionCategory.Completed), true, timeout: 15_000, interval: 250),
            $"The held backup didn't run after the hold ended.{Environment.NewLine}{Dump(Decisions(server, store.Database, dueTaskId))}");
    }

    private static BackupDecisionLogSummary GetSummary(ServerBackupRunner runner)
    {
        return runner.Decisions.GetDecisionLogDetails(new BackupDecisionLogFilter { Take = 1 }, afterEtag: null).Summary;
    }

    private static Task<bool> WaitForSummaryCountsAsync(ServerBackupRunner runner, int waitingForSchedule = 0, int heldBack = 0, int running = 0, int disabledTasks = 0, int tasksOnOtherNodes = 0, int timeout = 15_000)
    {
        return WaitForValueAsync(() =>
        {
            var summary = GetSummary(runner);
            return Task.FromResult(summary.WaitingForSchedule.Count == waitingForSchedule && summary.HeldBack.Count == heldBack && summary.Running.DatabasesBackingUp == running &&
                                   summary.DisabledTasks == disabledTasks && summary.TasksOnOtherNodes == tasksOnOtherNodes);
        }, true, timeout, interval: 100);
    }

    private static async Task<bool> WaitForWatchedSummaryAsync(ClientWebSocket webSocket, Func<JsonElement, bool> isExpected, int timeout = 15_000)
    {
        using var waitCts = new CancellationTokenSource(timeout);

        try
        {
            while (true)
            {
                using var update = await ReceiveJsonAsync(webSocket, waitCts.Token);
                if (isExpected(update.RootElement.GetProperty("Summary")))
                    return true;
            }
        }
        catch (Exception) when (waitCts.IsCancellationRequested)
        {
            return false;
        }
    }

    private async Task<DatabaseBackupState> WaitForStateAsync(ServerBackupRunner runner, string database, long taskId)
    {
        DatabaseBackupState state = null;

        Assert.True(await WaitForValueAsync(() => Task.FromResult((state = BackupTestBase.GetBackupState(runner, database, taskId)) != null), true, timeout: 15_000, interval: 100),
            $"precondition: runner should track backup task {taskId} of '{database}'");

        return state;
    }

    private static int CountInQueue(ServerBackupRunner runner, DatabaseBackupState state)
    {
        return runner.ForTestingPurposesOnly().CountInQueue(state);
    }

    private static PeriodicBackupStatus GetClusterBackupStatus(RavenServer server, string database, long taskId)
    {
        using (server.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (context.OpenReadTransaction())
            return BackupUtils.GetBackupStatusFromCluster(context, database, taskId);
    }

    private static async Task WaitForSecondOfMinuteBelow(int second)
    {
        while (DateTime.Now.Second >= second)
            await Task.Delay(250);
    }

    private static async Task WaitForSecondOfMinuteBetween(int from, int to)
    {
        while (DateTime.Now.Second < from || DateTime.Now.Second >= to)
            await Task.Delay(250);
    }

    private static IDisposable BlockDatabaseLoading(DatabasesLandlord landlord, TimeSpan loadTimeout)
    {
        var drained = 0;
        while (landlord._databaseSemaphore.Wait(0))
            drained++;

        var originalLoadTimeout = landlord._concurrentDatabaseLoadTimeout;
        landlord._concurrentDatabaseLoadTimeout = loadTimeout;

        return new DisposableAction(() =>
        {
            landlord._concurrentDatabaseLoadTimeout = originalLoadTimeout;
            if (drained > 0)
                landlord._databaseSemaphore.Release(drained);
        });
    }

    private async Task WaitUntilNoBackupRunsBeforeTheNextMinute(DatabaseBackupState state)
    {
        await WaitForSecondOfMinuteBetween(10, 30);
        Assert.False(WaitForValue(() => state.Running.IsRaised(), false, timeout: 60_000, interval: 100), "precondition: no backup is running");
    }

}
