using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Web;
using Newtonsoft.Json;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Client.ServerWide.Operations.Certificates;
using Raven.Client.ServerWide.Operations.Configuration;
using Raven.Client.ServerWide.Operations.OngoingTasks;
using Raven.Server;
using Raven.Server.Config;
using Raven.Server.Documents;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.Json;
using Raven.Server.Utils;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Backups;
using Raven.Server.ServerWide.Context;
using SlowTests.Core.Utils.Entities;
using Sparrow.Json;
using Sparrow.Server.Json.Sync;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.PeriodicBackup;

public class BackupHistoryTests : ClusterTestBase
{
    public BackupHistoryTests(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldReturnCompleteAndAccurateEndpointResponses()
    {
        const string taskName = "RavenDB-19358 Backup history assert endpoints responses";
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore(new Options { RunInMemory = true });

        using (var session = store.OpenAsyncSession())
        {
            await session.StoreAsync(new User { Name = "RavenDB-19358" }, "user/1");
            await session.SaveChangesAsync();
        }

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1", name: taskName);
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        var taskId = result.TaskId;
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(taskId, nodes: [Server]);

        var fullBackupStatus = await Backup.RunBackupAndReturnStatusAsync(Server, taskId, store, isFullBackup: true);
        var incrementalBackupStatus = await Backup.RunBackupAndReturnStatusAsync(Server, taskId, store, isFullBackup: false);

        BackupHistory backupHistory = null;
        BackupHistory incrementalRuns = null;
        BackupResult fullBackupResult = null;
        BackupResult incrementalBackupResult = null;
        using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        using (context.OpenReadTransaction())
        {
            var parameters = new BackupHistoryRequestParameters{ DatabaseName = store.Database };
            var incrementalParameters = new BackupHistoryRequestParameters { DatabaseName = store.Database, GroupBy = BackupHistoryGroupBy.None, RunType = BackupRunType.Incremental };

            await WaitForValueAsync(async () =>
            {
                backupHistory = await GetBackupHistoryFromEndpointAsync(context, store, parameters);
                incrementalRuns = await GetBackupHistoryFromEndpointAsync(context, store, incrementalParameters);
                if (backupHistory.Groups.Count != 1 || incrementalRuns.Runs.Count != 1)
                    return false;

                fullBackupResult = await GetBackupResultFromEndpointAsync(context, store, store.Database, taskId, backupHistory.Groups[0].FullBackup.CreatedAt);
                incrementalBackupResult = await GetBackupResultFromEndpointAsync(context, store, store.Database, taskId, incrementalRuns.Runs[0].CreatedAt);

                return fullBackupResult != null && incrementalBackupResult != null;
            },
                expectedVal: true,
                timeout: (int)TimeSpan.FromSeconds(15).TotalMilliseconds,
                interval: (int)TimeSpan.FromSeconds(1).TotalMilliseconds);
        }

        // BackupHistory fields assertions
        var backupGroup = backupHistory.Groups.SingleOrDefault();
        Assert.True(backupGroup != null, userMessage: $"Single group expected, but got `{backupHistory.Groups.Count}`{Environment.NewLine}{JsonConvert.SerializeObject(backupHistory)}");
        Assert.Equal(store.Database, backupGroup.DatabaseName);

        // Backup results should be stored
        Assert.NotNull(fullBackupResult);
        Assert.NotNull(incrementalBackupResult);

        // Group fields assertions
        Assert.Equal(taskId, backupGroup.TaskId);
        Assert.Equal(taskName, backupGroup.TaskName);
        Assert.Equal(1, backupGroup.IncrementalBackupsCount);

        // FullBackup fields assertions
        var fullBackupHistoryEntry = backupGroup.FullBackup;
        Assert.Equal(BackupKind.Full, fullBackupHistoryEntry.BackupKind);
        Assert.True(fullBackupStatus.LastFullBackup.HasValue);
        Assert.Equal(fullBackupStatus.LastFullBackup, fullBackupHistoryEntry.CreatedAt);
        Assert.Equal(fullBackupStatus.BackupType, fullBackupHistoryEntry.BackupType);
        Assert.Equal(fullBackupStatus.DurationInMs, fullBackupHistoryEntry.DurationInMs);
        Assert.Equal(fullBackupStatus.Error?.Exception, fullBackupHistoryEntry.Error);
        Assert.Equal(fullBackupStatus.NodeTag, fullBackupHistoryEntry.NodeTag);
        Assert.Equal(fullBackupStatus.LastFullBackup, fullBackupHistoryEntry.LastFullBackup);

        // IncrementalBackup fields assertions
        var incrementalBackupHistoryEntry = Assert.Single(incrementalRuns.Runs);
        Assert.Equal(BackupKind.Incremental, incrementalBackupHistoryEntry.BackupKind);
        Assert.True(incrementalBackupStatus.LastIncrementalBackup.HasValue);
        Assert.Equal(incrementalBackupStatus.LastIncrementalBackup, incrementalBackupHistoryEntry.CreatedAt);
        Assert.Equal(incrementalBackupStatus.DurationInMs, incrementalBackupHistoryEntry.DurationInMs);
        Assert.Equal(incrementalBackupStatus.Error?.Exception, incrementalBackupHistoryEntry.Error);
        Assert.Equal(incrementalBackupStatus.NodeTag, incrementalBackupHistoryEntry.NodeTag);
        Assert.Equal(incrementalBackupStatus.LastFullBackup, incrementalBackupHistoryEntry.LastFullBackup);
        Assert.Equal(fullBackupHistoryEntry.CreatedAt, incrementalBackupHistoryEntry.LastFullBackup);

        // FullBackupResult fields assertions
        Assert.True(fullBackupResult.Documents.Processed);
        Assert.Equal(1, fullBackupResult.Documents.ReadCount);

        var expectedBackupDirectory =
            $"{fullBackupHistoryEntry.CreatedAt.ToLocalTime().ToString(BackupTask.DateTimeFormat, CultureInfo.InvariantCulture)}.ravendb" +
            $"-{backupGroup.DatabaseName}" +
            $"-{fullBackupHistoryEntry.NodeTag}" +
            $"-{fullBackupHistoryEntry.BackupType.ToString().ToLower()}";

        Assert.Equal(expectedBackupDirectory, fullBackupResult.LocalBackup.BackupDirectory);

        // IncrementalBackupResult fields assertions
        Assert.Equal(BackupRunStatus.Skipped, incrementalBackupHistoryEntry.Status);
        Assert.Equal(1, incrementalBackupHistoryEntry.SkippedCount);
        Assert.Equal(incrementalBackupHistoryEntry.CreatedAt, incrementalBackupHistoryEntry.LastSkippedAt);
        Assert.Contains(incrementalBackupResult.Messages, message => message.EndsWith(BackupTask.GetSkippedIncrementalBackupMessage(fullBackupHistoryEntry.CreatedAt)));
        Assert.Equal(0, incrementalBackupResult.Documents.ReadCount);
        Assert.Null(incrementalBackupResult.LocalBackup.BackupDirectory);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldStoreFaultedBackups()
    {
        const string taskName = "RavenDB-19358 Backup History should store faulted backups";
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore();

        using (var session = store.OpenAsyncSession())
        {
            await session.StoreAsync(new User { Name = "RavenDB-19358" }, "user/1");
            await session.SaveChangesAsync();
        }

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1", name: taskName);
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        var taskId = result.TaskId;
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(taskId, nodes: [Server]);

        var documentDatabase = await Databases.GetDocumentDatabaseInstanceFor(Server, store);
        var testingStuff = new ServerBackupRunner.TestingStuffInternal { SimulateFailedBackup = true };
        documentDatabase.ServerStore.ServerBackupRunner.ForTestingPurposesOnly().DatabaseTestingStuffInternals[documentDatabase.Name] = testingStuff;

        await Backup.RunBackupAsync(Server, taskId, store, isFullBackup: true, OperationStatus.Faulted);

        BackupHistory backupHistory = null;
        BackupResult backupResult;
        using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        using (context.OpenReadTransaction())
        {
            var parameters = new BackupHistoryRequestParameters { DatabaseName = store.Database };

            await WaitForValueAsync(async () =>
            {
                backupHistory = await GetBackupHistoryFromEndpointAsync(context, store, parameters);
                return backupHistory.Groups.Count;
            },
                expectedVal: 1,
                timeout: (int)TimeSpan.FromSeconds(15).TotalMilliseconds,
                interval: (int)TimeSpan.FromSeconds(1).TotalMilliseconds);

            Assert.NotNull(backupHistory);

            backupResult = await GetBackupResultFromEndpointAsync(context, store, store.Database, taskId, backupHistory.Groups[0].FullBackup.CreatedAt);
        }

        // Group fields assertions
        var singleGroup = backupHistory.Groups.SingleOrDefault();
        Assert.True(singleGroup != null, userMessage: $"Single group expected, but got `{backupHistory.Groups.Count}`{Environment.NewLine}{JsonConvert.SerializeObject(backupHistory)}");
        Assert.Equal(taskId, singleGroup.TaskId);
        Assert.Equal(taskName, singleGroup.TaskName);

        // Backup fields assertions
        var fullBackup = singleGroup.FullBackup;
        Assert.Equal(BackupKind.Full, fullBackup.BackupKind);
        Assert.Equal(BackupType.Backup, fullBackup.BackupType);
        Assert.Equal(BackupRunStatus.Failed, fullBackup.Status);

        // Error field assertion
        var expectedError = new Exception(nameof(ServerBackupRunner.TestingStuffInternal.SimulateFailedBackup)).ToString();
        Assert.Contains(expectedError, fullBackup.Error);

        // FullBackupResult existence assertion
        Assert.NotNull(backupResult);
        Assert.Equal(0, backupResult.Documents.ReadCount);
        Assert.True(backupResult.Elapsed > TimeSpan.Zero);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldBeCorrect_WithMultipleDatabases_AndMultipleBackupTasks_WithoutFiltering()
    {
        var firstBackupPlan = new[]
        {
            BackupKind.Full, BackupKind.Incremental,
            BackupKind.Full, BackupKind.Incremental, BackupKind.Incremental
        };

        var secondBackupPlan = new[]
        {
            BackupKind.Full, BackupKind.Incremental, BackupKind.Incremental, BackupKind.Incremental,
            BackupKind.Full, BackupKind.Incremental, BackupKind.Incremental, BackupKind.Incremental, BackupKind.Incremental,
        };

        var backupPath = NewDataPath(suffix: "BackupFolder");

        foreach (var _ in Enumerable.Range(0, 2))
        {
            using var store = GetDocumentStore(new Options { RunInMemory = true });
            using (var session = store.OpenAsyncSession())
            {
                await session.StoreAsync(new User { Name = "RavenDB-19358" }, "user/1");
                await session.SaveChangesAsync();
            }

            var firstBackupConfiguration = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1", mentorNode: Server.ServerStore.NodeTag, name: $"BackupTask_{store.Database}_1");
            var firstResult = store.Maintenance.Send(new UpdatePeriodicBackupOperation(firstBackupConfiguration));
            var firstTaskId = firstResult.TaskId;
            await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(firstTaskId, nodes: [Server]);

            var expectedBackupHistory  = await RunBackupsAccordingPlan(firstBackupPlan, Server, firstTaskId, store);

            var secondBackupConfiguration = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1", mentorNode: Server.ServerStore.NodeTag, name: $"BackupTask_{store.Database}_2");
            var secondResult = store.Maintenance.Send(new UpdatePeriodicBackupOperation(secondBackupConfiguration));
            var secondTaskId = secondResult.TaskId;
            await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(secondTaskId, nodes: [Server]);

            await RunBackupsAccordingPlan(secondBackupPlan, Server, secondTaskId, store, expectedBackupHistory);

            var parameters = new BackupHistoryRequestParameters{ DatabaseName = store.Database };
            await CollectAndAssertBackupHistoryStructureAsync(expectedBackupHistory, Server, store, parameters);
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldBeCorrect_WithMultipleDatabases_AndMultipleBackupTasks_FilteredByTaskId()
    {
        var firstBackupPlan = new[]
        {
            BackupKind.Full, BackupKind.Incremental,
            BackupKind.Full, BackupKind.Incremental, BackupKind.Incremental
        };

        var secondBackupPlan = new[]
        {
            BackupKind.Full, BackupKind.Incremental, BackupKind.Incremental, BackupKind.Incremental,
            BackupKind.Full, BackupKind.Incremental, BackupKind.Incremental, BackupKind.Incremental, BackupKind.Incremental,
        };

        var backupPath = NewDataPath(suffix: "BackupFolder");

        foreach (var _ in Enumerable.Range(0, 2))
        {
            using var store = GetDocumentStore(new Options { RunInMemory = true });
            using (var session = store.OpenAsyncSession())
            {
                await session.StoreAsync(new User { Name = "RavenDB-19358" }, "user/1");
                await session.SaveChangesAsync();
            }

            var firstBackupConfiguration = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1", mentorNode: Server.ServerStore.NodeTag, name: $"BackupTask_{store.Database}_1");
            var firstResult = store.Maintenance.Send(new UpdatePeriodicBackupOperation(firstBackupConfiguration));
            var firstTaskId = firstResult.TaskId;
            await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(firstTaskId, nodes: [Server]);

            var expectedBackupHistory  = await RunBackupsAccordingPlan(firstBackupPlan, Server, firstTaskId, store);

            var secondBackupConfiguration = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1", mentorNode: Server.ServerStore.NodeTag, name: $"BackupTask_{store.Database}_2");
            var secondResult = store.Maintenance.Send(new UpdatePeriodicBackupOperation(secondBackupConfiguration));
            var secondTaskId = secondResult.TaskId;
            await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(secondTaskId, nodes: [Server]);

            await RunBackupsAccordingPlan(secondBackupPlan, Server, secondTaskId, store, expectedBackupHistory);

            expectedBackupHistory.Groups.RemoveAll(x => x.TaskId != secondTaskId);
            var parameters = new BackupHistoryRequestParameters{ DatabaseName = store.Database, TaskId = secondTaskId };
            await CollectAndAssertBackupHistoryStructureAsync(expectedBackupHistory, Server, store, parameters);
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldBeCorrect_WithMultipleDatabases_AndMultipleBackupTasks_FilteredByFullBackupId()
    {
        var firstBackupPlan = new[]
        {
            BackupKind.Full, BackupKind.Incremental,
            BackupKind.Full, BackupKind.Incremental, BackupKind.Incremental
        };

        var secondBackupPlan = new[]
        {
            BackupKind.Full, BackupKind.Incremental, BackupKind.Incremental, BackupKind.Incremental,
            BackupKind.Full, BackupKind.Incremental, BackupKind.Incremental, BackupKind.Incremental, BackupKind.Incremental,
            BackupKind.Full, BackupKind.Incremental, BackupKind.Incremental, BackupKind.Incremental, BackupKind.Incremental, BackupKind.Incremental
        };

        var backupPath = NewDataPath(suffix: "BackupFolder");

        foreach (var _ in Enumerable.Range(0, 2))
        {
            using var store = GetDocumentStore(new Options { RunInMemory = true });
            using (var session = store.OpenAsyncSession())
            {
                await session.StoreAsync(new User { Name = "RavenDB-19358" }, "user/1");
                await session.SaveChangesAsync();
            }

            var firstBackupConfiguration = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1", mentorNode: Server.ServerStore.NodeTag, name: $"BackupTask_{store.Database}_1");
            var firstResult = store.Maintenance.Send(new UpdatePeriodicBackupOperation(firstBackupConfiguration));
            var firstTaskId = firstResult.TaskId;
            await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(firstTaskId, nodes: [Server]);

            var expectedBackupHistory  = await RunBackupsAccordingPlan(firstBackupPlan, Server, firstTaskId, store);

            var secondBackupConfiguration = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1", mentorNode: Server.ServerStore.NodeTag, name: $"BackupTask_{store.Database}_2");
            var secondResult = store.Maintenance.Send(new UpdatePeriodicBackupOperation(secondBackupConfiguration));
            var secondTaskId = secondResult.TaskId;
            await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(secondTaskId, nodes: [Server]);

            await RunBackupsAccordingPlan(secondBackupPlan, Server, secondTaskId, store, expectedBackupHistory);

            var parameters = new BackupHistoryRequestParameters{ DatabaseName = store.Database, TaskId = secondTaskId };
            BackupHistory fullBackupHistory;

            using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (context.OpenReadTransaction())
                fullBackupHistory = await GetBackupHistoryFromEndpointAsync(context, store, parameters);

            var fullBackupId = fullBackupHistory.Groups[1].FullBackup.CreatedAt.Ticks;

            expectedBackupHistory.Groups.RemoveAll(x => x.TaskId != secondTaskId);
            expectedBackupHistory.Groups.RemoveAt(2);
            expectedBackupHistory.Groups.RemoveAt(0);
            parameters = new BackupHistoryRequestParameters{ DatabaseName = store.Database, TaskId = secondTaskId, FullBackupId = fullBackupId};
            await CollectAndAssertBackupHistoryStructureAsync(expectedBackupHistory, Server, store, parameters);

            BackupHistory incrementalRuns;
            using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            {
                incrementalRuns = await GetBackupHistoryFromEndpointAsync(context, store, new BackupHistoryRequestParameters
                {
                    DatabaseName = store.Database,
                    TaskId = secondTaskId,
                    FullBackupId = fullBackupId,
                    GroupBy = BackupHistoryGroupBy.None,
                    RunType = BackupRunType.Incremental
                });
            }

            var skipSeries = Assert.Single(incrementalRuns.Runs);
            Assert.Equal(1, incrementalRuns.TotalResults);
            Assert.Equal(BackupKind.Incremental, skipSeries.BackupKind);
            Assert.Equal(BackupRunStatus.Skipped, skipSeries.Status);
            Assert.Equal(expectedBackupHistory.Groups.Single().IncrementalBackupsCount, skipSeries.SkippedCount);
        }
    }

    // #4: a failed backup overwrote the successful history row of the same time
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_FaultedBackupShouldNotOverwriteThePreviousSuccessfulEntry()
    {
        const string taskName = "RavenDB-19358 Faulted backup should not overwrite the previous successful entry";
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore(new Options { RunInMemory = true });

        using (var session = store.OpenAsyncSession())
        {
            await session.StoreAsync(new User { Name = "RavenDB-19358" }, "user/1");
            await session.SaveChangesAsync();
        }

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1", name: taskName);
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        var taskId = result.TaskId;
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(taskId, nodes: [Server]);

        var successfulStatus = await Backup.RunBackupAndReturnStatusAsync(Server, taskId, store, isFullBackup: true);
        Assert.True(successfulStatus.LastFullBackup.HasValue);
        var successfulBackupCreatedAt = successfulStatus.LastFullBackup.Value;

        var documentDatabase = await Databases.GetDocumentDatabaseInstanceFor(Server, store);
        documentDatabase.ServerStore.ServerBackupRunner.ForTestingPurposesOnly().DatabaseTestingStuffInternals[documentDatabase.Name] =
            new ServerBackupRunner.TestingStuffInternal { SimulateFailedBackup = true };

        await Backup.RunBackupAsync(Server, taskId, store, isFullBackup: true, OperationStatus.Faulted);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            var backupHistory = await GetBackupHistoryFromEndpointAsync(context, store, new BackupHistoryRequestParameters { DatabaseName = store.Database });

            var successfulGroup = backupHistory.Groups.SingleOrDefault(group => group.FullBackup?.CreatedAt == successfulBackupCreatedAt);
            Assert.True(successfulGroup != null, $"The successful full backup created at `{successfulBackupCreatedAt:O}` is gone{Environment.NewLine}{JsonConvert.SerializeObject(backupHistory)}");
            Assert.Null(successfulGroup.FullBackup.Error);
            Assert.Contains(backupHistory.Groups, group => group.FullBackup?.Error != null);

            var successfulResult = await GetBackupResultFromEndpointAsync(context, store, store.Database, taskId, successfulBackupCreatedAt);
            Assert.NotNull(successfulResult);
            Assert.Equal(1, successfulResult.Documents.ReadCount);
        }
    }

    // #19: a request for one group without its task id is answered with 500 instead of 400
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldRequireTheTaskIdWithTheFullBackupTime()
    {
        using var store = GetDocumentStore(new Options { RunInMemory = true });

        using var response = await PostToEndpointAsync(store, "history", [store.Database], $"fullBackupCreatedAt=2026-01-01T00:00:00.0000000Z");

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldFindTheDetailsAndTheGroupByATimeRoundedToMilliseconds()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var createdAt = DateTime.UtcNow.AddDays(-1).Date.AddTicks(12_345_678);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, createdAt, lastFullBackup: createdAt);
        var rounded = Uri.EscapeDataString(createdAt.ToString("yyyy-MM-ddTHH:mm:ss.fffZ", CultureInfo.InvariantCulture));

        using var details = await GetFromEndpointAsync(store, "result", $"database={store.Database}&taskId=1&createdAt={rounded}");
        Assert.Equal(HttpStatusCode.OK, details.StatusCode);
        Assert.Contains("\"Documents\"", await details.Content.ReadAsStringAsync());

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var group = Assert.Single(await GetHistoryGroupsAsync(context, store, [store.Database], $"taskId=1&fullBackupCreatedAt={rounded}"));
            Assert.Equal(createdAt, GetDateTime(GetObject(group, "FullBackup"), "CreatedAt"));
        }

        var nextMillisecond = Uri.EscapeDataString(createdAt.AddMilliseconds(1).ToString("yyyy-MM-ddTHH:mm:ss.fffZ", CultureInfo.InvariantCulture));
        using var detailsOfTheNextMillisecond = await GetFromEndpointAsync(store, "result", $"database={store.Database}&taskId=1&createdAt={nextMillisecond}");
        Assert.Equal(HttpStatusCode.NotFound, detailsOfTheNextMillisecond.StatusCode);

        using var detailsOfAnotherTask = await GetFromEndpointAsync(store, "result", $"database={store.Database}&taskId=2&createdAt={rounded}");
        Assert.Equal(HttpStatusCode.NotFound, detailsOfAnotherTask.StatusCode);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldFindTheGroupOfTheExactTimeWhenTwoFullBackupsShareAMillisecond()
    {
        using var store = GetDocumentStore(new Options { RunInMemory = true });

        var firstFullBackup = DateTime.UtcNow.AddDays(-1).Date.AddTicks(12_345_678);
        var secondFullBackup = firstFullBackup.AddTicks(100);
        await StoreHistoryEntryAsync(Server, store.Database, taskId: 1, firstFullBackup, lastFullBackup: firstFullBackup);
        await StoreHistoryEntryAsync(Server, store.Database, taskId: 1, secondFullBackup, lastFullBackup: secondFullBackup);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var exact = Uri.EscapeDataString(secondFullBackup.ToString("O"));
            var group = Assert.Single(await GetHistoryGroupsAsync(context, store, [store.Database], $"taskId=1&fullBackupCreatedAt={exact}"));
            Assert.Equal(secondFullBackup, GetDateTime(GetObject(group, "FullBackup"), "CreatedAt"));
        }
    }

    // #20: a backup stopped by a cancellation we didn't request (a direct upload timeout) is recorded as completed, without its error
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_UnrequestedCancellationShouldBeRecordedAsFailed()
    {
        using var store = GetDocumentStore(new Options { RunInMemory = true });
        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "0 0 1 1 1");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [Server]);

        var database = await Databases.GetDocumentDatabaseInstanceFor(Server, store);
        var canceledHold = new TaskCompletionSource<object>();
        canceledHold.SetCanceled();
        Server.ServerStore.ServerBackupRunner.ForTestingPurposesOnly().DatabaseTestingStuffInternals[database.Name] =
            new ServerBackupRunner.TestingStuffInternal { OnBackupTaskRunHoldBackupExecution = canceledHold };

        Server.ServerStore.ServerBackupRunner.StartBackupNowTask(database, result.TaskId, isFullBackup: true, database.Operations.GetNextOperationId());

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            List<BlittableJsonReaderObject> groups = null;
            await WaitForValueAsync(async () =>
            {
                groups = await GetHistoryGroupsAsync(context, store, [store.Database], "");
                return groups.Count;
            }, 1);

            var fullBackup = GetObject(Assert.Single(groups), "FullBackup");
            Assert.NotNull(GetString(fullBackup, "Error"));
            Assert.Equal("Failed", GetString(fullBackup, "Status"));
        }

        List<BackupDecisionLogEntry> decisions = null;
        await WaitForValueAsync(() =>
        {
            decisions = Server.ServerStore.ServerBackupRunner.Decisions.GetDecisionLogDetails(new BackupDecisionLogFilter { Take = 100 }, afterEtag: null).Entries
                .Where(x => x.TaskId == result.TaskId)
                .ToList();
            return decisions.Any(x => x.Category == BackupDecisionCategory.Failed);
        }, true);

        Assert.Contains(decisions, x => x.Category == BackupDecisionCategory.Failed);
        Assert.DoesNotContain(decisions, x => x.Category == BackupDecisionCategory.Cancelled);
    }

    // #22: a canceled backup is not in the history
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldStoreCanceledBackups()
    {
        using var store = GetDocumentStore(new Options { RunInMemory = true });
        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "0 0 1 1 1");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [Server]);

        var runner = Server.ServerStore.ServerBackupRunner;
        var database = await Databases.GetDocumentDatabaseInstanceFor(Server, store);
        var hold = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        runner.ForTestingPurposesOnly().DatabaseTestingStuffInternals[database.Name] = new ServerBackupRunner.TestingStuffInternal { OnBackupTaskRunHoldBackupExecution = hold };

        try
        {
            var operationId = runner.StartBackupNowTask(database, result.TaskId, isFullBackup: true, database.Operations.GetNextOperationId());
            Assert.True(await WaitForValueAsync(() => Task.FromResult(BackupTestBase.GetBackupState(runner, store.Database, result.TaskId)?.RunningTask != null), true),
                "precondition: the backup is running");

            await database.Operations.KillOperationAsync(operationId, CancellationToken.None);
        }
        finally
        {
            hold.TrySetResult(null);
        }

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            List<BlittableJsonReaderObject> groups = null;
            await WaitForValueAsync(async () =>
            {
                groups = await GetHistoryGroupsAsync(context, store, [store.Database], "");
                return groups.Count;
            }, 1);

            var fullBackup = GetObject(Assert.Single(groups), "FullBackup");
            Assert.Equal("Canceled", GetString(fullBackup, "Status"));
            Assert.Equal(Server.ServerStore.NodeTag, GetString(fullBackup, "NodeTag"));

            var backupResult = await GetBackupResultFromEndpointAsync(context, store, store.Database, result.TaskId, GetDateTime(fullBackup, "CreatedAt"));
            Assert.Contains(backupResult.Messages, message => message.EndsWith(BackupDecisionTracker.GetCancelReasonText(BackupDecisionTracker.CancelReasonUser)));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_DisposedObjectWithoutACancellationRequestShouldBeRecordedAsFailed()
    {
        const string disposedObject = "RavenDB-19358 disposed object";
        using var store = GetDocumentStore(new Options { RunInMemory = true });
        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "0 0 1 1 1");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [Server]);

        var database = await Databases.GetDocumentDatabaseInstanceFor(Server, store);
        database.ForTestingPurposesOnly().ActionToCallOnGetTempPath = _ => throw new ObjectDisposedException(disposedObject);

        await Backup.RunBackupAsync(Server, result.TaskId, store, isFullBackup: true, OperationStatus.Faulted);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var fullBackup = GetObject(Assert.Single(await GetHistoryGroupsAsync(context, store, [store.Database], "")), "FullBackup");
            Assert.Equal("Failed", GetString(fullBackup, "Status"));
            Assert.Contains(disposedObject, GetString(fullBackup, "Error"));
        }
    }

    // #23: the details of a time with no backup are an empty success instead of not found
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupResult_ShouldBeNotFoundForATimeWithNoBackup()
    {
        using var store = GetDocumentStore(new Options { RunInMemory = true });

        using var response = await GetFromEndpointAsync(store, "result", $"database={store.Database}&taskId=1&createdAt=2026-01-01T00:00:00.0000000Z");

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
    }

    // #5: a backup that fails to start is not in the history, because its empty result fails the history write
    [RavenTheory(RavenTestCategory.BackupExportImport)]
    [InlineData(true)]
    [InlineData(false)]
    public async Task BackupHistory_ShouldStoreBackupsThatFailedToStart(bool isFullBackup)
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore(new Options { RunInMemory = true });

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [Server]);

        await FailBackupStartAsync(Server, store, result.TaskId, isFullBackup);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            var backupHistory = await GetBackupHistoryFromEndpointAsync(context, store, new BackupHistoryRequestParameters { DatabaseName = store.Database });

            var group = Assert.Single(backupHistory.Groups);
            Assert.Equal(0, group.IncrementalBackupsCount);
            Assert.Equal(BackupKind.Full, group.FullBackup.BackupKind);
            Assert.Equal(BackupTrigger.BackupNow, group.FullBackup.Trigger);
            Assert.Equal(Server.ServerStore.NodeTag, group.FullBackup.NodeTag);
            Assert.Contains(nameof(ServerBackupRunner.TestingStuffInternal.SimulateFailedBackupStart), group.FullBackup.Error);
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldStoreTheNewBackupTypeOfABackupThatFailedToStartAfterTheTypeChanged()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore(new Options { RunInMemory = false });

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [Server]);
        await Backup.RunBackupAsync(Server, result.TaskId, store, isFullBackup: true);

        config.TaskId = result.TaskId;
        config.BackupType = BackupType.Snapshot;
        var update = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(update.RaftCommandIndex, nodes: [Server]);

        await FailBackupStartAsync(Server, store, result.TaskId, isFullBackup: true);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            var runs = (await GetBackupHistoryFromEndpointAsync(context, store, new BackupHistoryRequestParameters { DatabaseName = store.Database, GroupBy = BackupHistoryGroupBy.None })).Runs;

            Assert.Equal(BackupType.Backup, Assert.Single(runs, run => run.Error == null).BackupType);
            Assert.Equal(BackupType.Snapshot, Assert.Single(runs, run => run.Error != null).BackupType);
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldStoreAScheduledBackupOfADatabaseThatFailsToLoad()
    {
        const string loadError = "RavenDB-19358 database load failure";
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = false });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
        await StoreUserAsync(store, "users/1");

        var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "* * * * *"), store);
        var landlord = server.ServerStore.DatabasesLandlord;
        landlord.ForTestingPurposesOnly().OnBeforeDocumentDatabaseInitialization = database =>
        {
            if (database.Name == store.Database)
                throw new InvalidOperationException(loadError);
        };

        try
        {
            Assert.True(landlord.UnloadDirectly(store.Database), "precondition: unload database");

            BackupHistoryEntry failedStart = null;
            Assert.True(await WaitForValueAsync(async () =>
            {
                using (server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
                {
                    var backupHistory = await GetBackupHistoryFromEndpointAsync(context, store, new BackupHistoryRequestParameters { DatabaseName = store.Database, TaskId = taskId });
                    failedStart = backupHistory?.Groups.Select(group => group.FullBackup).FirstOrDefault(fullBackup => fullBackup.Error?.Contains(loadError) == true);
                    return failedStart != null;
                }
            }, true, timeout: 90_000, interval: 500), "The scheduled backup of a database that fails to load is not in the history");

            Assert.Equal(BackupKind.Full, failedStart.BackupKind);
            Assert.Equal(BackupRunStatus.Failed, failedStart.Status);
            Assert.Equal(BackupTrigger.Scheduled, failedStart.Trigger);
        }
        finally
        {
            landlord.ForTestingPurposesOnly().OnBeforeDocumentDatabaseInitialization = null;
        }
    }

    // #25: a failed history write is added to the backup result on every retry, with a wait of a second between retries
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_FailedHistoryWriteShouldBeReportedOnce()
    {
        const string historyWriteError = "RavenDB-19358 history write error";
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        server.ServerStore.DatabaseInfoCache.BackupHistoryStorage.ForTestingPurposesOnly().BeforeBackupHistoryUpdate = () => throw new TimeoutException(historyWriteError);

        var operation = await store.Maintenance.SendAsync(new BackupOperation(new BackupConfiguration
        {
            BackupType = BackupType.Backup,
            LocalSettings = new LocalSettings { FolderPath = NewDataPath(suffix: "BackupFolder") }
        }));
        var backupResult = (BackupResult)await operation.WaitForCompletionAsync(TimeSpan.FromSeconds(30));

        Assert.Equal(10, backupResult.Messages.Count(message => message.EndsWith("] Updating the backup history")));
        Assert.Single(backupResult.Messages, message => message.Contains(historyWriteError));
    }

    // #6: an idle database's skipped incremental has no history row, and writing a row must not load the database
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldStoreSkippedIncrementalBackupsOfIdleDatabasesWithoutWakingThem()
    {
        using var server = GetServerThatUnloadsIdleDatabases();
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
        var (taskId, lastFullBackup) = await RunFullBackupAndWaitUntilIdleAsync(server, store);
        var reloads = CountDatabaseLoads(server, store.Database);
        var idleSince = DateTime.UtcNow;

        var skippedEntry = await WaitForIncrementalEntryAsync(server, store, taskId, idleSince);

        Assert.True(skippedEntry != null, "The skipped incremental backup of the idle database is not in the history");
        Assert.Equal(lastFullBackup, skippedEntry.LastFullBackup);
        Assert.Equal(server.ServerStore.NodeTag, skippedEntry.NodeTag);
        Assert.Null(skippedEntry.Error);
        Assert.Equal(BackupRunStatus.Skipped, skippedEntry.Status);
        Assert.Equal(BackupTrigger.Scheduled, skippedEntry.Trigger);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
            Assert.Contains((await GetBackupResultFromEndpointAsync(context, store, store.Database, taskId, skippedEntry.CreatedAt)).Messages,
                message => message.EndsWith(BackupTask.GetSkippedIncrementalBackupMessage(lastFullBackup)));

        Assert.Equal(0, reloads.Value);
        Assert.True(server.ServerStore.IdleDatabases.ContainsKey(store.Database), "The database should still be idle");
    }

    // #7: an idle database's skipped incremental keeps the previous status (IsFull, Error, NodeTag, duration)
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task IdleSkippedIncrementalBackup_ShouldKeepTheStatusOfTheFailedBackupAndStoreASkippedRun()
    {
        using var server = GetServerThatUnloadsIdleDatabases();
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
        var (taskId, lastFullBackup) = await RunFullBackupAndWaitUntilIdleAsync(server, store);

        var database = await Databases.GetDocumentDatabaseInstanceFor(server, store);
        server.ServerStore.ServerBackupRunner.ForTestingPurposesOnly().DatabaseTestingStuffInternals[database.Name] =
            new ServerBackupRunner.TestingStuffInternal { SimulateFailedBackup = true };
        await Backup.RunBackupAsync(server, taskId, store, isFullBackup: true, OperationStatus.Faulted);
        var failedStatus = server.ServerStore.DatabaseInfoCache.BackupStatusStorage.GetBackupStatus(store.Database, taskId);
        Assert.True(failedStatus.IsFull);
        Assert.NotNull(failedStatus.Error);

        Assert.True(WaitForValue(() => server.ServerStore.IdleDatabases.ContainsKey(store.Database), true, timeout: 90_000, interval: 500),
            "precondition: the database should become idle again");
        var idleSince = DateTime.UtcNow;
        var statusWhenIdle = server.ServerStore.DatabaseInfoCache.BackupStatusStorage.GetBackupStatus(store.Database, taskId);
        Assert.NotNull(statusWhenIdle.Error);

        PeriodicBackupStatus skippedStatus = null;
        Assert.True(await WaitForValueAsync(() =>
        {
            skippedStatus = server.ServerStore.DatabaseInfoCache.BackupStatusStorage.GetBackupStatus(store.Database, taskId);
            return Task.FromResult(skippedStatus?.LastIncrementalBackupInternal >= idleSince);
        }, true, timeout: 150_000, interval: 1000), "The idle database's incremental backup was not skipped");

        Assert.Equal(statusWhenIdle.IsFull, skippedStatus.IsFull);
        Assert.Equal(statusWhenIdle.Error.Exception, skippedStatus.Error?.Exception);
        Assert.Equal(statusWhenIdle.DurationInMs, skippedStatus.DurationInMs);
        Assert.Equal(statusWhenIdle.NodeTag, skippedStatus.NodeTag);

        var skippedEntry = await WaitForIncrementalEntryAsync(server, store, taskId, idleSince);
        Assert.True(skippedEntry != null, "The skipped incremental backup is not in the history");
        Assert.Equal(BackupRunStatus.Skipped, skippedEntry.Status);
        Assert.Equal(BackupKind.Incremental, skippedEntry.BackupKind);
        Assert.Null(skippedEntry.Error);
        Assert.Equal(0, skippedEntry.DurationInMs);
        Assert.Equal(server.ServerStore.NodeTag, skippedEntry.NodeTag);
        Assert.Equal(lastFullBackup, skippedEntry.LastFullBackup);
    }

    // #1: the history endpoint loads the database, so opening the page wakes an idle database
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldNotWakeAnIdleDatabase()
    {
        using var server = GetServerThatUnloadsIdleDatabases();
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
        await RunFullBackupAndWaitUntilIdleAsync(server, store);
        var loads = CountDatabaseLoads(server, store.Database);

        using var response = await PostToEndpointAsync(store, "history", [store.Database], "");

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal(0, loads.Value);
        Assert.True(server.ServerStore.IdleDatabases.ContainsKey(store.Database), "The database should still be idle");
    }

    // #2: the history endpoints don't check that the user can access the database
    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Certificates)]
    public async Task BackupHistory_ShouldRequireAccessToTheDatabase()
    {
        var certificates = Certificates.SetupServerAuthentication();
        var allowedDatabase = GetDatabaseName();
        var otherDatabase = GetDatabaseName();
        var adminCertificate = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate1.Value,
            new Dictionary<string, DatabaseAccess>(), SecurityClearance.ClusterAdmin);
        var userCertificate = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate2.Value,
            new Dictionary<string, DatabaseAccess> { [allowedDatabase] = DatabaseAccess.ReadWrite });

        using var otherStore = GetDocumentStore(new Options { AdminCertificate = adminCertificate, ClientCertificate = adminCertificate, ModifyDatabaseName = _ => otherDatabase });
        using var userStore = GetDocumentStore(new Options { AdminCertificate = adminCertificate, ClientCertificate = userCertificate, ModifyDatabaseName = _ => allowedDatabase });

        using var history = await PostToEndpointAsync(userStore, "history", [otherDatabase], "");
        using var result = await GetFromEndpointAsync(userStore, "result", $"database={otherDatabase}&taskId=1&createdAt=2026-01-01T00:00:00.0000000Z");

        Assert.Equal(HttpStatusCode.Forbidden, history.StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, result.StatusCode);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_WithoutADatabaseShouldShowTheHistoryOfAllDatabases()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var firstStore = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        using var secondStore = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        using var storeWithoutHistory = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, firstStore.Database, taskId: 1, start, lastFullBackup: start, taskName: "Daily backup");
        await StoreHistoryEntryAsync(server, secondStore.Database, taskId: 1, start.AddMinutes(1), lastFullBackup: start.AddMinutes(1), taskName: "Daily backup");

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var allGroups = await GetHistoryGroupsAsync(context, firstStore, [], "sortBy=Date&descending=false");
            Assert.Equal([firstStore.Database, secondStore.Database], allGroups.Select(group => GetString(group, "DatabaseName")).ToList());
            Assert.All(allGroups, group => Assert.Equal(1, GetLong(group, "TaskId")));

            var selectedGroups = await GetHistoryGroupsAsync(context, firstStore, [secondStore.Database, storeWithoutHistory.Database], "");
            Assert.Equal(secondStore.Database, GetString(Assert.Single(selectedGroups), "DatabaseName"));

            var sortedByDatabase = await GetHistoryGroupsAsync(context, firstStore, [], "sortBy=Database&descending=true");
            var expectedOrder = new[] { firstStore.Database, secondStore.Database }.OrderByDescending(name => name, StringComparer.OrdinalIgnoreCase).ToList();
            Assert.Equal(expectedOrder, sortedByDatabase.Select(group => GetString(group, "DatabaseName")).ToList());

            var runs = GetObjects(await GetHistoryJsonAsync(context, firstStore, [], "groupBy=None"), "Runs");
            Assert.Equal(new[] { firstStore.Database, secondStore.Database }.Order(StringComparer.OrdinalIgnoreCase),
                runs.Select(run => GetString(run, "DatabaseName")).Order(StringComparer.OrdinalIgnoreCase));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_WithoutADatabaseShouldFindTheOverlapsBetweenDatabases()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var firstStore = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        using var secondStore = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, firstStore.Database, taskId: 1, start, lastFullBackup: start, taskName: "Daily backup", durationInMs: 10 * 60_000);
        await StoreHistoryEntryAsync(server, secondStore.Database, taskId: 1, start.AddMinutes(5), lastFullBackup: start.AddMinutes(5), taskName: "Daily backup",
            durationInMs: 60_000);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var query = $"from={Uri.EscapeDataString(start.ToString("O"))}&to={Uri.EscapeDataString(start.AddMinutes(30).ToString("O"))}&bucketSizeInMs={15 * 60_000}";
            var timeline = await GetTimelineJsonAsync(context, firstStore, [], query);

            var rows = GetObjects(timeline, "Rows");
            Assert.Equal(new[] { firstStore.Database, secondStore.Database }.Order(), rows.Select(row => GetString(row, "DatabaseName")).Order());

            var overlap = Assert.Single(GetObjects(timeline, "Overlaps"));
            Assert.Equal(60_000, GetLong(overlap, "DurationInMs"));
            var overlapTasks = GetObjects(overlap, "Tasks");
            Assert.Equal(new[] { firstStore.Database, secondStore.Database }.Order(StringComparer.OrdinalIgnoreCase),
                overlapTasks.Select(task => GetString(task, "DatabaseName")));
            Assert.All(overlapTasks, task => Assert.Equal("Daily backup", GetString(task, "TaskName")));

            var oneDatabase = await GetTimelineJsonAsync(context, firstStore, [firstStore.Database], query);
            Assert.Equal(firstStore.Database, GetString(Assert.Single(GetObjects(oneDatabase, "Rows")), "DatabaseName"));
            Assert.Equal(new[] { firstStore.Database, secondStore.Database }.Order(StringComparer.OrdinalIgnoreCase),
                GetObjects(Assert.Single(GetObjects(oneDatabase, "Overlaps")), "Tasks").Select(task => GetString(task, "DatabaseName")));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_ShouldKeepTheOverlapsWithTheOtherTasksWhenFilteringByTaskId()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start, taskName: "Daily backup", durationInMs: 10 * 60_000);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 2, start.AddMinutes(5), lastFullBackup: start.AddMinutes(5), taskName: "Hourly backup", durationInMs: 60_000);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var timeline = await GetTimelineJsonAsync(context, store, [store.Database], $"{GetTimelineQuery(start)}&taskId=1");

            Assert.Equal(1, GetLong(Assert.Single(GetObjects(timeline, "Rows")), "TaskId"));
            var overlap = Assert.Single(GetObjects(timeline, "Overlaps"));
            Assert.Equal(new[] { "Daily backup", "Hourly backup" }, GetObjects(overlap, "Tasks").Select(task => GetString(task, "TaskName")).Order().ToArray());
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding)]
    public async Task BackupHistoryTimeline_ShouldKeepTheOverlapsWithTheOtherShardsWhenFilteringByShardNumber()
    {
        using var store = Sharding.GetDocumentStore();

        var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
        var shardNumbers = record.Sharding.Shards.Keys.OrderBy(shardNumber => shardNumber).Take(2).ToList();

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(Server, ShardHelper.ToShardName(store.Database, shardNumbers[0]), taskId: 1, start, lastFullBackup: start, taskName: "Daily backup",
            durationInMs: 10 * 60_000);
        await StoreHistoryEntryAsync(Server, ShardHelper.ToShardName(store.Database, shardNumbers[1]), taskId: 2, start.AddMinutes(5), lastFullBackup: start.AddMinutes(5),
            taskName: "Hourly backup", durationInMs: 60_000);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var timeline = await GetTimelineJsonAsync(context, store, [store.Database], $"{GetTimelineQuery(start)}&shardNumber={shardNumbers[0]}");

            Assert.Equal(shardNumbers[0], GetLong(Assert.Single(GetObjects(timeline, "Rows")), "ShardNumber"));
            var overlap = Assert.Single(GetObjects(timeline, "Overlaps"));
            Assert.Equal(new[] { "Daily backup", "Hourly backup" }, GetObjects(overlap, "Tasks").Select(task => GetString(task, "TaskName")).Order().ToArray());
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_OfOneDatabaseShouldNotReadTheRunsOfAnotherDatabaseThatNeverOverlapIt()
    {
        using var requestedStore = GetDocumentStore();
        using var otherStore = GetDocumentStore();

        var from = DateTime.UtcNow.Date.AddDays(-7);
        var to = from.AddDays(7);
        var query = new BackupHistoryQuery { From = from, To = to };
        var buckets = new BackupTimelineBuckets(from, TimeSpan.TicksPerHour, from, to);
        string[] databaseNames = [requestedStore.Database, otherStore.Database];

        await StoreHistoryEntriesAsync(Server, requestedStore.Database, Enumerable.Range(0, 7 * 24).Select(hour => (1L, from.AddHours(hour))), "Hourly backup",
            durationInMs: 60_000);
        var alone = ReadTimeline(requestedStore.Database, databaseNames, query, buckets);

        var otherRuns = Enumerable.Range(1, 10).SelectMany(taskId => Enumerable.Range(0, 7 * 24 * 12).Select(run => ((long)taskId, from.AddMinutes(2 + 5 * run))));
        await StoreHistoryEntriesAsync(Server, otherStore.Database, otherRuns, "Five minutes backup", durationInMs: 30_000);
        var withOtherDatabase = ReadTimeline(requestedStore.Database, databaseNames, query, buckets);

        var row = Assert.Single(withOtherDatabase.Timeline.Rows);
        Assert.Equal(requestedStore.Database, row.DatabaseName);
        Assert.Equal(7 * 24, row.Buckets.Count);
        Assert.Empty(withOtherDatabase.Timeline.Overlaps);
        Assert.True(withOtherDatabase.AllocatedBytes < 2 * alone.AllocatedBytes,
            $"The timeline of '{requestedStore.Database}' allocated {alone.AllocatedBytes:N0} bytes alone and {withOtherDatabase.AllocatedBytes:N0} bytes with the runs of '{otherStore.Database}'.");
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Certificates)]
    public async Task BackupHistory_WithoutADatabaseShouldShowOnlyTheDatabasesTheUserCanAccess()
    {
        var certificates = Certificates.SetupServerAuthentication();
        var allowedDatabase = GetDatabaseName();
        var otherDatabase = GetDatabaseName();
        var adminCertificate = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate1.Value,
            new Dictionary<string, DatabaseAccess>(), SecurityClearance.ClusterAdmin);
        var userCertificate = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate2.Value,
            new Dictionary<string, DatabaseAccess> { [allowedDatabase] = DatabaseAccess.Read });

        using var otherStore = GetDocumentStore(new Options { AdminCertificate = adminCertificate, ClientCertificate = adminCertificate, ModifyDatabaseName = _ => otherDatabase });
        using var userStore = GetDocumentStore(new Options { AdminCertificate = adminCertificate, ClientCertificate = userCertificate, ModifyDatabaseName = _ => allowedDatabase });

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(Server, allowedDatabase, taskId: 1, start, lastFullBackup: start, taskName: "Daily backup", durationInMs: 10 * 60_000);
        await StoreHistoryEntryAsync(Server, otherDatabase, taskId: 1, start.AddMinutes(5), lastFullBackup: start.AddMinutes(5), taskName: "Daily backup",
            durationInMs: 60_000);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var groups = await GetHistoryGroupsAsync(context, userStore, [], "");
            Assert.Equal(allowedDatabase, GetString(Assert.Single(groups), "DatabaseName"));

            var timeline = await GetTimelineJsonAsync(context, userStore, [], $"from={Uri.EscapeDataString(start.ToString("O"))}&bucketSizeInMs={15 * 60_000}");
            Assert.Equal(allowedDatabase, GetString(Assert.Single(GetObjects(timeline, "Rows")), "DatabaseName"));
            Assert.Empty(GetObjects(timeline, "Overlaps"));

            var allowedDatabaseTimeline = await GetTimelineJsonAsync(context, userStore, [allowedDatabase], $"from={Uri.EscapeDataString(start.ToString("O"))}&bucketSizeInMs={15 * 60_000}");
            Assert.Equal(allowedDatabase, GetString(Assert.Single(GetObjects(allowedDatabaseTimeline, "Rows")), "DatabaseName"));
            Assert.Empty(GetObjects(allowedDatabaseTimeline, "Overlaps"));

            var adminDatabaseNames = (await GetHistoryGroupsAsync(context, otherStore, [], "")).Select(group => GetString(group, "DatabaseName")).ToList();
            Assert.Contains(allowedDatabase, adminDatabaseNames);
            Assert.Contains(otherDatabase, adminDatabaseNames);
        }

        using var forbidden = await PostToEndpointAsync(userStore, "history", [allowedDatabase, otherDatabase], "");
        Assert.Equal(HttpStatusCode.Forbidden, forbidden.StatusCode);

        using var forbiddenOverlaps = await PostToEndpointAsync(userStore, "history/timeline", [allowedDatabase],
            $"from={Uri.EscapeDataString(start.ToString("O"))}&bucketSizeInMs={15 * 60_000}", overlapDatabases: [allowedDatabase, otherDatabase]);
        Assert.Equal(HttpStatusCode.Forbidden, forbiddenOverlaps.StatusCode);
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Certificates | RavenTestCategory.Cluster)]
    public async Task BackupHistory_ShouldReachEveryNodeWhenTheUsersDatabasesExceedTheRequestLineLimit()
    {
        const int maxRequestLineSizeInKb = 2;
        var (nodes, leader, certificates) = await CreateRaftClusterWithSsl(2, customSettings: new Dictionary<string, string>
        {
            [RavenConfiguration.GetKey(x => x.Http.MaxRequestLineSize)] = maxRequestLineSizeInKb.ToString()
        });
        var follower = nodes.Single(node => node != leader);

        var allowedDatabases = Enumerable.Range(0, 25).Select(i => $"db{i}_{Guid.NewGuid():N}_{new string('x', 60)}").ToList();
        Assert.True(allowedDatabases.Sum(name => "&database=".Length + name.Length) > maxRequestLineSizeInKb * 1024);
        var otherDatabase = GetDatabaseName();
        var adminCertificate = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate1.Value,
            new Dictionary<string, DatabaseAccess>(), SecurityClearance.ClusterAdmin, server: leader);
        var userCertificate = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate2.Value,
            allowedDatabases.ToDictionary(name => name, _ => DatabaseAccess.Read), server: leader);

        using var adminStore = GetDocumentStore(new Options
        {
            Server = leader, AdminCertificate = adminCertificate, ClientCertificate = adminCertificate, ModifyDatabaseName = _ => otherDatabase
        });
        foreach (var databaseName in allowedDatabases.Skip(1))
            await adminStore.Maintenance.Server.SendAsync(new CreateDatabaseOperation(new DatabaseRecord(databaseName)));

        using var userStore = GetDocumentStore(new Options
        {
            Server = leader, AdminCertificate = adminCertificate, ClientCertificate = userCertificate, ModifyDatabaseName = _ => allowedDatabases[0]
        });

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(follower, allowedDatabases[0], taskId: 1, start, lastFullBackup: start, durationInMs: 10 * 60_000);
        await StoreHistoryEntryAsync(follower, otherDatabase, taskId: 1, start.AddMinutes(5), lastFullBackup: start.AddMinutes(5), durationInMs: 60_000);
        await StoreHistoryEntryAsync(follower, allowedDatabases[0], taskId: 1, start.AddMinutes(10), lastFullBackup: start, isFull: false);
        await StoreHistoryEntryAsync(leader, allowedDatabases[0], taskId: 1, start.AddMinutes(20), lastFullBackup: start.AddMinutes(20));

        using (leader.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var history = await GetHistoryJsonAsync(context, userStore, [], $"from={Uri.EscapeDataString(start.AddMinutes(5).ToString("O"))}");
            Assert.Empty(GetObjects(history, "UnreachableNodes"));
            var groups = GetObjects(history, "Groups");
            Assert.Equal([leader.ServerStore.NodeTag, follower.ServerStore.NodeTag], groups.Select(group => GetString(GetObject(group, "FullBackup"), "NodeTag")));
            Assert.All(groups, group => Assert.Equal(allowedDatabases[0], GetString(group, "DatabaseName")));
            Assert.All(groups, group => Assert.True(GetBool(group, "FullBackupInHistory")));

            var followerHistory = await GetHistoryJsonAsync(context, userStore, [], $"nodeTag={follower.ServerStore.NodeTag}");
            var followerGroups = GetObjects(followerHistory, "Groups");
            Assert.Equal([(leader.ServerStore.NodeTag, 0L), (follower.ServerStore.NodeTag, 1L)],
                followerGroups.Select(group => (GetString(GetObject(group, "FullBackup"), "NodeTag"), GetLong(group, "IncrementalBackupsCount"))));
            Assert.All(followerGroups, group => Assert.Equal(allowedDatabases[0], GetString(group, "DatabaseName")));

            var followerTimeline = await GetTimelineJsonAsync(context, userStore, [], $"from={Uri.EscapeDataString(start.ToString("O"))}&bucketSizeInMs={15 * 60_000}&nodeTag={follower.ServerStore.NodeTag}");
            Assert.Equal(2, GetObjects(followerTimeline, "Rows").Count);

            var timeline = await GetTimelineJsonAsync(context, userStore, [], $"from={Uri.EscapeDataString(start.ToString("O"))}&bucketSizeInMs={15 * 60_000}");
            Assert.Empty(GetObjects(timeline, "UnreachableNodes"));
            Assert.All(GetObjects(timeline, "Rows"), row => Assert.Equal(allowedDatabases[0], GetString(row, "DatabaseName")));
            Assert.Equal(2, GetObjects(timeline, "Rows").Count);
            Assert.Empty(GetObjects(timeline, "Overlaps"));

            await StoreHistoryEntryAsync(follower, allowedDatabases[1], taskId: 1, start.AddMinutes(2), lastFullBackup: start.AddMinutes(2), durationInMs: 60_000);

            var oneDatabaseTimeline = await GetTimelineJsonAsync(context, userStore, [allowedDatabases[0]], $"from={Uri.EscapeDataString(start.ToString("O"))}&bucketSizeInMs={15 * 60_000}");
            Assert.All(GetObjects(oneDatabaseTimeline, "Rows"), row => Assert.Equal(allowedDatabases[0], GetString(row, "DatabaseName")));
            var overlap = Assert.Single(GetObjects(oneDatabaseTimeline, "Overlaps"));
            Assert.Equal(new[] { allowedDatabases[0], allowedDatabases[1] }.Order(StringComparer.OrdinalIgnoreCase),
                GetObjects(overlap, "Tasks").Select(task => GetString(task, "DatabaseName")));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldNameTheRequestedDatabasesThatDoNotExist()
    {
        using var store = GetDocumentStore(new Options { RunInMemory = true });
        var missingDatabase = $"{store.Database}-missing";
        var start = DateTime.UtcNow.AddMinutes(-10);
        await StoreHistoryEntryAsync(Server, store.Database, taskId: 1, start, lastFullBackup: start);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var history = await GetHistoryJsonAsync(context, store, [missingDatabase, store.Database], "groupBy=None");
            Assert.Equal(store.Database, GetString(Assert.Single(GetObjects(history, "Runs")), "DatabaseName"));
            Assert.Equal([missingDatabase], GetStrings(history, "NonExistingDatabases"));

            history = await GetHistoryJsonAsync(context, store, [missingDatabase], "groupBy=None");
            Assert.Empty(GetObjects(history, "Runs"));
            Assert.Equal([missingDatabase], GetStrings(history, "NonExistingDatabases"));

            history = await GetHistoryJsonAsync(context, store, [store.Database], "groupBy=None");
            Assert.Empty(GetStrings(history, "NonExistingDatabases"));

            history = await GetHistoryJsonAsync(context, store, [], "groupBy=None");
            Assert.Empty(GetStrings(history, "NonExistingDatabases"));

            var timeline = await GetTimelineJsonAsync(context, store, [missingDatabase, store.Database], GetTimelineQuery(start.AddHours(-1)));
            Assert.Equal(store.Database, GetString(Assert.Single(GetObjects(timeline, "Rows")), "DatabaseName"));
            Assert.Equal([missingDatabase], GetStrings(timeline, "NonExistingDatabases"));

            timeline = await GetTimelineJsonAsync(context, store, [missingDatabase], GetTimelineQuery(start.AddHours(-1)));
            Assert.Empty(GetObjects(timeline, "Rows"));
            Assert.Equal([missingDatabase], GetStrings(timeline, "NonExistingDatabases"));

            timeline = await GetTimelineJsonAsync(context, store, [store.Database], GetTimelineQuery(start.AddHours(-1)));
            Assert.Empty(GetStrings(timeline, "NonExistingDatabases"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldRejectAShardNumberWithoutASingleDatabase()
    {
        using var store = GetDocumentStore(new Options { RunInMemory = true });

        using var withoutDatabase = await PostToEndpointAsync(store, "history", [], "shardNumber=0");
        using var withTwoDatabases = await PostToEndpointAsync(store, "history", [store.Database, $"{store.Database}-other"], "shardNumber=0");

        Assert.Equal(HttpStatusCode.BadRequest, withoutDatabase.StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, withTwoDatabases.StatusCode);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldRejectANullDatabaseName()
    {
        using var store = GetDocumentStore(new Options { RunInMemory = true });

        var timelineQuery = $"from={Uri.EscapeDataString(DateTime.UtcNow.AddDays(-1).ToString("O"))}&bucketSizeInMs=60000";

        using (var history = await PostToEndpointAsync(store, "history", [null], ""))
            await AssertRejectedAsync(history, "Databases");

        using (var timeline = await PostToEndpointAsync(store, "history/timeline", [null], timelineQuery))
            await AssertRejectedAsync(timeline, "Databases");

        using (var timelineOverlaps = await PostToEndpointAsync(store, "history/timeline", [store.Database], timelineQuery, overlapDatabases: [null]))
            await AssertRejectedAsync(timelineOverlaps, "OverlapDatabases");

        static async Task AssertRejectedAsync(HttpResponseMessage response, string parameterName)
        {
            Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
            Assert.Contains($"'{parameterName}' must not contain an empty database name", await response.Content.ReadAsStringAsync());
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Certificates | RavenTestCategory.Sharding)]
    public async Task BackupHistory_ShouldRejectAShardNumberWithoutADatabaseForAUserWithOneDatabase()
    {
        var certificates = Certificates.SetupServerAuthentication();
        var allowedDatabase = GetDatabaseName();
        var adminCertificate = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate1.Value,
            new Dictionary<string, DatabaseAccess>(), SecurityClearance.ClusterAdmin);
        var userCertificate = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate2.Value,
            new Dictionary<string, DatabaseAccess> { [allowedDatabase] = DatabaseAccess.Read });

        using var userStore = Sharding.GetDocumentStore(new Options
        {
            AdminCertificate = adminCertificate, ClientCertificate = userCertificate, ModifyDatabaseName = _ => allowedDatabase
        });

        using var withoutDatabase = await PostToEndpointAsync(userStore, "history", [], "shardNumber=0");
        using var withTheDatabase = await PostToEndpointAsync(userStore, "history", [allowedDatabase], "shardNumber=0");

        Assert.Equal(HttpStatusCode.BadRequest, withoutDatabase.StatusCode);
        Assert.Equal(HttpStatusCode.OK, withTheDatabase.StatusCode);
    }

    // #3: the details of a sharded database's backup without a shard number return nothing instead of an error
    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding)]
    public async Task BackupResult_ShouldRequireAShardNumberForAShardedDatabase()
    {
        using var store = Sharding.GetDocumentStore();

        using var response = await GetFromEndpointAsync(store, "result", $"database={store.Database}&taskId=1&createdAt=2026-01-01T00:00:00.0000000Z");

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    // #8: a deleted task's history is hidden and its name is lost
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldShowTheHistoryOfADeletedTaskWithItsName()
    {
        const string taskName = "Deleted backup task";
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore(new Options { RunInMemory = true });

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1", name: taskName);
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [Server]);
        await RunBackupsAccordingPlan([BackupKind.Full, BackupKind.Incremental], Server, result.TaskId, store);

        var deleteResult = await store.Maintenance.SendAsync(new DeleteOngoingTaskOperation(result.TaskId, OngoingTaskType.Backup));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(deleteResult.RaftCommandIndex, nodes: [Server]);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            var backupHistory = await GetBackupHistoryFromEndpointAsync(context, store, new BackupHistoryRequestParameters { DatabaseName = store.Database });

            var group = Assert.Single(backupHistory.Groups);
            Assert.Equal(result.TaskId, group.TaskId);
            Assert.Equal(taskName, group.TaskName);
        }
    }

    // #9: one-time backups are stored in the history but never shown
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldShowOneTimeBackups()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore(new Options { RunInMemory = true });

        await RunOneTimeBackupAsync(store, backupPath);
        await RunOneTimeBackupAsync(store, backupPath);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            var backupHistory = await GetBackupHistoryFromEndpointAsync(context, store, new BackupHistoryRequestParameters { DatabaseName = store.Database });

            Assert.Equal(2, backupHistory.Groups.Count);
            Assert.All(backupHistory.Groups, group =>
            {
                Assert.Equal(0, group.TaskId);
                Assert.StartsWith("One Time Backup #", group.TaskName);
                Assert.Equal(BackupKind.Full, group.FullBackup.BackupKind);
                Assert.Null(group.FullBackup.Error);
            });
            Assert.NotEqual(backupHistory.Groups[0].TaskName, backupHistory.Groups[1].TaskName);
        }
    }

    // #10: a failed one-time backup never reaches the history
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldStoreFailedOneTimeBackups()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore(new Options { RunInMemory = true });

        var documentDatabase = await Databases.GetDocumentDatabaseInstanceFor(Server, store);
        Server.ServerStore.ServerBackupRunner.ForTestingPurposesOnly().DatabaseTestingStuffInternals[documentDatabase.Name] =
            new ServerBackupRunner.TestingStuffInternal { SimulateFailedBackup = true };

        var operation = await store.Maintenance.SendAsync(new BackupOperation(new BackupConfiguration
        {
            BackupType = BackupType.Backup,
            LocalSettings = new LocalSettings { FolderPath = backupPath }
        }));
        await Assert.ThrowsAnyAsync<Exception>(() => operation.WaitForCompletionAsync(TimeSpan.FromSeconds(30)));

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            var backupHistory = await GetBackupHistoryFromEndpointAsync(context, store, new BackupHistoryRequestParameters { DatabaseName = store.Database });

            var group = Assert.Single(backupHistory.Groups);
            Assert.Equal(0, group.TaskId);
            Assert.Contains(nameof(ServerBackupRunner.TestingStuffInternal.SimulateFailedBackup), group.FullBackup.Error);
        }
    }

    // #11: a history row doesn't say what started the backup, or whether it completed, failed or was skipped
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldStoreTheTriggerAndTheStatus()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore(new Options { RunInMemory = true });
        await StoreUserAsync(store, "users/1");

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [Server]);

        await Backup.RunBackupAsync(Server, result.TaskId, store, isFullBackup: true);
        await StoreUserAsync(store, "users/2");
        await Backup.RunBackupAsync(Server, result.TaskId, store, isFullBackup: false);
        await Backup.RunBackupAsync(Server, result.TaskId, store, isFullBackup: false);
        await RunOneTimeBackupAsync(store, backupPath);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var groups = await GetHistoryGroupsAsync(context, store, [store.Database], "");

            var taskGroup = groups.Single(group => GetLong(group, "TaskId") == result.TaskId);
            var fullBackup = GetObject(taskGroup, "FullBackup");
            Assert.Equal("BackupNow", GetString(fullBackup, "Trigger"));
            Assert.Equal("Completed", GetString(fullBackup, "Status"));

            var incrementalRuns = await GetHistoryJsonAsync(context, store, [store.Database], $"taskId={result.TaskId}&groupBy=None&runType=Incremental&sortBy=Date&descending=false");
            var incrementals = GetObjects(incrementalRuns, "Runs");
            Assert.Equal(["Completed", "Skipped"], incrementals.Select(entry => GetString(entry, "Status")));
            Assert.All(incrementals, entry => Assert.Equal("BackupNow", GetString(entry, "Trigger")));

            var oneTimeGroup = groups.Single(group => GetLong(group, "TaskId") == 0);
            Assert.Equal("OneTime", GetString(GetObject(oneTimeGroup, "FullBackup"), "Trigger"));
        }
    }

    // #15: database names in other languages share key bytes, so deleting one database's history deletes the other's too
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_DeletingADatabaseShouldKeepTheHistoryOfADatabaseWithASimilarNonEnglishName()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        var baseName = GetDatabaseName();
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var hebrewStore = GetDocumentStore(new Options { Server = server, RunInMemory = true, ModifyDatabaseName = _ => baseName + "ס" });
        using var spanishStore = GetDocumentStore(new Options { Server = server, RunInMemory = true, ModifyDatabaseName = _ => baseName + "á" });

        foreach (var store in new[] { hebrewStore, spanishStore })
        {
            var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1");
            var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
            await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [server]);
            await Backup.RunBackupAsync(server, result.TaskId, store, isFullBackup: true);
        }
        Assert.Equal(2, CountStoredEntries(server));

        await hebrewStore.Maintenance.Server.SendAsync(new DeleteDatabasesOperation(hebrewStore.Database, hardDelete: true));

        await AssertWaitForValueAsync(() => Task.FromResult(CountStoredEntries(server)), 1L);
        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
            Assert.Single(await GetHistoryGroupsAsync(context, spanishStore, [spanishStore.Database], ""));
    }

    // #21: a backup's details and its group are found only by the .NET ticks of its time, which the history doesn't return
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldFindTheDetailsAndTheGroupByTheTimeInTheHistory()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore(new Options { RunInMemory = true });

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1");
        var taskId = await Backup.UpdateConfigAndRunBackupAsync(Server, config, store);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var createdAt = GetString(GetObject(Assert.Single(await GetHistoryGroupsAsync(context, store, [store.Database], "")), "FullBackup"), "CreatedAt");

            using var details = await GetFromEndpointAsync(store, "result", $"database={store.Database}&taskId={taskId}&createdAt={Uri.EscapeDataString(createdAt)}");
            Assert.Equal(HttpStatusCode.OK, details.StatusCode);
            Assert.Contains("\"Documents\"", await details.Content.ReadAsStringAsync());

            var group = Assert.Single(await GetHistoryGroupsAsync(context, store, [store.Database], $"taskId={taskId}&fullBackupCreatedAt={Uri.EscapeDataString(createdAt)}"));
            Assert.Equal(createdAt, GetString(GetObject(group, "FullBackup"), "CreatedAt"));
        }
    }

    // #37: the history doesn't show all the nodes together by default
    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    public async Task BackupHistory_ShouldShowTheHistoryOfAllNodes()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        var (nodes, leader) = await CreateRaftCluster(2);
        using var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 2 });

        var queriedNode = nodes.Single(node => string.Equals(node.WebUrl, store.Urls.First(), StringComparison.OrdinalIgnoreCase));
        var backupNode = nodes.Single(node => node != queriedNode);
        var backupNodeTag = backupNode.ServerStore.NodeTag;

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1", mentorNode: backupNodeTag, pinToMentorNode: true);
        var taskId = await Backup.UpdateConfigAndRunBackupAsync(backupNode, config, store);

        using (queriedNode.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var group = Assert.Single(await GetHistoryGroupsAsync(context, store, [store.Database], ""));
            Assert.Equal(taskId, GetLong(group, "TaskId"));
            Assert.Equal(backupNodeTag, GetString(GetObject(group, "FullBackup"), "NodeTag"));

            var createdAt = GetString(GetObject(group, "FullBackup"), "CreatedAt");
            using var details = await GetFromEndpointAsync(store, "result", $"database={store.Database}&taskId={taskId}&createdAt={Uri.EscapeDataString(createdAt)}&nodeTag={backupNodeTag}");
            Assert.Equal(HttpStatusCode.OK, details.StatusCode);
            Assert.Contains("\"Documents\"", await details.Content.ReadAsStringAsync());
        }
    }

    // #37: the history doesn't show all the nodes together by default
    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    public async Task BackupHistory_ShouldShowTheGroupsOfEveryNodeAndNameTheNodesThatDidNotAnswer()
    {
        var (nodes, leader) = await CreateRaftCluster(3);
        using var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 3 });

        var followers = nodes.Where(node => node != leader).ToList();
        var otherNode = followers[0];
        var downNode = followers[1];
        var leaderTag = leader.ServerStore.NodeTag;
        var otherNodeTag = otherNode.ServerStore.NodeTag;

        var fullBackup = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(leader, store.Database, taskId: 1, fullBackup, lastFullBackup: fullBackup);
        await StoreHistoryEntryAsync(leader, store.Database, taskId: 1, fullBackup.AddMinutes(7), lastFullBackup: fullBackup, isFull: false);
        await StoreHistoryEntryAsync(otherNode, store.Database, taskId: 1, fullBackup.AddMinutes(10), lastFullBackup: fullBackup.AddMinutes(10));
        await StoreHistoryEntryAsync(otherNode, store.Database, taskId: 1, fullBackup.AddMinutes(20), lastFullBackup: fullBackup.AddMinutes(10), isFull: false);
        await StoreHistoryEntryAsync(otherNode, store.Database, taskId: 1, fullBackup.AddMinutes(25), lastFullBackup: fullBackup.AddMinutes(10), isFull: false);
        await StoreHistoryEntryAsync(otherNode, store.Database, taskId: 1, fullBackup.AddMinutes(30), lastFullBackup: fullBackup.AddMinutes(30));

        var downNodeTag = downNode.ServerStore.NodeTag;
        await DisposeServerAndWaitForFinishOfDisposalAsync(downNode);

        using (leader.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var history = await GetHistoryJsonAsync(context, store, [store.Database], "");
            var groups = GetObjects(history, "Groups");

            Assert.Equal([(otherNodeTag, 0L), (otherNodeTag, 2L), (leaderTag, 1L)],
                groups.Select(group => (GetString(GetObject(group, "FullBackup"), "NodeTag"), GetLong(group, "IncrementalBackupsCount"))));
            Assert.All(groups, group => Assert.True(GetBool(group, "FullBackupInHistory")));
            Assert.Equal(2, GetLong(GetObject(groups[1], "IncrementalBackupsByStatus"), "Completed"));
            Assert.Equal(3, GetLong(history, "TotalResults"));
            var fullBackupCreatedAt = Uri.EscapeDataString(GetString(GetObject(groups[1], "FullBackup"), "CreatedAt"));
            var incrementals = GetObjects(await GetHistoryJsonAsync(context, store, [store.Database],
                $"taskId=1&fullBackupCreatedAt={fullBackupCreatedAt}&groupBy=None&runType=Incremental"), "Runs");
            Assert.Equal(2, incrementals.Count);
            Assert.All(incrementals, incremental => Assert.Equal(otherNodeTag, GetString(incremental, "NodeTag")));
            var unreachableNode = Assert.Single(GetObjects(history, "UnreachableNodes"));
            Assert.Equal(downNodeTag, GetString(unreachableNode, "NodeTag"));
            Assert.False(string.IsNullOrEmpty(GetString(unreachableNode, "Error")));

            var firstPage = await GetHistoryJsonAsync(context, store, [store.Database], "pageSize=1");
            Assert.Equal(otherNodeTag, GetString(GetObject(Assert.Single(GetObjects(firstPage, "Groups")), "FullBackup"), "NodeTag"));
            Assert.Equal(3, GetLong(firstPage, "TotalResults"));

            var lastPage = await GetHistoryJsonAsync(context, store, [store.Database], "start=2&pageSize=1");
            Assert.Equal(leaderTag, GetString(GetObject(Assert.Single(GetObjects(lastPage, "Groups")), "FullBackup"), "NodeTag"));
            Assert.Equal(3, GetLong(lastPage, "TotalResults"));

            foreach (var sortBy in new[] { BackupHistorySortBy.TaskName, BackupHistorySortBy.Duration, BackupHistorySortBy.Node })
                Assert.Equal(3, GetLong(await GetHistoryJsonAsync(context, store, [store.Database], $"sortBy={sortBy}&pageSize=1"), "TotalResults"));

            var from = Uri.EscapeDataString(fullBackup.AddMinutes(5).ToString("O"));
            var groupStartedBeforeRange = Assert.Single(await GetHistoryGroupsAsync(context, store, [store.Database], $"from={from}"),
                group => GetString(GetObject(group, "FullBackup"), "NodeTag") == leaderTag);
            Assert.True(GetBool(groupStartedBeforeRange, "FullBackupInHistory"));
            Assert.Equal(1, GetLong(groupStartedBeforeRange, "IncrementalBackupsCount"));

            using (var otherNodeStore = new DocumentStore { Urls = [otherNode.WebUrl], Database = store.Database, Conventions = { DisableTopologyUpdates = true } })
            {
                otherNodeStore.Initialize();

                var groupFromTheOtherNode = Assert.Single(await GetHistoryGroupsAsync(context, otherNodeStore, [store.Database], $"from={from}"),
                    group => GetString(GetObject(group, "FullBackup"), "NodeTag") == leaderTag);
                Assert.True(GetBool(groupFromTheOtherNode, "FullBackupInHistory"));
            }

            var runs = await GetHistoryJsonAsync(context, store, [store.Database], "groupBy=None&pageSize=1");
            Assert.Single(GetObjects(runs, "Runs"));
            Assert.Equal(-1, GetLong(runs, "TotalResults"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldReadOnlyTheRequestedPageWithoutCountingTheTotal()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var firstStore = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        using var secondStore = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        using var thirdStore = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.AddDays(-1);
        for (var hour = 0; hour < 7; hour++)
        {
            var fullBackup = start.AddHours(hour);
            foreach (var taskId in new long[] { 1, 2 })
            {
                await StoreHistoryEntryAsync(server, firstStore.Database, taskId, fullBackup, lastFullBackup: fullBackup);
                await StoreHistoryEntryAsync(server, firstStore.Database, taskId, fullBackup.AddMinutes(10), lastFullBackup: fullBackup, isFull: false);
                await StoreHistoryEntryAsync(server, firstStore.Database, taskId, fullBackup.AddMinutes(20), lastFullBackup: fullBackup, isFull: false);
            }

            await StoreHistoryEntryAsync(server, secondStore.Database, taskId: 1, fullBackup.AddMinutes(5), lastFullBackup: fullBackup.AddMinutes(5));
            await StoreHistoryEntryAsync(server, secondStore.Database, taskId: 1, fullBackup.AddMinutes(15), lastFullBackup: fullBackup.AddMinutes(5), isFull: false);

            await StoreHistoryEntryAsync(server, thirdStore.Database, taskId: 2, fullBackup, lastFullBackup: fullBackup);
            await StoreHistoryEntryAsync(server, thirdStore.Database, taskId: 2, fullBackup.AddMinutes(10), lastFullBackup: fullBackup, isFull: false);
        }

        var from = Uri.EscapeDataString(start.AddHours(1).AddMinutes(15).ToString("O"));
        var to = Uri.EscapeDataString(start.AddHours(5).AddMinutes(10).ToString("O"));
        (string Filter, bool ExpectGroupsTotal)[] filters =
            [("", true), ("&descending=false", true), ($"&from={from}&to={to}", true), ($"&from={from}&to={to}&descending=false", true), ("&taskId=2", true), ("&runType=Incremental", false)];

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            string[][] databaseSelections = [[], [firstStore.Database], [firstStore.Database, thirdStore.Database]];
            foreach (var databases in databaseSelections)
            {
                foreach (var (filter, expectGroupsTotal) in filters)
                {
                    await AssertPagesWithoutTheTotalAsync(context, firstStore, databases, $"groupBy=None{filter}", "Runs", DescribeRun, expectTotal: false);
                    await AssertPagesWithoutTheTotalAsync(context, firstStore, databases, $"groupBy=FullBackup{filter}", "Groups", DescribeGroup, expectTotal: expectGroupsTotal);
                }
            }
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding)]
    public async Task BackupHistory_ShouldReadOnlyTheRequestedPageWhenSortingByDatabase()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var underscoreStore = GetDocumentStore(new Options { Server = server, RunInMemory = true, ModifyDatabaseName = name => $"a_b_{name}" });
        using var letterStore = GetDocumentStore(new Options { Server = server, RunInMemory = true, ModifyDatabaseName = name => $"ab_{name}" });
        using var shardedStore = Sharding.GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var record = await shardedStore.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(shardedStore.Database));
        var shardNames = record.Sharding.Shards.Keys.OrderBy(shardNumber => shardNumber).Take(2).Select(shardNumber => ShardHelper.ToShardName(shardedStore.Database, shardNumber)).ToList();

        var start = DateTime.UtcNow.AddDays(-1);
        for (var hour = 0; hour < 6; hour++)
        {
            var fullBackup = start.AddHours(hour);
            await StoreHistoryEntryAsync(server, underscoreStore.Database, taskId: 1, fullBackup, lastFullBackup: fullBackup);
            await StoreHistoryEntryAsync(server, underscoreStore.Database, taskId: 1, fullBackup.AddMinutes(10), lastFullBackup: fullBackup, isFull: false);
            await StoreHistoryEntryAsync(server, underscoreStore.Database, taskId: 1, fullBackup.AddMinutes(20), lastFullBackup: fullBackup, isFull: false);

            await StoreHistoryEntryAsync(server, letterStore.Database, taskId: 1, fullBackup.AddMinutes(5), lastFullBackup: fullBackup.AddMinutes(5));
            await StoreHistoryEntryAsync(server, letterStore.Database, taskId: 1, fullBackup.AddMinutes(15), lastFullBackup: fullBackup.AddMinutes(5), isFull: false);

            await StoreHistoryEntryAsync(server, shardNames[0], taskId: 1, fullBackup.AddMinutes(2), lastFullBackup: fullBackup.AddMinutes(2));
            await StoreHistoryEntryAsync(server, shardNames[0], taskId: 1, fullBackup.AddMinutes(12), lastFullBackup: fullBackup.AddMinutes(2), isFull: false);
            await StoreHistoryEntryAsync(server, shardNames[1], taskId: 1, fullBackup.AddMinutes(2), lastFullBackup: fullBackup.AddMinutes(2));
        }

        var from = Uri.EscapeDataString(start.AddHours(1).AddMinutes(15).ToString("O"));
        var to = Uri.EscapeDataString(start.AddHours(4).AddMinutes(10).ToString("O"));
        (string Filter, bool ExpectGroupsTotal)[] filters = [("", true), ($"&from={from}&to={to}", true), ("&runType=Incremental", false)];

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var firstPage = await GetHistoryJsonAsync(context, letterStore, [], "sortBy=Database&descending=false&groupBy=None&pageSize=1&countTotal=false");
            Assert.Equal(letterStore.Database, GetString(Assert.Single(GetObjects(firstPage, "Runs")), "DatabaseName"));

            string[][] databaseSelections = [[], [underscoreStore.Database, letterStore.Database], [shardedStore.Database]];
            foreach (var databases in databaseSelections)
            {
                foreach (var descending in new[] { true, false })
                {
                    foreach (var (filter, expectGroupsTotal) in filters)
                    {
                        var query = $"sortBy=Database&descending={descending}{filter}";
                        await AssertPagesWithoutTheTotalAsync(context, letterStore, databases, $"groupBy=None&{query}", "Runs", DescribeRun, expectTotal: false, pageSize: 2);
                        await AssertPagesWithoutTheTotalAsync(context, letterStore, databases, $"groupBy=FullBackup&{query}", "Groups", DescribeGroup, expectTotal: expectGroupsTotal, pageSize: 2);
                    }
                }
            }
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding)]
    public async Task BackupHistory_ShouldCountTheGroupsThatAreNotOnThePageOfEveryDatabaseAndShard()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        using var shardedStore = Sharding.GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var record = await shardedStore.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(shardedStore.Database));
        var shardNames = record.Sharding.Shards.Keys.OrderBy(shardNumber => shardNumber).Take(2).Select(shardNumber => ShardHelper.ToShardName(shardedStore.Database, shardNumber)).ToList();

        var start = DateTime.UtcNow.AddDays(-1);
        for (var hour = 0; hour < 4; hour++)
        {
            var fullBackup = start.AddHours(hour);
            await StoreHistoryEntryAsync(server, store.Database, taskId: 1, fullBackup, lastFullBackup: fullBackup);
            await StoreHistoryEntryAsync(server, store.Database, taskId: 1, fullBackup.AddMinutes(10), lastFullBackup: fullBackup, isFull: false);
            await StoreHistoryEntryAsync(server, store.Database, taskId: 1, fullBackup.AddMinutes(20), lastFullBackup: fullBackup, isFull: false);
            await StoreHistoryEntryAsync(server, store.Database, taskId: 2, fullBackup.AddMinutes(30), lastFullBackup: fullBackup.AddMinutes(30));

            await StoreHistoryEntryAsync(server, shardNames[0], taskId: 1, fullBackup.AddMinutes(2), lastFullBackup: fullBackup.AddMinutes(2));
            await StoreHistoryEntryAsync(server, shardNames[0], taskId: 1, fullBackup.AddMinutes(12), lastFullBackup: fullBackup.AddMinutes(2), isFull: false);
            await StoreHistoryEntryAsync(server, shardNames[1], taskId: 1, fullBackup.AddMinutes(2), lastFullBackup: fullBackup.AddMinutes(2));
        }

        var range = $"&from={Uri.EscapeDataString(start.AddMinutes(15).ToString("O"))}&to={Uri.EscapeDataString(start.AddHours(2).AddMinutes(25).ToString("O"))}";

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            await AssertEveryPageCountsAllGroupsAsync([], "", expectedGroups: 16);
            await AssertEveryPageCountsAllGroupsAsync([store.Database], "", expectedGroups: 8);
            await AssertEveryPageCountsAllGroupsAsync([shardedStore.Database], "", expectedGroups: 8);
            await AssertEveryPageCountsAllGroupsAsync([store.Database, shardedStore.Database], "", expectedGroups: 16);

            await AssertEveryPageCountsAllGroupsAsync([], range, expectedGroups: 9);
            await AssertEveryPageCountsAllGroupsAsync([store.Database], range, expectedGroups: 5);
            await AssertEveryPageCountsAllGroupsAsync([shardedStore.Database], range, expectedGroups: 4);
            await AssertEveryPageCountsAllGroupsAsync([store.Database, shardedStore.Database], range, expectedGroups: 9);

            async Task AssertEveryPageCountsAllGroupsAsync(string[] databases, string query, int expectedGroups)
            {
                foreach (var (sortBy, descending) in Enum.GetValues<BackupHistorySortBy>().SelectMany(sortBy => new[] { (sortBy, true), (sortBy, false) }))
                {
                    var groups = new List<string>();
                    for (var pageStart = 0; ; pageStart++)
                    {
                        var pageQuery = $"groupBy=FullBackup&sortBy={sortBy}&descending={descending}{query}&start={pageStart}&pageSize=1";
                        var page = await GetHistoryJsonAsync(context, store, databases, pageQuery);
                        Assert.True(expectedGroups == GetLong(page, "TotalResults"),
                            $"{pageQuery} for [{string.Join(", ", databases)}]: expected a total of {expectedGroups}, got {GetLong(page, "TotalResults")}");

                        var pageGroups = GetObjects(page, "Groups");
                        if (pageGroups.Count == 0)
                            break;

                        var group = Assert.Single(pageGroups);
                        group.TryGet("ShardNumber", out int? shardNumber);
                        groups.Add($"{DescribeGroup(group)}/{shardNumber}");
                    }

                    Assert.Equal(expectedGroups, groups.Distinct().Count());
                    Assert.Equal(expectedGroups, groups.Count);
                }
            }
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding)]
    public async Task BackupHistory_ShouldReadOnlyTheRequestedPageWhenSortingByTaskNameDurationOrNode()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var firstStore = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        using var secondStore = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        using var shardedStore = Sharding.GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var record = await shardedStore.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(shardedStore.Database));
        var shardNames = record.Sharding.Shards.Keys.OrderBy(shardNumber => shardNumber).Take(2).Select(shardNumber => ShardHelper.ToShardName(shardedStore.Database, shardNumber)).ToList();

        string[] taskNames = ["Nightly", "night!", "NIGHT", "nightly", "a_b", "ab"];
        long[] durations = [0, 0, 300, 300, 5, 0, 1000];
        var storedEntries = 0;

        var start = DateTime.UtcNow.AddDays(-1);
        for (var hour = 0; hour < 6; hour++)
        {
            foreach (var databaseName in new[] { firstStore.Database, secondStore.Database, shardNames[0], shardNames[1] })
            {
                foreach (var taskId in new long[] { 1, 2 })
                {
                    var fullBackup = start.AddHours(hour).AddMinutes(taskId * 5);
                    await StoreAsync(databaseName, taskId, fullBackup, fullBackup, isFull: true);
                    await StoreAsync(databaseName, taskId, fullBackup.AddMinutes(10), fullBackup, isFull: false);
                }
            }
        }

        var from = Uri.EscapeDataString(start.AddHours(1).AddMinutes(12).ToString("O"));
        var to = Uri.EscapeDataString(start.AddHours(4).AddMinutes(12).ToString("O"));
        (string Filter, bool ExpectGroupsTotal)[] filters = [("", true), ($"&from={from}&to={to}", true), ("&taskName=night", false)];

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var runsByName = GetObjects(await GetHistoryJsonAsync(context, firstStore, [firstStore.Database], "sortBy=TaskName&descending=false&groupBy=None&pageSize=100&countTotal=false"),
                "Runs");
            Assert.Equal(["a_b", "ab", "night", "night!", "nightly"], runsByName.Select(run => GetString(run, "TaskName").ToLowerInvariant()).Distinct());

            var runsByDuration = GetObjects(await GetHistoryJsonAsync(context, firstStore, [firstStore.Database],
                "sortBy=Duration&descending=false&groupBy=None&pageSize=100&countTotal=false"), "Runs");
            var durationsOfRuns = runsByDuration.Select(run => GetLong(run, "DurationInMs")).ToList();
            Assert.Equal(0, durationsOfRuns[0]);
            Assert.Equal(durationsOfRuns.OrderBy(durationInMs => durationInMs), durationsOfRuns);

            string[][] databaseSelections = [[], [firstStore.Database], [firstStore.Database, secondStore.Database], [shardedStore.Database]];
            foreach (var sortBy in new[] { BackupHistorySortBy.TaskName, BackupHistorySortBy.Duration, BackupHistorySortBy.Node })
            {
                foreach (var databases in databaseSelections)
                {
                    foreach (var descending in new[] { true, false })
                    {
                        foreach (var (filter, expectGroupsTotal) in filters)
                        {
                            var query = $"sortBy={sortBy}&descending={descending}{filter}";
                            await AssertPagesWithoutTheTotalAsync(context, firstStore, databases, $"groupBy=None&{query}", "Runs", DescribeRun, expectTotal: false, pageSize: 5);
                            await AssertPagesWithoutTheTotalAsync(context, firstStore, databases, $"groupBy=FullBackup&{query}", "Groups", DescribeGroup, expectTotal: expectGroupsTotal, pageSize: 2);
                        }
                    }
                }
            }
        }

        Task StoreAsync(string databaseName, long taskId, DateTime createdAt, DateTime fullBackup, bool isFull)
        {
            var entry = storedEntries++;
            return StoreHistoryEntryAsync(server, databaseName, taskId, createdAt, lastFullBackup: fullBackup, isFull: isFull, taskName: taskNames[entry % taskNames.Length],
                durationInMs: durations[entry % durations.Length]);
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldShowTheRunsAndTheGroupsExactlyAtTheStartAndTheEndOfTheRangeInEverySort()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var to = DateTime.UtcNow.AddHours(-1);
        var from = to.AddHours(-2);

        foreach (var (taskId, fullBackup) in new[] { (1L, from), (2L, to), (3L, from.AddTicks(-1)), (4L, to.AddTicks(1)) })
            await StoreHistoryEntryAsync(server, store.Database, taskId, fullBackup, lastFullBackup: fullBackup, durationInMs: taskId * 100);

        var groupAtTheStart = $"{store.Database}/1/{from:O}/True/0";
        var groupAtTheEnd = $"{store.Database}/2/{to:O}/True/0";
        (DateTime From, DateTime To, string[] Groups, DateTime[] Runs)[] ranges =
        [
            (from, to, [groupAtTheEnd, groupAtTheStart], [from, to]),
            (from, from.AddMinutes(30), [groupAtTheStart], [from]),
            (to.AddMinutes(-30), to, [groupAtTheEnd], [to])
        ];

        foreach (var (rangeStart, rangeEnd, expectedGroups, expectedRuns) in ranges)
        {
            AssertEveryPageInEverySort(server, [store.Database], rangeStart, rangeEnd, expectedGroups, shouldAssertLoadedGroups: (_, _, _) => true);

            foreach (var (sortBy, descending) in Enum.GetValues<BackupHistorySortBy>().SelectMany(sortBy => new[] { (sortBy, true), (sortBy, false) }))
            {
                var query = new BackupHistoryQuery { From = rangeStart, To = rangeEnd, GroupBy = BackupHistoryGroupBy.None, SortBy = sortBy, Descending = descending };
                Assert.Equal(expectedRuns, ReadHistoryPage(server, [store.Database], allDatabases: false, query).History.Runs.Select(run => run.CreatedAt).Order());
            }
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldShowEachRunUnderTheTaskNameItWasWrittenWith()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "0 0 1 1 1", name: "After");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [server]);

        var firstFullBackup = DateTime.UtcNow.AddHours(-3);
        var secondFullBackup = firstFullBackup.AddHours(1);
        await StoreHistoryEntryAsync(server, store.Database, result.TaskId, firstFullBackup, lastFullBackup: firstFullBackup, taskName: "Before");
        await StoreHistoryEntryAsync(server, store.Database, result.TaskId, firstFullBackup.AddMinutes(10), lastFullBackup: firstFullBackup, isFull: false, taskName: "Before");
        await StoreHistoryEntryAsync(server, store.Database, result.TaskId, secondFullBackup, lastFullBackup: secondFullBackup, taskName: "Before");
        await StoreHistoryEntryAsync(server, store.Database, result.TaskId, secondFullBackup.AddMinutes(10), lastFullBackup: secondFullBackup, isFull: false, taskName: "After");

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            foreach (var countTotal in new[] { true, false })
            {
                Assert.Equal(["After", "Before", "Before", "Before"], await GetRunNamesAsync($"groupBy=None&countTotal={countTotal}"));
                Assert.Equal(["Before", "Before", "Before"], await GetRunNamesAsync($"groupBy=None&taskName=bef&countTotal={countTotal}"));
                Assert.Equal(["After"], await GetRunNamesAsync($"groupBy=None&taskName=aft&countTotal={countTotal}"));
                Assert.Equal(["After", "Before", "Before", "Before"], await GetRunNamesAsync($"groupBy=None&sortBy=TaskName&descending=false&countTotal={countTotal}"));

                var groups = GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], $"countTotal={countTotal}"), "Groups");
                Assert.Equal(["Before", "Before"], groups.Select(group => GetString(group, "TaskName")));
                Assert.Equal(secondFullBackup, GetDateTime(GetObject(groups[0], "FullBackup"), "CreatedAt"));

                var groupOfTheRenamedIncremental = Assert.Single(GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], $"taskName=aft&countTotal={countTotal}"), "Groups"));
                Assert.Equal("Before", GetString(groupOfTheRenamedIncremental, "TaskName"));
                Assert.Equal(secondFullBackup, GetDateTime(GetObject(groupOfTheRenamedIncremental, "FullBackup"), "CreatedAt"));
                Assert.Equal(1, GetLong(groupOfTheRenamedIncremental, "IncrementalBackupsCount"));
            }

            var timelineQuery = GetTimelineQuery(firstFullBackup.AddHours(-1));
            Assert.Equal(3, GetLong(GetObject(await GetTimelineJsonAsync(context, store, [store.Database], $"{timelineQuery}&taskName=bef"), "Counts"), "Total"));
            Assert.Equal(1, GetLong(GetObject(await GetTimelineJsonAsync(context, store, [store.Database], $"{timelineQuery}&taskName=aft"), "Counts"), "Total"));

            async Task<List<string>> GetRunNamesAsync(string query) =>
                GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], query), "Runs").Select(run => GetString(run, "TaskName")).ToList();
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    public async Task BackupHistory_ShouldKeepTheIncrementalBackupsOnTheNodeOfTheirFullBackupWhenTheTaskMovesBetweenNodes()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        var (nodes, leader) = await CreateRaftCluster(3);
        using var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 3 });

        var nodeA = nodes[0];
        var nodeB = nodes[1];
        var nodeATag = nodeA.ServerStore.NodeTag;
        var nodeBTag = nodeB.ServerStore.NodeTag;

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1", incrementalBackupFrequency: "0 0 1 1 1", mentorNode: nodeATag,
            pinToMentorNode: true);
        var taskId = await Backup.UpdateConfigAsync(nodeA, config, store);

        using (leader.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            await StoreAndBackupAsync(nodeA, docNumber: 1, isFullBackup: true);
            await StoreAndBackupAsync(nodeA, docNumber: 2, isFullBackup: false);
            await StoreAndBackupAsync(nodeA, docNumber: 3, isFullBackup: false);
            Assert.Equal([(nodeATag, BackupKind.Full), (nodeATag, BackupKind.Incremental), (nodeATag, BackupKind.Incremental)], await GetRunsAsync());

            await MoveTaskAsync(nodeB);
            await StoreAndBackupAsync(nodeB, docNumber: 4, isFullBackup: false);
            await StoreAndBackupAsync(nodeB, docNumber: 5, isFullBackup: false);
            Assert.Equal([(nodeBTag, BackupKind.Full), (nodeBTag, BackupKind.Incremental)], (await GetRunsAsync()).Skip(3));

            await MoveTaskAsync(nodeA);
            await StoreAndBackupAsync(nodeA, docNumber: 6, isFullBackup: false);
            await StoreAndBackupAsync(nodeA, docNumber: 7, isFullBackup: false);
            Assert.Equal([(nodeATag, BackupKind.Incremental), (nodeATag, BackupKind.Incremental)], (await GetRunsAsync()).Skip(5));

            var groups = GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], ""), "Groups");
            Assert.Equal([(nodeBTag, 1L), (nodeATag, 4L)], groups.Select(group => (GetString(GetObject(group, "FullBackup"), "NodeTag"), GetLong(group, "IncrementalBackupsCount"))));
            Assert.All(groups, group => Assert.True(GetBool(group, "FullBackupInHistory")));

            foreach (var sortBy in Enum.GetValues<BackupHistorySortBy>())
                Assert.Equal(2, GetLong(await GetHistoryJsonAsync(context, store, [store.Database], $"sortBy={sortBy}&pageSize=1"), "TotalResults"));

            foreach (var group in groups)
            {
                var fullBackup = GetObject(group, "FullBackup");
                var fullBackupCreatedAt = Uri.EscapeDataString(GetString(fullBackup, "CreatedAt"));
                var groupRuns = GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], $"taskId={taskId}&fullBackupCreatedAt={fullBackupCreatedAt}&groupBy=None"), "Runs");
                Assert.All(groupRuns, run => Assert.Equal(GetString(fullBackup, "NodeTag"), GetString(run, "NodeTag")));
            }

            async Task<List<(string NodeTag, BackupKind BackupKind)>> GetRunsAsync() =>
                GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], "groupBy=None&descending=false"), "Runs")
                    .Select(run => (GetString(run, "NodeTag"), Enum.Parse<BackupKind>(GetString(run, "BackupKind"))))
                    .ToList();
        }

        async Task StoreAndBackupAsync(RavenServer node, int docNumber, bool isFullBackup)
        {
            using (var nodeStore = new DocumentStore { Urls = [node.WebUrl], Database = store.Database, Conventions = { DisableTopologyUpdates = true } }.Initialize())
            using (var session = nodeStore.OpenAsyncSession())
            {
                await session.StoreAsync(new User { Name = $"user-{docNumber}" }, $"users/{docNumber}");
                await session.SaveChangesAsync();
            }

            await Backup.RunBackupAsync(node, taskId, store, isFullBackup);
        }

        async Task MoveTaskAsync(RavenServer node)
        {
            config.TaskId = taskId;
            config.MentorNode = node.ServerStore.NodeTag;
            await Backup.UpdateConfigAsync(node, config, store);
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    public async Task BackupHistory_ShouldShowOnlyTheSelectedNodeAndNotAskTheOtherNodes()
    {
        var (nodes, leader) = await CreateRaftCluster(3);
        using var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 3 });

        var queriedNode = nodes.Single(node => string.Equals(node.WebUrl, store.Urls.First(), StringComparison.OrdinalIgnoreCase));
        var otherNodes = nodes.Where(node => node != queriedNode).ToList();
        var selectedNode = otherNodes[0];
        var unselectedNode = otherNodes[1];
        var selectedNodeTag = selectedNode.ServerStore.NodeTag;

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(unselectedNode, store.Database, taskId: 1, start, lastFullBackup: start);
        await StoreHistoryEntryAsync(selectedNode, store.Database, taskId: 1, start.AddMinutes(10), lastFullBackup: start.AddMinutes(10));
        await StoreHistoryEntryAsync(selectedNode, store.Database, taskId: 2, start.AddMinutes(20), lastFullBackup: start.AddMinutes(20), durationInMs: 100);
        await StoreHistoryEntryAsync(selectedNode, store.Database, taskId: 2, start.AddMinutes(25), lastFullBackup: start.AddMinutes(20), isFull: false);
        await StoreHistoryEntryAsync(queriedNode, store.Database, taskId: 3, start.AddMinutes(30), lastFullBackup: start.AddMinutes(30));
        await StoreHistoryEntryAsync(queriedNode, store.Database, taskId: 3, start.AddMinutes(35), lastFullBackup: start.AddMinutes(30), isFull: false);
        await StoreHistoryEntryAsync(selectedNode, store.Database, taskId: 4, start.AddMinutes(40), lastFullBackup: start.AddMinutes(40), durationInMs: 50);
        await StoreHistoryEntryAsync(queriedNode, store.Database, taskId: 4, start.AddMinutes(45), lastFullBackup: start.AddMinutes(45));
        await StoreHistoryEntryAsync(unselectedNode, store.Database, taskId: 5, start.AddMinutes(50), lastFullBackup: start.AddMinutes(50));

        using (queriedNode.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var runs = await GetHistoryJsonAsync(context, store, [store.Database], $"groupBy=None&node={selectedNodeTag}");
            Assert.Equal([(4L, start.AddMinutes(40)), (2L, start.AddMinutes(25)), (2L, start.AddMinutes(20)), (1L, start.AddMinutes(10))],
                GetObjects(runs, "Runs").Select(run => (GetLong(run, "TaskId"), GetDateTime(run, "CreatedAt"))));
            Assert.Equal(-1, GetLong(runs, "TotalResults"));
            Assert.Empty(GetObjects(runs, "UnreachableNodes"));

            var groups = await GetHistoryJsonAsync(context, store, [store.Database], $"node={selectedNodeTag}");
            Assert.Equal([(4L, selectedNodeTag, 0L), (2L, selectedNodeTag, 1L), (1L, selectedNodeTag, 0L)],
                GetObjects(groups, "Groups").Select(group => (GetLong(group, "TaskId"), GetString(GetObject(group, "FullBackup"), "NodeTag"), GetLong(group, "IncrementalBackupsCount"))));
            Assert.All(GetObjects(groups, "Groups"), group => Assert.True(GetBool(group, "FullBackupInHistory")));
            Assert.Equal(-1, GetLong(groups, "TotalResults"));
            Assert.Empty(GetObjects(groups, "UnreachableNodes"));

            foreach (var sortBy in new[] { BackupHistorySortBy.Date, BackupHistorySortBy.Duration, BackupHistorySortBy.TaskName, BackupHistorySortBy.Node })
            {
                foreach (var descending in new[] { true, false })
                {
                    var query = $"node={selectedNodeTag}&sortBy={sortBy}&descending={descending}";
                    await AssertPagesWithoutTheTotalAsync(context, store, [store.Database], $"groupBy=None&{query}", "Runs", DescribeRun, expectTotal: false, pageSize: 1);
                    await AssertPagesWithoutTheTotalAsync(context, store, [store.Database], query, "Groups", DescribeGroup, expectTotal: false, pageSize: 1);
                }
            }

            await DisposeServerAndWaitForFinishOfDisposalAsync(unselectedNode);

            var runsWithoutTheUnselectedNode = await GetHistoryJsonAsync(context, store, [store.Database], $"groupBy=None&node={selectedNodeTag}");
            Assert.Equal(4, GetObjects(runsWithoutTheUnselectedNode, "Runs").Count);
            Assert.Empty(GetObjects(runsWithoutTheUnselectedNode, "UnreachableNodes"));

            var groupsWithoutTheUnselectedNode = await GetHistoryJsonAsync(context, store, [store.Database], $"node={selectedNodeTag}");
            Assert.Equal(3, GetObjects(groupsWithoutTheUnselectedNode, "Groups").Count);
            Assert.Empty(GetObjects(groupsWithoutTheUnselectedNode, "UnreachableNodes"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldShowTheGroupOfAFullBackupBeforeTheRangeWhenReadingOnlyThePage()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var previousWeeklyFullBackup = DateTime.UtcNow.Date.AddDays(-14);
        var weeklyFullBackup = previousWeeklyFullBackup.AddDays(7);
        foreach (var fullBackup in new[] { previousWeeklyFullBackup, weeklyFullBackup })
        {
            await StoreHistoryEntryAsync(server, store.Database, taskId: 1, fullBackup, lastFullBackup: fullBackup);
            for (var day = 1; day < 7; day++)
                await StoreHistoryEntryAsync(server, store.Database, taskId: 1, fullBackup.AddDays(day), lastFullBackup: fullBackup, isFull: false);
        }

        var dailyFullBackup = weeklyFullBackup.AddDays(5).AddHours(1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 2, dailyFullBackup, lastFullBackup: dailyFullBackup);

        var from = Uri.EscapeDataString(weeklyFullBackup.AddDays(4).ToString("O"));

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            foreach (var descending in new[] { true, false })
            {
                var query = $"from={from}&descending={descending}";
                var history = await GetHistoryJsonAsync(context, store, [store.Database], $"{query}&countTotal=false");
                var groups = GetObjects(history, "Groups");

                Assert.Equal(-1, GetLong(history, "TotalResults"));
                Assert.Equal(GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], query), "Groups").Select(DescribeGroup), groups.Select(DescribeGroup));

                var weeklyGroup = Assert.Single(groups, group => GetLong(group, "TaskId") == 1);
                Assert.Equal(weeklyFullBackup, GetDateTime(GetObject(weeklyGroup, "FullBackup"), "CreatedAt"));
                Assert.True(GetBool(weeklyGroup, "FullBackupInHistory"));
                Assert.Equal(3, GetLong(weeklyGroup, "IncrementalBackupsCount"));

                var dailyGroup = Assert.Single(groups, group => GetLong(group, "TaskId") == 2);
                Assert.Equal(dailyFullBackup, GetDateTime(GetObject(dailyGroup, "FullBackup"), "CreatedAt"));
                long[] expectedTaskIds = descending ? [2, 1] : [1, 2];
                Assert.Equal(expectedTaskIds, groups.Select(group => GetLong(group, "TaskId")));
            }
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldShowTheGroupOfTheLastSuccessfulFullBackupWhenAFailedFullBackupIsBeforeTheRange()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var fullBackup = DateTime.UtcNow.Date.AddDays(-10);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, fullBackup, lastFullBackup: fullBackup);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, fullBackup.AddDays(7), lastFullBackup: fullBackup, error: "RavenDB-19358 failed full backup");
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, fullBackup.AddDays(8), lastFullBackup: fullBackup, isFull: false);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, fullBackup.AddDays(9), lastFullBackup: fullBackup, isFull: false);

        var otherTaskFullBackup = fullBackup.AddDays(8).AddHours(12);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 2, otherTaskFullBackup, lastFullBackup: otherTaskFullBackup);

        var from = Uri.EscapeDataString(fullBackup.AddDays(7).AddHours(12).ToString("O"));

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var query = $"from={from}&start=1&pageSize=1";
            var secondPage = await GetHistoryJsonAsync(context, store, [store.Database], $"{query}&countTotal=false");
            var group = Assert.Single(GetObjects(secondPage, "Groups"));

            Assert.Equal(-1, GetLong(secondPage, "TotalResults"));
            Assert.Equal(GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], query), "Groups").Select(DescribeGroup), [DescribeGroup(group)]);
            Assert.Equal(1, GetLong(group, "TaskId"));
            Assert.Equal(fullBackup, GetDateTime(GetObject(group, "FullBackup"), "CreatedAt"));
            Assert.True(GetBool(group, "FullBackupInHistory"));
            Assert.Equal(2, GetLong(group, "IncrementalBackupsCount"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldShowTheGroupOfARemovedFullBackupWhenTheRangeStartsBeforeTheOldestRow()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var now = DateTime.UtcNow;
        var removedFullBackup = now.AddDays(-35);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, removedFullBackup, lastFullBackup: removedFullBackup);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, removedFullBackup.AddDays(1), lastFullBackup: removedFullBackup, isFull: false);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, removedFullBackup.AddDays(6), lastFullBackup: removedFullBackup, isFull: false);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, removedFullBackup.AddDays(7), lastFullBackup: removedFullBackup, isFull: false);

        var nextFullBackup = removedFullBackup.AddDays(8);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, nextFullBackup, lastFullBackup: nextFullBackup);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, nextFullBackup.AddDays(1), lastFullBackup: nextFullBackup, isFull: false);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 2, nextFullBackup.AddDays(2), lastFullBackup: nextFullBackup.AddDays(2));

        Assert.Equal(2, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(now));

        var from = Uri.EscapeDataString(now.AddDays(-30).ToString("O"));

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            foreach (var range in new[] { $"&from={from}", "" })
            {
                foreach (var (sortBy, descending) in Enum.GetValues<BackupHistorySortBy>().SelectMany(sortBy => new[] { (sortBy, true), (sortBy, false) }))
                    await AssertPagesWithoutTheTotalAsync(context, store, [store.Database], $"sortBy={sortBy}&descending={descending}{range}", "Groups", DescribeGroup, expectTotal: true, pageSize: 1);
            }

            var group = Assert.Single(GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], $"from={from}&start=2&pageSize=1&countTotal=false"), "Groups"));
            Assert.Equal(removedFullBackup, GetDateTime(GetObject(group, "FullBackup"), "CreatedAt"));
            Assert.False(GetBool(group, "FullBackupInHistory"));
            Assert.Equal(2, GetLong(group, "IncrementalBackupsCount"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldLoadAGroupWhoseFullBackupWasRemovedOnlyWhenItIsOnThePageOfEverySort()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var now = DateTime.UtcNow;
        var weeklyRemovedFullBackup = now.AddDays(-35);
        var dailyRemovedFullBackup = now.AddDays(-36);

        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, weeklyRemovedFullBackup, lastFullBackup: weeklyRemovedFullBackup, taskName: "Weekly");
        foreach (var day in new[] { 1, 2, 6, 7 })
            await StoreHistoryEntryAsync(server, store.Database, taskId: 1, weeklyRemovedFullBackup.AddDays(day), lastFullBackup: weeklyRemovedFullBackup, isFull: false, taskName: "Weekly");

        await StoreHistoryEntryAsync(server, store.Database, taskId: 2, dailyRemovedFullBackup, lastFullBackup: dailyRemovedFullBackup, taskName: "Daily");
        foreach (var day in new[] { 1, 6.5, 7.5 })
            await StoreHistoryEntryAsync(server, store.Database, taskId: 2, dailyRemovedFullBackup.AddDays(day), lastFullBackup: dailyRemovedFullBackup, isFull: false, taskName: "Daily");

        foreach (var (taskId, taskName, fullBackup, durationInMs) in new[] { (1L, "Weekly", now.AddDays(-27), 1_000L), (2L, "Daily", now.AddDays(-27.5), 2_000L), (3L, "Hourly", now.AddDays(-20), 3_000L) })
        {
            await StoreHistoryEntryAsync(server, store.Database, taskId, fullBackup, lastFullBackup: fullBackup, taskName: taskName, durationInMs: durationInMs);
            await StoreHistoryEntryAsync(server, store.Database, taskId, fullBackup.AddDays(1), lastFullBackup: fullBackup, isFull: false, taskName: taskName);
        }

        Assert.Equal(5, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(now));

        string[] allGroups =
        [
            $"{store.Database}/3/{now.AddDays(-20):O}/True/1",
            $"{store.Database}/1/{now.AddDays(-27):O}/True/1",
            $"{store.Database}/2/{now.AddDays(-27.5):O}/True/1",
            $"{store.Database}/1/{weeklyRemovedFullBackup:O}/False/2",
            $"{store.Database}/2/{dailyRemovedFullBackup:O}/False/2"
        ];
        (DateTime? From, DateTime? To, string[] Groups)[] ranges =
        [
            (null, null, allGroups),
            (now.AddDays(-30), null, allGroups),
            (null, now.AddDays(-29.25), [$"{store.Database}/2/{dailyRemovedFullBackup:O}/False/1"]),
            (now.AddDays(-30), now.AddDays(-28.75), [$"{store.Database}/1/{weeklyRemovedFullBackup:O}/False/1", $"{store.Database}/2/{dailyRemovedFullBackup:O}/False/1"])
        ];

        foreach (var (from, to, expectedGroups) in ranges)
            AssertEveryPageInEverySort(server, [store.Database], from, to, expectedGroups, shouldAssertLoadedGroups: (_, _, _) => true);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldReturnEveryPageInTheOrderOfTheFullListingWithFiltersAndRemovedFullBackups()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true, ModifyDatabaseName = name => $"a_{name}" });
        using var secondStore = GetDocumentStore(new Options { Server = server, RunInMemory = true, ModifyDatabaseName = name => $"b_{name}" });

        var now = DateTime.UtcNow;
        var db = store.Database;
        var db2 = secondStore.Database;

        var removed1 = now.AddDays(-35);
        await StoreHistoryEntryAsync(server, db, 1, removed1, removed1, taskName: "Alpha", durationInMs: 700);
        await StoreHistoryEntryAsync(server, db, 1, now.AddDays(-29), removed1, isFull: false, taskName: "Alpha");
        await StoreHistoryEntryAsync(server, db, 1, now.AddDays(-28), removed1, isFull: false, error: "probe", taskName: "Omega");
        await StoreHistoryEntryAsync(server, db, 1, now.AddDays(-27.75), removed1, isFull: false, taskName: "Beta");
        await StoreHistoryEntryAsync(server, db, 1, now.AddDays(-26), now.AddDays(-26), taskName: "Alpha", durationInMs: 300);
        await StoreHistoryEntryAsync(server, db, 1, now.AddDays(-25), now.AddDays(-26), isFull: false, error: "probe", taskName: "Alpha");

        await StoreHistoryEntryAsync(server, db, 2, now.AddDays(-29.25), lastFullBackup: null, error: "probe", taskName: "Beta", durationInMs: 50);
        await StoreHistoryEntryAsync(server, db, 2, now.AddDays(-27), now.AddDays(-27), taskName: "Beta", durationInMs: 900);
        await StoreHistoryEntryAsync(server, db, 2, now.AddDays(-26.5), now.AddDays(-27), isFull: false, error: "probe", taskName: "Beta");
        await StoreHistoryEntryAsync(server, db, 2, now.AddDays(-26.25), now.AddDays(-27), isFull: false, taskName: "Beta");

        var removed3 = now.AddDays(-32);
        await StoreHistoryEntryAsync(server, db2, 3, removed3, removed3, taskName: "Gamma", durationInMs: 100);
        await StoreHistoryEntryAsync(server, db2, 3, now.AddDays(-31), removed3, isFull: false, taskName: "Gamma");
        await StoreHistoryEntryAsync(server, db2, 3, now.AddDays(-29.5), removed3, isFull: false, error: "probe", taskName: "Zeta");
        await StoreHistoryEntryAsync(server, db2, 3, now.AddDays(-28.5), removed3, isFull: false, taskName: "Gamma");

        await StoreHistoryEntryAsync(server, db2, 4, now.AddDays(-24), now.AddDays(-24), taskName: "Delta", durationInMs: 500);
        await StoreHistoryEntryAsync(server, db2, 4, now.AddDays(-23), now.AddDays(-24), isFull: false, error: "probe", taskName: "Delta");
        await StoreHistoryEntryAsync(server, db2, 4, now.AddDays(-22), now.AddDays(-22), taskName: "delta", durationInMs: 500);

        await server.ServerStore.BackupHistoryCleaner.CleanupAsync(now);

        Assert.Equal(["Omega", "Beta", "Alpha"], ReadHistoryPage(server, [db], allDatabases: false,
            new BackupHistoryQuery { From = now.AddDays(-28.75), SortBy = BackupHistorySortBy.TaskName }).History.Groups.Select(group => group.TaskName));
        Assert.Equal(["Omega", "Beta", "Beta", "Alpha"], ReadHistoryPage(server, [db], allDatabases: false,
            new BackupHistoryQuery { Statuses = [BackupRunStatus.Failed], SortBy = BackupHistorySortBy.TaskName }).History.Groups.Select(group => group.TaskName));

        string[] databaseNames = [db, db2];
        var checkedPages = 0;
        var failures = new List<string>();

        foreach (var groupBy in new[] { BackupHistoryGroupBy.FullBackup, BackupHistoryGroupBy.None })
        foreach (var sortBy in Enum.GetValues<BackupHistorySortBy>())
        foreach (var descending in new[] { true, false })
        foreach (var allDatabases in new[] { false, true })
        foreach (var statuses in new HashSet<BackupRunStatus>[] { [], [BackupRunStatus.Failed], [BackupRunStatus.Completed] })
        foreach (var (from, to) in new (DateTime? From, DateTime? To)[] { (null, null), (now.AddDays(-30), null), (now.AddDays(-28.75), now.AddDays(-26.4)), (null, now.AddDays(-28.25)) })
        {
            var all = Describe(ReadHistoryPage(server, databaseNames, allDatabases, Query(0, int.MaxValue)).History);
            for (var start = 0; start < all.Count; start++)
            {
                foreach (var pageSize in new[] { 1, 2 })
                {
                    var page = Describe(ReadHistoryPage(server, databaseNames, allDatabases, Query(start, pageSize)).History);
                    var expected = all.Skip(start).Take(pageSize).ToList();
                    checkedPages++;

                    if (expected.SequenceEqual(page) == false)
                    {
                        failures.Add($"{groupBy}/{sortBy}/desc={descending}/all={allDatabases}/statuses=[{string.Join(",", statuses)}]/from={from:O}/to={to:O}/start={start}/size={pageSize}: " +
                                     $"expected [{string.Join(", ", expected)}] got [{string.Join(", ", page)}]");
                    }
                }
            }

            BackupHistoryQuery Query(int start, int pageSize) => new()
            {
                From = from, To = to, Statuses = statuses, GroupBy = groupBy, SortBy = sortBy, Descending = descending, Start = start, PageSize = pageSize, CountTotal = false
            };
        }

        Assert.True(checkedPages > 100, $"checked {checkedPages} pages");
        Assert.True(failures.Count == 0, $"{failures.Count} of {checkedPages} pages differ:{Environment.NewLine}{string.Join(Environment.NewLine, failures.Take(30))}");

        static List<string> Describe(BackupHistory history) =>
            history.Groups.Count > 0
                ? history.Groups.Select(g => $"G:{g.DatabaseName}/{g.TaskId}/{g.FullBackup.CreatedAt:O}/{g.FullBackupInHistory}/{g.IncrementalBackupsCount}/{g.TaskName}").ToList()
                : history.Runs.Select(r => $"R:{r.DatabaseName}/{r.TaskId}/{r.CreatedAt:O}/{r.TaskName}/{r.Status}").ToList();
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding)]
    public async Task BackupHistory_ShouldPageAndCountTheGroupsOfEveryDatabaseAndShardWhoseFullBackupWasRemovedInTheOrderOfEverySort()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true, ModifyDatabaseName = name => $"a_{name}" });
        using var shardedStore = Sharding.GetDocumentStore(new Options { Server = server, RunInMemory = true, ModifyDatabaseName = name => $"b_{name}" });

        var record = await shardedStore.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(shardedStore.Database));
        var shardNames = record.Sharding.Shards.Keys.OrderBy(shardNumber => shardNumber).Take(2).Select(shardNumber => ShardHelper.ToShardName(shardedStore.Database, shardNumber)).ToList();

        var now = DateTime.UtcNow;
        var removedFullBackup = now.AddDays(-35);
        var fullBackup = now.AddDays(-27);
        var nightlyFullBackup = now.AddDays(-26);

        foreach (var (databaseName, delay) in new[] { (shardNames[1], TimeSpan.FromMinutes(5)), (shardNames[0], TimeSpan.Zero), (store.Database, TimeSpan.Zero) })
        {
            await StoreHistoryEntryAsync(server, databaseName, taskId: 1, removedFullBackup + delay, lastFullBackup: removedFullBackup + delay, taskName: "Weekly");
            await StoreHistoryEntryAsync(server, databaseName, taskId: 1, now.AddDays(-29) + delay, lastFullBackup: removedFullBackup + delay, isFull: false, taskName: "Weekly");
            await StoreHistoryEntryAsync(server, databaseName, taskId: 2, fullBackup + delay, lastFullBackup: fullBackup + delay, taskName: "Daily", durationInMs: 1_000);
        }

        await StoreHistoryEntryAsync(server, shardNames[0], taskId: 3, nightlyFullBackup, lastFullBackup: nightlyFullBackup, taskName: "Nightly", durationInMs: 500);

        Assert.Equal(3, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(now));

        foreach (var from in new DateTime?[] { null, now.AddDays(-30) })
        {
            AssertEveryPageInEverySort(server, [shardedStore.Database, store.Database], from, to: null,
            [
                $"{shardedStore.Database}/3/{nightlyFullBackup:O}/True/0",
                $"{shardedStore.Database}/2/{fullBackup.AddMinutes(5):O}/True/0",
                $"{store.Database}/2/{fullBackup:O}/True/0",
                $"{shardedStore.Database}/2/{fullBackup:O}/True/0",
                $"{shardedStore.Database}/1/{removedFullBackup.AddMinutes(5):O}/False/1",
                $"{store.Database}/1/{removedFullBackup:O}/False/1",
                $"{shardedStore.Database}/1/{removedFullBackup:O}/False/1"
            ]);
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldNotCountAGroupWhoseFullBackupWasRemovedWhenOnlyAFailedFullBackupOfItsTaskIsInTheRange()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var now = DateTime.UtcNow;
        var removedFullBackup = now.AddDays(-35);
        var failedFullBackup = now.AddDays(-29);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, removedFullBackup, lastFullBackup: removedFullBackup);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, failedFullBackup, lastFullBackup: removedFullBackup, error: "RavenDB-28481 failed full backup",
            trigger: BackupTrigger.BackupNow);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, now.AddDays(-28), lastFullBackup: removedFullBackup, isFull: false);

        Assert.Equal(1, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(now));

        AssertEveryPageInEverySort(server, [store.Database], from: null, to: now.AddDays(-28.5), [$"{store.Database}/1/{failedFullBackup:O}/True/0"],
            shouldAssertLoadedGroups: (_, _, _) => true);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldLoadAGroupThatStartedBeforeTheRangeOnlyWhenItIsOnThePageOfEverySort()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var firstStore = GetDocumentStore(new Options { Server = server, RunInMemory = true, ModifyDatabaseName = name => $"a_{name}" });
        using var secondStore = GetDocumentStore(new Options { Server = server, RunInMemory = true, ModifyDatabaseName = name => $"b_{name}" });

        var to = DateTime.UtcNow.Date;
        var from = to.AddDays(-7);
        var fullBackup = from.AddDays(-1);

        await StoreGroupAsync(firstStore.Database, taskId: 1, "Weekly", fullBackup, durationInMs: 1_000, firstIncrementalBackup: from.AddMinutes(1));
        await StoreGroupAsync(secondStore.Database, taskId: 1, "Weekly", fullBackup, durationInMs: 1_000, firstIncrementalBackup: from.AddMinutes(1));
        await StoreGroupAsync(secondStore.Database, taskId: 2, "Monthly", from.AddDays(-3), durationInMs: 3_000, firstIncrementalBackup: from.AddMinutes(2));

        await StoreHistoryEntryAsync(server, firstStore.Database, taskId: 2, fullBackup, lastFullBackup: fullBackup, taskName: "Daily", durationInMs: 2_000);
        await StoreHistoryEntryAsync(server, firstStore.Database, taskId: 2, from.AddMinutes(30), lastFullBackup: fullBackup, error: "RavenDB-19358 failed full backup",
            taskName: "Daily", durationInMs: 500);
        await StoreHistoryEntriesAsync(server, firstStore.Database, Enumerable.Range(1, 24).Select(hour => (2L, from.AddHours(hour).AddMinutes(3))), "Daily", durationInMs: 1_000,
            isFull: false, lastFullBackup: fullBackup);

        await StoreGroupAsync(firstStore.Database, taskId: 3, "Hourly", from.AddDays(2), durationInMs: 4_000, firstIncrementalBackup: from.AddDays(2).AddMinutes(4));

        AssertEveryPageInEverySort(server, [firstStore.Database, secondStore.Database], from, to,
        [
            $"{firstStore.Database}/3/{from.AddDays(2):O}/True/24",
            $"{firstStore.Database}/2/{from.AddMinutes(30):O}/True/0",
            $"{firstStore.Database}/1/{fullBackup:O}/True/24",
            $"{firstStore.Database}/2/{fullBackup:O}/True/24",
            $"{secondStore.Database}/1/{fullBackup:O}/True/24",
            $"{secondStore.Database}/2/{from.AddDays(-3):O}/True/24"
        ], shouldAssertLoadedGroups: (sortBy, start, countTotal) => countTotal == false && (sortBy != BackupHistorySortBy.Database || start == 0));

        async Task StoreGroupAsync(string databaseName, long taskId, string taskName, DateTime fullBackupAt, long durationInMs, DateTime firstIncrementalBackup)
        {
            await StoreHistoryEntryAsync(server, databaseName, taskId, fullBackupAt, lastFullBackup: fullBackupAt, taskName: taskName, durationInMs: durationInMs);
            await StoreHistoryEntriesAsync(server, databaseName, Enumerable.Range(0, 24).Select(hour => (taskId, firstIncrementalBackup.AddHours(hour))), taskName,
                durationInMs: 1_000, isFull: false, lastFullBackup: fullBackupAt);
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_GroupedPageShouldReadOnlyTheGroupsOnThePage()
    {
        const int databasesCount = 10;
        const int incrementalsPerGroup = 7 * 24;
        var stores = Enumerable.Range(0, databasesCount).Select(_ => GetDocumentStore()).ToList();
        try
        {
            var to = DateTime.UtcNow.Date;
            var from = to.AddDays(-7);
            var fullBackupAt = from.AddDays(-1);

            foreach (var store in stores)
            {
                await StoreHistoryEntryAsync(Server, store.Database, 1, fullBackupAt, lastFullBackup: fullBackupAt, isFull: true);
                var updates = Enumerable.Range(0, incrementalsPerGroup)
                    .Select(hour => new BackupHistoryUpdate(store.Database, 1,
                        CreateHistoryEntry(Server, 1, from.AddHours(hour).AddMinutes(1), fullBackupAt, isFull: false, error: null, "RavenDB-19358", durationInMs: 1_000,
                            skipped: false, BackupTrigger.Scheduled), Result: null))
                    .ToList();
                await Server.ServerStore.Engine.TxMerger.Enqueue(new UpdateBackupHistoryCommand(updates));
            }

            var failures = new List<string>();
            foreach (var allDatabases in new[] { false, true })
            {
                var query = new BackupHistoryQuery
                {
                    From = from, To = to, GroupBy = BackupHistoryGroupBy.FullBackup, SortBy = BackupHistorySortBy.Date, Descending = true, Start = 0, PageSize = 1,
                    CountTotal = false
                };

                using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
                using (context.OpenReadTransaction())
                {
                    var databaseRecords = stores.Select(store => Server.ServerStore.Cluster.ReadRawDatabaseRecord(context, store.Database)).ToList();
                    try
                    {
                        var history = BackupHistoryStorage.GetBackupHistory(context, databaseRecords, allDatabases, query);
                        var loadedIncrementals = history.Groups.Sum(group => group.IncrementalBackupsCount);
                        if (history.Groups.Count > 1)
                            failures.Add($"allDatabases={allDatabases}: a page of 1 group loaded {history.Groups.Count} groups with {loadedIncrementals:N0} incremental runs");
                    }
                    finally
                    {
                        foreach (var databaseRecord in databaseRecords)
                            databaseRecord.Dispose();
                    }
                }
            }

            Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
        }
        finally
        {
            foreach (var store in stores)
                store.Dispose();
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldFilterSortAndReturnEveryFieldFromTheColumnsOfTheRow()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var nodeTag = server.ServerStore.NodeTag;
        var fullBackup = DateTime.UtcNow.Date.AddHours(-6);
        var entries = new[]
        {
            new BackupHistoryEntry
            {
                CreatedAt = fullBackup, DurationInMs = 3000, BackupType = BackupType.Snapshot, BackupKind = BackupKind.Full, NodeTag = nodeTag, LastFullBackup = fullBackup,
                TaskName = "Nightly", Trigger = BackupTrigger.Scheduled, Status = BackupRunStatus.Completed
            },
            new BackupHistoryEntry
            {
                CreatedAt = fullBackup.AddHours(1), DurationInMs = 1000, Error = "RavenDB-19358 disk full", BackupType = BackupType.Snapshot, BackupKind = BackupKind.Incremental,
                NodeTag = nodeTag, LastFullBackup = fullBackup, TaskName = "Nightly", Trigger = BackupTrigger.BackupNow, Status = BackupRunStatus.Failed
            },
            new BackupHistoryEntry
            {
                CreatedAt = fullBackup.AddHours(2), DurationInMs = 500, BackupType = BackupType.Backup, BackupKind = BackupKind.Full, NodeTag = nodeTag, LastFullBackup = null,
                TaskName = "Manual", Trigger = BackupTrigger.OneTime, Status = BackupRunStatus.Canceled
            }
        };

        await server.ServerStore.Engine.TxMerger.Enqueue(new UpdateBackupHistoryCommand(entries
            .Select(entry => new BackupHistoryUpdate(store.Database, entry.Trigger == BackupTrigger.OneTime ? 0 : 1, entry, new BackupResult())).ToList()));

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var runs = GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], "groupBy=None&descending=false"), "Runs");
            Assert.Equal(entries.Length, runs.Count);

            for (var i = 0; i < entries.Length; i++)
            {
                var run = runs[i];
                Assert.Equal(entries[i].CreatedAt, GetDateTime(run, "CreatedAt"));
                Assert.Equal(DateTimeKind.Utc, GetDateTime(run, "CreatedAt").Kind);
                Assert.True(run.TryGet("DurationInMs", out long? durationInMs));
                Assert.Equal(entries[i].DurationInMs, durationInMs);
                Assert.Equal(entries[i].Error, GetString(run, "Error"));
                Assert.Equal(entries[i].BackupType.ToString(), GetString(run, "BackupType"));
                Assert.Equal(entries[i].BackupKind.ToString(), GetString(run, "BackupKind"));
                Assert.Equal(entries[i].NodeTag, GetString(run, "NodeTag"));
                Assert.Equal(entries[i].LastFullBackup, GetString(run, "LastFullBackup") == null ? null : GetDateTime(run, "LastFullBackup"));
                Assert.Equal(entries[i].TaskName, GetString(run, "TaskName"));
                Assert.Equal(entries[i].Trigger.ToString(), GetString(run, "Trigger"));
                Assert.Equal(entries[i].Status.ToString(), GetString(run, "Status"));
            }

            Assert.Equal([fullBackup.AddHours(1)], await GetRunTimesAsync("status=Failed"));
            Assert.Equal([fullBackup.AddHours(2)], await GetRunTimesAsync("trigger=OneTime"));
            Assert.Equal([fullBackup], await GetRunTimesAsync("runType=Snapshot"));
            Assert.Equal([fullBackup.AddHours(1)], await GetRunTimesAsync("runType=Incremental"));
            Assert.Equal([fullBackup.AddHours(2), fullBackup.AddHours(1), fullBackup], await GetRunTimesAsync($"node={nodeTag}"));
            Assert.Empty(await GetRunTimesAsync("node=Z"));
            Assert.Equal([fullBackup.AddHours(2)], await GetRunTimesAsync("taskName=man"));
            Assert.Equal([fullBackup.AddHours(1), fullBackup], await GetRunTimesAsync("status=Completed&status=Failed&trigger=Scheduled&trigger=BackupNow"));
            Assert.Equal([fullBackup.AddHours(2), fullBackup.AddHours(1), fullBackup], await GetRunTimesAsync("sortBy=Duration&descending=false"));

            var filtered = await GetHistoryJsonAsync(context, store, [store.Database], $"groupBy=None&node={nodeTag}&status=Failed&status=Completed&pageSize=1");
            Assert.Equal(-1, GetLong(filtered, "TotalResults"));
            Assert.Equal(fullBackup.AddHours(1), GetDateTime(Assert.Single(GetObjects(filtered, "Runs")), "CreatedAt"));

            async Task<List<DateTime>> GetRunTimesAsync(string filter) =>
                GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], $"groupBy=None&{filter}"), "Runs").Select(run => GetDateTime(run, "CreatedAt")).ToList();
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding | RavenTestCategory.Cluster)]
    public async Task BackupHistory_ShouldShowTheShardsOfEveryNode()
    {
        var (nodes, leader) = await CreateRaftCluster(2);
        using var store = Sharding.GetDocumentStore(new Options { Server = leader });

        var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
        var shardNumbers = record.Sharding.Shards.Keys.OrderBy(shardNumber => shardNumber).Take(2).ToList();
        var otherNode = nodes.Single(node => node != leader);

        var createdAt = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(leader, ShardHelper.ToShardName(store.Database, shardNumbers[0]), taskId: 1, createdAt, lastFullBackup: createdAt);
        await StoreHistoryEntryAsync(leader, ShardHelper.ToShardName(store.Database, shardNumbers[0]), taskId: 1, createdAt.AddMinutes(10), lastFullBackup: createdAt, isFull: false);
        await StoreHistoryEntryAsync(otherNode, ShardHelper.ToShardName(store.Database, shardNumbers[1]), taskId: 1, createdAt, lastFullBackup: createdAt);
        await StoreHistoryEntryAsync(otherNode, ShardHelper.ToShardName(store.Database, shardNumbers[1]), taskId: 1, createdAt.AddMinutes(10), lastFullBackup: createdAt, isFull: false);

        using (leader.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var groups = (await GetHistoryGroupsAsync(context, store, [store.Database], "")).OrderBy(group => GetLong(group, "ShardNumber")).ToList();

            Assert.Equal(shardNumbers, groups.Select(group => (int)GetLong(group, "ShardNumber")).ToList());
            Assert.Equal([leader.ServerStore.NodeTag, otherNode.ServerStore.NodeTag], groups.Select(group => GetString(GetObject(group, "FullBackup"), "NodeTag")).ToList());

            using (var leaderStore = new DocumentStore { Urls = [leader.WebUrl], Database = store.Database, Conventions = { DisableTopologyUpdates = true } })
            {
                leaderStore.Initialize();

                var from = Uri.EscapeDataString(createdAt.AddMinutes(5).ToString("O"));
                var shardGroups = (await GetHistoryGroupsAsync(context, leaderStore, [store.Database], $"from={from}")).OrderBy(group => GetLong(group, "ShardNumber")).ToList();
                Assert.Equal(shardNumbers, shardGroups.Select(group => (int)GetLong(group, "ShardNumber")).ToList());
                Assert.All(shardGroups, group => Assert.True(GetBool(group, "FullBackupInHistory")));
                Assert.Equal([leader.ServerStore.NodeTag, otherNode.ServerStore.NodeTag], shardGroups.Select(group => GetString(GetObject(group, "FullBackup"), "NodeTag")).ToList());
            }
        }
    }

    // #13: a sharded database's history is empty, and shards that back up at the same time are mixed
    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding)]
    public async Task BackupHistory_ShouldShowTheHistoryOfEveryShard()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = Sharding.GetDocumentStore();

        var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
        var shardNumbers = record.Sharding.Shards.Keys.OrderBy(shardNumber => shardNumber).ToList();

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1");
        var (taskId, operation) = await Sharding.Backup.UpdateConfigurationAndRunBackupAsync(Server, store, config, isFullBackup: true);
        await operation.WaitForCompletionAsync(TimeSpan.FromSeconds(60));

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var groups = await GetHistoryGroupsAsync(context, store, [store.Database], "");

            Assert.Equal(shardNumbers, groups.Select(group => (int)GetLong(group, "ShardNumber")).OrderBy(shardNumber => shardNumber).ToList());
            Assert.All(groups, group => Assert.Equal(taskId, GetLong(group, "TaskId")));

            var oneShard = await GetHistoryGroupsAsync(context, store, [store.Database], $"shardNumber={shardNumbers[0]}");
            Assert.Equal(shardNumbers[0], (int)GetLong(Assert.Single(oneShard), "ShardNumber"));
        }
    }

    // #32: the history can't be filtered on the server, and there are no counts for the filter bar
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldFilterOnTheServerAndReturnCounts()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore(new Options { RunInMemory = true });
        var start = DateTime.UtcNow.AddMinutes(-1);

        await RunOneTimeBackupAsync(store, backupPath);

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1", name: "Daily");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [Server]);
        await Backup.RunBackupAsync(Server, result.TaskId, store, isFullBackup: true);
        var beforeTheIncremental = DateTime.UtcNow;
        await Backup.RunBackupAsync(Server, result.TaskId, store, isFullBackup: false);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var daily = Assert.Single(GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], "taskName=dai"), "Groups"));
            Assert.Equal(result.TaskId, GetLong(daily, "TaskId"));

            var untilTheIncremental = await GetHistoryJsonAsync(context, store, [store.Database], $"trigger=BackupNow&to={beforeTheIncremental:O}");
            Assert.Equal(0, GetLong(Assert.Single(GetObjects(untilTheIncremental, "Groups")), "IncrementalBackupsCount"));

            var backupNow = await GetHistoryJsonAsync(context, store, [store.Database], "trigger=BackupNow");
            var group = Assert.Single(GetObjects(backupNow, "Groups"));
            Assert.Equal(result.TaskId, GetLong(group, "TaskId"));
            Assert.Equal(1, GetLong(group, "IncrementalBackupsCount"));

            var counts = GetObject(await GetTimelineJsonAsync(context, store, [store.Database], $"{GetTimelineQuery(start)}&trigger=BackupNow"), "Counts");
            Assert.Equal(3, GetLong(counts, "Total"));
            Assert.Equal(2, GetLong(GetObject(counts, "ByTrigger"), "BackupNow"));
            Assert.Equal(1, GetLong(GetObject(counts, "ByTrigger"), "OneTime"));
            Assert.Equal(1, GetLong(GetObject(counts, "ByRunType"), "Full"));
            Assert.Equal(1, GetLong(GetObject(counts, "ByRunType"), "Incremental"));

            var tomorrow = DateTime.UtcNow.AddDays(1);
            var future = await GetHistoryJsonAsync(context, store, [store.Database], $"from={Uri.EscapeDataString(tomorrow.ToString("O"))}");
            Assert.Empty(GetObjects(future, "Groups"));
            var futureTimeline = await GetTimelineJsonAsync(context, store, [store.Database], $"{GetTimelineQuery(tomorrow)}&to={Uri.EscapeDataString(tomorrow.AddHours(1).ToString("O"))}");
            Assert.Equal(0, GetLong(GetObject(futureTimeline, "Counts"), "Total"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldFilterByNodeAndStatusAndCountEachFilterWithoutItsOwnSelection()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        var nodeTag = server.ServerStore.NodeTag;

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start.AddMinutes(1), lastFullBackup: start, isFull: false, error: "Failed to upload the backup");
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start.AddMinutes(2), lastFullBackup: start, isFull: false);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var failed = await GetHistoryJsonAsync(context, store, [store.Database], $"groupBy=None&status=Failed&node={nodeTag.ToLowerInvariant()}");
            Assert.Equal("Failed", GetString(Assert.Single(GetObjects(failed, "Runs")), "Status"));
            Assert.Equal(-1, GetLong(failed, "TotalResults"));

            var timelineQuery = GetTimelineQuery(start.AddMinutes(-1));
            var failedCounts = GetObject(await GetTimelineJsonAsync(context, store, [store.Database], $"{timelineQuery}&status=Failed&node={nodeTag.ToLowerInvariant()}"), "Counts");
            Assert.Equal(2, GetLong(GetObject(failedCounts, "ByStatus"), "Completed"));
            Assert.Equal(1, GetLong(GetObject(failedCounts, "ByStatus"), "Failed"));
            Assert.Equal(1, GetLong(GetObject(failedCounts, "ByNode"), nodeTag));
            Assert.Equal(1, GetLong(GetObject(failedCounts, "ByRunType"), "Incremental"));
            Assert.Equal(1, GetLong(GetObject(failedCounts, "ByTrigger"), "Scheduled"));

            var otherNode = await GetHistoryJsonAsync(context, store, [store.Database], "groupBy=None&node=Z");
            Assert.Empty(GetObjects(otherNode, "Runs"));
            var otherNodeCounts = GetObject(await GetTimelineJsonAsync(context, store, [store.Database], $"{timelineQuery}&node=Z"), "Counts");
            Assert.Equal(3, GetLong(GetObject(otherNodeCounts, "ByNode"), nodeTag));
            Assert.Equal(0, GetObject(otherNodeCounts, "ByStatus").Count);

            var group = Assert.Single(await GetHistoryGroupsAsync(context, store, [store.Database], "status=Failed"));
            Assert.True(GetBool(group, "FullBackupInHistory"));
            Assert.Equal("Completed", GetString(GetObject(group, "FullBackup"), "Status"));
            Assert.Equal(1, GetLong(group, "IncrementalBackupsCount"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_ShouldCountTheRunsOfEachBucketAndFindTheOverlaps()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        var nodeTag = server.ServerStore.NodeTag;

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start, taskName: "Daily backup", durationInMs: 10 * 60_000);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start.AddMinutes(11), lastFullBackup: start, isFull: false, error: "Failed to upload the backup",
            taskName: "Daily backup", durationInMs: 60_000);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start.AddMinutes(12), lastFullBackup: start, isFull: false, taskName: "Daily backup");
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start.AddMinutes(20), lastFullBackup: start, isFull: false, taskName: "Daily backup");
        await StoreHistoryEntryAsync(server, store.Database, taskId: 2, start.AddMinutes(5), lastFullBackup: start.AddMinutes(5), taskName: "Hourly backup",
            durationInMs: 60_000);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var query = $"from={Uri.EscapeDataString(start.ToString("O"))}&to={Uri.EscapeDataString(start.AddMinutes(30).ToString("O"))}" +
                        $"&bucketSizeInMs={15 * 60_000}";
            var timeline = await GetTimelineJsonAsync(context, store, [store.Database], query);

            var rows = GetObjects(timeline, "Rows");
            Assert.Equal(new[] { 1L, 2L }, rows.Select(row => GetLong(row, "TaskId")).ToList());
            Assert.All(rows, row => Assert.Equal(nodeTag, GetString(row, "NodeTag")));
            Assert.Equal("Daily backup", GetString(rows[0], "TaskName"));

            var dailyBuckets = GetObjects(rows[0], "Buckets");
            Assert.Equal(new[] { start, start.AddMinutes(15) }, dailyBuckets.Select(bucket => GetDateTime(bucket, "Start")).ToList());
            Assert.Equal(start, GetDateTime(dailyBuckets[0], "FirstRunAt"));
            Assert.Equal(10 * 60_000, GetLong(dailyBuckets[0], "MaxDurationInMs"));
            Assert.Equal(2, GetLong(GetObject(dailyBuckets[0], "ByStatus"), "Completed"));
            Assert.Equal(1, GetLong(GetObject(dailyBuckets[0], "ByStatus"), "Failed"));
            Assert.Equal(1, GetLong(GetObject(dailyBuckets[1], "ByStatus"), "Completed"));

            var overlap = Assert.Single(GetObjects(timeline, "Overlaps"));
            Assert.Equal(nodeTag, GetString(overlap, "NodeTag"));
            Assert.Equal(start, GetDateTime(overlap, "Start"));
            Assert.Equal(60_000, GetLong(overlap, "DurationInMs"));
            Assert.Equal(new[] { "Daily backup", "Hourly backup" }, GetOverlapTaskNames(overlap));
            Assert.Equal(5, GetLong(GetObject(timeline, "Counts"), "Total"));

            var failed = await GetTimelineJsonAsync(context, store, [store.Database], $"{query}&status=Failed");
            var failedBucket = Assert.Single(GetObjects(Assert.Single(GetRowsWithRuns(failed)), "Buckets"));
            Assert.Equal(start.AddMinutes(11), GetDateTime(failedBucket, "FirstRunAt"));
            Assert.Empty(GetObjects(failed, "Overlaps"));
            Assert.Equal(4, GetLong(GetObject(GetObject(failed, "Counts"), "ByStatus"), "Completed"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding)]
    public async Task BackupHistoryTimeline_ShouldNotCountTheShardsOfOneTaskAsAnOverlap()
    {
        using var store = Sharding.GetDocumentStore();

        var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
        var shardNumbers = record.Sharding.Shards.Keys.OrderBy(shardNumber => shardNumber).Take(2).ToList();

        var start = DateTime.UtcNow.AddHours(-1);
        foreach (var shardNumber in shardNumbers)
        {
            await StoreHistoryEntryAsync(Server, ShardHelper.ToShardName(store.Database, shardNumber), taskId: 1, start, lastFullBackup: start, taskName: "Daily backup",
                durationInMs: 10 * 60_000);
        }

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var query = $"from={Uri.EscapeDataString(start.ToString("O"))}&to={Uri.EscapeDataString(start.AddMinutes(30).ToString("O"))}" +
                        $"&bucketSizeInMs={15 * 60_000}";

            var shardsOnly = await GetTimelineJsonAsync(context, store, [store.Database], query);
            Assert.Equal(2, GetObjects(shardsOnly, "Rows").Count);
            Assert.Empty(GetObjects(shardsOnly, "Overlaps"));

            await StoreHistoryEntryAsync(Server, ShardHelper.ToShardName(store.Database, shardNumbers[0]), taskId: 2, start.AddMinutes(5), lastFullBackup: start.AddMinutes(5),
                taskName: "Hourly backup", durationInMs: 60_000);

            var overlap = Assert.Single(GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], query), "Overlaps"));
            Assert.Equal(60_000, GetLong(overlap, "DurationInMs"));
            Assert.Equal(new[] { "Daily backup", "Hourly backup" }, GetOverlapTaskNames(overlap));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding)]
    public async Task BackupHistoryTimeline_ShouldNotCountTheShardsOfOneOneTimeBackupAsAnOverlap()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = Sharding.GetDocumentStore();

        var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
        var shardNumbers = record.Sharding.Shards.Keys.OrderBy(shardNumber => shardNumber).ToList();
        var query = GetTimelineQuery(DateTime.UtcNow.AddMinutes(-1));

        await RunOneTimeBackupAsync(store, backupPath);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var runs = GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], "groupBy=None"), "Runs");
            Assert.Equal(shardNumbers, runs.Select(run => (int)GetLong(run, "ShardNumber")).Order().ToList());
            Assert.All(runs, run => Assert.Equal(0, GetLong(run, "TaskId")));
            var firstCreatedAt = Assert.Single(runs.Select(run => GetDateTime(run, "CreatedAt")).Distinct());
            Assert.Equal(shardNumbers.Count, runs.Select(run => GetString(run, "TaskName")).Distinct().Count());

            Assert.Empty(GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], query), "Overlaps"));

            var hold = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
            Server.ServerStore.ServerBackupRunner.ForTestingPurposesOnly().DatabaseTestingStuffInternals[ShardHelper.ToShardName(store.Database, shardNumbers[0])] =
                new ServerBackupRunner.TestingStuffInternal { OnBackupTaskRunHoldBackupExecution = hold };

            var operations = new List<Operation<StartBackupOperationResult>>();
            try
            {
                operations.Add(await StartOneTimeBackupAsync(store, backupPath));
                operations.Add(await StartOneTimeBackupAsync(store, backupPath));
            }
            finally
            {
                hold.TrySetResult(null);
            }

            foreach (var operation in operations)
                await operation.WaitForCompletionAsync(TimeSpan.FromSeconds(30));

            var runsByCreatedAt = GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], "groupBy=None"), "Runs")
                .GroupBy(run => GetDateTime(run, "CreatedAt"))
                .Where(group => group.Key != firstCreatedAt)
                .ToList();
            Assert.Equal(2, runsByCreatedAt.Count);
            Assert.All(runsByCreatedAt, group => Assert.Equal(shardNumbers, group.Select(run => (int)GetLong(run, "ShardNumber")).Order().ToList()));

            var overlap = Assert.Single(GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], query), "Overlaps"));
            Assert.All(GetObjects(overlap, "Tasks"), task => Assert.Equal(store.Database, GetString(task, "DatabaseName")));
            Assert.Equal(
                runsByCreatedAt.Select(group => group.Select(run => GetString(run, "TaskName")).Min(StringComparer.OrdinalIgnoreCase)).Order(StringComparer.OrdinalIgnoreCase),
                GetOverlapTaskNames(overlap));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_ShouldNotCountSkippedBackupsAsAnOverlap()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start, taskName: "Daily backup", durationInMs: 10 * 60_000);
        foreach (var (taskId, taskName) in new[] { (2L, "Hourly backup"), (3L, "Weekly backup") })
        {
            await StoreHistoryEntryAsync(server, store.Database, taskId, start.AddMinutes(5), lastFullBackup: start.AddMinutes(-5), isFull: false, taskName: taskName,
                durationInMs: 0, skipped: true);
        }

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var timeline = await GetTimelineJsonAsync(context, store, [store.Database], GetTimelineQuery(start));

            Assert.Equal(3, GetObjects(timeline, "Rows").Count);
            Assert.Empty(GetObjects(timeline, "Overlaps"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_ShouldShowTheOneTimeBackupsOfADatabaseInOneRow()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 0, start, lastFullBackup: start, taskName: "One Time Backup #1",
            durationInMs: 60_000, trigger: BackupTrigger.OneTime);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 0, start.AddMinutes(30), lastFullBackup: start.AddMinutes(30), taskName: "One Time Backup #2",
            durationInMs: 60_000, trigger: BackupTrigger.OneTime);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var query = $"from={Uri.EscapeDataString(start.ToString("O"))}&to={Uri.EscapeDataString(start.AddHours(1).ToString("O"))}&bucketSizeInMs={15 * 60_000}";
            var row = Assert.Single(GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], query), "Rows"));

            Assert.Equal("One-time backups", GetString(row, "TaskName"));
            Assert.Equal(2, GetObjects(row, "Buckets").Count);
            Assert.Null(GetString(row, "BackupType"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_ShouldShowEveryTaskInTheHistoryEvenWithoutBackupsInTheRange()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        var nodeTag = server.ServerStore.NodeTag;

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 0, start.AddDays(-3), lastFullBackup: start.AddDays(-3), taskName: "One Time Backup #1", durationInMs: 60_000,
            trigger: BackupTrigger.OneTime);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start, taskName: "Daily backup", durationInMs: 60_000);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 2, start.AddDays(-2), lastFullBackup: start.AddDays(-2), taskName: "Weekly backup", durationInMs: 60_000);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var query = GetTimelineQuery(start.AddMinutes(-1));

            var timeline = await GetTimelineJsonAsync(context, store, [store.Database], query);
            var rows = GetObjects(timeline, "Rows");
            Assert.Equal(new[] { "Daily backup", "One-time backups", "Weekly backup" }, rows.Select(row => GetString(row, "TaskName")).Order());
            Assert.All(rows, row => Assert.Equal(nodeTag, GetString(row, "NodeTag")));
            Assert.Equal("Daily backup", GetString(Assert.Single(GetRowsWithRuns(timeline)), "TaskName"));

            var failedRows = GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], $"{query}&status=Failed"), "Rows");
            Assert.Equal(3, failedRows.Count);
            Assert.All(failedRows, row => Assert.Empty(GetObjects(row, "Buckets")));

            var weeklyRow = Assert.Single(GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], $"{query}&taskName=Weekly"), "Rows"));
            Assert.Equal(2, GetLong(weeklyRow, "TaskId"));
            Assert.Equal("Weekly backup", GetString(weeklyRow, "TaskName"));

            Assert.Empty(GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], $"{query}&node=Z"), "Rows"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    public async Task BackupHistoryTimeline_ShouldShowATaskThatHasNotRunYetUnderItsResponsibleNode()
    {
        var (nodes, leader) = await CreateRaftCluster(2);
        var follower = nodes.Single(node => node != leader);
        using var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 2 });

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), name: "Monthly backup", mentorNode: follower.ServerStore.NodeTag,
            pinToMentorNode: true);
        var taskId = await Backup.UpdateConfigAsync(leader, config, store);
        Assert.Equal(follower.ServerStore.NodeTag, Backup.WaitForResponsibleNodeUpdate(follower.ServerStore, store.Database, taskId));

        using (leader.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var query = GetTimelineQuery(DateTime.UtcNow.AddHours(-1));

            foreach (var databases in new[] { new[] { store.Database }, Array.Empty<string>() })
            {
                var row = Assert.Single(GetObjects(await GetTimelineJsonAsync(context, store, databases, query), "Rows"));
                Assert.Equal(follower.ServerStore.NodeTag, GetString(row, "NodeTag"));
                Assert.Equal(store.Database, GetString(row, "DatabaseName"));
                Assert.Equal(taskId, GetLong(row, "TaskId"));
                Assert.Equal("Monthly backup", GetString(row, "TaskName"));
                Assert.False(GetBool(row, "IsTaskDeleted"));
                Assert.Empty(GetObjects(row, "Buckets"));
            }

            Assert.Empty(GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], $"{query}&taskName=Weekly"), "Rows"));
            Assert.Empty(GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], $"{query}&node={leader.ServerStore.NodeTag}"), "Rows"));

            config.TaskId = taskId;
            config.Disabled = true;
            var disableResult = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
            await Cluster.WaitForRaftIndexToBeAppliedInClusterAsync(disableResult.RaftCommandIndex);

            Assert.Empty(GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], query), "Rows"));

            var createdAt = DateTime.UtcNow.AddMinutes(-10);
            await StoreHistoryEntryAsync(follower, store.Database, taskId, createdAt, lastFullBackup: createdAt, taskName: "Monthly backup");

            var disabledTaskRow = Assert.Single(GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], query), "Rows"));
            Assert.Equal(follower.ServerStore.NodeTag, GetString(disabledTaskRow, "NodeTag"));
            Assert.Equal(taskId, GetLong(disabledTaskRow, "TaskId"));
            Assert.Single(GetObjects(disabledTaskRow, "Buckets"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_ShouldShowTheCurrentNameOfARenamedTaskWithoutBackupsInTheRange()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), BackupType.Snapshot, name: "Nightly backup");
        var taskId = await Backup.UpdateConfigAsync(server, config, store);

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId, start.AddDays(-2), lastFullBackup: start.AddDays(-2), taskName: "Daily backup", durationInMs: 60_000);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var query = GetTimelineQuery(start);

            var row = Assert.Single(GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], query), "Rows"));
            Assert.Equal(taskId, GetLong(row, "TaskId"));
            Assert.Equal("Nightly backup", GetString(row, "TaskName"));
            Assert.Equal(nameof(BackupType.Snapshot), GetString(row, "BackupType"));
            Assert.Empty(GetObjects(row, "Buckets"));

            Assert.Single(GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], $"{query}&taskName=Nightly"), "Rows"));
            Assert.Empty(GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], $"{query}&taskName=Daily"), "Rows"));

            await StoreHistoryEntryAsync(server, store.Database, taskId, start.AddMinutes(10), lastFullBackup: start.AddMinutes(10), taskName: "Nightly backup", durationInMs: 60_000);

            row = Assert.Single(GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], query), "Rows"));
            Assert.Single(GetObjects(row, "Buckets"));
            Assert.Equal(nameof(BackupType.Snapshot), GetString(row, "BackupType"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_ShouldFindTheOverlapsWithAOneTimeBackupThatStartedBeforeTheRange()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.AddHours(-3);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 0, start, lastFullBackup: start, taskName: "One Time Backup #1", durationInMs: 120 * 60_000,
            trigger: BackupTrigger.OneTime);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 0, start.AddMinutes(30), lastFullBackup: start.AddMinutes(30), taskName: "One Time Backup #2",
            durationInMs: 60_000, trigger: BackupTrigger.OneTime);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start.AddMinutes(75), lastFullBackup: start.AddMinutes(75), taskName: "Daily backup",
            durationInMs: 10 * 60_000);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var query = $"from={Uri.EscapeDataString(start.AddMinutes(60).ToString("O"))}&to={Uri.EscapeDataString(start.AddHours(2).ToString("O"))}&bucketSizeInMs={60 * 60_000}";
            var overlap = Assert.Single(GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], query), "Overlaps"));

            Assert.Equal(10 * 60_000, GetLong(overlap, "DurationInMs"));
            Assert.Equal(new[] { "Daily backup", "One Time Backup #1" }, GetObjects(overlap, "Tasks").Select(task => GetString(task, "TaskName")).Order().ToArray());
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_ShouldNotCountABackupThatFailedToStartAsAnOverlap()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start, taskName: "Daily backup", durationInMs: 10 * 60_000);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 2, start.AddMinutes(5), lastFullBackup: null, taskName: "Hourly backup",
            durationInMs: 0, error: "The database failed to load");

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var timeline = await GetTimelineJsonAsync(context, store, [store.Database], GetTimelineQuery(start));

            Assert.Equal(2, GetObjects(timeline, "Rows").Count);
            Assert.Empty(GetObjects(timeline, "Overlaps"));
        }

        await StoreHistoryEntryAsync(server, store.Database, taskId: 3, start.AddMinutes(6), lastFullBackup: null, taskName: "Weekly backup",
            durationInMs: 60_000, error: "The upload failed");

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var timeline = await GetTimelineJsonAsync(context, store, [store.Database], GetTimelineQuery(start));

            var overlap = Assert.Single(GetObjects(timeline, "Overlaps"));
            Assert.Equal(new[] { "Daily backup", "Weekly backup" }, GetObjects(overlap, "Tasks").Select(task => GetString(task, "TaskName")).Order().ToArray());
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_ShouldFindTheOverlapsWithBackupsThatStartedBeforeTheRange()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.AddHours(-3);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start, taskName: "Daily backup", durationInMs: 90 * 60_000);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 2, start.AddMinutes(60), lastFullBackup: start.AddMinutes(60), taskName: "Hourly backup",
            durationInMs: 10 * 60_000);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 3, start.AddMinutes(20), lastFullBackup: start.AddMinutes(20), taskName: "Weekly backup",
            durationInMs: 30 * 60_000);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var from = start.AddMinutes(30);
            var query = $"from={Uri.EscapeDataString(from.ToString("O"))}&to={Uri.EscapeDataString(start.AddHours(2).ToString("O"))}" +
                        $"&bucketSizeInMs={15 * 60_000}";
            var timeline = await GetTimelineJsonAsync(context, store, [store.Database], query);

            var row = Assert.Single(GetRowsWithRuns(timeline));
            Assert.Equal("Hourly backup", GetString(row, "TaskName"));
            Assert.Equal(1, GetLong(GetObject(timeline, "Counts"), "Total"));

            var overlaps = GetObjects(timeline, "Overlaps").OrderBy(overlap => GetDateTime(overlap, "Start")).ToList();
            Assert.Equal(new[] { from, from.AddMinutes(15), from.AddMinutes(30) }, overlaps.Select(overlap => GetDateTime(overlap, "Start")).ToList());
            Assert.Equal(new[] { 15 * 60_000L, 5 * 60_000L, 10 * 60_000L }, overlaps.Select(overlap => GetLong(overlap, "DurationInMs")).ToList());
            Assert.Equal(new[] { "Daily backup", "Weekly backup" }, GetOverlapTaskNames(overlaps[0]));
            Assert.Equal(new[] { "Daily backup", "Hourly backup" }, GetOverlapTaskNames(overlaps[2]));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_ShouldListInEachBucketOnlyTheTasksThatOverlapInIt()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start, taskName: "Daily backup", durationInMs: 20 * 60_000);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 2, start.AddMinutes(5), lastFullBackup: start.AddMinutes(5), taskName: "Hourly backup",
            durationInMs: 30 * 60_000);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 3, start.AddMinutes(17), lastFullBackup: start.AddMinutes(17), taskName: "Weekly backup",
            durationInMs: 25 * 60_000);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var query = $"from={Uri.EscapeDataString(start.ToString("O"))}&to={Uri.EscapeDataString(start.AddMinutes(45).ToString("O"))}" +
                        $"&bucketSizeInMs={15 * 60_000}";
            var overlaps = GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], query), "Overlaps")
                .OrderBy(overlap => GetDateTime(overlap, "Start"))
                .ToList();

            Assert.Equal(new[] { start, start.AddMinutes(15), start.AddMinutes(30) }, overlaps.Select(overlap => GetDateTime(overlap, "Start")).ToList());
            Assert.Equal(new[] { 10 * 60_000L, 15 * 60_000L, 5 * 60_000L }, overlaps.Select(overlap => GetLong(overlap, "DurationInMs")).ToList());

            Assert.Equal(new[] { "Daily backup", "Hourly backup" }, GetOverlapTaskNames(overlaps[0]));
            Assert.Equal(new[] { "Daily backup", "Hourly backup", "Weekly backup" }, GetOverlapTaskNames(overlaps[1]));
            Assert.Equal(new[] { "Hourly backup", "Weekly backup" }, GetOverlapTaskNames(overlaps[2]));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_ShouldShowTheOverlapsOfMatchingBackupsWithAnyOtherBackup()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start, taskName: "Daily backup", durationInMs: 10 * 60_000);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 2, start.AddMinutes(5), lastFullBackup: start.AddMinutes(5), taskName: "Hourly backup",
            durationInMs: 60_000);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 3, start.AddMinutes(20), lastFullBackup: start.AddMinutes(20), taskName: "Weekly backup",
            durationInMs: 10 * 60_000);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 4, start.AddMinutes(25), lastFullBackup: start.AddMinutes(25), taskName: "Monthly backup",
            durationInMs: 60_000);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var query = $"from={Uri.EscapeDataString(start.ToString("O"))}&to={Uri.EscapeDataString(start.AddMinutes(30).ToString("O"))}" +
                        $"&bucketSizeInMs={15 * 60_000}";

            Assert.Equal(2, GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], query), "Overlaps").Count);

            var daily = await GetTimelineJsonAsync(context, store, [store.Database], $"{query}&taskName=Daily");
            Assert.Equal("Daily backup", GetString(Assert.Single(GetObjects(daily, "Rows")), "TaskName"));

            var overlap = Assert.Single(GetObjects(daily, "Overlaps"));
            Assert.Equal(start, GetDateTime(overlap, "Start"));
            Assert.Equal(60_000, GetLong(overlap, "DurationInMs"));
            Assert.Equal(new[] { "Daily backup", "Hourly backup" }, GetOverlapTaskNames(overlap));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_ShouldReturnTheRetentionPeriodOfTheDatabase()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var longRetentionStore = GetDocumentStore(new Options
        {
            Server = server,
            RunInMemory = true,
            ModifyDatabaseRecord = record => record.Settings[RavenConfiguration.GetKey(x => x.Backup.BackupHistoryRetentionPeriod)] = "90"
        });
        using var defaultRetentionStore = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var from = DateTime.UtcNow.AddHours(-1);
            Assert.Equal(90, GetLong(await GetTimelineJsonAsync(context, longRetentionStore, [longRetentionStore.Database], GetTimelineQuery(from)), "RetentionPeriodInDays"));
            Assert.Equal(30, GetLong(await GetTimelineJsonAsync(context, defaultRetentionStore, [defaultRetentionStore.Database], GetTimelineQuery(from)), "RetentionPeriodInDays"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    public async Task BackupHistoryTimeline_ShouldReturnTheLongestRetentionPeriodOfTheNodesInTheFilter()
    {
        var retentionPeriodKey = RavenConfiguration.GetKey(x => x.Backup.BackupHistoryRetentionPeriod);
        var (nodes, leader) = await CreateRaftCluster(2, customSettingsList:
        [
            new Dictionary<string, string> { [retentionPeriodKey] = "30" },
            new Dictionary<string, string> { [retentionPeriodKey] = "60" }
        ]);
        using var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 2 });
        using var ownRetentionStore = GetDocumentStore(new Options
        {
            Server = leader,
            ReplicationFactor = 2,
            ModifyDatabaseRecord = record => record.Settings[retentionPeriodKey] = "10"
        });

        using (leader.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var query = GetTimelineQuery(DateTime.UtcNow.AddHours(-1));

            Assert.Equal(60, GetLong(await GetTimelineJsonAsync(context, store, [store.Database], query), "RetentionPeriodInDays"));
            Assert.Equal(30, GetLong(await GetTimelineJsonAsync(context, store, [store.Database], $"{query}&node={nodes[0].ServerStore.NodeTag}"), "RetentionPeriodInDays"));
            Assert.Equal(60, GetLong(await GetTimelineJsonAsync(context, store, [store.Database], $"{query}&node={nodes[1].ServerStore.NodeTag}"), "RetentionPeriodInDays"));
            Assert.Equal(10, GetLong(await GetTimelineJsonAsync(context, store, [ownRetentionStore.Database], query), "RetentionPeriodInDays"));

            var askedNode = nodes.Single(node => string.Equals(node.WebUrl, store.Urls.First(), StringComparison.OrdinalIgnoreCase));
            var askedNodeRetentionPeriod = askedNode == nodes[0] ? 30 : 60;
            Assert.Equal(askedNodeRetentionPeriod, GetLong(await GetTimelineJsonAsync(context, store, [store.Database], $"{query}&node=Z"), "RetentionPeriodInDays"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldPageTheIncrementalBackupsOfAGroupAndFilterByRunType()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start);
        foreach (var minutes in new[] { 1, 2, 3 })
            await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start.AddMinutes(minutes), lastFullBackup: start, isFull: false);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start.AddMinutes(10), lastFullBackup: start.AddMinutes(10));

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var fullBackupCreatedAt = Uri.EscapeDataString(start.ToString("O"));
            var chainQuery = $"taskId=1&fullBackupCreatedAt={fullBackupCreatedAt}&groupBy=None&runType=Incremental&sortBy=Date&descending=false";

            var firstPage = await GetHistoryJsonAsync(context, store, [store.Database], $"{chainQuery}&pageSize=2");
            Assert.Equal(3, GetLong(firstPage, "TotalResults"));
            Assert.Equal(new[] { start.AddMinutes(1), start.AddMinutes(2) }, GetObjects(firstPage, "Runs").Select(run => GetDateTime(run, "CreatedAt")).ToList());

            var secondPage = await GetHistoryJsonAsync(context, store, [store.Database], $"{chainQuery}&start=2&pageSize=2");
            Assert.Equal(start.AddMinutes(3), GetDateTime(Assert.Single(GetObjects(secondPage, "Runs")), "CreatedAt"));

            var fullBackups = GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], "groupBy=None&runType=Full"), "Runs");
            Assert.Equal(2, fullBackups.Count);
            Assert.All(fullBackups, run => Assert.Equal("Full", GetString(run, "BackupKind")));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_ShouldRejectBadParameters()
    {
        using var store = GetDocumentStore(new Options { RunInMemory = true });

        var from = DateTime.UtcNow.AddDays(-30);
        var fromQuery = $"from={Uri.EscapeDataString(from.ToString("O"))}";
        var laterBucketsStart = Uri.EscapeDataString(from.AddMinutes(1).ToString("O"));

        foreach (var query in new[]
                 {
                     "bucketSizeInMs=60000",
                     fromQuery,
                     $"{fromQuery}&bucketSizeInMs=0",
                     $"{fromQuery}&bucketSizeInMs=1",
                     $"{fromQuery}&bucketSizeInMs=60000&bucketsStart={laterBucketsStart}",
                     $"{fromQuery}&bucketSizeInMs=60000&to={Uri.EscapeDataString(from.AddDays(-1).ToString("O"))}",
                     $"{fromQuery}&bucketSizeInMs=60000&taskId=1&fullBackupCreatedAt={Uri.EscapeDataString(from.ToString("O"))}"
                 })
        {
            using var response = await PostToEndpointAsync(store, "history/timeline", [store.Database], query);
            Assert.True(response.StatusCode == HttpStatusCode.BadRequest, $"{query} returned {(int)response.StatusCode}");
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    public async Task BackupHistoryTimeline_ShouldJoinTheBucketsOfAllNodesAndNameTheNodesThatDidNotAnswer()
    {
        var (nodes, leader) = await CreateRaftCluster(3);
        using var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 3 });

        var followers = nodes.Where(node => node != leader).ToList();
        var otherNode = followers[0];
        var downNode = followers[1];

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(leader, store.Database, taskId: 1, start, lastFullBackup: start);
        await StoreHistoryEntryAsync(otherNode, store.Database, taskId: 1, start.AddMinutes(10), lastFullBackup: start.AddMinutes(10));
        await StoreHistoryEntryAsync(otherNode, store.Database, taskId: 1, start.AddMinutes(20), lastFullBackup: start.AddMinutes(10), isFull: false);

        var downNodeTag = downNode.ServerStore.NodeTag;
        await DisposeServerAndWaitForFinishOfDisposalAsync(downNode);

        using (leader.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var timeline = await GetTimelineJsonAsync(context, store, [store.Database], $"from={Uri.EscapeDataString(start.ToString("O"))}&bucketSizeInMs=3600000");

            var rows = GetObjects(timeline, "Rows");
            Assert.Equal(new[] { leader.ServerStore.NodeTag, otherNode.ServerStore.NodeTag }.Order(StringComparer.Ordinal).ToList(),
                rows.Select(row => GetString(row, "NodeTag")).Order(StringComparer.Ordinal).ToList());

            var otherNodeBucket = Assert.Single(GetObjects(rows.Single(row => GetString(row, "NodeTag") == otherNode.ServerStore.NodeTag), "Buckets"));
            Assert.Equal(2, GetLong(GetObject(otherNodeBucket, "ByStatus"), "Completed"));
            Assert.Equal(3, GetLong(GetObject(timeline, "Counts"), "Total"));

            var unreachableNode = Assert.Single(GetObjects(timeline, "UnreachableNodes"));
            Assert.Equal(downNodeTag, GetString(unreachableNode, "NodeTag"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldMarkTheDeletedTasksAndNameTheServerWideTasks()
    {
        const string serverWideTaskName = "Nightly backup";
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var activeTask = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1")));
        var put = await store.Maintenance.Server.SendAsync(new PutServerWideBackupConfigurationOperation(new ServerWideBackupConfiguration
        {
            Name = serverWideTaskName,
            FullBackupFrequency = "0 0 1 1 1",
            LocalSettings = new LocalSettings { FolderPath = backupPath }
        }));
        await server.ServerStore.Cluster.WaitForIndexNotification(put.RaftCommandIndex);

        var deletedTask = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1", name: "Deleted")));
        var deleteResult = await store.Maintenance.SendAsync(new DeleteOngoingTaskOperation(deletedTask.TaskId, OngoingTaskType.Backup));
        await server.ServerStore.Cluster.WaitForIndexNotification(deleteResult.RaftCommandIndex);

        var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
        var serverWideTask = record.PeriodicBackups.Single(backup => backup.TaskId != activeTask.TaskId);
        var serverWideTaskId = serverWideTask.TaskId;
        const long oneTimeTaskId = 0;

        var createdAt = DateTime.UtcNow.AddHours(-1);
        foreach (var taskId in new[] { activeTask.TaskId, deletedTask.TaskId })
            await StoreHistoryEntryAsync(server, store.Database, taskId, createdAt, lastFullBackup: createdAt);
        await StoreHistoryEntryAsync(server, store.Database, oneTimeTaskId, createdAt, lastFullBackup: createdAt, trigger: BackupTrigger.OneTime);
        await StoreHistoryEntryAsync(server, store.Database, serverWideTaskId, createdAt, lastFullBackup: createdAt, taskName: serverWideTask.Name);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var runs = GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], "groupBy=None"), "Runs").ToDictionary(run => GetLong(run, "TaskId"));

            Assert.Equal<(bool, string)>((false, null), GetTaskState(runs[activeTask.TaskId]));
            Assert.Equal<(bool, string)>((false, serverWideTaskName), GetTaskState(runs[serverWideTaskId]));
            Assert.Equal<(bool, string)>((true, null), GetTaskState(runs[deletedTask.TaskId]));
            Assert.Equal<(bool, string)>((false, null), GetTaskState(runs[oneTimeTaskId]));

            var deletedTaskGroup = Assert.Single(await GetHistoryGroupsAsync(context, store, [store.Database], $"taskId={deletedTask.TaskId}"));
            Assert.Equal<(bool, string)>((true, null), GetTaskState(deletedTaskGroup));

            var rows = GetObjects(await GetTimelineJsonAsync(context, store, [store.Database], GetTimelineQuery(createdAt.AddMinutes(-1))), "Rows");
            Assert.Equal(serverWideTaskName, GetString(rows.Single(row => GetLong(row, "TaskId") == serverWideTaskId), "ServerWideTaskName"));
        }

        await store.Maintenance.Server.SendAsync(new DeleteServerWideTaskOperation(serverWideTaskName, OngoingTaskType.Backup));
        await AssertWaitForValueAsync(async () => (await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database))).PeriodicBackups.Count, 1);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var runs = GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], "groupBy=None"), "Runs").ToDictionary(run => GetLong(run, "TaskId"));

            Assert.Equal<(bool, string)>((true, serverWideTaskName), GetTaskState(runs[serverWideTaskId]));
        }

        static (bool IsTaskDeleted, string ServerWideTaskName) GetTaskState(BlittableJsonReaderObject json) =>
            (GetBool(json, "IsTaskDeleted") ?? throw new InvalidOperationException($"Missing `IsTaskDeleted` in {json}"), GetString(json, "ServerWideTaskName"));
    }

    // #33: the history has no paging, every group is returned at once
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldPageTheGroups()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore(new Options { RunInMemory = true });

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [Server]);
        await RunBackupsAccordingPlan([BackupKind.Full, BackupKind.Full, BackupKind.Full], Server, result.TaskId, store);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var firstPage = await GetHistoryJsonAsync(context, store, [store.Database], "pageSize=2");
            var secondPage = await GetHistoryJsonAsync(context, store, [store.Database], "start=2&pageSize=2");

            Assert.Equal(2, GetObjects(firstPage, "Groups").Count);
            Assert.Single(GetObjects(secondPage, "Groups"));
            Assert.Equal(3, GetLong(firstPage, "TotalResults"));
        }
    }

    // #35: the history can't be sorted, groups always come newest first
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldSortTheGroups()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start, taskName: "Beta", durationInMs: 300);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 2, start.AddMinutes(1), lastFullBackup: start.AddMinutes(1), taskName: "Alpha", durationInMs: 100);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 3, start.AddMinutes(2), lastFullBackup: start.AddMinutes(2), taskName: "Gamma", durationInMs: 200);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            Assert.Equal(["Gamma", "Alpha", "Beta"], await GetTaskNamesAsync(context, store, ""));
            Assert.Equal(["Alpha", "Beta", "Gamma"], await GetTaskNamesAsync(context, store, "&sortBy=TaskName&descending=false"));
            Assert.Equal(["Beta", "Gamma", "Alpha"], await GetTaskNamesAsync(context, store, "&sortBy=Duration"));
            Assert.Equal(["Beta", "Alpha", "Gamma"], await GetTaskNamesAsync(context, store, "&sortBy=Date&descending=false"));
        }

        static async Task<List<string>> GetTaskNamesAsync(JsonOperationContext context, DocumentStore store, string query) =>
            (await GetHistoryGroupsAsync(context, store, [store.Database], query)).Select(group => GetString(group, "TaskName")).ToList();
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldStoreAndSortTheRunsOfTasksWithVeryLongNames()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var longTaskName = new string('a', 3_000);
        var otherLongTaskName = new string('a', 2_999) + "b";
        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start, taskName: longTaskName);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 2, start.AddMinutes(1), lastFullBackup: start.AddMinutes(1), taskName: otherLongTaskName);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start.AddMinutes(2), lastFullBackup: start.AddMinutes(2), taskName: longTaskName);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 3, start.AddMinutes(3), lastFullBackup: start.AddMinutes(3), taskName: "b");

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            foreach (var countTotal in new[] { true, false })
            {
                var groups = await GetHistoryGroupsAsync(context, store, [store.Database], $"sortBy=TaskName&descending=false&countTotal={countTotal}");
                var taskNames = groups.Select(group => GetString(group, "TaskName")).ToList();

                Assert.Equal([longTaskName, longTaskName, otherLongTaskName], taskNames.Take(3).Order(StringComparer.Ordinal).ToList());
                Assert.NotEqual(otherLongTaskName, taskNames[1]);
                Assert.Equal("b", taskNames[3]);
            }
        }
    }

    // #36: every run can't be shown as its own row, the history is always grouped by full backup
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldListEveryRunWhenNotGrouped()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.AddHours(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start.AddMinutes(1), lastFullBackup: start, isFull: false);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start.AddMinutes(2), lastFullBackup: start, isFull: false);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var history = await GetHistoryJsonAsync(context, store, [store.Database], "groupBy=None&pageSize=2");
            var runs = GetObjects(history, "Runs");

            Assert.Equal(-1, GetLong(history, "TotalResults"));
            Assert.Empty(GetObjects(history, "Groups"));
            Assert.Equal(2, runs.Count);
            Assert.All(runs, run => Assert.Equal("Incremental", GetString(run, "BackupKind")));
            Assert.All(runs, run => Assert.Equal(1, GetLong(run, "TaskId")));
            Assert.True(GetDateTime(runs[0], "CreatedAt") > GetDateTime(runs[1], "CreatedAt"));
        }
    }

    // #17: a group whose full backup is not in this node's history disappears without incrementals, and with them it shows a made-up full backup as if it were stored
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldShowAGroupWhoseFullBackupIsNotInThisNodesHistory()
    {
        using var store = GetDocumentStore(new Options { RunInMemory = true });
        var lastFullBackup = DateTime.UtcNow.AddHours(-1);
        var incremental = new PeriodicBackupStatus
        {
            TaskId = 1,
            IsFull = false,
            BackupType = BackupType.Snapshot,
            NodeTag = Server.ServerStore.NodeTag,
            LastFullBackup = lastFullBackup,
            LastFullBackupInternal = lastFullBackup,
            LastIncrementalBackupInternal = DateTime.UtcNow,
            DurationInMs = 10
        };
        await Server.ServerStore.Engine.TxMerger.Enqueue(new UpdateBackupHistoryCommand([new BackupHistoryUpdate(store.Database, incremental.TaskId, new BackupHistoryEntry(incremental, "RavenDB-19358", BackupTrigger.Scheduled, skipped: false), new BackupResult())]));

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var group = Assert.Single(await GetHistoryGroupsAsync(context, store, [store.Database], "taskId=1"));
            Assert.False(GetBool(group, "FullBackupInHistory"));
            Assert.Equal(nameof(BackupType.Snapshot), GetString(GetObject(group, "FullBackup"), "BackupType"));
            Assert.Null(GetString(GetObject(group, "FullBackup"), "Status"));
            Assert.Null(GetString(GetObject(group, "FullBackup"), "NodeTag"));
            Assert.Equal(1, GetLong(group, "IncrementalBackupsCount"));
        }
    }

    // #14: the history is not deleted when the database is deleted
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldBeDeletedWithTheDatabase()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [server]);
        await RunBackupsAccordingPlan([BackupKind.Full, BackupKind.Incremental], server, result.TaskId, store);
        Assert.Equal(2, CountStoredEntries(server));

        await store.Maintenance.Server.SendAsync(new DeleteDatabasesOperation(store.Database, hardDelete: true));

        await AssertWaitForValueAsync(() => Task.FromResult(CountStoredEntries(server)), 0L);
        Assert.Equal(0, CountStoredDetails(server));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_SkippedRunWrittenAfterTheDatabaseWasDeletedShouldNotShowInARecreatedDatabaseWithTheSameName()
    {
        using var server = GetServerThatUnloadsIdleDatabases();
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
        var (taskId, _) = await RunFullBackupAndWaitUntilIdleAsync(server, store);

        using var historyWriteReached = new ManualResetEventSlim();
        using var releaseHistoryWrite = new ManualResetEventSlim();
        server.ServerStore.DatabaseInfoCache.BackupHistoryStorage.ForTestingPurposesOnly().BeforeBackupHistoryUpdate = () =>
        {
            historyWriteReached.Set();
            releaseHistoryWrite.Wait(TimeSpan.FromMinutes(2));
        };

        DatabaseBackupState backupState;
        try
        {
            Assert.True(historyWriteReached.Wait(TimeSpan.FromSeconds(150)), "precondition: the skipped incremental backup of the idle database is about to write its history row");
            backupState = BackupTestBase.GetBackupState(server.ServerStore.ServerBackupRunner, store.Database, taskId);
            Assert.True(backupState.StatusUpdateInProgress, "precondition: the skipped incremental backup is being saved");

            await store.Maintenance.Server.SendAsync(new DeleteDatabasesOperation(store.Database, hardDelete: true));
            Assert.False(await WaitForValueAsync(() => Task.FromResult(server.ServerStore.Cluster.DatabaseExists(store.Database)), false),
                "precondition: the database record is deleted");
            Assert.Equal(0, CountStoredEntries(server));
        }
        finally
        {
            releaseHistoryWrite.Set();
        }

        Assert.False(await WaitForValueAsync(() => Task.FromResult((bool)backupState.StatusUpdateInProgress), false),
            "precondition: the skipped incremental backup finished saving");
        Assert.Equal(0, CountStoredEntries(server));

        await store.Maintenance.Server.SendAsync(new CreateDatabaseOperation(new DatabaseRecord(store.Database)));
        Assert.True(server.ServerStore.Cluster.DatabaseExists(store.Database), "precondition: the database is created again");

        Assert.Equal(0, CountStoredEntries(server));
        using (server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            Assert.Empty((await GetBackupHistoryFromEndpointAsync(context, store, new BackupHistoryRequestParameters { DatabaseName = store.Database, GroupBy = BackupHistoryGroupBy.None })).Runs);
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding)]
    public async Task BackupHistory_ShouldBeDeletedWithAShardedDatabase()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = Sharding.GetDocumentStore(new Options { Server = server });

        var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
        var start = DateTime.UtcNow;
        foreach (var shardNumber in record.Sharding.Shards.Keys)
            await StoreHistoryEntryAsync(server, ShardHelper.ToShardName(store.Database, shardNumber), taskId: 1, start, lastFullBackup: start);
        Assert.Equal(record.Sharding.Shards.Count, CountStoredEntries(server));

        await store.Maintenance.Server.SendAsync(new DeleteDatabasesOperation(store.Database, hardDelete: true));

        await AssertWaitForValueAsync(() => Task.FromResult(CountStoredEntries(server)), 0L);
        Assert.Equal(0, CountStoredDetails(server));
    }

    // Coverage (#14): a node that only leaves the database group keeps its history, it is deleted only with the whole database
    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    public async Task BackupHistory_ShouldBeKeptOnANodeRemovedFromTheDatabaseGroup()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        var (nodes, leader) = await CreateRaftCluster(2);
        using var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 2 });

        var backupNode = nodes.First(node => node != leader);
        var backupNodeTag = backupNode.ServerStore.NodeTag;

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1", mentorNode: backupNodeTag, pinToMentorNode: true);
        await Backup.UpdateConfigAndRunBackupAsync(backupNode, config, store);
        Assert.Equal(1, CountStoredEntries(backupNode));

        await store.Maintenance.Server.SendAsync(new DeleteDatabasesOperation(store.Database, hardDelete: true, fromNode: backupNodeTag));

        Assert.True(await WaitForValueAsync(async () =>
        {
            var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
            return record.Topology.AllNodes.Contains(backupNodeTag) == false && (record.DeletionInProgress == null || record.DeletionInProgress.ContainsKey(backupNodeTag) == false);
        }, expectedVal: true), "precondition: the node should leave the database group");

        Assert.Equal(1, CountStoredEntries(backupNode));

        await store.Maintenance.Server.SendAsync(new DeleteDatabasesOperation(store.Database, hardDelete: true));

        await AssertWaitForValueAsync(() => Task.FromResult(CountStoredEntries(backupNode)), 0L);
    }

    // #26 and #27: old rows go only after a successful full backup, and the group of the newest full backup grows forever
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryCleaner_ShouldRemoveExpiredEntriesAndKeepTheNewestSuccessfulFullBackupOfEachTask()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "0 0 1 1 1");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [server]);

        var start = DateTime.UtcNow;
        var newestSuccessfulFullBackup = start.AddMinutes(2);
        await StoreHistoryEntryAsync(server, store.Database, result.TaskId, start, lastFullBackup: start);
        await StoreHistoryEntryAsync(server, store.Database, result.TaskId, start.AddMinutes(1), lastFullBackup: start, isFull: false);
        await StoreHistoryEntryAsync(server, store.Database, result.TaskId, newestSuccessfulFullBackup, lastFullBackup: newestSuccessfulFullBackup);
        await StoreHistoryEntryAsync(server, store.Database, result.TaskId, start.AddMinutes(3), lastFullBackup: newestSuccessfulFullBackup, isFull: false);
        await StoreHistoryEntryAsync(server, store.Database, result.TaskId, start.AddMinutes(4), lastFullBackup: newestSuccessfulFullBackup, error: "RavenDB-19358 failed full backup");

        Assert.Equal(0, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(start));
        Assert.Equal(4, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(start.AddDays(31)));

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var group = Assert.Single(await GetHistoryGroupsAsync(context, store, [store.Database], ""));
            var fullBackup = GetObject(group, "FullBackup");
            Assert.Equal(newestSuccessfulFullBackup, DateTime.Parse(GetString(fullBackup, "CreatedAt"), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));
            Assert.Equal(0, GetLong(group, "IncrementalBackupsCount"));
        }

        Assert.Equal(1, CountStoredDetails(server));
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    public async Task BackupHistoryCleaner_ShouldKeepTheNewestFullBackupOnlyOnANodeThatHostsTheDatabase()
    {
        var (nodes, leader) = await CreateRaftCluster(2);
        using var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 1 });

        var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
        var hostingNode = nodes.Single(node => record.Topology.AllNodes.Contains(node.ServerStore.NodeTag));
        var otherNode = nodes.Single(node => node != hostingNode);

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "0 0 1 1 1");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.RaftCommandIndex, nodes);

        var start = DateTime.UtcNow;
        foreach (var node in nodes)
            await StoreHistoryEntryAsync(node, store.Database, result.TaskId, start, lastFullBackup: start);

        Assert.Equal(0, await hostingNode.ServerStore.BackupHistoryCleaner.CleanupAsync(start.AddDays(31)));
        Assert.Equal(1, await otherNode.ServerStore.BackupHistoryCleaner.CleanupAsync(start.AddDays(31)));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryCleaner_ShouldNotKeepACanceledFullBackupAsTheNewestSuccessfulOne()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "0 0 1 1 1");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [server]);

        var start = DateTime.UtcNow;
        await StoreHistoryEntryAsync(server, store.Database, result.TaskId, start, lastFullBackup: start);

        var status = new PeriodicBackupStatus { TaskId = result.TaskId, BackupType = BackupType.Backup, LastFullBackup = start };
        var canceled = BackupHistoryEntry.CreateForInterruptedBackup(status, start.AddMinutes(1), isFullBackup: true, durationInMs: 10, server.ServerStore.NodeTag, "RavenDB-19358", BackupTrigger.Scheduled, error: null);
        await server.ServerStore.Engine.TxMerger.Enqueue(new UpdateBackupHistoryCommand([new BackupHistoryUpdate(store.Database, result.TaskId, canceled, new BackupResult())]));

        Assert.Equal(1, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(start.AddDays(31)));

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var fullBackup = GetObject(Assert.Single(await GetHistoryGroupsAsync(context, store, [store.Database], "")), "FullBackup");
            Assert.Equal("Completed", GetString(fullBackup, "Status"));
        }
    }

    // #27: a deleted task's history is never removed, because only a successful full backup of the same task removes old rows
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryCleaner_ShouldRemoveTheExpiredHistoryOfADeletedTask()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "0 0 1 1 1");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [server]);

        var start = DateTime.UtcNow;
        await StoreHistoryEntryAsync(server, store.Database, result.TaskId, start, lastFullBackup: start);
        await StoreHistoryEntryAsync(server, store.Database, result.TaskId, start.AddMinutes(1), lastFullBackup: start, isFull: false);

        var deleteResult = await store.Maintenance.SendAsync(new DeleteOngoingTaskOperation(result.TaskId, OngoingTaskType.Backup));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(deleteResult.RaftCommandIndex, nodes: [server]);

        Assert.Equal(0, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(start));
        Assert.Equal(2, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(start.AddDays(31)));
        Assert.Equal(0, CountStoredEntries(server));
        Assert.Equal(0, CountStoredDetails(server));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryCleaner_ShouldRemoveExpiredEntriesOnItsOwn()
    {
        using var server = GetNewServer(new ServerCreationOptions
        {
            RunInMemory = true,
            CustomSettings = new Dictionary<string, string> { [RavenConfiguration.GetKey(x => x.Backup.BackupHistoryCleanupInterval)] = "1" }
        });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var expiredAt = DateTime.UtcNow.AddDays(-31);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 0, expiredAt, lastFullBackup: expiredAt, trigger: BackupTrigger.OneTime);
        Assert.Equal(1, CountStoredEntries(server));

        await AssertWaitForValueAsync(() => Task.FromResult(CountStoredEntries(server)), 0L, timeout: 120_000, interval: 1000);
    }

    // #14: the history of a database deleted while this node did not delete it (down, or the delete failed) stays forever
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryCleaner_ShouldRemoveTheHistoryOfADatabaseThatNoLongerExists()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });

        var start = DateTime.UtcNow;
        using (server.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (var tx = context.OpenWriteTransaction())
        {
            var entry = CreateHistoryEntry(server, taskId: 1, start, lastFullBackup: start, isFull: true, error: null, taskName: "RavenDB-19358", durationInMs: 0,
                skipped: false, BackupTrigger.Scheduled);
            BackupHistoryStorage.StoreBackupHistoryEntry(context, "RavenDB-19358-no-such-database", taskId: 1, entry);
            BackupHistoryStorage.StoreBackupResultDetails(context, "RavenDB-19358-no-such-database", taskId: 1, entry, new BackupResult());
            tx.Commit();
        }

        Assert.Equal(1, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(start));
        Assert.Equal(0, CountStoredEntries(server));
        Assert.Equal(0, CountStoredDetails(server));
    }

    // #29: the history of a shard that was removed from the database stays forever
    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding)]
    public async Task BackupHistoryCleaner_ShouldRemoveTheHistoryOfARemovedShard()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = Sharding.GetDocumentStore(new Options { Server = server });

        var start = DateTime.UtcNow;
        await StoreHistoryEntryAsync(server, ShardHelper.ToShardName(store.Database, 99), taskId: 1, start, lastFullBackup: start);

        Assert.Equal(1, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(start));
        Assert.Equal(0, CountStoredEntries(server));
    }

    // #29: the retention period set on the database is not covered
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryCleaner_ShouldUseTheRetentionPeriodOfTheDatabase()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var shortRetentionStore = GetDocumentStore(new Options
        {
            Server = server,
            RunInMemory = true,
            ModifyDatabaseRecord = record => record.Settings[RavenConfiguration.GetKey(x => x.Backup.BackupHistoryRetentionPeriod)] = "1"
        });
        using var defaultRetentionStore = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow;
        foreach (var store in new[] { shortRetentionStore, defaultRetentionStore })
            await StoreHistoryEntryAsync(server, store.Database, taskId: 0, start, lastFullBackup: start, trigger: BackupTrigger.OneTime);

        Assert.Equal(1, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(start.AddDays(2)));

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            Assert.Empty(await GetHistoryGroupsAsync(context, shortRetentionStore, [shortRetentionStore.Database], ""));
            Assert.Single(await GetHistoryGroupsAsync(context, defaultRetentionStore, [defaultRetentionStore.Database], ""));
        }
    }

    // #27: the cleanup deletes everything in one transaction
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryCleaner_ShouldDeleteInBatches()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        server.ServerStore.BackupHistoryCleaner.ForTestingPurposesOnly().MaxEntriesToDeletePerCommand = 2;

        var start = DateTime.UtcNow;
        for (var i = 0; i < 5; i++)
            await StoreHistoryEntryAsync(server, store.Database, taskId: 0, start.AddMinutes(i), lastFullBackup: start.AddMinutes(i), trigger: BackupTrigger.OneTime);

        Assert.Equal(5, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(start.AddDays(31)));
        Assert.Equal(0, CountStoredEntries(server));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task DeleteExpiredBackupHistoryCommand_ShouldDeleteOnlyTheGivenEntriesOfEveryDatabaseThatAreStillExpired()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });

        using var firstStore = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        using var secondStore = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        var firstDatabase = firstStore.Database;
        var secondDatabase = secondStore.Database;
        var start = DateTime.UtcNow;
        var cutoffTime = start.AddDays(1);
        foreach (var databaseName in new[] { firstDatabase, secondDatabase })
        {
            await StoreHistoryEntryAsync(server, databaseName, taskId: 1, start, lastFullBackup: start);
            await StoreHistoryEntryAsync(server, databaseName, taskId: 1, start.AddMinutes(1), lastFullBackup: start, isFull: false);
        }

        ExpiredBackupHistoryEntry[] entriesOfBothDatabases =
        [
            new(firstDatabase, TaskId: 1, start.Ticks, cutoffTime),
            new(secondDatabase, TaskId: 1, start.AddMinutes(1).Ticks, cutoffTime)
        ];
        var command = new DeleteExpiredBackupHistoryCommand(entriesOfBothDatabases);
        await server.ServerStore.Engine.TxMerger.Enqueue(command);

        Assert.Equal(2, command.DeletedEntries);
        Assert.Equal(2, CountStoredEntries(server));
        Assert.Equal(2, CountStoredDetails(server));
        Assert.False(HasStoredEntry(server, firstDatabase, start));
        Assert.True(HasStoredEntry(server, firstDatabase, start.AddMinutes(1)));
        Assert.True(HasStoredEntry(server, secondDatabase, start));
        Assert.False(HasStoredEntry(server, secondDatabase, start.AddMinutes(1)));

        var alreadyDeleted = new DeleteExpiredBackupHistoryCommand(entriesOfBothDatabases);
        await server.ServerStore.Engine.TxMerger.Enqueue(alreadyDeleted);

        Assert.Equal(0, alreadyDeleted.DeletedEntries);
        Assert.Equal(2, CountStoredEntries(server));
        Assert.Equal(2, CountStoredDetails(server));

        var seriesStart = start.AddMinutes(2);
        await StoreHistoryEntryAsync(server, firstDatabase, taskId: 1, seriesStart, lastFullBackup: start, isFull: false, durationInMs: 0, skipped: true);

        var collected = new List<ExpiredBackupHistoryEntry>();
        using (server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        using (context.OpenReadTransaction())
            BackupHistoryStorage.CollectExpiredEntries(context, firstDatabase, taskId: 1, cutoffTime, keptFullBackupTicks: null, maxEntriesToDelete: 10, collected);

        Assert.Equal(new[]
        {
            new ExpiredBackupHistoryEntry(firstDatabase, TaskId: 1, start.AddMinutes(1).Ticks, cutoffTime),
            new ExpiredBackupHistoryEntry(firstDatabase, TaskId: 1, seriesStart.Ticks, cutoffTime)
        }, collected);

        await StoreHistoryEntryAsync(server, firstDatabase, taskId: 1, cutoffTime.AddMinutes(1), lastFullBackup: start, isFull: false, durationInMs: 0, skipped: true);
        Assert.Equal(3, CountStoredEntries(server));

        var seriesExtendedAfterCollecting = new DeleteExpiredBackupHistoryCommand(collected);
        await server.ServerStore.Engine.TxMerger.Enqueue(seriesExtendedAfterCollecting);

        Assert.Equal(1, seriesExtendedAfterCollecting.DeletedEntries);
        Assert.Equal(2, CountStoredEntries(server));
        Assert.Equal(1, CountStoredDetails(server));
        Assert.False(HasStoredEntry(server, firstDatabase, start.AddMinutes(1)));
        Assert.True(HasStoredEntry(server, firstDatabase, seriesStart));

        await StoreHistoryEntryAsync(server, secondDatabase, taskId: 1, start.AddMinutes(3), lastFullBackup: start, isFull: false);
        server.ServerStore.BackupHistoryCleaner.ForTestingPurposesOnly().MaxEntriesToDeletePerCommand = 2;

        Assert.Equal(3, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(start.AddDays(32)));
        Assert.Equal(0, CountStoredEntries(server));
        Assert.Equal(0, CountStoredDetails(server));
    }

    private static bool HasStoredEntry(RavenServer server, string databaseName, DateTime createdAt)
    {
        using (server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        using (context.OpenReadTransaction())
            return BackupHistoryStorage.TryFindBackupEntry(context, databaseName, taskId: 1, createdAt.Ticks, out _);
    }

    // #28: a cleanup interval of 0 makes the cleaner run without a pause
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void BackupHistoryCleanupInterval_ShouldBeAtLeastOneMinute()
    {
        var configuration = RavenConfiguration.CreateForTesting("server", ResourceType.Server);
        configuration.SetSetting(RavenConfiguration.GetKey(x => x.Backup.BackupHistoryCleanupInterval), "0");
        configuration.Initialize();

        Assert.Equal(TimeSpan.FromMinutes(1), configuration.Backup.BackupHistoryCleanupInterval.AsTimeSpan);
    }

    // #31: a history retention of 0 days deletes every entry right away, except the newest full backup of each task
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryCleaner_RetentionPeriodShouldBeAtLeastOneDay()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options
        {
            Server = server,
            RunInMemory = true,
            ModifyDatabaseRecord = record => record.Settings[RavenConfiguration.GetKey(x => x.Backup.BackupHistoryRetentionPeriod)] = "0"
        });

        var start = DateTime.UtcNow;
        await StoreHistoryEntryAsync(server, store.Database, taskId: 0, start, lastFullBackup: start, trigger: BackupTrigger.OneTime);

        Assert.Equal(0, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(start.AddHours(1)));
    }

    [RavenTheory(RavenTestCategory.BackupExportImport)]
    [InlineData("not-a-number")]
    [InlineData("999999")]
    public async Task BackupHistoryCleaner_InvalidRetentionPeriodOfOneDatabaseShouldNotStopTheCleanupOfTheOthers(string retentionPeriod)
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var invalidRetentionStore = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        using var defaultRetentionStore = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        await invalidRetentionStore.Maintenance.SendAsync(new PutDatabaseSettingsOperation(invalidRetentionStore.Database, new Dictionary<string, string>
        {
            [RavenConfiguration.GetKey(x => x.Backup.BackupHistoryRetentionPeriod)] = retentionPeriod
        }));

        var start = DateTime.UtcNow;
        foreach (var store in new[] { invalidRetentionStore, defaultRetentionStore })
            await StoreHistoryEntryAsync(server, store.Database, taskId: 0, start, lastFullBackup: start, trigger: BackupTrigger.OneTime);

        Assert.Equal(1, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(start.AddDays(31)));

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
            Assert.Empty(await GetHistoryGroupsAsync(context, defaultRetentionStore, [defaultRetentionStore.Database], ""));
    }

    // #18: a backup that fails to start shows the duration of the previous backup
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_FailedStartShouldNotCarryThePreviousDuration()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore(new Options { RunInMemory = true });
        await StoreUserAsync(store, "users/1");

        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 0 1 1 1");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [Server]);
        var successfulStatus = await Backup.RunBackupAndReturnStatusAsync(Server, result.TaskId, store, isFullBackup: true);
        Assert.True(successfulStatus.DurationInMs > 0);

        await FailBackupStartAsync(Server, store, result.TaskId, isFullBackup: true);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            var backupHistory = await GetBackupHistoryFromEndpointAsync(context, store, new BackupHistoryRequestParameters { DatabaseName = store.Database });
            var failedStart = backupHistory.Groups.Single(group => group.FullBackup.Error != null).FullBackup;

            Assert.True(failedStart.DurationInMs == 0, $"The failed start shows {failedStart.DurationInMs} ms, taken from the previous backup");
        }
    }

    // Coverage: snapshot backups are recorded with their type
    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldStoreSnapshotBackups()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore(new Options { RunInMemory = false });
        await StoreUserAsync(store, "users/1");
        var start = DateTime.UtcNow.AddMinutes(-1);

        var config = Backup.CreateBackupConfiguration(backupPath, backupType: BackupType.Snapshot, fullBackupFrequency: "0 0 1 1 1");
        var result = await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        await Cluster.WaitForRaftIndexToBeAppliedOnClusterNodesAsync(result.TaskId, nodes: [Server]);
        await Backup.RunBackupAsync(Server, result.TaskId, store, isFullBackup: true);
        await StoreUserAsync(store, "users/2");
        await Backup.RunBackupAsync(Server, result.TaskId, store, isFullBackup: false);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            var backupHistory = await GetBackupHistoryFromEndpointAsync(context, store, new BackupHistoryRequestParameters { DatabaseName = store.Database });

            var group = Assert.Single(backupHistory.Groups);
            Assert.Equal(BackupType.Snapshot, group.FullBackup.BackupType);
            Assert.Null(group.FullBackup.Error);

            var incrementalRuns = await GetBackupHistoryFromEndpointAsync(context, store,
                new BackupHistoryRequestParameters { DatabaseName = store.Database, GroupBy = BackupHistoryGroupBy.None, RunType = BackupRunType.Incremental });
            Assert.Equal(BackupType.Snapshot, Assert.Single(incrementalRuns.Runs).BackupType);

            var timeline = await GetTimelineJsonAsync(context, store, [store.Database], GetTimelineQuery(start));
            var bucket = Assert.Single(GetObjects(Assert.Single(GetObjects(timeline, "Rows")), "Buckets"));
            Assert.Equal(1, GetLong(bucket, "SnapshotsCount"));
            Assert.Equal(1, GetLong(GetObject(GetObject(timeline, "Counts"), "ByRunType"), "Snapshot"));
            Assert.Equal(1, GetLong(GetObject(GetObject(timeline, "Counts"), "ByRunType"), "Incremental"));
        }
    }

    private static async Task<BackupHistory> CollectAndAssertBackupHistoryStructureAsync(BackupHistory expectedBackupHistory, RavenServer server, DocumentStore documentStore, BackupHistoryRequestParameters parameters)
    {
        BackupHistory actualBackupHistory = null;

        using (server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        using (context.OpenReadTransaction())
            await WaitForValueAsync(async () =>
                {
                    actualBackupHistory = await GetBackupHistoryFromEndpointAsync(context, documentStore, parameters);
                    return actualBackupHistory.Groups.Count == expectedBackupHistory.Groups.Count;
                },
                expectedVal: true,
                timeout: (int)TimeSpan.FromSeconds(15).TotalMilliseconds,
                interval: (int)TimeSpan.FromSeconds(1).TotalMilliseconds);

        Assert.NotNull(actualBackupHistory);
        actualBackupHistory.Groups.Sort((a, b) => a.FullBackup.CreatedAt.CompareTo(b.FullBackup.CreatedAt));

        Assert.True(actualBackupHistory.Groups.Count == expectedBackupHistory.Groups.Count,
            userMessage: $"Expected backup history groups count is `{expectedBackupHistory.Groups.Count}`, " +
                         $"but got `{actualBackupHistory.Groups.Count}`{Environment.NewLine}{JsonConvert.SerializeObject(actualBackupHistory)}");

        for (int i = 0; i < actualBackupHistory.Groups.Count; i++)
        {
            var actualBackupGroup = actualBackupHistory.Groups[i];
            var expectedBackupGroup = expectedBackupHistory.Groups[i];

            Assert.True(actualBackupGroup.IncrementalBackupsCount == expectedBackupGroup.IncrementalBackupsCount,
                userMessage: $"Expected incremental backups count on backup group with index `{i}` is `{expectedBackupGroup.IncrementalBackupsCount}`, " +
                             $"but got `{actualBackupGroup.IncrementalBackupsCount}`{Environment.NewLine}{JsonConvert.SerializeObject(actualBackupHistory)}");
        }

        return actualBackupHistory;
    }

    private static async Task<BackupHistory> GetBackupHistoryFromEndpointAsync(TransactionOperationContext context, DocumentStore store, BackupHistoryRequestParameters parameters)
    {
        var query = HttpUtility.ParseQueryString(string.Empty);

        if (parameters.TaskId != 0)
            query["taskId"] = parameters.TaskId.ToString();
        if (parameters.FullBackupId != 0)
            query["fullBackupCreatedAt"] = new DateTime(parameters.FullBackupId, DateTimeKind.Utc).ToString("O");
        if (parameters.GroupBy != BackupHistoryGroupBy.FullBackup)
            query["groupBy"] = parameters.GroupBy.ToString();
        if (parameters.RunType.HasValue)
            query["runType"] = parameters.RunType.ToString();

        using var response = await PostToEndpointAsync(store, "history", [parameters.DatabaseName], query.ToString());
        string result = await response.Content.ReadAsStringAsync();

        var bjro = context.Sync.ReadForMemory(result, "BackupHistory");
        bjro.TryGet(nameof(BackupHistory), out BlittableJsonReaderObject backupHistoryBjro);

        return backupHistoryBjro == null ? null : JsonDeserializationServer.BackupHistory(backupHistoryBjro);
    }

    public class BackupHistoryRequestParameters
    {
        public string DatabaseName { get; set; }
        public long TaskId { get; set; }
        public long FullBackupId { get; set; }
        public BackupHistoryGroupBy GroupBy { get; set; }
        public BackupRunType? RunType { get; set; }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldStoreConsecutiveSkippedRunsOfATaskAsOneSeries()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        const string taskName = "Daily backup";
        const string query = "taskId=1&groupBy=None&runType=Incremental&sortBy=Date&descending=false";
        var start = DateTime.UtcNow.Date.AddDays(-1);

        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start, taskName: taskName);
        foreach (var minutes in new[] { 1, 2, 3 })
            await StoreSkippedRunAsync(start.AddMinutes(minutes), start);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var history = await GetHistoryJsonAsync(context, store, [store.Database], query);
            Assert.Equal(-1, GetLong(history, "TotalResults"));
            Assert.Equal(new[] { DescribeSeries(start.AddMinutes(1), "Skipped", "Scheduled", 3, start.AddMinutes(3)) }, GetObjects(history, "Runs").Select(DescribeSeries));
            Assert.Equal(2, CountStoredEntries(server));
            Assert.Equal(1, CountStoredDetails(server));

            await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start.AddMinutes(4), lastFullBackup: start, isFull: false, taskName: taskName);
            await StoreSkippedRunAsync(start.AddMinutes(5), start);

            history = await GetHistoryJsonAsync(context, store, [store.Database], query);
            Assert.Equal(-1, GetLong(history, "TotalResults"));
            Assert.Equal(new[]
            {
                DescribeSeries(start.AddMinutes(1), "Skipped", "Scheduled", 3, start.AddMinutes(3)),
                DescribeSeries(start.AddMinutes(4), "Completed", "Scheduled", skippedCount: null, lastSkippedAt: null),
                DescribeSeries(start.AddMinutes(5), "Skipped", "Scheduled", 1, start.AddMinutes(5))
            }, GetObjects(history, "Runs").Select(DescribeSeries));

            var backupNowFullBackup = start.AddMinutes(4).AddSeconds(30);
            await StoreSkippedRunAsync(start.AddMinutes(6), start);
            await StoreHistoryEntryAsync(server, store.Database, taskId: 1, backupNowFullBackup, lastFullBackup: backupNowFullBackup, taskName: taskName, trigger: BackupTrigger.BackupNow);
            await StoreSkippedRunAsync(start.AddMinutes(7), backupNowFullBackup);
            await StoreSkippedRunAsync(start.AddMinutes(8), backupNowFullBackup, trigger: BackupTrigger.BackupNow);
            await StoreSkippedRunAsync(start.AddMinutes(9), backupNowFullBackup, trigger: BackupTrigger.BackupNow, name: $"{taskName} renamed");

            history = await GetHistoryJsonAsync(context, store, [store.Database], query);
            Assert.Equal(-1, GetLong(history, "TotalResults"));
            Assert.Equal(new[]
            {
                DescribeSeries(start.AddMinutes(1), "Skipped", "Scheduled", 3, start.AddMinutes(3)),
                DescribeSeries(start.AddMinutes(4), "Completed", "Scheduled", skippedCount: null, lastSkippedAt: null),
                DescribeSeries(start.AddMinutes(5), "Skipped", "Scheduled", 2, start.AddMinutes(6)),
                DescribeSeries(start.AddMinutes(7), "Skipped", "Scheduled", 1, start.AddMinutes(7)),
                DescribeSeries(start.AddMinutes(8), "Skipped", "BackupNow", 1, start.AddMinutes(8)),
                DescribeSeries(start.AddMinutes(9), "Skipped", "BackupNow", 1, start.AddMinutes(9))
            }, GetObjects(history, "Runs").Select(DescribeSeries));
            Assert.Equal([taskName, taskName, taskName, taskName, taskName, $"{taskName} renamed"], GetObjects(history, "Runs").Select(run => GetString(run, "TaskName")));
            Assert.Equal(8, CountStoredEntries(server));
            Assert.Equal(3, CountStoredDetails(server));
        }

        Task StoreSkippedRunAsync(DateTime createdAt, DateTime lastFullBackup, BackupTrigger trigger = BackupTrigger.Scheduled, string name = taskName) =>
            StoreHistoryEntryAsync(server, store.Database, taskId: 1, createdAt, lastFullBackup, isFull: false, taskName: name, durationInMs: 0, skipped: true, trigger: trigger);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldNotCountARetriedOrALateSkippedRunTwice()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        const string query = "taskId=1&groupBy=None&runType=Incremental";
        var start = DateTime.UtcNow.Date.AddDays(-1);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            await StoreSkippedRunAsync(start.AddMinutes(1));
            await StoreSkippedRunAsync(start.AddMinutes(1));

            var history = await GetHistoryJsonAsync(context, store, [store.Database], query);
            Assert.Equal(new[] { DescribeSeries(start.AddMinutes(1), "Skipped", "Scheduled", 1, start.AddMinutes(1)) }, GetObjects(history, "Runs").Select(DescribeSeries));
            Assert.Equal(1, CountStoredEntries(server));

            await StoreSkippedRunAsync(start.AddMinutes(2));
            await StoreSkippedRunAsync(start.AddMinutes(2));

            history = await GetHistoryJsonAsync(context, store, [store.Database], query);
            Assert.Equal(new[] { DescribeSeries(start.AddMinutes(1), "Skipped", "Scheduled", 2, start.AddMinutes(2)) }, GetObjects(history, "Runs").Select(DescribeSeries));

            await StoreSkippedRunAsync(start.AddSeconds(90));

            history = await GetHistoryJsonAsync(context, store, [store.Database], query);
            Assert.Equal(new[] { DescribeSeries(start.AddMinutes(1), "Skipped", "Scheduled", 2, start.AddMinutes(2)) }, GetObjects(history, "Runs").Select(DescribeSeries));
            Assert.Equal(1, CountStoredEntries(server));
            Assert.Equal(0, CountStoredDetails(server));
        }

        Task StoreSkippedRunAsync(DateTime createdAt) =>
            StoreHistoryEntryAsync(server, store.Database, taskId: 1, createdAt, lastFullBackup: start, isFull: false, durationInMs: 0, skipped: true);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldCountEverySkippedRunOfASeriesInTheCountsButListTheSeriesOnce()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });
        var nodeTag = server.ServerStore.NodeTag;

        var start = DateTime.UtcNow.Date.AddDays(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start);
        foreach (var minutes in new[] { 1, 2, 3 })
            await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start.AddMinutes(minutes), lastFullBackup: start, isFull: false, durationInMs: 0, skipped: true);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start.AddMinutes(4), lastFullBackup: start, isFull: false);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            foreach (var countTotal in new[] { true, false })
            {
                var history = await GetHistoryJsonAsync(context, store, [store.Database], $"countTotal={countTotal}");
                Assert.Equal(countTotal ? 1 : -1, GetLong(history, "TotalResults"));

                var group = Assert.Single(GetObjects(history, "Groups"));
                Assert.Equal(4, GetLong(group, "IncrementalBackupsCount"));
                Assert.Equal(3, GetLong(GetObject(group, "IncrementalBackupsByStatus"), "Skipped"));
                Assert.Equal(1, GetLong(GetObject(group, "IncrementalBackupsByStatus"), "Completed"));
            }

            var incrementals = await GetHistoryJsonAsync(context, store, [store.Database], "groupBy=None&runType=Incremental");
            Assert.Equal(-1, GetLong(incrementals, "TotalResults"));
            Assert.Equal(2, GetObjects(incrementals, "Runs").Count);

            var counts = GetObject(await GetTimelineJsonAsync(context, store, [store.Database], GetTimelineQuery(start.AddMinutes(-1))), "Counts");
            Assert.Equal(5, GetLong(counts, "Total"));
            Assert.Equal(3, GetLong(GetObject(counts, "ByStatus"), "Skipped"));
            Assert.Equal(2, GetLong(GetObject(counts, "ByStatus"), "Completed"));
            Assert.Equal(4, GetLong(GetObject(counts, "ByRunType"), "Incremental"));
            Assert.Equal(1, GetLong(GetObject(counts, "ByRunType"), "Full"));
            Assert.Equal(5, GetLong(GetObject(counts, "ByTrigger"), "Scheduled"));
            Assert.Equal(5, GetLong(GetObject(counts, "ByNode"), nodeTag));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistory_ShouldReturnASkipSeriesThatStartedBeforeTheRangeAndContinuesIntoIt()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.Date.AddDays(-1);
        foreach (var (taskId, skippedHours) in new[] { (1L, new[] { 1, 2, 3 }), (2L, new[] { 1, 2 }) })
        {
            await StoreHistoryEntryAsync(server, store.Database, taskId, start, lastFullBackup: start);
            foreach (var hours in skippedHours)
                await StoreHistoryEntryAsync(server, store.Database, taskId, start.AddHours(hours), lastFullBackup: start, isFull: false, durationInMs: 0, skipped: true);
        }

        var from = start.AddMinutes(150);
        var range = $"from={Uri.EscapeDataString(from.ToString("O"))}";
        var expectedSeries = DescribeSeries(start.AddHours(1), "Skipped", "Scheduled", 3, start.AddHours(3));

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            foreach (var databases in new[] { new[] { store.Database }, Array.Empty<string>() })
            {
                foreach (var sortBy in new[] { "Date", "TaskName", "Duration", "Database" })
                {
                    foreach (var descending in new[] { true, false })
                    {
                        var query = $"{range}&sortBy={sortBy}&descending={descending}";

                        var runs = await GetHistoryJsonAsync(context, store, databases, $"groupBy=None&{query}");
                        Assert.Equal(-1, GetLong(runs, "TotalResults"));
                        Assert.Equal(new[] { expectedSeries }, GetObjects(runs, "Runs").Select(DescribeSeries));

                        var pageOfRuns = await GetHistoryJsonAsync(context, store, databases, $"groupBy=None&{query}&countTotal=false");
                        Assert.Equal(new[] { expectedSeries }, GetObjects(pageOfRuns, "Runs").Select(DescribeSeries));

                        foreach (var countTotal in new[] { true, false })
                        {
                            var group = Assert.Single(GetObjects(await GetHistoryJsonAsync(context, store, databases, $"groupBy=FullBackup&{query}&countTotal={countTotal}"), "Groups"));
                            Assert.Equal(1, GetLong(group, "TaskId"));
                            Assert.Equal(start, GetDateTime(GetObject(group, "FullBackup"), "CreatedAt"));
                            Assert.Equal(3, GetLong(group, "IncrementalBackupsCount"));
                            Assert.Equal(3, GetLong(GetObject(group, "IncrementalBackupsByStatus"), "Skipped"));
                        }
                    }
                }
            }

            var timeline = await GetTimelineJsonAsync(context, store, [store.Database], $"{GetTimelineQuery(from)}&to={Uri.EscapeDataString(start.AddHours(4).ToString("O"))}");
            var row = Assert.Single(GetRowsWithRuns(timeline));
            Assert.Equal(1, GetLong(row, "TaskId"));

            var bucket = Assert.Single(GetObjects(row, "Buckets"));
            Assert.Equal(from, GetDateTime(bucket, "Start"));
            Assert.Equal(from, GetDateTime(bucket, "FirstRunAt"));
            Assert.Equal(1, GetLong(GetObject(bucket, "ByStatus"), "Skipped"));
            Assert.Equal(3, GetLong(GetObject(timeline, "Counts"), "Total"));
            Assert.Equal(3, GetLong(GetObject(GetObject(timeline, "Counts"), "ByStatus"), "Skipped"));

            await StoreHistoryEntryAsync(server, store.Database, taskId: 2, start.AddHours(4), lastFullBackup: start, isFull: false, taskName: "Weekly backup", durationInMs: 60_000);
            var expectedRun = DescribeSeries(start.AddHours(4), "Completed", "Scheduled", skippedCount: null, lastSkippedAt: null);

            foreach (var databases in new[] { new[] { store.Database }, Array.Empty<string>() })
            {
                foreach (var sortBy in new[] { "Date", "TaskName", "Duration", "Database" })
                {
                    foreach (var descending in new[] { true, false })
                    {
                        var expectedOrder = descending || sortBy == "Database" ? new[] { expectedRun, expectedSeries } : new[] { expectedSeries, expectedRun };
                        var query = $"groupBy=None&{range}&sortBy={sortBy}&descending={descending}";

                        var pagedRuns = new List<string>();
                        foreach (var pageStart in new[] { 0, 1, 2 })
                        {
                            var page = await GetHistoryJsonAsync(context, store, databases, $"{query}&start={pageStart}&pageSize=1");
                            pagedRuns.AddRange(GetObjects(page, "Runs").Select(DescribeSeries));

                            Assert.Equal(-1, GetLong(page, "TotalResults"));
                        }

                        Assert.Equal(expectedOrder, pagedRuns);

                        var completedRuns = await GetHistoryJsonAsync(context, store, databases, $"{query}&status=Completed");
                        Assert.Equal(-1, GetLong(completedRuns, "TotalResults"));
                        Assert.Equal(new[] { expectedRun }, GetObjects(completedRuns, "Runs").Select(DescribeSeries));

                        var skippedRuns = await GetHistoryJsonAsync(context, store, databases, $"{query}&status=Skipped");
                        Assert.Equal(-1, GetLong(skippedRuns, "TotalResults"));
                        Assert.Equal(new[] { expectedSeries }, GetObjects(skippedRuns, "Runs").Select(DescribeSeries));
                    }
                }
            }
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryTimeline_ShouldMarkEveryBucketOfASkipSeriesOnce()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        var start = DateTime.UtcNow.Date.AddDays(-1);
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start, taskName: "Daily backup", durationInMs: 5 * 60_000);
        foreach (var minutes in new[] { 10, 25, 40, 70 })
            await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start.AddMinutes(minutes), lastFullBackup: start, isFull: false, taskName: "Daily backup", durationInMs: 0, skipped: true);
        foreach (var minutes in new[] { 16, 17, 18 })
            await StoreHistoryEntryAsync(server, store.Database, taskId: 2, start.AddMinutes(minutes), lastFullBackup: start, isFull: false, taskName: "Hourly backup", durationInMs: 0, skipped: true);

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var query = $"from={Uri.EscapeDataString(start.ToString("O"))}&to={Uri.EscapeDataString(start.AddMinutes(50).ToString("O"))}&bucketSizeInMs={15 * 60_000}";
            var timeline = await GetTimelineJsonAsync(context, store, [store.Database], query);

            var rows = GetObjects(timeline, "Rows");
            Assert.Equal(new[] { 1L, 2L }, rows.Select(row => GetLong(row, "TaskId")).ToList());

            var dailyBuckets = GetObjects(rows[0], "Buckets");
            var dailyBucketStarts = new[] { start, start.AddMinutes(15), start.AddMinutes(30), start.AddMinutes(45) };
            Assert.Equal(dailyBucketStarts, dailyBuckets.Select(bucket => GetDateTime(bucket, "Start")).ToList());
            Assert.Equal(dailyBucketStarts, dailyBuckets.Select(bucket => GetDateTime(bucket, "FirstRunAt")).ToList());
            Assert.Equal(1, GetLong(GetObject(dailyBuckets[0], "ByStatus"), "Completed"));
            Assert.All(dailyBuckets, bucket => Assert.Equal(1, GetLong(GetObject(bucket, "ByStatus"), "Skipped")));
            Assert.All(dailyBuckets.Skip(1), bucket => Assert.Equal(1, GetObject(bucket, "ByStatus").Count));

            var hourlyBucket = Assert.Single(GetObjects(rows[1], "Buckets"));
            Assert.Equal(start.AddMinutes(15), GetDateTime(hourlyBucket, "Start"));
            Assert.Equal(start.AddMinutes(16), GetDateTime(hourlyBucket, "FirstRunAt"));
            Assert.Equal(1, GetLong(GetObject(hourlyBucket, "ByStatus"), "Skipped"));

            Assert.Equal(8, GetLong(GetObject(timeline, "Counts"), "Total"));
            Assert.Equal(7, GetLong(GetObject(GetObject(timeline, "Counts"), "ByStatus"), "Skipped"));
            Assert.Equal(1, GetLong(GetObject(GetObject(timeline, "Counts"), "ByStatus"), "Completed"));
            Assert.Empty(GetObjects(timeline, "Overlaps"));
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task BackupHistoryCleaner_ShouldKeepASkipSeriesUntilItsLastSkippedRunExpires()
    {
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = true });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = true });

        const string query = "taskId=1&groupBy=None&runType=Incremental";
        var start = DateTime.UtcNow;
        await StoreHistoryEntryAsync(server, store.Database, taskId: 1, start, lastFullBackup: start);
        foreach (var skippedAt in new[] { start.AddHours(1), start.AddDays(5), start.AddDays(10) })
            await StoreHistoryEntryAsync(server, store.Database, taskId: 1, skippedAt, lastFullBackup: start, isFull: false, durationInMs: 0, skipped: true);

        Assert.Equal(2, CountStoredEntries(server));

        using (server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            Assert.Equal(1, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(start.AddDays(31)));
            Assert.Equal(1, CountStoredEntries(server));
            Assert.Equal(new[] { DescribeSeries(start.AddHours(1), "Skipped", "Scheduled", 3, start.AddDays(10)) },
                GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], query), "Runs").Select(DescribeSeries));

            Assert.Equal(0, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(start.AddDays(35)));
            Assert.Equal(1, CountStoredEntries(server));

            Assert.Equal(1, await server.ServerStore.BackupHistoryCleaner.CleanupAsync(start.AddDays(41)));
            Assert.Equal(0, CountStoredEntries(server));
            Assert.Empty(GetObjects(await GetHistoryJsonAsync(context, store, [store.Database], query), "Runs"));
        }
    }

    private static string DescribeSeries(BlittableJsonReaderObject run)
    {
        run.TryGet("SkippedCount", out long? skippedCount);
        DateTime? lastSkippedAt = GetString(run, "LastSkippedAt") == null ? null : GetDateTime(run, "LastSkippedAt");

        return DescribeSeries(GetDateTime(run, "CreatedAt"), GetString(run, "Status"), GetString(run, "Trigger"), skippedCount, lastSkippedAt);
    }

    private static string DescribeSeries(DateTime createdAt, string status, string trigger, long? skippedCount, DateTime? lastSkippedAt) =>
        $"{createdAt:O}/{status}/{trigger}/{skippedCount}/{lastSkippedAt:O}";

    private static async Task<BackupResult> GetBackupResultFromEndpointAsync(JsonOperationContext context, DocumentStore store, string databaseName, long taskId, DateTime createdAt)
    {
        using var response = await GetFromEndpointAsync(store, "result", $"database={databaseName}&taskId={taskId}&createdAt={Uri.EscapeDataString(createdAt.ToString("O"))}");
        string result = await response.Content.ReadAsStringAsync();

        var resultBjro = context.Sync.ReadForMemory(result, "Result");
        resultBjro.TryGet(nameof(BackupResult), out BlittableJsonReaderObject backupResultBjro);

        return backupResultBjro == null ? null : store.Conventions.Serialization.DefaultConverter.FromBlittable<BackupResult>(backupResultBjro);
    }

    private async Task<BackupHistory> RunBackupsAccordingPlan(BackupKind[] backupPlan, RavenServer server, long taskId, DocumentStore store, BackupHistory existingBackupHistory = null)
    {
        BackupGroup backupGroup = null;

        if (existingBackupHistory != null)
            backupGroup = existingBackupHistory.Groups.LastOrDefault(x => x.TaskId == taskId);
        else
            existingBackupHistory = new BackupHistory();

        foreach (var backupKind in backupPlan)
        {
            await Backup.RunBackupAsync(server, taskId, store, isFullBackup: backupKind.Equals(BackupKind.Full));

            switch (backupKind)
            {
                case BackupKind.Full:
                    backupGroup = new BackupGroup
                    {
                        TaskId = taskId,
                        FullBackup = new BackupHistoryEntry { NodeTag = server.ServerStore.NodeTag, BackupKind = BackupKind.Full }
                    };

                    existingBackupHistory.Groups.Add(backupGroup);
                    break;

                case BackupKind.Incremental:
                    if (backupGroup == null)
                    {
                        backupGroup = new BackupGroup { TaskId = taskId };
                        existingBackupHistory.Groups.Add(backupGroup);
                    }
                    backupGroup.IncrementalBackupsCount++;
                    break;
            }
        }

        return existingBackupHistory;
    }

    private RavenServer GetServerThatUnloadsIdleDatabases()
    {
        return GetNewServer(new ServerCreationOptions
        {
            RunInMemory = false,
            CustomSettings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Databases.MaxIdleTime)] = "10",
                [RavenConfiguration.GetKey(x => x.Databases.FrequencyToCheckForIdle)] = "3",
                [RavenConfiguration.GetKey(x => x.Backup.BackupRunnerFrequency)] = "1"
            }
        });
    }

    private async Task<(long TaskId, DateTime? LastFullBackup)> RunFullBackupAndWaitUntilIdleAsync(RavenServer server, DocumentStore store)
    {
        await StoreUserAsync(store, "users/1");

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "0 0 1 1 *", incrementalBackupFrequency: "* * * * *");
        var taskId = await Backup.UpdateConfigAndRunBackupAsync(server, config, store);
        var lastFullBackup = server.ServerStore.DatabaseInfoCache.BackupStatusStorage.GetBackupStatus(store.Database, taskId).LastFullBackup;

        server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().SkipIncreasingLastWorkTimeBasedOnDatabaseSize = true;
        Assert.True(WaitForValue(() => server.ServerStore.IdleDatabases.ContainsKey(store.Database), true, timeout: 90_000, interval: 500),
            "precondition: the database should become idle");

        return (taskId, lastFullBackup);
    }

    private static StrongBox<int> CountDatabaseLoads(RavenServer server, string databaseName)
    {
        var loads = new StrongBox<int>();
        server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().AfterDatabaseCreation = args =>
        {
            if (string.Equals(args.Database?.Name, databaseName, StringComparison.OrdinalIgnoreCase))
                Interlocked.Increment(ref loads.Value);
        };

        return loads;
    }

    private static async Task<BackupHistoryEntry> WaitForIncrementalEntryAsync(RavenServer server, DocumentStore store, long taskId, DateTime since)
    {
        BackupHistoryEntry entry = null;

        await WaitForValueAsync(async () =>
        {
            using (server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            {
                var backupHistory = await GetBackupHistoryFromEndpointAsync(context, store, new BackupHistoryRequestParameters
                {
                    DatabaseName = store.Database,
                    TaskId = taskId,
                    GroupBy = BackupHistoryGroupBy.None,
                    RunType = BackupRunType.Incremental
                });
                entry = backupHistory?.Runs.FirstOrDefault(incremental => (incremental.LastSkippedAt ?? incremental.CreatedAt) >= since);
                return entry != null;
            }
        }, true, timeout: 150_000, interval: 1000);

        return entry;
    }

    private static async Task FailBackupStartAsync(RavenServer server, DocumentStore store, long taskId, bool isFullBackup)
    {
        var database = await server.ServerStore.DatabasesLandlord.TryGetOrCreateResourceStore(store.Database);
        server.ServerStore.ServerBackupRunner.ForTestingPurposesOnly().DatabaseTestingStuffInternals[database.Name] =
            new ServerBackupRunner.TestingStuffInternal { SimulateFailedBackupStart = true };

        Assert.Throws<InvalidOperationException>(() => server.ServerStore.ServerBackupRunner.StartBackupNowTask(database, taskId, isFullBackup, database.Operations.GetNextOperationId()));
    }

    private static async Task RunOneTimeBackupAsync(DocumentStore store, string backupPath)
    {
        var operation = await StartOneTimeBackupAsync(store, backupPath);
        await operation.WaitForCompletionAsync(TimeSpan.FromSeconds(30));
    }

    private static Task<Operation<StartBackupOperationResult>> StartOneTimeBackupAsync(DocumentStore store, string backupPath)
    {
        return store.Maintenance.SendAsync(new BackupOperation(new BackupConfiguration
        {
            BackupType = BackupType.Backup,
            LocalSettings = new LocalSettings { FolderPath = backupPath }
        }));
    }

    private static async Task StoreUserAsync(DocumentStore store, string id)
    {
        using (var session = store.OpenAsyncSession())
        {
            await session.StoreAsync(new User { Name = "RavenDB-19358" }, id);
            await session.SaveChangesAsync();
        }
    }

    private static Task StoreHistoryEntryAsync(RavenServer server, string databaseName, long taskId, DateTime createdAt, DateTime? lastFullBackup, bool isFull = true, string error = null,
        string taskName = "RavenDB-19358", long durationInMs = 0, bool skipped = false, BackupTrigger trigger = BackupTrigger.Scheduled)
    {
        var entry = CreateHistoryEntry(server, taskId, createdAt, lastFullBackup, isFull, error, taskName, durationInMs, skipped, trigger);
        return server.ServerStore.Engine.TxMerger.Enqueue(new UpdateBackupHistoryCommand([new BackupHistoryUpdate(databaseName, taskId, entry, new BackupResult())]));
    }

    private static async Task StoreHistoryEntriesAsync(RavenServer server, string databaseName, IEnumerable<(long TaskId, DateTime CreatedAt)> runs, string taskName, long durationInMs,
        bool isFull = true, DateTime? lastFullBackup = null)
    {
        foreach (var chunk in runs.Chunk(1_000))
        {
            var updates = chunk
                .Select(run => new BackupHistoryUpdate(databaseName, run.TaskId,
                    CreateHistoryEntry(server, run.TaskId, run.CreatedAt, lastFullBackup: lastFullBackup ?? run.CreatedAt, isFull, error: null, taskName, durationInMs,
                        skipped: false, BackupTrigger.Scheduled), Result: null))
                .ToList();

            await server.ServerStore.Engine.TxMerger.Enqueue(new UpdateBackupHistoryCommand(updates));
        }
    }

    private static BackupHistoryEntry CreateHistoryEntry(RavenServer server, long taskId, DateTime createdAt, DateTime? lastFullBackup, bool isFull, string error, string taskName,
        long durationInMs, bool skipped, BackupTrigger trigger)
    {
        var status = new PeriodicBackupStatus
        {
            TaskId = taskId,
            IsFull = isFull,
            BackupType = BackupType.Backup,
            NodeTag = server.ServerStore.NodeTag,
            DurationInMs = durationInMs,
            LastFullBackup = lastFullBackup,
            LastFullBackupInternal = isFull ? createdAt : lastFullBackup,
            LastIncrementalBackupInternal = isFull ? null : createdAt,
            Error = error == null ? null : new Error { Exception = error, At = createdAt }
        };

        return new BackupHistoryEntry(status, taskName, trigger, skipped);
    }

    private static long CountStoredEntries(RavenServer server)
    {
        using (server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            return server.ServerStore.DatabaseInfoCache.BackupHistoryStorage.ForTestingPurposesOnly().BackupHistoryEntriesNumber(context);
    }

    private static long CountStoredDetails(RavenServer server)
    {
        using (server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            return server.ServerStore.DatabaseInfoCache.BackupHistoryStorage.ForTestingPurposesOnly().BackupResultDetailsNumber(context);
    }

    private static Task<HttpResponseMessage> GetFromEndpointAsync(DocumentStore store, string endpoint, string query)
    {
        return store.GetRequestExecutor().HttpClient.GetAsync($"{store.Urls.First()}/periodic-backup/{endpoint}?{query}");
    }

    private static Task<HttpResponseMessage> PostToEndpointAsync(DocumentStore store, string endpoint, string[] databases, string query, string[] overlapDatabases = null) =>
        store.GetRequestExecutor().HttpClient.PostAsync($"{store.Urls.First()}/periodic-backup/{endpoint}?{query}",
            CreateJsonBody(new { Databases = databases?.ToList(), OverlapDatabases = overlapDatabases?.ToList() }));

    private static StringContent CreateJsonBody(object body) =>
        new(JsonConvert.SerializeObject(body), Encoding.UTF8, "application/json");

    private static async Task<BlittableJsonReaderObject> GetHistoryJsonAsync(JsonOperationContext context, DocumentStore store, string[] databases, string query)
    {
        using var response = await PostToEndpointAsync(store, "history", databases, query);
        var body = await response.Content.ReadAsStringAsync();
        Assert.True(response.IsSuccessStatusCode, $"POST history?{query} for [{string.Join(", ", databases)}] returned {(int)response.StatusCode}: {body}");

        var json = context.Sync.ReadForMemory(body, "backup-history");
        return GetObject(json, nameof(BackupHistory));
    }

    private (BackupHistoryTimeline Timeline, long AllocatedBytes) ReadTimeline(string requestedDatabase, string[] databaseNames, BackupHistoryQuery query,
        BackupTimelineBuckets buckets)
    {
        using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        using (context.OpenReadTransaction())
        {
            var databaseRecords = databaseNames.Select(name => Server.ServerStore.Cluster.ReadRawDatabaseRecord(context, name)).ToList();
            try
            {
                var before = GC.GetAllocatedBytesForCurrentThread();
                var timeline = BackupHistoryStorage.GetBackupHistoryTimeline(context, databaseRecords, name => name == requestedDatabase, Server.ServerStore.NodeTag, query,
                    buckets);

                return (timeline, GC.GetAllocatedBytesForCurrentThread() - before);
            }
            finally
            {
                foreach (var databaseRecord in databaseRecords)
                    databaseRecord.Dispose();
            }
        }
    }

    private static (BackupHistory History, int LoadedGroups) ReadHistoryPage(RavenServer server, IEnumerable<string> databaseNames, bool allDatabases, BackupHistoryQuery query)
    {
        using (server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        using (context.OpenReadTransaction())
        {
            var databaseRecords = databaseNames.Select(name => server.ServerStore.Cluster.ReadRawDatabaseRecord(context, name)).ToList();
            try
            {
                var history = BackupHistoryStorage.GetBackupHistory(context, databaseRecords, allDatabases, query);
                var loadedGroups = history.Groups.Count;
                history.SortAndPage(query);

                return (history, loadedGroups);
            }
            finally
            {
                foreach (var databaseRecord in databaseRecords)
                    databaseRecord.Dispose();
            }
        }
    }

    private static async Task<BlittableJsonReaderObject> GetTimelineJsonAsync(JsonOperationContext context, DocumentStore store, string[] databases, string query)
    {
        using var response = await PostToEndpointAsync(store, "history/timeline", databases, query);
        var body = await response.Content.ReadAsStringAsync();
        Assert.True(response.IsSuccessStatusCode, $"POST history/timeline?{query} for [{string.Join(", ", databases)}] returned {(int)response.StatusCode}: {body}");

        var json = context.Sync.ReadForMemory(body, "backup-history-timeline");
        return GetObject(json, nameof(BackupHistoryTimeline));
    }

    private static string GetTimelineQuery(DateTime from) =>
        $"from={Uri.EscapeDataString(from.ToString("O"))}&bucketSizeInMs=3600000";

    private static async Task<List<BlittableJsonReaderObject>> GetHistoryGroupsAsync(JsonOperationContext context, DocumentStore store, string[] databases, string query)
    {
        return GetObjects(await GetHistoryJsonAsync(context, store, databases, query), "Groups");
    }

    private static async Task AssertPagesWithoutTheTotalAsync(JsonOperationContext context, DocumentStore store, string[] databases, string query, string itemsName,
        Func<BlittableJsonReaderObject, string> describe, bool expectTotal, int pageSize = 3)
    {
        var pages = 0;
        var items = 0L;

        for (var start = 0; ; start += pageSize)
        {
            var pageQuery = $"{query}&start={start}&pageSize={pageSize}";
            var counted = await GetHistoryJsonAsync(context, store, databases, pageQuery);
            var notCounted = await GetHistoryJsonAsync(context, store, databases, $"{pageQuery}&countTotal=false");

            var expected = GetObjects(counted, itemsName).Select(describe).ToList();
            Assert.Equal(-1, GetLong(notCounted, "TotalResults"));
            Assert.True(expected.SequenceEqual(GetObjects(notCounted, itemsName).Select(describe)),
                $"{pageQuery} for [{string.Join(", ", databases)}]: expected [{string.Join(", ", expected)}], got [{string.Join(", ", GetObjects(notCounted, itemsName).Select(describe))}]");

            if (expected.Count == 0)
                break;

            pages++;
            items += expected.Count;
        }

        Assert.True(pages >= 3, $"precondition: {query} for [{string.Join(", ", databases)}] should have at least 3 pages, but has {pages}");
        Assert.Equal(expectTotal ? items : -1, GetLong(await GetHistoryJsonAsync(context, store, databases, query), "TotalResults"));
    }

    private delegate bool ShouldAssertLoadedGroups(BackupHistorySortBy sortBy, int start, bool countTotal);

    private static void AssertEveryPageInEverySort(RavenServer server, string[] databaseNames, DateTime? from, DateTime? to, string[] expectedGroups,
        ShouldAssertLoadedGroups shouldAssertLoadedGroups = null)
    {
        Assert.Equal(expectedGroups, ReadHistoryPage(server, databaseNames, allDatabases: false, new BackupHistoryQuery { From = from, To = to }).History.Groups.Select(DescribeGroup));

        foreach (var sortBy in Enum.GetValues<BackupHistorySortBy>())
        {
            foreach (var descending in new[] { true, false })
            {
                foreach (var allDatabases in new[] { false, true })
                {
                    var allGroups = ReadHistoryPage(server, databaseNames, allDatabases, Query(start: 0, pageSize: int.MaxValue, countTotal: true)).History.Groups
                        .Select(DescribeGroup)
                        .ToList();
                    Assert.Equal(expectedGroups.Order(), allGroups.Order());

                    for (var start = 0; start < allGroups.Count; start++)
                    {
                        foreach (var countTotal in new[] { true, false })
                        {
                            var (page, loadedGroups) = ReadHistoryPage(server, databaseNames, allDatabases, Query(start, pageSize: 1, countTotal));
                            Assert.Equal([allGroups[start]], page.Groups.Select(DescribeGroup));
                            Assert.Equal(countTotal ? allGroups.Count : -1, page.TotalResults);

                            if (shouldAssertLoadedGroups?.Invoke(sortBy, start, countTotal) == true)
                            {
                                Assert.True(loadedGroups == start + 1,
                                    $"Sorted by {sortBy} (descending: {descending}, all databases: {allDatabases}, from: {from:O}, to: {to:O}, count total: {countTotal}), " +
                                    $"the page of 1 group at {start} loaded {loadedGroups} groups");
                            }
                        }
                    }

                    BackupHistoryQuery Query(int start, int pageSize, bool countTotal) =>
                        new()
                        {
                            From = from, To = to, GroupBy = BackupHistoryGroupBy.FullBackup, SortBy = sortBy, Descending = descending, Start = start, PageSize = pageSize,
                            CountTotal = countTotal
                        };
                }
            }
        }
    }

    private static string DescribeRun(BlittableJsonReaderObject run) =>
        $"{GetString(run, "DatabaseName")}/{GetLong(run, "TaskId")}/{GetString(run, "BackupKind")}/{GetString(run, "CreatedAt")}";

    private static string DescribeGroup(BlittableJsonReaderObject group) =>
        $"{GetString(group, "DatabaseName")}/{GetLong(group, "TaskId")}/{GetString(GetObject(group, "FullBackup"), "CreatedAt")}/{GetBool(group, "FullBackupInHistory")}/{GetLong(group, "IncrementalBackupsCount")}";

    private static string DescribeGroup(BackupGroup group) =>
        $"{group.DatabaseName}/{group.TaskId}/{group.FullBackup.CreatedAt:O}/{group.FullBackupInHistory}/{group.IncrementalBackupsCount}";

    private static BlittableJsonReaderObject GetObject(BlittableJsonReaderObject json, string name)
    {
        Assert.True(json.TryGet(name, out BlittableJsonReaderObject value) && value != null, $"Missing `{name}` in {json}");
        return value;
    }

    private static List<BlittableJsonReaderObject> GetRowsWithRuns(BlittableJsonReaderObject timeline)
    {
        return GetObjects(timeline, "Rows").Where(row => GetObjects(row, "Buckets").Count > 0).ToList();
    }

    private static List<BlittableJsonReaderObject> GetObjects(BlittableJsonReaderObject json, string name)
    {
        return json.TryGet(name, out BlittableJsonReaderArray array) && array != null
            ? array.Cast<BlittableJsonReaderObject>().ToList()
            : [];
    }

    private static string GetString(BlittableJsonReaderObject json, string name)
    {
        return json.TryGet(name, out string value) ? value : null;
    }

    private static List<string> GetStrings(BlittableJsonReaderObject json, string name)
    {
        Assert.True(json.TryGet(name, out BlittableJsonReaderArray array) && array != null, $"Missing `{name}` in {json}");
        return array.Select(value => value.ToString()).ToList();
    }

    private static List<string> GetOverlapTaskNames(BlittableJsonReaderObject overlap)
    {
        return GetObjects(overlap, "Tasks").Select(task => GetString(task, "TaskName")).ToList();
    }

    private static DateTime GetDateTime(BlittableJsonReaderObject json, string name)
    {
        return DateTime.Parse(GetString(json, name), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
    }

    private static long GetLong(BlittableJsonReaderObject json, string name)
    {
        Assert.True(json.TryGet(name, out long value), $"Missing `{name}` in {json}");
        return value;
    }

    private static bool? GetBool(BlittableJsonReaderObject json, string name)
    {
        return json.TryGet(name, out bool value) ? value : null;
    }
}
