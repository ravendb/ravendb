using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Client.Exceptions.Database;
using Raven.Client.ServerWide.Operations;
using Raven.Client.ServerWide.Operations.Certificates;
using Raven.Client.ServerWide.Operations.Configuration;
using Raven.Server;
using Raven.Server.Config;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Json;
using Raven.Server.ServerWide.Backups;
using Raven.Server.ServerWide.Backups.Upcoming;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Raven.Tests.Core.Utils.Entities;
using Sparrow.Json;
using Tests.Infrastructure;
using Xunit;
using static SlowTests.Server.Documents.PeriodicBackup.BackupHistoryTestHelper;

namespace SlowTests.Server.Documents.PeriodicBackup;

public class UpcomingBackupsTests : ClusterTestBase
{
    private const string OneHourBuckets = "bucketSizeInMs=3600000";

    public UpcomingBackupsTests(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_ShouldReturnTheNextRunsWithTheDurationFromTheHistory()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });

        var firstHour = (DateTime.Now.Hour + 3) % 6;
        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: $"0 {firstHour},{firstHour + 6},{firstHour + 12},{firstHour + 18} * * *",
            name: "every-6-hours");
        var taskId = await Backup.UpdateConfigAndRunBackupAsync(server, config, store);

        var upcomingBackups = await GetUpcomingBackupsAsync(store, [store.Database], string.Empty);

        Assert.InRange(upcomingBackups.Runs.Count, 3, 5);
        Assert.Equal(upcomingBackups.Runs.Count, upcomingBackups.TotalResults);
        Assert.All(upcomingBackups.Runs, run =>
        {
            Assert.Equal(store.Database, run.DatabaseName);
            Assert.Equal(taskId, run.TaskId);
            Assert.Equal("every-6-hours", run.TaskName);
            Assert.Equal(BackupKind.Full, run.BackupKind);
            Assert.Equal(BackupType.Backup, run.BackupType);
            Assert.Equal(server.ServerStore.NodeTag, run.NodeTag);
            Assert.NotNull(run.EstimatedDurationInMs);
            Assert.Equal(1, run.EstimatedFromRunsCount);
            Assert.Equal(UpcomingBackupStatus.OnTime, run.Status);
            Assert.Null(run.Reason);
            Assert.Equal(run.ScheduledStart, run.EstimatedStart);

            var start = run.EstimatedStart.ToLocalTime();
            Assert.Equal((firstHour, 0), (start.Hour % 6, start.Minute));

            Assert.Equal("Local", Assert.Single(run.Destinations));
        });

        var node = Assert.Single(upcomingBackups.Nodes);
        Assert.Equal(server.ServerStore.NodeTag, node.NodeTag);
        Assert.Equal(server.ServerStore.ServerBackupRunner.ConcurrentBackups.MaxNumberOfConcurrentBackups, node.MaxConcurrentBackups);

        await Backup.RunBackupAsync(server, taskId, store);

        await AssertWaitForTrueAsync(async () =>
        {
            var runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
            return runs.Count > 0 && runs.All(run => run.EstimatedFromRunsCount == 2);
        });

        config.TaskId = taskId;
        config.BackupType = BackupType.Snapshot;
        await Backup.UpdateConfigAsync(server, config, store);

        await AssertWaitForTrueAsync(async () =>
        {
            var runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
            return runs.Count > 0 && runs.All(run => run.BackupType == BackupType.Snapshot && run.EstimatedFromRunsCount == 0);
        });
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_ShouldEstimateTheDurationsFromUpToTheLastFiveRunsInTheHistoryAndMoveTheAverageWithEachNewRun()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });

        const string taskName = "Daily backup";
        var now = DateTime.Now;
        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: $"0 {now.AddHours(12).Hour} * * *",
            incrementalBackupFrequency: $"0 {now.AddHours(3).Hour},{now.AddHours(6).Hour} * * *", name: taskName);
        var taskId = await Backup.UpdateConfigAsync(server, config, store);
        await WaitForNextBackupAsync(server, store.Database, taskId);

        var firstFullBackup = DateTime.UtcNow.Date.AddDays(-10);
        long[] fullBackupDurations = [1000, 2000, 3000, 4000, 5000, 6000, 7000];
        for (var day = 0; day < fullBackupDurations.Length; day++)
        {
            await StoreHistoryEntryAsync(server, store.Database, taskId, firstFullBackup.AddDays(day), lastFullBackup: null,
                durationInMs: fullBackupDurations[day], taskName: taskName);
        }

        var lastFullBackup = firstFullBackup.AddDays(fullBackupDurations.Length - 1);
        long[] incrementalBackupDurations = [100, 200, 600];
        for (var hour = 0; hour < incrementalBackupDurations.Length; hour++)
        {
            await StoreHistoryEntryAsync(server, store.Database, taskId, lastFullBackup.AddHours(hour + 1), lastFullBackup, isFull: false,
                durationInMs: incrementalBackupDurations[hour], taskName: taskName);
        }

        await StoreHistoryEntryAsync(server, store.Database, taskId, lastFullBackup.AddDays(1), lastFullBackup: null, error: "failed",
            durationInMs: 999_999, taskName: taskName);
        await StoreHistoryEntryAsync(server, store.Database, taskId, lastFullBackup.AddDays(1).AddHours(1), lastFullBackup, isFull: false,
            durationInMs: 888_888, taskName: taskName, skipped: true);

        var runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
        var fullBackupAverage = fullBackupDurations.TakeLast(5).Sum() / 5;
        AssertEstimatedDurations(runs, BackupKind.Full, fullBackupAverage, expectedRunsCount: 5);
        AssertEstimatedDurations(runs, BackupKind.Incremental, incrementalBackupDurations.Sum() / 3, expectedRunsCount: 3);

        var runner = server.ServerStore.ServerBackupRunner;
        runner.ForTestingPurposesOnly().DatabaseTestingStuffInternals[store.Database] = new ServerBackupRunner.TestingStuffInternal { SimulateFailedBackup = true };
        await Backup.RunBackupAsync(server, taskId, store, isFullBackup: true, opStatus: OperationStatus.Faulted);
        runner.ForTestingPurposesOnly().DatabaseTestingStuffInternals.TryRemove(store.Database, out _);

        runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
        AssertEstimatedDurations(runs, BackupKind.Full, fullBackupAverage, expectedRunsCount: 5);
        AssertEstimatedDurations(runs, BackupKind.Incremental, incrementalBackupDurations.Sum() / 3, expectedRunsCount: 3);

        await Backup.RunBackupAsync(server, taskId, store, isFullBackup: true);
        var backupStatus = await store.Maintenance.SendAsync(new GetPeriodicBackupStatusOperation(taskId));
        Assert.True(backupStatus.Status.DurationInMs.HasValue, "precondition: the full backup should have a duration");

        runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
        AssertEstimatedDurations(runs, BackupKind.Full, fullBackupAverage + (backupStatus.Status.DurationInMs.Value - fullBackupAverage) / 5, expectedRunsCount: 5);
        AssertEstimatedDurations(runs, BackupKind.Incremental, incrementalBackupDurations.Sum() / 3, expectedRunsCount: 3);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_ShouldFilterSortPageAndCountLikeTheHistory()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });
        using var otherStore = GetDocumentStore(new Options { Server = server });

        const string hourlyTaskName = "Hourly backup";
        var incrementalMinute = DateTime.Now.AddMinutes(30).Minute;
        var snapshotFirstHour = (DateTime.Now.Hour + 3) % 6;
        var snapshotFrequency = $"0 {snapshotFirstHour},{snapshotFirstHour + 6},{snapshotFirstHour + 12},{snapshotFirstHour + 18} * * *";
        var hourlyTaskId = await Backup.UpdateConfigAndRunBackupAsync(server,
            Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: $"{incrementalMinute} {DateTime.Now.AddHours(12).Hour} * * *",
                incrementalBackupFrequency: $"{incrementalMinute} * * * *", name: hourlyTaskName), store);
        await Backup.UpdateConfigAndRunBackupAsync(server,
            Backup.CreateBackupConfiguration(backupPath, backupType: BackupType.Snapshot, fullBackupFrequency: snapshotFrequency, name: "Snapshot every 6 hours"), store);
        var otherTaskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: snapshotFrequency, name: "Other backup"), otherStore);
        await WaitForNextBackupAsync(server, otherStore.Database, otherTaskId);

        var incrementalCreatedAt = DateTime.UtcNow.AddDays(-1);
        await StoreHistoryEntryAsync(server, store.Database, hourlyTaskId, incrementalCreatedAt, lastFullBackup: incrementalCreatedAt.AddHours(-1), isFull: false,
            durationInMs: (long)TimeSpan.FromMinutes(61).TotalMilliseconds, taskName: hourlyTaskName);

        var all = await GetUpcomingBackupsAsync(store, [store.Database], "pageSize=1000");
        var snapshotsCount = all.Runs.Count(run => run.BackupType == BackupType.Snapshot);
        var incrementalsCount = all.Runs.Count(run => run.BackupKind == BackupKind.Incremental);
        Assert.InRange(snapshotsCount, 4, 5);
        Assert.InRange(incrementalsCount, 22, 24);
        Assert.Equal(all.TotalResults, all.Runs.Count);
        Assert.Equal(all.Runs.Select(run => run.EstimatedStart).Order(), all.Runs.Select(run => run.EstimatedStart));

        var snapshots = await GetUpcomingBackupsAsync(store, [store.Database], "runType=Snapshot");
        Assert.Equal(snapshotsCount, snapshots.TotalResults);
        Assert.All(snapshots.Runs, run => Assert.Equal((BackupKind.Full, BackupType.Snapshot), (run.BackupKind, run.BackupType)));

        var snapshotsTimeline = await GetUpcomingBackupsTimelineAsync(store, [store.Database], $"{OneHourBuckets}&runType=Snapshot");
        Assert.Equal(all.TotalResults, snapshotsTimeline.Counts.Total);
        Assert.Equal(snapshotsCount, snapshotsTimeline.Counts.ByRunType[nameof(BackupRunType.Snapshot)]);
        Assert.Equal(incrementalsCount, snapshotsTimeline.Counts.ByRunType[nameof(BackupRunType.Incremental)]);

        var byName = await GetUpcomingBackupsAsync(store, [store.Database], "taskName=hourly&pageSize=1000");
        Assert.NotEmpty(byName.Runs);
        Assert.All(byName.Runs, run => Assert.Equal(hourlyTaskName, run.TaskName));

        var byNameTimeline = await GetUpcomingBackupsTimelineAsync(store, [store.Database], $"{OneHourBuckets}&taskName=hourly");
        Assert.Equal(byName.TotalResults, byNameTimeline.Counts.Total);

        var willLikelyWait = await GetUpcomingBackupsAsync(store, [store.Database], "status=WillLikelyWait&pageSize=1000");
        Assert.NotEmpty(willLikelyWait.Runs);
        Assert.All(willLikelyWait.Runs, run => Assert.Equal((hourlyTaskName, UpcomingBackupReason.PreviousBackupStillRunning), (run.TaskName, run.Reason)));

        var willLikelyWaitTimeline = await GetUpcomingBackupsTimelineAsync(store, [store.Database], $"{OneHourBuckets}&status=WillLikelyWait");
        Assert.Equal(willLikelyWait.TotalResults, willLikelyWaitTimeline.Counts.ByStatus[nameof(UpcomingBackupStatus.WillLikelyWait)]);
        Assert.Equal(all.TotalResults - willLikelyWait.TotalResults, willLikelyWaitTimeline.Counts.ByStatus[nameof(UpcomingBackupStatus.OnTime)]);

        var firstPage = await GetUpcomingBackupsAsync(store, [store.Database], "sortBy=TaskName&descending=true&start=0&pageSize=3");
        Assert.Equal(all.TotalResults, firstPage.TotalResults);
        var expectedFirstPage = all.Runs
            .OrderByDescending(run => run.TaskName, StringComparer.OrdinalIgnoreCase)
            .ThenBy(run => run.EstimatedStart)
            .Take(3)
            .Select(run => (run.TaskName, run.EstimatedStart));
        Assert.Equal(expectedFirstPage, firstPage.Runs.Select(run => (run.TaskName, run.EstimatedStart)));

        var byDuration = await GetUpcomingBackupsAsync(store, [store.Database], "sortBy=Duration&descending=true&pageSize=1000");
        var expectedByDuration = all.Runs
            .OrderByDescending(run => run.EstimatedDurationInMs)
            .ThenBy(run => run.EstimatedStart)
            .Select(run => (run.EstimatedDurationInMs, run.EstimatedStart));
        Assert.Equal(expectedByDuration, byDuration.Runs.Select(run => (run.EstimatedDurationInMs, run.EstimatedStart)));

        var allOfBothDatabases = await GetUpcomingBackupsAsync(store, [store.Database, otherStore.Database], "pageSize=1000");
        var byDatabase = await GetUpcomingBackupsAsync(store, [store.Database, otherStore.Database], "sortBy=Database&pageSize=1000");
        var expectedByDatabase = allOfBothDatabases.Runs
            .OrderBy(run => run.DatabaseName, StringComparer.OrdinalIgnoreCase)
            .ThenBy(run => run.EstimatedStart)
            .Select(run => (run.DatabaseName, run.EstimatedStart));
        Assert.Equal(expectedByDatabase, byDatabase.Runs.Select(run => (run.DatabaseName, run.EstimatedStart)));

        var from = DateTime.UtcNow.AddHours(6);
        var fromSixHours = await GetUpcomingBackupsAsync(store, [store.Database], $"from={Uri.EscapeDataString(from.ToString("O"))}&pageSize=1000");
        Assert.NotEmpty(fromSixHours.Runs);
        Assert.All(fromSixHours.Runs, run => Assert.True(run.EstimatedStart >= from, $"The run of '{run.TaskName}' at '{run.EstimatedStart:O}' is before '{from:O}'"));
        var lastRunOfAll = all.Runs.Max(run => run.EstimatedStart);
        Assert.Equal(all.Runs.Where(run => run.EstimatedStart >= from).Select(run => (run.TaskName, run.EstimatedStart, run.Status)),
            fromSixHours.Runs.Where(run => run.EstimatedStart <= lastRunOfAll).Select(run => (run.TaskName, run.EstimatedStart, run.Status)));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_ShouldRefuseABadRequestNameTheDatabasesThatDoNotExistAndLimitThePageSize()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });

        using var past = await PostToEndpointAsync(store, "periodic-backup/upcoming", [], $"to={Uri.EscapeDataString(DateTime.UtcNow.AddMinutes(-1).ToString("O"))}");
        Assert.Equal(HttpStatusCode.BadRequest, past.StatusCode);
        Assert.Contains("'to' must be later than now", await past.Content.ReadAsStringAsync());

        using var tooLong = await PostToEndpointAsync(store, "periodic-backup/upcoming", [], $"to={Uri.EscapeDataString(DateTime.UtcNow.AddDays(8).ToString("O"))}");
        Assert.Equal(HttpStatusCode.BadRequest, tooLong.StatusCode);
        Assert.Contains("'to' can be at most 7 days from now", await tooLong.Content.ReadAsStringAsync());

        using var fromTooLate = await PostToEndpointAsync(store, "periodic-backup/upcoming", [], $"from={Uri.EscapeDataString(DateTime.UtcNow.AddDays(8).ToString("O"))}");
        Assert.Equal(HttpStatusCode.BadRequest, fromTooLate.StatusCode);
        Assert.Contains("'from' can be at most 7 days from now", await fromTooLate.Content.ReadAsStringAsync());

        var from = Uri.EscapeDataString(DateTime.UtcNow.AddHours(3).ToString("O"));
        var to = Uri.EscapeDataString(DateTime.UtcNow.AddHours(2).ToString("O"));
        using var fromAfterTo = await PostToEndpointAsync(store, "periodic-backup/upcoming", [], $"from={from}&to={to}");
        Assert.Equal(HttpStatusCode.BadRequest, fromAfterTo.StatusCode);
        Assert.Contains("'from' must not be later than 'to'", await fromAfterTo.Content.ReadAsStringAsync());

        using var sevenDays = await PostToEndpointAsync(store, "periodic-backup/upcoming", [], $"to={Uri.EscapeDataString(DateTime.UtcNow.AddDays(7).AddMinutes(-1).ToString("O"))}");
        Assert.Equal(HttpStatusCode.OK, sevenDays.StatusCode);

        using var negativeStart = await PostToEndpointAsync(store, "periodic-backup/upcoming", [], "start=-1");
        Assert.Equal(HttpStatusCode.BadRequest, negativeStart.StatusCode);
        Assert.Contains("'start' cannot be negative", await negativeStart.Content.ReadAsStringAsync());

        using var timelineFromAfterToOnTheNodeRoute = await PostToEndpointAsync(store, "admin/periodic-backup/upcoming/timeline/node", [], $"{OneHourBuckets}&from={from}&to={to}");
        Assert.Equal(HttpStatusCode.BadRequest, timelineFromAfterToOnTheNodeRoute.StatusCode);
        Assert.Contains("'to' must not be earlier than 'from'", await timelineFromAfterToOnTheNodeRoute.Content.ReadAsStringAsync());

        var missingDatabase = $"{store.Database}-missing";
        var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "* * * * *", name: "Every minute"), store);
        await WaitForNextBackupAsync(server, store.Database, taskId);

        var upcomingBackups = await GetUpcomingBackupsAsync(store, [missingDatabase, store.Database], string.Empty);
        Assert.NotEmpty(upcomingBackups.Runs);
        Assert.All(upcomingBackups.Runs, run => Assert.Equal(store.Database, run.DatabaseName));
        Assert.Equal([missingDatabase], upcomingBackups.NonExistingDatabases);

        upcomingBackups = await GetUpcomingBackupsAsync(store, [missingDatabase], string.Empty);
        Assert.Empty(upcomingBackups.Runs);
        Assert.Equal([missingDatabase], upcomingBackups.NonExistingDatabases);

        upcomingBackups = await GetUpcomingBackupsAsync(store, [store.Database], string.Empty);
        Assert.Empty(upcomingBackups.NonExistingDatabases);

        upcomingBackups = await GetUpcomingBackupsAsync(store, [store.Database], "shardNumber=0");
        Assert.NotEmpty(upcomingBackups.Runs);
        Assert.All(upcomingBackups.Runs, run => Assert.Null(run.ShardNumber));

        upcomingBackups = await GetUpcomingBackupsAsync(store, [], string.Empty);
        Assert.Empty(upcomingBackups.NonExistingDatabases);

        var timeline = await GetUpcomingBackupsTimelineAsync(store, [missingDatabase, store.Database], OneHourBuckets);
        Assert.Equal(store.Database, Assert.Single(timeline.Rows).DatabaseName);
        Assert.Equal([missingDatabase], timeline.NonExistingDatabases);

        timeline = await GetUpcomingBackupsTimelineAsync(store, [missingDatabase], OneHourBuckets);
        Assert.Empty(timeline.Rows);
        Assert.Equal([missingDatabase], timeline.NonExistingDatabases);

        timeline = await GetUpcomingBackupsTimelineAsync(store, [store.Database], OneHourBuckets);
        Assert.Empty(timeline.NonExistingDatabases);

        var inSixDays = Uri.EscapeDataString(DateTime.UtcNow.AddDays(6).ToString("O"));

        var defaultPage = await GetUpcomingBackupsAsync(store, [store.Database], $"to={inSixDays}");
        Assert.InRange(defaultPage.TotalResults, 8000, 8700);
        Assert.Equal(512, defaultPage.Runs.Count);

        var aboveMaximum = await GetUpcomingBackupsAsync(store, [store.Database], $"to={inSixDays}&pageSize=5000");
        Assert.InRange(aboveMaximum.TotalResults, 8000, 8700);
        Assert.Equal(4096, aboveMaximum.Runs.Count);

        var now = Uri.EscapeDataString(DateTime.UtcNow.ToString("O"));
        var nodeRequest = await PostAndDeserializeAsync(store, "admin/periodic-backup/upcoming/node", [store.Database], $"from={now}&to={inSixDays}&start=0&pageSize=5000", nameof(UpcomingBackups),
            JsonDeserializationServer.UpcomingBackups);
        Assert.Equal(5000, nodeRequest.Runs.Count);
    }

    [RavenTheory(RavenTestCategory.BackupExportImport)]
    [RavenData(DatabaseMode = RavenDatabaseMode.All)]
    public async Task UpcomingBackups_ShouldShowTheRunsOfADisabledTaskOfDisabledDestinationsAndOfADisabledDatabaseAsWontRun(Options options)
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var server = GetNewServer();
        options.Server = server;
        using var store = GetDocumentStore(options);
        using var otherStore = GetDocumentStore(new Options { Server = server });

        var shardNumbers = await GetShardNumbersAsync(store);
        var firstHour = (DateTime.Now.Hour + 3) % 6;
        var everySixHours = $"0 {firstHour},{firstHour + 6},{firstHour + 12},{firstHour + 18} * * *";
        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: everySixHours, name: "Disabled backup");
        var taskId = await UpdateConfigAsync(server, store, options, config);
        await WaitForNextBackupsAsync(server, store, shardNumbers, taskId);
        var otherTaskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: everySixHours, name: "Other backup"), otherStore);
        await WaitForNextBackupAsync(server, otherStore.Database, otherTaskId);

        var runsBeforeDisabling = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
        Assert.NotEmpty(runsBeforeDisabling);
        Assert.All(runsBeforeDisabling, run => Assert.Equal(UpcomingBackupStatus.OnTime, run.Status));
        Assert.NotEmpty((await GetUpcomingBackupsTimelineAsync(store, [store.Database], OneHourBuckets, overlapDatabases: [store.Database, otherStore.Database])).Overlaps);

        var runner = server.ServerStore.ServerBackupRunner;
        var hold = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
        foreach (var shardNumber in shardNumbers)
        {
            runner.ForTestingPurposesOnly().DatabaseTestingStuffInternals[GetBackupDatabaseName(store.Database, shardNumber)] =
                new ServerBackupRunner.TestingStuffInternal { OnBackupTaskRunHoldBackupExecution = hold };
        }

        try
        {
            await store.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: true, taskId));
            foreach (var shardNumber in shardNumbers)
            {
                var databaseName = GetBackupDatabaseName(store.Database, shardNumber);
                Assert.True(await WaitForValueAsync(() => runner.GetDatabaseStateByTaskId(databaseName, taskId).RunningTask != null, true),
                    $"precondition: the backup of '{databaseName}' should be running");
            }

            config.TaskId = taskId;
            config.Disabled = true;
            await UpdateConfigAsync(server, store, options, config);

            List<UpcomingBackupRun> runs = null;
            await AssertWaitForTrueAsync(async () =>
            {
                runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
                var scheduledRuns = runs.Where(run => run.Status != UpcomingBackupStatus.Running).ToList();
                return scheduledRuns.Count > 0 && scheduledRuns.All(run => run.Status == UpcomingBackupStatus.WontRun);
            });

            Assert.Equal(shardNumbers, runs.Select(run => run.ShardNumber).Distinct().Order());
            foreach (var shardRuns in runs.GroupBy(run => run.ShardNumber))
            {
                var runningRun = Assert.Single(shardRuns, run => run.Status == UpcomingBackupStatus.Running);
                var runningStart = runner.GetDatabaseStateByTaskId(GetBackupDatabaseName(store.Database, shardRuns.Key), taskId).RunningStart;
                Assert.Equal(runningStart.StartedAtUtc, runningRun.EstimatedStart);
                AssertWontRunEverySixHours(shardRuns.Where(run => run.Status != UpcomingBackupStatus.Running).ToList(), UpcomingBackupReason.BackupTaskDisabled, firstHour);
            }
        }
        finally
        {
            hold.TrySetResult(null);
        }

        foreach (var shardNumber in shardNumbers)
        {
            var databaseName = GetBackupDatabaseName(store.Database, shardNumber);
            Assert.True(await WaitForValueAsync(() => runner.GetDatabaseStateByTaskId(databaseName, taskId).RunningStart == null, true),
                $"The cancelled backup of '{databaseName}' should finish once it is released");
        }

        await AssertWaitForTrueAsync(async () =>
        {
            var runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
            return runs.Count > 0 && runs.All(run => run.Reason == UpcomingBackupReason.BackupTaskDisabled);
        });
        AssertWontRunEverySixHoursOnEveryShard((await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs, shardNumbers, UpcomingBackupReason.BackupTaskDisabled,
            firstHour);

        var timeline = await GetUpcomingBackupsTimelineAsync(store, [store.Database], OneHourBuckets, overlapDatabases: [store.Database, otherStore.Database]);
        Assert.NotEmpty(timeline.Rows);
        Assert.Empty(timeline.Overlaps);

        config.LocalSettings.Disabled = true;
        await UpdateConfigAsync(server, store, options, config);
        await store.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(taskId, OngoingTaskType.Backup, disable: false));

        await AssertWaitForTrueAsync(async () =>
        {
            var runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
            return runs.Count > 0 && runs.All(run => run.Reason == UpcomingBackupReason.AllDestinationsDisabled);
        });
        AssertWontRunEverySixHoursOnEveryShard((await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs, shardNumbers, UpcomingBackupReason.AllDestinationsDisabled,
            firstHour);

        config.Disabled = false;
        config.LocalSettings.Disabled = false;
        await UpdateConfigAsync(server, store, options, config);
        await WaitForNextBackupsAsync(server, store, shardNumbers, taskId);

        var runsAfterEnabling = (await GetUpcomingBackupsAsync(otherStore, [], "pageSize=1000")).Runs.Where(run => run.DatabaseName == store.Database).ToList();
        Assert.Equal(shardNumbers, runsAfterEnabling.Select(run => run.ShardNumber).Distinct().Order());
        Assert.All(runsAfterEnabling, run => Assert.Equal((UpcomingBackupStatus.OnTime, (UpcomingBackupReason?)null), (run.Status, run.Reason)));

        await store.Maintenance.Server.SendAsync(new ToggleDatabasesStateOperation(store.Database, disable: true));

        await AssertWaitForTrueAsync(async () =>
        {
            var disabledDatabaseRuns = (await GetUpcomingBackupsAsync(otherStore, [], "pageSize=1000")).Runs.Where(run => run.DatabaseName == store.Database).ToList();
            return disabledDatabaseRuns.Count > 0 && disabledDatabaseRuns.All(run => run.Status == UpcomingBackupStatus.WontRun);
        });

        var runsOfAllDatabases = (await GetUpcomingBackupsAsync(otherStore, [], "pageSize=1000")).Runs;
        AssertWontRunEverySixHoursOnEveryShard(runsOfAllDatabases.Where(run => run.DatabaseName == store.Database).ToList(), shardNumbers, UpcomingBackupReason.DatabaseDisabled,
            firstHour);
        Assert.Contains(runsOfAllDatabases, run => run.DatabaseName == otherStore.Database && run.Status == UpcomingBackupStatus.OnTime);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_ShouldShowTheRunsOfADatabaseBeingRestoredAsWontRun()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });
        await Backup.UpdateConfigAndRunBackupAsync(server, Backup.CreateBackupConfiguration(backupPath), store);

        await store.Maintenance.Server.SendAsync(new PutServerWideBackupConfigurationOperation(new ServerWideBackupConfiguration
        {
            FullBackupFrequency = "0 */6 * * *",
            LocalSettings = new LocalSettings { FolderPath = NewDataPath(suffix: "ServerWideBackupFolder") }
        }));

        var restoredDatabase = $"{store.Database}-restored";
        using var restoreHold = new ManualResetEventSlim();
        server.ServerStore.ForTestingPurposesOnly().RestoreDatabaseAfterSavingDatabaseRecord = () => restoreHold.Wait();

        Operation restoreOperation;
        try
        {
            restoreOperation = await store.Maintenance.Server.SendAsync(new RestoreBackupOperation(new RestoreBackupConfiguration
            {
                BackupLocation = Directory.GetDirectories(backupPath).Single(),
                DatabaseName = restoredDatabase
            }));

            List<UpcomingBackupRun> runs = null;
            await AssertWaitForTrueAsync(async () =>
            {
                runs = (await GetUpcomingBackupsAsync(store, [restoredDatabase], string.Empty)).Runs;
                return runs.Count > 0;
            });

            Assert.All(runs, run => Assert.Equal(restoredDatabase, run.DatabaseName));
            AssertWontRunEverySixHours(runs, UpcomingBackupReason.RestoreInProgress);
        }
        finally
        {
            restoreHold.Set();
        }

        await restoreOperation.WaitForCompletionAsync(TimeSpan.FromMinutes(1));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_ShouldShowTheRunsOfADatabaseWhoseTasksAreDisabledByTheMarkerFileAsWontRunWhileLoadedAndWhileIdle()
    {
        using var server = GetNewServer(ServerOptionsThatUnloadIdleDatabases(maxIdleTimeInSec: 10));
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });

        var fullBackupHour = DateTime.Now.AddHours(3).Hour;
        var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"),
            fullBackupFrequency: $"0 0 1 {DateTime.Now.AddMonths(6).Month} *", incrementalBackupFrequency: $"0 {fullBackupHour} * * *"), store);
        await WaitForNextBackupAsync(server, store.Database, taskId);
        Assert.Equal(UpcomingBackupStatus.OnTime, Assert.Single((await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs).Status);

        var database = await Databases.GetDocumentDatabaseInstanceFor(server, store);
        var markerPath = database.Configuration.Core.DataDirectory.Combine("disable.tasks.marker").FullPath;
        await File.WriteAllTextAsync(markerPath, string.Empty);
        Assert.True(server.ServerStore.DatabasesLandlord.UnloadDirectly(store.Database), "precondition: unload database");

        AssertWontRunByTheMarkerFileAt(fullBackupHour, (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs);

        database = await Databases.GetDocumentDatabaseInstanceFor(server, store);
        Assert.True(database.DisableOngoingTasks, "precondition: disable.tasks.marker should disable ongoing tasks");

        AssertWontRunByTheMarkerFileAt(fullBackupHour, (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs);

        const string loadError = "RavenDB-28100 database load failure";
        using var loadHold = new ManualResetEventSlim();
        server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().OnBeforeDocumentDatabaseInitialization = loadingDatabase =>
        {
            if (loadingDatabase.Name != store.Database)
                return;

            loadHold.Wait();
            throw new InvalidOperationException(loadError);
        };

        try
        {
            Assert.True(server.ServerStore.DatabasesLandlord.UnloadDirectly(store.Database), "precondition: unload database");
            var loadTask = Databases.GetDocumentDatabaseInstanceFor(server, store);
            Assert.False(loadTask.IsCompleted, "precondition: the database should still be loading");

            AssertWontRunByTheMarkerFileAt(fullBackupHour, (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs);

            loadHold.Set();
            var loadFailure = await Assert.ThrowsAsync<DatabaseLoadFailureException>(() => loadTask);
            Assert.Contains(loadError, loadFailure.InnerException.Message);

            AssertWontRunByTheMarkerFileAt(fullBackupHour, (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs);
        }
        finally
        {
            loadHold.Set();
            server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().OnBeforeDocumentDatabaseInitialization = null;
        }

        await Databases.GetDocumentDatabaseInstanceFor(server, store);

        File.Delete(markerPath);
        Assert.True(server.ServerStore.DatabasesLandlord.UnloadDirectly(store.Database), "precondition: unload database");

        Assert.Equal(UpcomingBackupStatus.OnTime, Assert.Single((await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs).Status);

        await File.WriteAllTextAsync(markerPath, string.Empty);
        database = await Databases.GetDocumentDatabaseInstanceFor(server, store);
        Assert.True(database.DisableOngoingTasks, "precondition: disable.tasks.marker should disable ongoing tasks");

        await WaitUntilIdleAsync(server, store);

        AssertWontRunByTheMarkerFileAt(fullBackupHour, (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs);
        Assert.True(server.ServerStore.IdleDatabases.ContainsKey(store.Database), "The database should still be idle");

        await store.Maintenance.Server.SendAsync(new PutServerWideBackupConfigurationOperation(new ServerWideBackupConfiguration
        {
            FullBackupFrequency = $"0 {fullBackupHour} * * *",
            LocalSettings = new LocalSettings { FolderPath = NewDataPath(suffix: "ServerWideBackupFolder") }
        }));
        var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
        var serverWideTaskId = Assert.Single(record.PeriodicBackups, backup => backup.TaskId != taskId).TaskId;
        await WaitForNextBackupAsync(server, store.Database, serverWideTaskId);

        await AssertBothTasksWontRunWhileIdleAsync();

        File.Delete(markerPath);

        await AssertBothTasksWontRunWhileIdleAsync();
        return;

        async Task AssertBothTasksWontRunWhileIdleAsync()
        {
            var runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
            Assert.Equal(2, runs.Count);
            AssertWontRunByTheMarkerFileAt(fullBackupHour, runs.Where(run => run.TaskId == taskId).ToList());
            AssertWontRunByTheMarkerFileAt(fullBackupHour, runs.Where(run => run.TaskId == serverWideTaskId).ToList());
            Assert.True(server.ServerStore.IdleDatabases.ContainsKey(store.Database), "The database should still be idle");
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Sharding)]
    public async Task UpcomingBackups_ShouldReturnTheRunsOfEveryShardAndShowAsWontRunOnlyTheShardWithTheMarkerFileInItsOwnDataDir()
    {
        var dataDirectory = NewDataPath();
        using var server = GetNewServer(new ServerCreationOptions { RunInMemory = false });
        using var store = Sharding.GetDocumentStore(new Options
        {
            Server = server,
            RunInMemory = false,
            ModifyDatabaseRecord = record => record.Settings[RavenConfiguration.GetKey(x => x.Core.DataDirectory)] = dataDirectory
        });

        var shardNumbers = await GetShardNumbersAsync(store);
        var fullBackupHour = DateTime.Now.AddHours(3).Hour;
        var taskId = await Sharding.Backup.UpdateConfigAsync(server,
            Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: $"0 {fullBackupHour} * * *"), store);
        await WaitForNextBackupsAsync(server, store, shardNumbers, taskId);
        var operation = await store.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: true, taskId));
        await operation.WaitForCompletionAsync(TimeSpan.FromSeconds(60));

        var runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
        Assert.Equal(shardNumbers, runs.Select(run => run.ShardNumber).Distinct().Order());
        Assert.All(runs, run =>
        {
            Assert.Equal(store.Database, run.DatabaseName);
            Assert.NotNull(run.EstimatedDurationInMs);
        });

        var oneShard = (await GetUpcomingBackupsAsync(store, [store.Database], $"shardNumber={shardNumbers[0]}")).Runs;
        Assert.Equal(shardNumbers[0], Assert.Single(oneShard).ShardNumber);

        var markedShardNumber = shardNumbers[0];
        var markedShardName = GetBackupDatabaseName(store.Database, markedShardNumber);
        var markedShard = await Databases.GetDocumentDatabaseInstanceFor(server, store, markedShardName);
        await File.WriteAllTextAsync(markedShard.Configuration.Core.DataDirectory.Combine("disable.tasks.marker").FullPath, string.Empty);
        Assert.True(server.ServerStore.DatabasesLandlord.UnloadDirectly(markedShardName), "precondition: unload the shard");

        runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;

        AssertWontRunByTheMarkerFileAt(fullBackupHour, runs.Where(run => run.ShardNumber == markedShardNumber).ToList());
        var otherShardsRuns = runs.Where(run => run.ShardNumber != markedShardNumber).ToList();
        Assert.Equal(shardNumbers.Skip(1), otherShardsRuns.Select(run => run.ShardNumber).Distinct().Order());
        Assert.All(otherShardsRuns, run => Assert.Equal((UpcomingBackupStatus.OnTime, (UpcomingBackupReason?)null), (run.Status, run.Reason)));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_ShouldShowARunningBackupNowButNotARunningOneTimeBackupAndDelayTheRunsBehindBoth()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var server = GetNewServer(new ServerCreationOptions
        {
            CustomSettings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Backup.MaxNumberOfConcurrentBackups)] = "1",
                [RavenConfiguration.GetKey(x => x.Backup.BackupRunnerFrequency)] = "3600"
            }
        });
        using var runningStore = GetDocumentStore(new Options { Server = server });
        using var waitingStore = GetDocumentStore(new Options { Server = server });

        var waitingTaskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "*/30 * * * *", name: "Waiting backup"),
            waitingStore);
        await WaitForNextBackupAsync(server, waitingStore.Database, waitingTaskId);

        var runner = server.ServerStore.ServerBackupRunner;
        Operation<StartBackupOperationResult> oneTimeBackup = null;
        await Backup.HoldBackupExecutionIfNeededAndInvoke(runningStore.Database, runner.ForTestingPurposesOnly(), async () =>
        {
            oneTimeBackup = await runningStore.Maintenance.SendAsync(new BackupOperation(new BackupConfiguration
            {
                BackupType = BackupType.Backup,
                LocalSettings = new LocalSettings { FolderPath = backupPath }
            }));
            Assert.True(await WaitForValueAsync(() => runner.ConcurrentBackups.GetRunningBackupsPerDatabase().ContainsKey(runningStore.Database), true),
                "precondition: the one-time backup should hold a concurrent backups place");

            Assert.Empty((await GetUpcomingBackupsAsync(runningStore, [runningStore.Database], string.Empty)).Runs);
            Assert.DoesNotContain((await GetUpcomingBackupsAsync(waitingStore, [], "pageSize=1000")).Runs, run => run.DatabaseName == runningStore.Database);

            var waitingRun = (await GetUpcomingBackupsAsync(waitingStore, [waitingStore.Database], string.Empty)).Runs.First();
            Assert.Equal((UpcomingBackupStatus.WillLikelyWait, (UpcomingBackupReason?)UpcomingBackupReason.ConcurrentBackupsLimit), (waitingRun.Status, waitingRun.Reason));
        }, tcs: new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously));

        await oneTimeBackup.WaitForCompletionAsync(TimeSpan.FromMinutes(1));
        Assert.False(await WaitForValueAsync(() => runner.ConcurrentBackups.GetRunningBackupsPerDatabase().ContainsKey(runningStore.Database), false),
            "precondition: the one-time backup should give back its place");

        const string runningTaskName = "Running backup";
        var runningTaskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(backupPath,
            fullBackupFrequency: $"0 0 1 {DateTime.Now.AddMonths(6).Month} *", name: runningTaskName), runningStore);
        await StoreHistoryEntryAsync(server, runningStore.Database, runningTaskId, DateTime.UtcNow.AddDays(-1), lastFullBackup: null,
            durationInMs: (long)TimeSpan.FromHours(3).TotalMilliseconds, taskName: runningTaskName);

        await Backup.HoldBackupExecutionIfNeededAndInvoke(runningStore.Database, runner.ForTestingPurposesOnly(), async () =>
        {
            await runningStore.Maintenance.SendAsync(new StartBackupOperation(isFullBackup: false, runningTaskId));
            Assert.True(await WaitForValueAsync(() => runner.GetDatabaseStateByTaskId(runningStore.Database, runningTaskId).RunningTask != null, true),
                "precondition: the backup should be running");

            var waitingRun = (await GetUpcomingBackupsAsync(waitingStore, [waitingStore.Database], string.Empty)).Runs.First();
            Assert.Equal((UpcomingBackupStatus.WillLikelyWait, (UpcomingBackupReason?)UpcomingBackupReason.ConcurrentBackupsLimit), (waitingRun.Status, waitingRun.Reason));

            var runningRun = Assert.Single((await GetUpcomingBackupsAsync(runningStore, [runningStore.Database], string.Empty)).Runs);
            Assert.Equal(UpcomingBackupStatus.Running, runningRun.Status);
            Assert.Equal(runner.GetDatabaseStateByTaskId(runningStore.Database, runningTaskId).RunningStart.StartedAtUtc, runningRun.EstimatedStart);
            Assert.Equal(BackupKind.Full, runningRun.BackupKind);
            Assert.Equal((long)TimeSpan.FromHours(3).TotalMilliseconds, runningRun.EstimatedDurationInMs);
            Assert.Equal(1, runningRun.EstimatedFromRunsCount);
        }, tcs: new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously));

        Assert.True(await WaitForValueAsync(() => runner.GetDatabaseStateByTaskId(runningStore.Database, runningTaskId).RunningStart == null, true),
            "The backup should finish once it is released");
        var runAfterFinish = (await GetUpcomingBackupsAsync(waitingStore, [waitingStore.Database], string.Empty)).Runs.First();
        Assert.Null(runAfterFinish.Reason);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_ShouldShowARunningScheduledBackupAtItsScheduledTimeAndAsDelayedOnceTheUserDelaysIt()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });
        var runner = server.ServerStore.ServerBackupRunner;

        await Backup.HoldBackupExecutionIfNeededAndInvoke(store.Database, runner.ForTestingPurposesOnly(), async () =>
        {
            var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "* * * * *", name: "Every minute"), store);

            DatabaseBackupState state = null;
            Assert.True(await WaitForValueAsync(() =>
                {
                    state = runner.GetDatabaseStateByTaskId(store.Database, taskId);
                    return state?.RunningTask != null;
                }, true, timeout: 90_000, interval: 100),
                "precondition: the scheduled backup should be running");
            var runningStart = state.RunningStart;

            var runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;

            var runningRun = Assert.Single(runs, run => run.Status == UpcomingBackupStatus.Running);
            Assert.Equal(("Every minute", runningStart.StartedAtUtc, runningStart.BackupTimeUtc), (runningRun.TaskName, runningRun.EstimatedStart, runningRun.ScheduledStart));
            Assert.True(runningRun.ScheduledStart <= runningRun.EstimatedStart,
                $"The scheduled start '{runningRun.ScheduledStart:O}' is after the start '{runningRun.EstimatedStart:O}'");
            Assert.Equal(0, runningRun.EstimatedFromRunsCount);

            var taskInfo = await Backup.WaitForOnGoingBackupNotNullAsync(store, taskId);

            await store.Maintenance.SendAsync(new DelayBackupOperation(taskInfo.OnGoingBackup.RunningBackupTaskId, TimeSpan.FromHours(3)));

            Assert.True(await WaitForValueAsync(() =>
                {
                    state = runner.GetDatabaseStateByTaskId(store.Database, taskId);
                    return state.RunningStart == null && state.NextBackup != null && state.NextBackup.DateTime == state.BackupStatus?.DelayUntil;
                }, true),
                "precondition: the delayed backup should be cancelled and scheduled at its delay");
            var delayUntil = state.BackupStatus.DelayUntil.Value;
            var originalBackupTime = state.NextBackup.OriginalBackupTime;
            Assert.NotNull(originalBackupTime);

            runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;

            var delayedRun = runs[0];
            Assert.Equal(delayUntil, delayedRun.EstimatedStart);
            Assert.Equal(originalBackupTime.Value, delayedRun.ScheduledStart);
            Assert.Equal((UpcomingBackupStatus.Delayed, (UpcomingBackupReason?)UpcomingBackupReason.DelayedByUser), (delayedRun.Status, delayedRun.Reason));
            Assert.All(runs.Skip(1), run => Assert.Equal((UpcomingBackupStatus.OnTime, (UpcomingBackupReason?)null), (run.Status, run.Reason)));
        }, tcs: new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_ShouldShowABackupWhoseTypeChangedAsFullAlsoWhileItsDatabaseIsStillLoading()
    {
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
        var runner = server.ServerStore.ServerBackupRunner;
        var landlord = server.ServerStore.DatabasesLandlord;

        var result = await store.Maintenance.Server.SendAsync(new PutServerWideBackupConfigurationOperation(new ServerWideBackupConfiguration
        {
            FullBackupFrequency = $"0 0 1 {DateTime.Now.AddMonths(6).Month} *",
            IncrementalBackupFrequency = "* * * * *",
            LocalSettings = new LocalSettings { FolderPath = NewDataPath(suffix: "BackupFolder") }
        }));
        var config = await store.Maintenance.Server.SendAsync(new GetServerWideBackupConfigurationOperation(result.Name));
        var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
        var taskId = Assert.Single(record.PeriodicBackups).TaskId;
        await Backup.RunBackupAsync(server, taskId, store);

        using var runnerHold = new ManualResetEventSlim();
        using var loadHold = new ManualResetEventSlim();
        runner.ForTestingPurposesOnly().BeforeRunnerPass = () => runnerHold.Wait();
        landlord.ForTestingPurposesOnly().OnBeforeDocumentDatabaseInitialization = loadingDatabase =>
        {
            if (loadingDatabase.Name == store.Database)
                loadHold.Wait();
        };

        try
        {
            config.BackupType = BackupType.Snapshot;
            await store.Maintenance.Server.SendAsync(new PutServerWideBackupConfigurationOperation(config));
            Assert.True(await WaitForValueAsync(() => runner.GetDatabaseStateByTaskId(store.Database, taskId).Configuration.BackupType == BackupType.Snapshot, true),
                "precondition: the runner should know the new backup type");

            Assert.True(await WaitForValueAsync(() => landlord.UnloadDirectly(store.Database), true), "precondition: unload database");
            runnerHold.Set();

            Assert.True(await WaitForValueAsync(() =>
                {
                    var state = runner.GetDatabaseStateByTaskId(store.Database, taskId);
                    return state.RunningStart != null && state.RunningTask == null;
                }, true, timeout: 90_000, interval: 100),
                "precondition: the backup should wait for its database to load");

            var runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
            Assert.Equal((UpcomingBackupStatus.Running, BackupKind.Full, BackupType.Snapshot), (runs[0].Status, runs[0].BackupKind, runs[0].BackupType));
            Assert.All(runs.Skip(1), run => Assert.Equal(BackupKind.Incremental, run.BackupKind));
        }
        finally
        {
            runnerHold.Set();
            loadHold.Set();
            runner.ForTestingPurposesOnly().BeforeRunnerPass = null;
            landlord.ForTestingPurposesOnly().OnBeforeDocumentDatabaseInitialization = null;
        }

        Assert.True(await WaitForValueAsync(() =>
            {
                var status = runner.GetDatabaseStateByTaskId(store.Database, taskId).BackupStatus;
                return status.BackupType == BackupType.Snapshot && status.LastFullBackup != null;
            }, true),
            "The backup should run as a full once its database is loaded");
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    public async Task UpcomingBackups_ShouldShowABackupAsDelayedByTheUserAlsoWhenTheClusterHasNoLeader()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        var (nodes, leader) = await CreateRaftCluster(3);
        using var store = GetDocumentStore(new Options
        {
            Server = leader,
            ReplicationFactor = 3,
            ModifyDocumentStore = documentStore => documentStore.Conventions.DisableTopologyUpdates = true
        });
        var runner = leader.ServerStore.ServerBackupRunner;
        var taskId = await Backup.UpdateConfigAndRunBackupAsync(leader, Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "* * * * *",
            mentorNode: leader.ServerStore.NodeTag, pinToMentorNode: true, name: "Every minute"), store);

        await Backup.HoldBackupExecutionIfNeededAndInvoke(store.Database, runner.ForTestingPurposesOnly(), async () =>
        {
            Assert.True(await WaitForValueAsync(() => runner.GetDatabaseStateByTaskId(store.Database, taskId)?.RunningTask != null, true, timeout: 90_000, interval: 100),
                "precondition: the scheduled backup should be running");
            var operationId = runner.GetDatabaseStateByTaskId(store.Database, taskId).RunningTask.Id;

            foreach (var node in nodes.Where(node => node != leader))
                await DisposeServerAndWaitForFinishOfDisposalAsync(node);

            await store.Maintenance.SendAsync(new DelayBackupOperation(operationId, TimeSpan.FromHours(3)));

            DatabaseBackupState state = null;
            Assert.True(await WaitForValueAsync(() =>
                {
                    state = runner.GetDatabaseStateByTaskId(store.Database, taskId);
                    return state.RunningStart == null && state.NextBackup != null && state.NextBackup.DateTime == state.BackupStatus?.DelayUntil;
                }, true),
                "precondition: the delayed backup should be cancelled and scheduled at its delay");

            var delayedRun = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs[0];
            Assert.Equal(state.BackupStatus.DelayUntil.Value, delayedRun.EstimatedStart);
            Assert.Equal(state.NextBackup.OriginalBackupTime.Value, delayedRun.ScheduledStart);
            Assert.Equal((UpcomingBackupStatus.Delayed, (UpcomingBackupReason?)UpcomingBackupReason.DelayedByUser), (delayedRun.Status, delayedRun.Reason));
        }, tcs: new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously));
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    public async Task UpcomingBackups_ShouldShowARunningBackupOfAMovedTaskOnTheNodeThatRunsItAndItsNextRunsOnlyOnItsResponsibleNode()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        var (nodes, leader) = await CreateRaftCluster(2);
        using var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 2 });
        var runningNode = nodes[0];
        var otherNode = nodes[1];

        var firstHour = (DateTime.Now.Hour + 3) % 6;
        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: $"0 {firstHour},{firstHour + 6},{firstHour + 12},{firstHour + 18} * * *",
            mentorNode: runningNode.ServerStore.NodeTag, pinToMentorNode: true, name: "Moved backup");
        var taskId = await Backup.UpdateConfigAsync(runningNode, config, store);
        await WaitForNextBackupAsync(runningNode, store.Database, taskId);

        var runner = runningNode.ServerStore.ServerBackupRunner;
        await Backup.HoldBackupExecutionIfNeededAndInvoke(store.Database, runner.ForTestingPurposesOnly(), async () =>
        {
            await Backup.RunBackupAsync(runningNode, taskId, store, opStatus: OperationStatus.InProgress);
            Assert.True(await WaitForValueAsync(() => runner.GetDatabaseStateByTaskId(store.Database, taskId).RunningTask != null, true),
                "precondition: the backup should be running");

            config.TaskId = taskId;
            config.MentorNode = otherNode.ServerStore.NodeTag;
            await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
            Assert.Equal(otherNode.ServerStore.NodeTag,
                Backup.WaitForResponsibleNodeUpdate(runningNode.ServerStore, store.Database, taskId, differentThan: runningNode.ServerStore.NodeTag));
            await WaitForNextBackupAsync(otherNode, store.Database, taskId);
            Assert.True(await WaitForValueAsync(() => runner.GetDatabaseStateByTaskId(store.Database, taskId).Stale.IsRaised(), true),
                "precondition: the moved task should be stale on the node that runs its backup");

            var runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;

            var runningRun = Assert.Single(runs, run => run.Status == UpcomingBackupStatus.Running);
            Assert.Equal((runningNode.ServerStore.NodeTag, taskId, runner.GetDatabaseStateByTaskId(store.Database, taskId).RunningStart.StartedAtUtc),
                (runningRun.NodeTag, runningRun.TaskId, runningRun.EstimatedStart));
            var scheduledRuns = runs.Where(run => run.Status != UpcomingBackupStatus.Running).ToList();
            Assert.NotEmpty(scheduledRuns);
            Assert.All(scheduledRuns, run => Assert.Equal((otherNode.ServerStore.NodeTag, UpcomingBackupStatus.OnTime), (run.NodeTag, run.Status)));
        }, tcs: new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously));

        Assert.True(await WaitForValueAsync(() => runner.GetDatabaseStateByTaskId(store.Database, taskId).RunningStart == null, true),
            "The backup should finish once it is released");

        await store.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(taskId, OngoingTaskType.Backup, disable: true));
        foreach (var node in nodes)
        {
            Assert.True(await WaitForValueAsync(() => node.ServerStore.ServerBackupRunner.GetDatabaseStateByTaskId(store.Database, taskId)?.Configuration.Disabled, true),
                $"precondition: node '{node.ServerStore.NodeTag}' should track the disabled task");
        }

        var disabledTask = await GetUpcomingBackupsAsync(store, [store.Database], string.Empty);
        Assert.Equal(nodes.Select(node => node.ServerStore.NodeTag).Order(), disabledTask.Nodes.Select(node => node.NodeTag));
        Assert.Empty(disabledTask.UnreachableNodes);
        AssertWontRunEverySixHours(disabledTask.Runs, UpcomingBackupReason.BackupTaskDisabled, firstHour);
        Assert.All(disabledTask.Runs, run => Assert.Equal(otherNode.ServerStore.NodeTag, run.NodeTag));
    }

    [RavenTheory(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    [InlineData(BackupKind.Full)]
    [InlineData(BackupKind.Incremental)]
    public async Task UpcomingBackups_ShouldEstimateTheDurationOfATaskMovedToAnotherNodeFromItsLastRunOnTheFormerNode(BackupKind lastRunKind)
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        var (nodes, leader) = await CreateRaftCluster(2);
        using var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 2 });
        var formerNode = nodes[0];
        var newNode = nodes[1];

        var firstHour = (DateTime.Now.Hour + 3) % 6;
        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: $"0 {firstHour},{firstHour + 6},{firstHour + 12},{firstHour + 18} * * *",
            incrementalBackupFrequency: $"30 {firstHour},{firstHour + 6},{firstHour + 12},{firstHour + 18} * * *",
            mentorNode: formerNode.ServerStore.NodeTag, pinToMentorNode: true, name: "Moved backup");
        var taskId = await Backup.UpdateConfigAndRunBackupAsync(formerNode, config, store);
        if (lastRunKind == BackupKind.Incremental)
        {
            using (var session = store.OpenAsyncSession())
            {
                session.Advanced.WaitForReplicationAfterSaveChanges();
                await session.StoreAsync(new User { Name = "Efrat" }, "users/1");
                await session.SaveChangesAsync();
            }

            await Backup.RunBackupAsync(formerNode, taskId, store, isFullBackup: false);
        }

        long? lastDurationInMs;
        using (formerNode.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (context.OpenReadTransaction())
            lastDurationInMs = BackupUtils.GetBackupStatusFromCluster(context, store.Database, taskId).DurationInMs;
        Assert.NotNull(lastDurationInMs);

        config.TaskId = taskId;
        config.MentorNode = newNode.ServerStore.NodeTag;
        await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config));
        Assert.Equal(newNode.ServerStore.NodeTag,
            Backup.WaitForResponsibleNodeUpdate(formerNode.ServerStore, store.Database, taskId, differentThan: formerNode.ServerStore.NodeTag));
        await WaitForNextBackupAsync(newNode, store.Database, taskId);

        var runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;

        Assert.All(runs, run => Assert.Equal(newNode.ServerStore.NodeTag, run.NodeTag));
        AssertEstimatedDurations(runs, lastRunKind, lastDurationInMs, expectedRunsCount: 1);
        AssertEstimatedDurations(runs, lastRunKind == BackupKind.Full ? BackupKind.Incremental : BackupKind.Full, expectedDurationInMs: null, expectedRunsCount: 0);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_ShouldNotEstimateFromAFailedOrASkippedBackupOrFromTheTypeBeforeAServerWideChange()
    {
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });
        using (var session = store.OpenAsyncSession())
        {
            await session.StoreAsync(new User { Name = "Efrat" }, "users/1");
            await session.SaveChangesAsync();
        }

        var testingStuff = server.ServerStore.ServerBackupRunner.ForTestingPurposesOnly().DatabaseTestingStuffInternals;
        testingStuff[store.Database] = new ServerBackupRunner.TestingStuffInternal { SimulateFailedBackup = true };
        var taskId = await Backup.UpdateServerWideConfigAsync(server, new ServerWideBackupConfiguration
        {
            FullBackupFrequency = $"0 {DateTime.Now.AddHours(12).Hour} * * *",
            IncrementalBackupFrequency = $"0 {DateTime.Now.AddHours(3).Hour},{DateTime.Now.AddHours(6).Hour} * * *",
            LocalSettings = new LocalSettings { FolderPath = NewDataPath(suffix: "ServerWideBackupFolder") }
        }, store);
        await WaitForNextBackupAsync(server, store.Database, taskId);
        await Backup.RunBackupAsync(server, taskId, store, opStatus: OperationStatus.Faulted);

        var runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
        AssertEstimatedDurations(runs, BackupKind.Full, expectedDurationInMs: null, expectedRunsCount: 0);

        testingStuff.TryRemove(store.Database, out _);
        await Backup.RunBackupAsync(server, taskId, store);
        await Backup.RunBackupAsync(server, taskId, store, isFullBackup: false);
        var skippedStatus = (await store.Maintenance.SendAsync(new GetPeriodicBackupStatusOperation(taskId))).Status;
        Assert.True(skippedStatus.IsFull == false && (skippedStatus.LocalBackup.IncrementalBackupDurationInMs ?? 0) == 0, "precondition: the incremental backup should be skipped");

        runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
        AssertEstimatedDurations(runs, BackupKind.Incremental, expectedDurationInMs: null, expectedRunsCount: 0);

        await Backup.RunBackupAsync(server, taskId, store);
        var configuration = Assert.Single(await store.Maintenance.Server.SendAsync(new GetServerWideBackupConfigurationsOperation()));
        configuration.BackupType = BackupType.Snapshot;
        await store.Maintenance.Server.SendAsync(new PutServerWideBackupConfigurationOperation(configuration));

        await AssertWaitForTrueAsync(async () =>
        {
            runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
            return runs.Count > 0 && runs.All(run => run.BackupType == BackupType.Snapshot);
        });
        AssertEstimatedDurations(runs, BackupKind.Full, expectedDurationInMs: null, expectedRunsCount: 0);
        Assert.Equal([BackupKind.Full, BackupKind.Incremental, BackupKind.Incremental, BackupKind.Full], runs.Select(run => run.BackupKind));
        Assert.Equal(runs[0].ScheduledStart, runs[1].ScheduledStart);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_ShouldShowRunsDuringTheStartupGracePeriodAsHeldUntilItEnds()
    {
        var gracePeriod = TimeSpan.FromSeconds(600);
        using var server = GetNewServer(new ServerCreationOptions
        {
            CustomSettings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Backup.ServerStartupGracePeriod)] = ((int)gracePeriod.TotalSeconds).ToString()
            }
        });
        using var store = GetDocumentStore(new Options { Server = server });

        var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "* * * * *"), store);
        await WaitForNextBackupAsync(server, store.Database, taskId);

        var gracePeriodEnd = server.Statistics.StartUpTime + gracePeriod;
        var to = Uri.EscapeDataString(gracePeriodEnd.AddMinutes(5).ToString("O"));
        var runs = (await GetUpcomingBackupsAsync(store, [store.Database], $"to={to}&pageSize=1000")).Runs;

        var heldRun = runs[0];
        Assert.Equal((UpcomingBackupStatus.WillLikelyWait, (UpcomingBackupReason?)UpcomingBackupReason.ServerHeld), (heldRun.Status, heldRun.Reason));
        Assert.Equal(gracePeriodEnd, heldRun.EstimatedStart);
        Assert.True(heldRun.ScheduledStart < gracePeriodEnd, $"The held run was scheduled at '{heldRun.ScheduledStart:O}', after the grace period end '{gracePeriodEnd:O}'");
        Assert.StartsWith("The server just started.", heldRun.ReasonDetails);
        Assert.All(runs.Skip(1), run => Assert.Equal((UpcomingBackupStatus.OnTime, (UpcomingBackupReason?)null, (string)null), (run.Status, run.Reason, run.ReasonDetails)));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_ShouldShowRunsWhileTheCpuCreditsAreNearExhaustionAsHeldUntilTheHoldEnds()
    {
        using var server = GetNewServer(new ServerCreationOptions { IgnoreHealthChecksBeforeBackup = false });
        using var store = GetDocumentStore(new Options { Server = server });

        server.CpuCreditsBalance.BackgroundTasksAlertRaised.Raise();

        try
        {
            var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: "* * * * *"), store);
            await WaitForNextBackupAsync(server, store.Database, taskId);

            List<UpcomingBackupRun> runs = null;
            await AssertWaitForTrueAsync(async () =>
            {
                runs = (await GetUpcomingBackupsAsync(store, [store.Database], string.Empty)).Runs;
                return runs.Count > 0 && runs[0].Reason == UpcomingBackupReason.ServerHeld;
            }, timeout: 90_000, interval: 500);

            var heldRun = runs[0];
            Assert.Equal(UpcomingBackupStatus.WillLikelyWait, heldRun.Status);
            Assert.True(heldRun.EstimatedStart > heldRun.ScheduledStart,
                $"The held run starts at '{heldRun.EstimatedStart:O}', not after its scheduled time '{heldRun.ScheduledStart:O}'");
            Assert.StartsWith("The server CPU credits are near exhaustion.", heldRun.ReasonDetails);
            Assert.EndsWith("UTC and then checked again.", heldRun.ReasonDetails);
        }
        finally
        {
            server.CpuCreditsBalance.BackgroundTasksAlertRaised.Lower();
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_AfterARestartShouldScheduleTheNextRunsFromTheStoredStatus()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        var server = GetNewServer(new ServerCreationOptions
        {
            RunInMemory = false,
            CustomSettings = new Dictionary<string, string> { [RavenConfiguration.GetKey(x => x.Backup.BackupRunnerFrequency)] = "1" }
        });
        using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });

        var inNinetySeconds = DateTime.Now.AddSeconds(90);
        var fullBackupTime = inNinetySeconds.AddTicks(-(inNinetySeconds.Ticks % TimeSpan.TicksPerMinute));
        var config = Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: $"{fullBackupTime.Minute} {fullBackupTime.Hour} * * *",
            incrementalBackupFrequency: $"{(fullBackupTime.Minute + 30) % 60} * * * *");
        var taskId = await Backup.UpdateConfigAsync(server, config, store);
        Assert.True(await WaitForValueAsync(() => server.ServerStore.DatabaseInfoCache.BackupStatusStorage.GetBackupStatus(store.Database, taskId)?.LastFullBackup != null, true,
            timeout: 120_000, interval: 500), "precondition: the scheduled full backup should complete");

        var disposingResult = await DisposeServerAndWaitForFinishOfDisposalAsync(server);
        using var restartedServer = GetNewServer(new ServerCreationOptions
        {
            DeletePrevious = false,
            RunInMemory = false,
            DataDirectory = disposingResult.DataDirectory,
            CustomSettings = new Dictionary<string, string> { [RavenConfiguration.GetKey(x => x.Core.ServerUrls)] = disposingResult.Url }
        });
        await WaitForNextBackupAsync(restartedServer, store.Database, taskId);

        var runs = (await GetUpcomingBackupsAsync(store, [store.Database], "pageSize=1000")).Runs;

        Assert.Equal(BackupKind.Incremental, runs[0].BackupKind);
        var fullBackup = Assert.Single(runs, run => run.BackupKind == BackupKind.Full);
        Assert.Equal(fullBackupTime.AddDays(1).ToUniversalTime(), fullBackup.EstimatedStart);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_ShouldShowTheSkippedIncrementalsOfAnIdleDatabaseWithoutWakingIt()
    {
        using var server = GetNewServer(ServerOptionsThatUnloadIdleDatabases(maxIdleTimeInSec: 7200));
        using var store = GetDocumentStore(new Options
        {
            Server = server,
            RunInMemory = false,
            ModifyDatabaseRecord = record => record.Settings[RavenConfiguration.GetKey(x => x.Databases.MaxIdleTime)] = "10"
        });

        var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: $"0 {DateTime.Now.AddHours(12).Hour} * * *",
            incrementalBackupFrequency: "* * * * *");
        var taskId = await Backup.UpdateConfigAndRunBackupAsync(server, config, store);

        await WaitUntilIdleAsync(server, store);

        var to = Uri.EscapeDataString(DateTime.UtcNow.AddMinutes(10).ToString("O"));
        var upcomingBackups = await GetUpcomingBackupsAsync(store, [store.Database], $"to={to}");

        Assert.NotEmpty(upcomingBackups.Runs);
        Assert.All(upcomingBackups.Runs, run =>
        {
            Assert.Equal(BackupKind.Incremental, run.BackupKind);
            Assert.Equal((UpcomingBackupStatus.WillLikelyBeSkipped, (UpcomingBackupReason?)UpcomingBackupReason.DatabaseIdle), (run.Status, run.Reason));
            Assert.NotNull(run.IdleSince);
        });
        Assert.True(server.ServerStore.IdleDatabases.ContainsKey(store.Database), "The database should still be idle");

        var incrementalMinute = DateTime.Now.AddMinutes(30).Minute;
        config.TaskId = taskId;
        config.IncrementalBackupFrequency = $"{incrementalMinute} * * * *";
        await Backup.UpdateConfigAsync(server, config, store);

        using (var session = store.OpenAsyncSession())
        {
            await session.StoreAsync(new User { Name = "RavenDB-28100" }, "users/1");
            await session.SaveChangesAsync();
        }

        List<UpcomingBackupRun> runsWithChanges = null;
        await AssertWaitForTrueAsync(async () =>
        {
            if (server.ServerStore.IdleDatabases.ContainsKey(store.Database) == false)
                return false;

            var threeHours = Uri.EscapeDataString(DateTime.UtcNow.AddHours(3).ToString("O"));
            runsWithChanges = (await GetUpcomingBackupsAsync(store, [store.Database], $"to={threeHours}")).Runs;
            return server.ServerStore.IdleDatabases.ContainsKey(store.Database);
        }, timeout: 90_000, interval: 500);

        Assert.Equal(3, runsWithChanges.Count);
        Assert.All(runsWithChanges, run =>
        {
            Assert.Equal(BackupKind.Incremental, run.BackupKind);
            Assert.Equal(incrementalMinute, run.ScheduledStart.ToLocalTime().Minute);
        });
        Assert.Equal((UpcomingBackupStatus.OnTime, (UpcomingBackupReason?)null), (runsWithChanges[0].Status, runsWithChanges[0].Reason));
        Assert.All(runsWithChanges.Skip(1), run =>
        {
            Assert.Equal((UpcomingBackupStatus.WillLikelyBeSkipped, (UpcomingBackupReason?)UpcomingBackupReason.DatabaseIdle), (run.Status, run.Reason));
            Assert.NotNull(run.IdleSince);
        });
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_ShouldCountATaskThatCouldNotBeReadAndStillShowTheOtherTasks()
    {
        using var server = GetNewServer(ServerOptionsThatUnloadIdleDatabases(maxIdleTimeInSec: 7200));
        var maxIdleTimeKey = RavenConfiguration.GetKey(x => x.Databases.MaxIdleTime);
        using var unreadableStore = GetDocumentStore(new Options
        {
            Server = server,
            RunInMemory = false,
            ModifyDatabaseRecord = record => record.Settings[maxIdleTimeKey] = "10"
        });
        using var readableStore = GetDocumentStore(new Options { Server = server });

        var backupPath = NewDataPath(suffix: "BackupFolder");
        var fullBackupFrequency = $"0 {DateTime.Now.AddHours(12).Hour} * * *";
        await Backup.UpdateConfigAndRunBackupAsync(server, Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: fullBackupFrequency), unreadableStore);
        await Backup.UpdateConfigAndRunBackupAsync(server, Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: fullBackupFrequency), readableStore);

        var readable = await GetUpcomingBackupsAsync(readableStore, [unreadableStore.Database, readableStore.Database], string.Empty);
        Assert.Equal(0, Assert.Single(readable.Nodes).UnreadableTasksCount);
        Assert.Equal(new[] { unreadableStore.Database, readableStore.Database }.Order(), readable.Runs.Select(run => run.DatabaseName).Order());

        var record = await unreadableStore.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(unreadableStore.Database));
        record.Settings[maxIdleTimeKey] = "not a number";
        await unreadableStore.Maintenance.SendAsync(new PutDatabaseSettingsOperation(unreadableStore.Database, record.Settings));
        await WaitUntilIdleAsync(server, unreadableStore);

        var withUnreadable = await GetUpcomingBackupsAsync(readableStore, [unreadableStore.Database, readableStore.Database], string.Empty);
        Assert.Equal(1, Assert.Single(withUnreadable.Nodes).UnreadableTasksCount);
        Assert.Equal(readableStore.Database, Assert.Single(withUnreadable.Runs).DatabaseName);
        Assert.Empty(withUnreadable.UnreachableNodes);

        var timeline = await GetUpcomingBackupsTimelineAsync(readableStore, [readableStore.Database], OneHourBuckets);
        Assert.Equal(1, Assert.Single(timeline.Nodes).UnreadableTasksCount);
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Certificates)]
    public async Task UpcomingBackups_ShouldShowOnlyTheDatabasesTheUserCanAccess()
    {
        var certificates = Certificates.SetupServerAuthentication();
        var (otherStore, userStore, allowedDatabase, otherDatabase) = await CreateAllowedAndOtherDatabaseWithBackupsAsync(certificates);

        using (otherStore)
        using (userStore)
        {
            var userRuns = (await GetUpcomingBackupsAsync(userStore, [], string.Empty)).Runs;
            Assert.NotEmpty(userRuns);
            Assert.All(userRuns, run => Assert.Equal(allowedDatabase, run.DatabaseName));
            Assert.All(userRuns, run => Assert.Equal("Local", Assert.Single(run.Destinations)));

            var userTimeline = await GetUpcomingBackupsTimelineAsync(userStore, [], OneHourBuckets);
            Assert.Equal(allowedDatabase, Assert.Single(userTimeline.Rows).DatabaseName);
            Assert.Empty(userTimeline.Overlaps);

            var adminRuns = (await GetUpcomingBackupsAsync(otherStore, [], string.Empty)).Runs;

            var adminDatabaseNames = adminRuns.Select(run => run.DatabaseName).ToHashSet();
            Assert.Contains(allowedDatabase, adminDatabaseNames);
            Assert.Contains(otherDatabase, adminDatabaseNames);

            using var forbidden = await PostToEndpointAsync(userStore, "periodic-backup/upcoming", [allowedDatabase, otherDatabase], string.Empty);
            Assert.Equal(HttpStatusCode.Forbidden, forbidden.StatusCode);

            using var forbiddenOverlaps = await PostToEndpointAsync(userStore, "periodic-backup/upcoming/timeline", [allowedDatabase], OneHourBuckets, overlapDatabases: [allowedDatabase, otherDatabase]);
            Assert.Equal(HttpStatusCode.Forbidden, forbiddenOverlaps.StatusCode);
        }
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackupsTimeline_ShouldReturnRowsBucketsAndOverlapsWithTheOverlapDatabasesLikeTheHistory()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });
        using var otherStore = GetDocumentStore(new Options { Server = server });

        var firstHour = (DateTime.Now.Hour + 3) % 6;
        var everySixHours = $"0 {firstHour},{firstHour + 6},{firstHour + 12},{firstHour + 18} * * *";
        await Backup.UpdateConfigAndRunBackupAsync(server, Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: everySixHours, name: "First"), store);
        await Backup.UpdateConfigAndRunBackupAsync(server,
            Backup.CreateBackupConfiguration(backupPath, backupType: BackupType.Snapshot, fullBackupFrequency: everySixHours, name: "Second"), store);
        await Backup.UpdateConfigAndRunBackupAsync(server, Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: everySixHours, name: "Other"), otherStore);

        var timeline = await GetUpcomingBackupsTimelineAsync(store, [store.Database], OneHourBuckets);

        Assert.Equal(["First", "Second"], timeline.Rows.Select(row => row.TaskName).Order());
        Assert.All(timeline.Rows, row =>
        {
            Assert.Equal(store.Database, row.DatabaseName);
            Assert.Equal(server.ServerStore.NodeTag, row.NodeTag);
            Assert.InRange(row.Buckets.Count, 4, 5);
            Assert.All(row.Buckets, bucket =>
            {
                Assert.Equal(1, bucket.ByStatus[nameof(UpcomingBackupStatus.OnTime)]);
                Assert.InRange(bucket.FirstRunAt, bucket.Start, bucket.Start.AddHours(1).AddTicks(-1));
                Assert.NotNull(bucket.MaxDurationInMs);
                Assert.Equal(row.TaskName == "Second" ? 1 : 0, bucket.SnapshotsCount);
            });
        });
        Assert.Equal(BackupType.Snapshot, timeline.Rows.Single(row => row.TaskName == "Second").BackupType);

        Assert.NotEmpty(timeline.Overlaps);
        Assert.All(timeline.Overlaps, overlap =>
        {
            Assert.Equal(server.ServerStore.NodeTag, overlap.NodeTag);
            Assert.Equal([(store.Database, "First"), (otherStore.Database, "Other"), (store.Database, "Second")],
                overlap.Tasks.Select(task => (task.DatabaseName, task.TaskName)).OrderBy(task => task.TaskName));
        });

        var withOtherDatabase = await GetUpcomingBackupsTimelineAsync(store, [store.Database], OneHourBuckets, overlapDatabases: [store.Database, otherStore.Database]);
        Assert.Equal(timeline.Overlaps.SelectMany(overlap => overlap.Tasks.Select(task => (task.DatabaseName, task.TaskName))),
            withOtherDatabase.Overlaps.SelectMany(overlap => overlap.Tasks.Select(task => (task.DatabaseName, task.TaskName))));

        var withoutOtherDatabase = await GetUpcomingBackupsTimelineAsync(store, [store.Database], OneHourBuckets, overlapDatabases: [store.Database]);
        Assert.Equal(["First", "Second"], withoutOtherDatabase.Rows.Select(row => row.TaskName).Order());
        Assert.NotEmpty(withoutOtherDatabase.Overlaps);
        Assert.All(withoutOtherDatabase.Overlaps, overlap => Assert.Equal(["First", "Second"], overlap.Tasks.Select(task => task.TaskName).Order()));

        Assert.Equal(timeline.Rows.SelectMany(row => row.Buckets).Sum(bucket => bucket.ByStatus.Values.Sum()), timeline.Counts.Total);
        Assert.Equal(server.ServerStore.NodeTag, Assert.Single(timeline.Nodes).NodeTag);

        var snapshotsOnly = await GetUpcomingBackupsTimelineAsync(store, [store.Database], $"{OneHourBuckets}&runType=Snapshot");
        Assert.Equal("Second", Assert.Single(snapshotsOnly.Rows).TaskName);
        Assert.NotEmpty(snapshotsOnly.Overlaps);

        using var noBucketSize = await PostToEndpointAsync(store, "periodic-backup/upcoming/timeline", [store.Database], string.Empty);
        Assert.Equal(HttpStatusCode.BadRequest, noBucketSize.StatusCode);
        Assert.Contains("'bucketSizeInMs' must be specified", await noBucketSize.Content.ReadAsStringAsync());
    }

    [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
    public async Task UpcomingBackups_ShouldShowAllNodesAlsoWhenOneClockIsBehindAndReportANodeThatIsDownAsUnreachable()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        var (nodes, leader) = await CreateRaftCluster(2);
        using var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 2 });
        await AddBackupTaskOnEveryNodeAsync(nodes, store, backupPath);

        var nodeTags = nodes.Select(node => node.ServerStore.NodeTag).Order().ToList();

        var allNodes = await GetUpcomingBackupsAsync(store, [store.Database], string.Empty);
        Assert.Equal(nodeTags, allNodes.Nodes.Select(node => node.NodeTag));
        Assert.Equal(nodeTags, allNodes.Runs.Select(run => run.NodeTag).Distinct().Order());
        Assert.Empty(allNodes.UnreachableNodes);

        var firstPage = await GetUpcomingBackupsAsync(store, [store.Database], "pageSize=2");
        Assert.Equal(allNodes.TotalResults, firstPage.TotalResults);
        Assert.Equal(allNodes.Runs.Take(2).Select(run => (run.NodeTag, run.EstimatedStart)), firstPage.Runs.Select(run => (run.NodeTag, run.EstimatedStart)));

        var secondPage = await GetUpcomingBackupsAsync(store, [store.Database], "start=2&pageSize=2");
        Assert.Equal(allNodes.TotalResults, secondPage.TotalResults);
        Assert.Equal(allNodes.Runs.Skip(2).Take(2).Select(run => (run.NodeTag, run.EstimatedStart)), secondPage.Runs.Select(run => (run.NodeTag, run.EstimatedStart)));

        var byNode = await GetUpcomingBackupsAsync(store, [store.Database], "sortBy=Node&descending=true");
        var expectedByNode = allNodes.Runs
            .OrderByDescending(run => run.NodeTag, StringComparer.Ordinal)
            .ThenBy(run => run.EstimatedStart)
            .Select(run => (run.NodeTag, run.EstimatedStart));
        Assert.Equal(expectedByNode, byNode.Runs.Select(run => (run.NodeTag, run.EstimatedStart)));

        var allNodesTimeline = await GetUpcomingBackupsTimelineAsync(store, [store.Database], OneHourBuckets);
        Assert.Equal(nodeTags, allNodesTimeline.Rows.Select(row => row.NodeTag).Order());
        var bucketStarts = allNodesTimeline.Rows.SelectMany(row => row.Buckets).Select(bucket => bucket.Start).ToList();
        var firstBucketStart = bucketStarts.Min();
        Assert.All(bucketStarts, start => Assert.Equal(0, (start - firstBucketStart).Ticks % TimeSpan.TicksPerHour));

        var requestNode = GetRequestNode(nodes, store);
        var otherNode = nodes.Single(node => node != requestNode);
        var otherNodeTag = otherNode.ServerStore.NodeTag;
        var throughOtherNode = await GetUpcomingBackupsAsync(store, [store.Database], $"nodeTag={otherNodeTag}");
        Assert.Equal(nodeTags, throughOtherNode.Nodes.Select(node => node.NodeTag));
        Assert.Equal(allNodes.TotalResults, throughOtherNode.TotalResults);
        Assert.Empty(throughOtherNode.UnreachableNodes);

        var timelineThroughOtherNode = await GetUpcomingBackupsTimelineAsync(store, [store.Database], $"nodeTag={otherNodeTag}&{OneHourBuckets}");
        Assert.Equal(nodeTags, timelineThroughOtherNode.Rows.Select(row => row.NodeTag).Order());

        var onlyOtherNode = await GetUpcomingBackupsAsync(store, [store.Database], $"node={otherNodeTag}");
        Assert.Equal([otherNodeTag], onlyOtherNode.Nodes.Select(node => node.NodeTag));
        Assert.NotEmpty(onlyOtherNode.Runs);
        Assert.All(onlyOtherNode.Runs, run => Assert.Equal(otherNodeTag, run.NodeTag));
        Assert.Equal(allNodes.Runs.Count(run => run.NodeTag == otherNodeTag), onlyOtherNode.TotalResults);

        var onlyOtherNodeTimeline = await GetUpcomingBackupsTimelineAsync(store, [store.Database], $"{OneHourBuckets}&node={otherNodeTag}");
        Assert.Equal(otherNodeTag, Assert.Single(onlyOtherNodeTimeline.Rows).NodeTag);
        Assert.Equal(nodeTags, onlyOtherNodeTimeline.Counts.ByNode.Keys.Order());
        Assert.Equal(onlyOtherNode.TotalResults, onlyOtherNodeTimeline.Counts.ByNode[otherNodeTag]);

        otherNode.Time.UtcDateTime = () => DateTime.UtcNow.AddMinutes(-5);

        var longestWindowEnd = Uri.EscapeDataString(DateTime.UtcNow.AddDays(7).AddMinutes(-1).ToString("O"));
        var longestWindow = await GetUpcomingBackupsAsync(store, [store.Database], $"to={longestWindowEnd}&pageSize=1000");
        Assert.Empty(longestWindow.UnreachableNodes);
        Assert.Contains(longestWindow.Runs, run => run.NodeTag == otherNodeTag);

        await DisposeServerAndWaitForFinishOfDisposalAsync(otherNode);

        var withoutOtherNode = await GetUpcomingBackupsAsync(store, [], string.Empty);
        var unreachableNode = Assert.Single(withoutOtherNode.UnreachableNodes);
        Assert.Equal(otherNodeTag, unreachableNode.NodeTag);
        Assert.False(string.IsNullOrEmpty(unreachableNode.Error));
        Assert.Equal([requestNode.ServerStore.NodeTag], withoutOtherNode.Nodes.Select(node => node.NodeTag));

        var timelineWithoutOtherNode = await GetUpcomingBackupsTimelineAsync(store, [], OneHourBuckets);
        Assert.Equal(otherNodeTag, Assert.Single(timelineWithoutOtherNode.UnreachableNodes).NodeTag);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public async Task UpcomingBackups_ShouldNotReadTheTasksAfterTheRequestIsCancelledOrWhenNoneIsRequested()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var server = GetNewServer();
        using var store = GetDocumentStore(new Options { Server = server });
        var taskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 */6 * * *"), store);
        await WaitForNextBackupAsync(server, store.Database, taskId);

        var runner = server.ServerStore.ServerBackupRunner;
        var durationAverages = runner.GetDatabaseStateByTaskId(store.Database, taskId).DurationAverages;
        Assert.False(durationAverages.IsLoadedFromHistory, "precondition: no upcoming backups were calculated yet");

        var from = DateTime.UtcNow;
        var runs = new List<UpcomingBackupRun>();
        using (var cts = new CancellationTokenSource())
        {
            cts.Cancel();
            Assert.Throws<OperationCanceledException>(() => runner.CalculateUpcomingBackups(from, from.AddDays(1), isRequested: (databaseName, _) => databaseName == store.Database,
                countsForOverlaps: _ => false, onRun: (run, _) => runs.Add(run), cts.Token));
        }

        Assert.False(durationAverages.IsLoadedFromHistory);
        Assert.Empty(runs);

        var node = runner.CalculateUpcomingBackups(from, from.AddDays(1), isRequested: (_, _) => false, countsForOverlaps: _ => false, onRun: (run, _) => runs.Add(run),
            CancellationToken.None);

        Assert.Equal(server.ServerStore.NodeTag, node.NodeTag);
        Assert.Empty(runs);
        Assert.False(durationAverages.IsLoadedFromHistory);

        runner.CalculateUpcomingBackups(from, from.AddDays(1), isRequested: (databaseName, _) => databaseName == store.Database, countsForOverlaps: _ => false,
            onRun: (run, _) => runs.Add(run), CancellationToken.None);

        Assert.NotEmpty(runs);
        Assert.True(durationAverages.IsLoadedFromHistory);
    }

    private async Task AddBackupTaskOnEveryNodeAsync(List<RavenServer> nodes, DocumentStore store, string backupPath)
    {
        var firstHour = (DateTime.Now.Hour + 3) % 6;
        foreach (var node in nodes)
        {
            var config = Backup.CreateBackupConfiguration(backupPath,
                fullBackupFrequency: $"0 {firstHour},{firstHour + 6},{firstHour + 12},{firstHour + 18} * * *", mentorNode: node.ServerStore.NodeTag, pinToMentorNode: true,
                name: $"backup-on-{node.ServerStore.NodeTag}");
            var taskId = await Backup.UpdateConfigAsync(node, config, store);
            await WaitForNextBackupAsync(node, store.Database, taskId);
        }
    }

    private async Task<(DocumentStore AdminStore, DocumentStore UserStore, string AllowedDatabase, string OtherDatabase)> CreateAllowedAndOtherDatabaseWithBackupsAsync(
        TestCertificatesHolder certificates)
    {
        var allowedDatabase = GetDatabaseName();
        var otherDatabase = GetDatabaseName();
        var adminCertificate = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate1.Value,
            new Dictionary<string, DatabaseAccess>(), SecurityClearance.ClusterAdmin, server: Server);
        var userCertificate = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate2.Value,
            new Dictionary<string, DatabaseAccess> { [allowedDatabase] = DatabaseAccess.Read }, server: Server);

        var adminStore = GetDocumentStore(new Options
        {
            AdminCertificate = adminCertificate, ClientCertificate = adminCertificate, ModifyDatabaseName = _ => otherDatabase
        });
        var userStore = GetDocumentStore(new Options
        {
            AdminCertificate = adminCertificate, ClientCertificate = userCertificate, ModifyDatabaseName = _ => allowedDatabase
        });

        var backupPath = NewDataPath(suffix: "BackupFolder");
        var allowedTask = await adminStore.Maintenance.ForDatabase(allowedDatabase).SendAsync(new UpdatePeriodicBackupOperation(Backup.CreateBackupConfiguration(backupPath,
            fullBackupFrequency: "0 */6 * * *", name: "Allowed backup")));
        var otherTaskId = await Backup.UpdateConfigAsync(Server, Backup.CreateBackupConfiguration(backupPath, fullBackupFrequency: "0 */6 * * *", name: "Other backup"), adminStore);
        await WaitForNextBackupAsync(Server, allowedDatabase, allowedTask.TaskId);
        await WaitForNextBackupAsync(Server, otherDatabase, otherTaskId);

        return (adminStore, userStore, allowedDatabase, otherDatabase);
    }

    private Task<long> UpdateConfigAsync(RavenServer server, DocumentStore store, Options options, PeriodicBackupConfiguration config) =>
        options.DatabaseMode == RavenDatabaseMode.Single
            ? Backup.UpdateConfigAsync(server, config, store)
            : Sharding.Backup.UpdateConfigAsync(server, config, store);

    private async Task WaitForNextBackupsAsync(RavenServer server, DocumentStore store, List<int?> shardNumbers, long taskId)
    {
        foreach (var shardNumber in shardNumbers)
            await WaitForNextBackupAsync(server, GetBackupDatabaseName(store.Database, shardNumber), taskId);
    }

    private static async Task<List<int?>> GetShardNumbersAsync(DocumentStore store)
    {
        var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
        return record.IsSharded ? record.Sharding.Shards.Keys.Order().Select(shardNumber => (int?)shardNumber).ToList() : [null];
    }

    private static string GetBackupDatabaseName(string databaseName, int? shardNumber) =>
        shardNumber.HasValue ? ShardHelper.ToShardName(databaseName, shardNumber.Value) : databaseName;

    private static void AssertEstimatedDurations(List<UpcomingBackupRun> runs, BackupKind backupKind, long? expectedDurationInMs, int expectedRunsCount)
    {
        var kindRuns = runs.Where(run => run.BackupKind == backupKind).ToList();
        Assert.NotEmpty(kindRuns);
        Assert.All(kindRuns, run =>
        {
            Assert.Equal(expectedDurationInMs, run.EstimatedDurationInMs);
            Assert.Equal(expectedRunsCount, run.EstimatedFromRunsCount);
        });
    }

    private static void AssertWontRunEverySixHoursOnEveryShard(List<UpcomingBackupRun> runs, List<int?> shardNumbers, UpcomingBackupReason reason, int firstHour = 0)
    {
        Assert.Equal(shardNumbers, runs.Select(run => run.ShardNumber).Distinct().Order());
        foreach (var shardRuns in runs.GroupBy(run => run.ShardNumber))
            AssertWontRunEverySixHours(shardRuns.ToList(), reason, firstHour);
    }

    private static void AssertWontRunEverySixHours(List<UpcomingBackupRun> runs, UpcomingBackupReason reason, int firstHour = 0)
    {
        Assert.InRange(runs.Count, 3, 5);
        Assert.All(runs, run =>
        {
            Assert.Equal((UpcomingBackupStatus.WontRun, (UpcomingBackupReason?)reason), (run.Status, run.Reason));
            Assert.Equal(run.ScheduledStart, run.EstimatedStart);
            Assert.Null(run.EstimatedDurationInMs);

            var start = run.EstimatedStart.ToLocalTime();
            Assert.Equal((firstHour, 0), (start.Hour % 6, start.Minute));
        });
    }

    private static void AssertWontRunByTheMarkerFileAt(int fullBackupHour, List<UpcomingBackupRun> runs)
    {
        var run = Assert.Single(runs);
        Assert.Equal((UpcomingBackupStatus.WontRun, (UpcomingBackupReason?)UpcomingBackupReason.TasksDisabledByMarker), (run.Status, run.Reason));
        Assert.Equal(BackupKind.Full, run.BackupKind);
        Assert.Equal(run.ScheduledStart, run.EstimatedStart);
        Assert.Equal(TimeSpan.FromHours(fullBackupHour), run.EstimatedStart.ToLocalTime().TimeOfDay);
        Assert.Null(run.EstimatedDurationInMs);
    }

    private async Task WaitForNextBackupAsync(RavenServer server, string databaseName, long taskId)
    {
        var hasNextBackup = await WaitForValueAsync(() => server.ServerStore.ServerBackupRunner.GetDatabaseStateByTaskId(databaseName, taskId)?.NextBackup != null, true);
        Assert.True(hasNextBackup, $"Node '{server.ServerStore.NodeTag}' has no next backup for task {taskId}");
    }

    private static async Task WaitUntilIdleAsync(RavenServer server, DocumentStore store)
    {
        server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().SkipIncreasingLastWorkTimeBasedOnDatabaseSize = true;
        Assert.True(await WaitForValueAsync(() => server.ServerStore.IdleDatabases.ContainsKey(store.Database), true, timeout: 90_000, interval: 500),
            "precondition: the database should become idle");
    }

    private static RavenServer GetRequestNode(List<RavenServer> nodes, DocumentStore store) =>
        nodes.Single(node => string.Equals(node.WebUrl, store.Urls.First(), StringComparison.OrdinalIgnoreCase));

    private static Task<UpcomingBackups> GetUpcomingBackupsAsync(DocumentStore store, string[] databases, string query) =>
        PostAndDeserializeAsync(store, "periodic-backup/upcoming", databases, query, nameof(UpcomingBackups), JsonDeserializationServer.UpcomingBackups);

    private static Task<UpcomingBackupsTimeline> GetUpcomingBackupsTimelineAsync(DocumentStore store, string[] databases, string query, string[] overlapDatabases = null) =>
        PostAndDeserializeAsync(store, "periodic-backup/upcoming/timeline", databases, query, nameof(UpcomingBackupsTimeline), JsonDeserializationServer.UpcomingBackupsTimeline, overlapDatabases);

    private static async Task<T> PostAndDeserializeAsync<T>(DocumentStore store, string endpoint, string[] databases, string query, string resultName,
        Func<BlittableJsonReaderObject, T> deserialize, string[] overlapDatabases = null)
    {
        using (var context = JsonOperationContext.ShortTermSingleUse())
            return deserialize(await PostAndReadResultAsync(context, store, endpoint, databases, query, resultName, overlapDatabases));
    }
}
