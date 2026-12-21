using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.ServerWide.Backups;
using Raven.Server.ServerWide.Backups.Upcoming;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Server.Documents.PeriodicBackup;

public class UpcomingBackupsCalculatorTests(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    private static readonly long ThreeHoursInMs = (long)TimeSpan.FromHours(3).TotalMilliseconds;
    private static readonly long TwoHoursInMs = (long)TimeSpan.FromHours(2).TotalMilliseconds;
    private static readonly long OneHourInMs = (long)TimeSpan.FromHours(1).TotalMilliseconds;
    private static readonly long ThirtyMinutesInMs = (long)TimeSpan.FromMinutes(30).TotalMilliseconds;
    private static readonly long TenMinutesInMs = (long)TimeSpan.FromMinutes(10).TotalMilliseconds;
    private static readonly long OneMinuteInMs = (long)TimeSpan.FromMinutes(1).TotalMilliseconds;
    private const int RunsForEstimate = 3;

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void FiveBackupsDueTogetherWithTwoPlacesStartTwoByTwoInQueueOrder()
    {
        var tasks = new[] { "A", "B", "C", "D", "E" }
            .Select((database, index) => CreateTask(database, taskId: index + 1, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true,
                fullBackupDurationInMs: TwoHoursInMs, lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1)))
            .ToList();

        var runs = Calculate(tasks, maxConcurrentBackups: 2, now: LocalTimeInUtc(9, 0), to: LocalTimeInUtc(18, 0));

        Assert.Equal(["A", "B", "C", "D", "E"], runs.Select(run => run.DatabaseName));
        Assert.Equal([LocalTimeInUtc(10, 0), LocalTimeInUtc(10, 0), LocalTimeInUtc(12, 0), LocalTimeInUtc(12, 0), LocalTimeInUtc(14, 0)], runs.Select(run => run.EstimatedStart));
        Assert.Equal([null, null, UpcomingBackupReason.ConcurrentBackupsLimit, UpcomingBackupReason.ConcurrentBackupsLimit, UpcomingBackupReason.ConcurrentBackupsLimit],
            runs.Select(run => run.Reason));
        Assert.Equal([UpcomingBackupStatus.OnTime, UpcomingBackupStatus.OnTime, UpcomingBackupStatus.WillLikelyWait, UpcomingBackupStatus.WillLikelyWait, UpcomingBackupStatus.WillLikelyWait],
            runs.Select(run => run.Status));
        Assert.All(runs, run =>
        {
            Assert.Equal(LocalTimeInUtc(10, 0), run.ScheduledStart);
            Assert.Equal(BackupKind.Full, run.BackupKind);
            Assert.Equal(BackupType.Backup, run.BackupType);
            Assert.Equal(TwoHoursInMs, run.EstimatedDurationInMs);
            Assert.Equal(RunsForEstimate, run.EstimatedFromRunsCount);
            Assert.Equal("A", run.NodeTag);
        });
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void AfterARefusalTheQueueRotatesToTheFirstRefusedBackupLikeTheRunner()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("A", taskId: 1, incrementalBackupFrequency: "0 * * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: false,
                incrementalBackupDurationInMs: OneHourInMs, lastFullBackup: LocalTimeInUtc(0, 0), lastIncrementalBackup: LocalTimeInUtc(9, 0)),
            CreateTask("B", taskId: 2, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1)),
            CreateTask("C", taskId: 3, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1))
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 30), to: LocalTimeInUtc(13, 30));

        Assert.Equal(["A", "B", "C", "A"], runs.Select(run => run.DatabaseName));
        Assert.Equal([LocalTimeInUtc(10, 0), LocalTimeInUtc(11, 0), LocalTimeInUtc(12, 0), LocalTimeInUtc(13, 0)], runs.Select(run => run.EstimatedStart));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void ABackupOfADatabaseThatHoldsAPlaceStartsWithoutANewPlace()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Sharded", taskId: 1, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: TwoHoursInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1), shardNumber: 0),
            CreateTask("Other", taskId: 2, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1)),
            CreateTask("Sharded", taskId: 1, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: TwoHoursInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1), shardNumber: 1)
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 0), to: LocalTimeInUtc(18, 0));

        Assert.Equal(3, runs.Count);
        Assert.Equal(LocalTimeInUtc(10, 0), Assert.Single(runs, run => run.DatabaseName == "Sharded" && run.ShardNumber == 0).EstimatedStart);
        Assert.Equal(LocalTimeInUtc(10, 0), Assert.Single(runs, run => run.DatabaseName == "Sharded" && run.ShardNumber == 1).EstimatedStart);
        Assert.Equal(LocalTimeInUtc(12, 0), Assert.Single(runs, run => run.DatabaseName == "Other").EstimatedStart);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void ARunningBackupIsShownFromItsRealStartUntilItsExpectedEndAndHoldsItsPlace()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Running", taskId: 1, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: TwoHoursInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1),
                running: new ServerBackupRunner.RunningBackupStart(StartedAtUtc: LocalTimeInUtc(13, 0), IsFull: true, BackupTimeUtc: LocalTimeInUtc(13, 0))),
            CreateTask("Waiting", taskId: 2, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1))
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(13, 30), to: LocalTimeInUtc(18, 0));

        Assert.Equal(["Running", "Waiting"], runs.Select(run => run.DatabaseName));

        var runningRun = runs[0];
        Assert.Equal((UpcomingBackupStatus.Running, (UpcomingBackupReason?)null), (runningRun.Status, runningRun.Reason));
        Assert.Equal((LocalTimeInUtc(13, 0), LocalTimeInUtc(13, 0), TwoHoursInMs, RunsForEstimate),
            (runningRun.ScheduledStart, runningRun.EstimatedStart, runningRun.EstimatedDurationInMs, runningRun.EstimatedFromRunsCount));

        Assert.Equal(LocalTimeInUtc(15, 0), runs[1].EstimatedStart);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void ARunningBackupPastItsAverageIsExpectedToEndAtTheNextRunnerTick()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Running", taskId: 1, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1),
                running: new ServerBackupRunner.RunningBackupStart(StartedAtUtc: LocalTimeInUtc(10, 0), IsFull: true, BackupTimeUtc: LocalTimeInUtc(10, 0)))
        };

        var run = Assert.Single(Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(11, 30), to: LocalTimeInUtc(18, 0)));

        Assert.Equal(UpcomingBackupStatus.Running, run.Status);
        Assert.Equal((long)TimeSpan.FromMinutes(91).TotalMilliseconds, run.EstimatedDurationInMs);
        Assert.Equal(0, run.EstimatedFromRunsCount);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void ARunningBackupThatStartedBeforeTheWindowHasACellInTheFirstBucket()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Running", taskId: 1, fullBackupFrequency: "50 8 * * *", nextBackup: LocalTimeInUtc(8, 50), nextBackupIsFull: true,
                fullBackupDurationInMs: ThreeHoursInMs, lastFullBackup: LocalTimeInUtc(8, 50).AddDays(-1),
                running: new ServerBackupRunner.RunningBackupStart(StartedAtUtc: LocalTimeInUtc(8, 50), IsFull: true, BackupTimeUtc: LocalTimeInUtc(8, 50)))
        };

        var timeline = CalculateTimeline(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(10, 20), to: LocalTimeInUtc(12, 20), bucketSize: TimeSpan.FromHours(1));

        var bucket = Assert.Single(Assert.Single(timeline.Rows).Buckets);
        Assert.Equal((LocalTimeInUtc(10, 20), LocalTimeInUtc(10, 20)), (bucket.Start, bucket.FirstRunAt));
        Assert.Equal(new Dictionary<string, long> { [nameof(UpcomingBackupStatus.Running)] = 1 }, bucket.ByStatus);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void ARunningBackupOfATaskThatMovedToAnotherNodeHoldsItsPlaceAndHasNoNextRuns()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Moved", taskId: 1, incrementalBackupFrequency: "0 * * * *", nextBackup: null, incrementalBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(0, 0), running: new ServerBackupRunner.RunningBackupStart(StartedAtUtc: LocalTimeInUtc(9, 0), IsFull: false, BackupTimeUtc: LocalTimeInUtc(9, 0)),
                isResponsible: false),
            CreateTask("Waiting", taskId: 2, fullBackupFrequency: "0 9 * * *", nextBackup: LocalTimeInUtc(9, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(9, 0).AddDays(-1))
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 30), to: LocalTimeInUtc(18, 0));

        Assert.Equal([("Moved", UpcomingBackupStatus.Running), ("Waiting", UpcomingBackupStatus.WillLikelyWait)], runs.Select(run => (run.DatabaseName, run.Status)));

        var run = runs[1];
        Assert.Equal(LocalTimeInUtc(10, 0), run.EstimatedStart);
        Assert.Equal(UpcomingBackupReason.ConcurrentBackupsLimit, run.Reason);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void NoBackupStartsBeforeAKnownHoldEnds()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("A", taskId: 1, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1))
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 0), to: LocalTimeInUtc(18, 0), heldUntil: LocalTimeInUtc(10, 30), heldReason: "The server is low on memory.");

        var run = Assert.Single(runs);
        Assert.Equal(LocalTimeInUtc(10, 0), run.ScheduledStart);
        Assert.Equal(LocalTimeInUtc(10, 30), run.EstimatedStart);
        Assert.Equal((UpcomingBackupStatus.WillLikelyWait, UpcomingBackupReason.ServerHeld, "The server is low on memory."), (run.Status, run.Reason, run.ReasonDetails));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void AUserDelayedBackupIsDelayedOnlyWhenTheDelaySetsItsTime()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("A", taskId: 1, fullBackupFrequency: "0 0 * * *", incrementalBackupFrequency: "0 * * * *", nextBackup: LocalTimeInUtc(14, 0), nextBackupIsFull: false,
                fullBackupDurationInMs: OneMinuteInMs, incrementalBackupDurationInMs: OneMinuteInMs, lastFullBackup: LocalTimeInUtc(0, 0), lastIncrementalBackup: LocalTimeInUtc(9, 0),
                originalBackupTime: LocalTimeInUtc(10, 5), delayUntil: LocalTimeInUtc(14, 0)),
            CreateTask("B", taskId: 2, fullBackupFrequency: "0 16 * * *", nextBackup: LocalTimeInUtc(16, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneMinuteInMs,
                lastFullBackup: LocalTimeInUtc(16, 0).AddDays(-1), originalBackupTime: LocalTimeInUtc(10, 5), delayUntil: LocalTimeInUtc(12, 0))
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 2, now: LocalTimeInUtc(10, 6), to: LocalTimeInUtc(16, 30));

        var delayedRuns = runs.Where(run => run.DatabaseName == "A").ToList();
        Assert.Equal([LocalTimeInUtc(14, 0), LocalTimeInUtc(15, 0), LocalTimeInUtc(16, 0)], delayedRuns.Select(run => run.EstimatedStart));
        Assert.Equal([LocalTimeInUtc(10, 5), LocalTimeInUtc(15, 0), LocalTimeInUtc(16, 0)], delayedRuns.Select(run => run.ScheduledStart));
        Assert.Equal([UpcomingBackupStatus.Delayed, UpcomingBackupStatus.OnTime, UpcomingBackupStatus.OnTime], delayedRuns.Select(run => run.Status));
        Assert.Equal([UpcomingBackupReason.DelayedByUser, null, null], delayedRuns.Select(run => run.Reason));

        var scheduledAfterTheDelay = Assert.Single(runs, run => run.DatabaseName == "B");
        Assert.Equal((LocalTimeInUtc(16, 0), LocalTimeInUtc(16, 0), UpcomingBackupStatus.OnTime, (UpcomingBackupReason?)null),
            (scheduledAfterTheDelay.ScheduledStart, scheduledAfterTheDelay.EstimatedStart, scheduledAfterTheDelay.Status, scheduledAfterTheDelay.Reason));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void NextRunsFollowTheScheduleAndAFullBackupWinsATieThenTheIncrementalRunsRightAfter()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("A", taskId: 1, fullBackupFrequency: "0 12 * * *", incrementalBackupFrequency: "0 * * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: false,
                fullBackupDurationInMs: TenMinutesInMs, incrementalBackupDurationInMs: TenMinutesInMs, lastFullBackup: LocalTimeInUtc(12, 0).AddDays(-1), lastIncrementalBackup: LocalTimeInUtc(9, 0))
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 30), to: LocalTimeInUtc(13, 30));

        Assert.Equal([LocalTimeInUtc(10, 0), LocalTimeInUtc(11, 0), LocalTimeInUtc(12, 0), LocalTimeInUtc(12, 10), LocalTimeInUtc(13, 0)], runs.Select(run => run.EstimatedStart));
        Assert.Equal([BackupKind.Incremental, BackupKind.Incremental, BackupKind.Full, BackupKind.Incremental, BackupKind.Incremental], runs.Select(run => run.BackupKind));
        Assert.Equal([LocalTimeInUtc(10, 0), LocalTimeInUtc(11, 0), LocalTimeInUtc(12, 0), LocalTimeInUtc(12, 0), LocalTimeInUtc(13, 0)], runs.Select(run => run.ScheduledStart));
        Assert.Equal([null, null, null, UpcomingBackupReason.PreviousBackupStillRunning, null], runs.Select(run => run.Reason));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void ARunThatWaitedForAPlaceIsStampedWithItsRealStartLikeTheRunner()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Long", taskId: 1, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: ThreeHoursInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1)),
            CreateTask("Hourly", taskId: 2, incrementalBackupFrequency: "0 * * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: false,
                incrementalBackupDurationInMs: OneMinuteInMs, lastFullBackup: LocalTimeInUtc(0, 0), lastIncrementalBackup: LocalTimeInUtc(9, 0))
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 30), to: LocalTimeInUtc(14, 30));

        var hourlyRuns = runs.Where(run => run.DatabaseName == "Hourly").ToList();
        Assert.Equal([LocalTimeInUtc(13, 0), LocalTimeInUtc(14, 0)], hourlyRuns.Select(run => run.EstimatedStart));
        Assert.Equal([LocalTimeInUtc(10, 0), LocalTimeInUtc(14, 0)], hourlyRuns.Select(run => run.ScheduledStart));
        Assert.Equal([UpcomingBackupReason.ConcurrentBackupsLimit, null], hourlyRuns.Select(run => run.Reason));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void ARunWithNoPastDurationHasNoEstimateHoldsNoPlaceAndHasATimelineCellWithoutAMaxDuration()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("New", taskId: 1, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true),
            CreateTask("Known", taskId: 2, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1))
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 0), to: LocalTimeInUtc(18, 0));

        var newRun = Assert.Single(runs, run => run.DatabaseName == "New");
        Assert.Null(newRun.EstimatedDurationInMs);
        Assert.Equal(0, newRun.EstimatedFromRunsCount);
        Assert.Equal(LocalTimeInUtc(10, 0), Assert.Single(runs, run => run.DatabaseName == "Known").EstimatedStart);

        var timeline = CalculateTimeline(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 0), to: LocalTimeInUtc(12, 0), bucketSize: TimeSpan.FromHours(1));

        var bucket = Assert.Single(timeline.Rows.Single(row => row.DatabaseName == "New").Buckets);
        Assert.Equal((LocalTimeInUtc(10, 0), LocalTimeInUtc(10, 0)), (bucket.Start, bucket.FirstRunAt));
        Assert.Equal(new Dictionary<string, long> { [nameof(UpcomingBackupStatus.OnTime)] = 1 }, bucket.ByStatus);
        Assert.Null(bucket.MaxDurationInMs);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void AWindowThatEndsBeforeNowHasNoRuns()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("A", taskId: 1, fullBackupFrequency: "0 9 * * *", nextBackup: LocalTimeInUtc(9, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(9, 0).AddDays(-1))
        };

        Assert.Empty(Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 30), to: LocalTimeInUtc(9, 29)));
    }

    public static TheoryData<PeriodicBackupConfiguration, (string Type, string Location)[]> DestinationCases => new()
    {
        {
            new PeriodicBackupConfiguration
            {
                LocalSettings = new LocalSettings { FolderPath = "/backups" },
                S3Settings = new S3Settings { BucketName = "bucket", RemoteFolderName = "/folder/", AwsAccessKey = "key", AwsSecretKey = "secret" },
                FtpSettings = new FtpSettings { Url = "ftp://user:password@host/path", UserName = "user", Password = "password" },
                AzureSettings = new AzureSettings(),
                GoogleCloudSettings = new GoogleCloudSettings { BucketName = "google", Disabled = true }
            },
            [("Local", "/backups"), ("AmazonS3", "bucket/folder"), ("FTP", "ftp://host/path")]
        },
        {
            new PeriodicBackupConfiguration { FtpSettings = new FtpSettings { Url = "user:password@host/path", UserName = "user", Password = "password" } },
            [("FTP", "ftp://host/path")]
        },
        {
            new PeriodicBackupConfiguration { FtpSettings = new FtpSettings { Url = "ftp://user:password@ho st/path", UserName = "user", Password = "password" } },
            [("FTP", null)]
        },
        {
            new PeriodicBackupConfiguration
            {
                S3Settings = new S3Settings { GetBackupConfigurationScript = new GetBackupConfigurationScript { Exec = "s3-settings.sh" } },
                FtpSettings = new FtpSettings { GetBackupConfigurationScript = new GetBackupConfigurationScript { Exec = "ftp-settings.sh" } }
            },
            [("AmazonS3", null), ("FTP", null)]
        },
        {
            new PeriodicBackupConfiguration
            {
                GlacierSettings = new GlacierSettings { VaultName = "vault", RemoteFolderName = "/folder/", AwsRegionName = "us-east-1", AwsAccessKey = "key", AwsSecretKey = "secret" }
            },
            [("AmazonGlacier", "vault/folder")]
        },
        {
            new PeriodicBackupConfiguration { AzureSettings = new AzureSettings { StorageContainer = "container", RemoteFolderName = "/folder/", AccountName = "account", AccountKey = "key" } },
            [("Azure", "container/folder")]
        },
        {
            new PeriodicBackupConfiguration { GoogleCloudSettings = new GoogleCloudSettings { BucketName = "google", RemoteFolderName = "/folder/", GoogleCredentialsJson = "{}" } },
            [("GoogleCloud", "google/folder")]
        }
    };

    [RavenTheory(RavenTestCategory.BackupExportImport)]
    [MemberData(nameof(DestinationCases))]
    public void EveryRunHasTheDestinationsOfItsTaskWithoutSecrets(PeriodicBackupConfiguration destinationsConfiguration, (string Type, string Location)[] expected)
    {
        var task = CreateTask("A", taskId: 1, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true);
        task.Configuration.LocalSettings = destinationsConfiguration.LocalSettings;
        task.Configuration.S3Settings = destinationsConfiguration.S3Settings;
        task.Configuration.GlacierSettings = destinationsConfiguration.GlacierSettings;
        task.Configuration.AzureSettings = destinationsConfiguration.AzureSettings;
        task.Configuration.GoogleCloudSettings = destinationsConfiguration.GoogleCloudSettings;
        task.Configuration.FtpSettings = destinationsConfiguration.FtpSettings;

        var run = Assert.Single(Calculate([task], maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 0), to: LocalTimeInUtc(18, 0)));

        Assert.Equal(expected, run.Destinations.Select(destination => (destination.Type, destination.Location)));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void BackupsRunningOverTheLimitDelayTheNextRunUntilAPlaceIsFree()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("RunningA", taskId: 1, fullBackupFrequency: "0 0 * * *", nextBackup: LocalTimeInUtc(9, 30), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(0, 0).AddDays(-1),
                running: new ServerBackupRunner.RunningBackupStart(StartedAtUtc: LocalTimeInUtc(9, 30), IsFull: true, BackupTimeUtc: LocalTimeInUtc(9, 30))),
            CreateTask("RunningB", taskId: 2, fullBackupFrequency: "0 0 * * *", nextBackup: LocalTimeInUtc(9, 30), nextBackupIsFull: true, fullBackupDurationInMs: TwoHoursInMs,
                lastFullBackup: LocalTimeInUtc(0, 0).AddDays(-1),
                running: new ServerBackupRunner.RunningBackupStart(StartedAtUtc: LocalTimeInUtc(9, 30), IsFull: true, BackupTimeUtc: LocalTimeInUtc(9, 30))),
            CreateTask("Waiting", taskId: 3, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1))
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 45), to: LocalTimeInUtc(13, 0));

        var run = Assert.Single(runs, run => run.DatabaseName == "Waiting");
        Assert.Equal(LocalTimeInUtc(11, 30), run.EstimatedStart);
        Assert.Equal(UpcomingBackupReason.ConcurrentBackupsLimit, run.Reason);
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void AWindowStartingAfterNowHidesTheRunsThatEndBeforeItWhileTheirPlacesStillDelayTheRunsInIt()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Running", taskId: 1, fullBackupFrequency: "0 8 * * *", nextBackup: LocalTimeInUtc(8, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs + ThirtyMinutesInMs,
                lastFullBackup: LocalTimeInUtc(8, 0).AddDays(-1),
                running: new ServerBackupRunner.RunningBackupStart(StartedAtUtc: LocalTimeInUtc(8, 0), IsFull: true, BackupTimeUtc: LocalTimeInUtc(8, 0))),
            CreateTask("Long", taskId: 2, fullBackupFrequency: "0 9 * * *", nextBackup: LocalTimeInUtc(9, 0), nextBackupIsFull: true, fullBackupDurationInMs: ThreeHoursInMs,
                lastFullBackup: LocalTimeInUtc(9, 0).AddDays(-1)),
            CreateTask("Waiting", taskId: 3, fullBackupFrequency: "30 11 * * *", nextBackup: LocalTimeInUtc(11, 30), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(11, 30).AddDays(-1))
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 0), to: LocalTimeInUtc(14, 0), from: LocalTimeInUtc(11, 0));

        Assert.Equal(["Long", "Waiting"], runs.Select(run => run.DatabaseName));
        Assert.Equal([LocalTimeInUtc(9, 30), LocalTimeInUtc(12, 30)], runs.Select(run => run.EstimatedStart));
        Assert.Equal([LocalTimeInUtc(9, 0), LocalTimeInUtc(11, 30)], runs.Select(run => run.ScheduledStart));
        Assert.All(runs, run => Assert.Equal((UpcomingBackupStatus.WillLikelyWait, (UpcomingBackupReason?)UpcomingBackupReason.ConcurrentBackupsLimit), (run.Status, run.Reason)));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void AnIdleDatabaseWithoutChangesSkipsItsIncrementalsWithoutAPlaceUntilAFullBackupWakesIt()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Idle", taskId: 1, fullBackupFrequency: "0 12 * * *", incrementalBackupFrequency: "0 * * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: false,
                fullBackupDurationInMs: OneHourInMs, incrementalBackupDurationInMs: TenMinutesInMs, lastFullBackup: LocalTimeInUtc(12, 0).AddDays(-1), lastIncrementalBackup: LocalTimeInUtc(9, 0),
                isDatabaseIdle: true, idleSince: LocalTimeInUtc(1, 30), maxIdleTime: TimeSpan.FromMinutes(15)),
            CreateTask("Busy", taskId: 2, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1))
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 30), to: LocalTimeInUtc(13, 30));

        var busyRun = Assert.Single(runs, run => run.DatabaseName == "Busy");
        Assert.Equal((LocalTimeInUtc(10, 0), UpcomingBackupStatus.OnTime), (busyRun.EstimatedStart, busyRun.Status));

        var idleRuns = runs.Where(run => run.DatabaseName == "Idle").ToList();
        Assert.Equal([LocalTimeInUtc(10, 0), LocalTimeInUtc(11, 0), LocalTimeInUtc(12, 0), LocalTimeInUtc(13, 0)], idleRuns.Select(run => run.EstimatedStart));
        Assert.Equal([LocalTimeInUtc(10, 0), LocalTimeInUtc(11, 0), LocalTimeInUtc(12, 0), LocalTimeInUtc(12, 0)], idleRuns.Select(run => run.ScheduledStart));
        Assert.Equal([BackupKind.Incremental, BackupKind.Incremental, BackupKind.Full, BackupKind.Incremental], idleRuns.Select(run => run.BackupKind));
        Assert.Equal([UpcomingBackupStatus.WillLikelyBeSkipped, UpcomingBackupStatus.WillLikelyBeSkipped, UpcomingBackupStatus.OnTime, UpcomingBackupStatus.WillLikelyWait],
            idleRuns.Select(run => run.Status));
        Assert.Equal([UpcomingBackupReason.DatabaseIdle, UpcomingBackupReason.DatabaseIdle, null, UpcomingBackupReason.PreviousBackupStillRunning], idleRuns.Select(run => run.Reason));
        Assert.Equal([LocalTimeInUtc(1, 30), LocalTimeInUtc(1, 30), null, null], idleRuns.Select(run => run.IdleSince));
        Assert.Equal([null, null, OneHourInMs, TenMinutesInMs], idleRuns.Select(run => run.EstimatedDurationInMs));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void AnIdleDatabaseHeldPastSeveralIncrementalsSkipsTheHeldOneAndThenTheOverdueOneLikeTheRunner()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Idle", taskId: 1, fullBackupFrequency: "0 0 * * 0", incrementalBackupFrequency: "0 * * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: false,
                incrementalBackupDurationInMs: OneMinuteInMs, lastFullBackup: LocalTimeInUtc(0, 0), lastIncrementalBackup: LocalTimeInUtc(9, 0), isDatabaseIdle: true)
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 30), to: LocalTimeInUtc(13, 30), heldUntil: LocalTimeInUtc(12, 30), heldReason: "The server is low on memory.");

        Assert.Equal([LocalTimeInUtc(12, 30), LocalTimeInUtc(12, 30), LocalTimeInUtc(13, 0)], runs.Select(run => run.EstimatedStart));
        Assert.Equal([LocalTimeInUtc(10, 0), LocalTimeInUtc(11, 0), LocalTimeInUtc(13, 0)], runs.Select(run => run.ScheduledStart));
        Assert.All(runs, run => Assert.Equal((UpcomingBackupStatus.WillLikelyBeSkipped, (UpcomingBackupReason?)UpcomingBackupReason.DatabaseIdle), (run.Status, run.Reason)));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void AnIdleDatabaseIsIdleAgainOnceItsIdleTimePassesAfterTheBackupThatLoadedIt()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Idle", taskId: 1, fullBackupFrequency: "0 12 * * *", incrementalBackupFrequency: "0 * * * *", nextBackup: LocalTimeInUtc(11, 0), nextBackupIsFull: false,
                fullBackupDurationInMs: OneHourInMs, incrementalBackupDurationInMs: TenMinutesInMs, lastFullBackup: LocalTimeInUtc(12, 0).AddDays(-1), lastIncrementalBackup: LocalTimeInUtc(10, 0),
                isDatabaseIdle: true, maxIdleTime: TimeSpan.FromMinutes(15))
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(10, 30), to: LocalTimeInUtc(15, 30));

        Assert.Equal([LocalTimeInUtc(11, 0), LocalTimeInUtc(12, 0), LocalTimeInUtc(13, 0), LocalTimeInUtc(14, 0), LocalTimeInUtc(15, 0)], runs.Select(run => run.EstimatedStart));
        Assert.Equal([BackupKind.Incremental, BackupKind.Full, BackupKind.Incremental, BackupKind.Incremental, BackupKind.Incremental], runs.Select(run => run.BackupKind));
        Assert.Equal([UpcomingBackupStatus.WillLikelyBeSkipped, UpcomingBackupStatus.OnTime, UpcomingBackupStatus.WillLikelyWait, UpcomingBackupStatus.WillLikelyBeSkipped, UpcomingBackupStatus.WillLikelyBeSkipped],
            runs.Select(run => run.Status));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void AnIdleDatabaseStaysLoadedWhenAFullBackupIsDueSoonAfterItsIdleTime()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Idle", taskId: 1, fullBackupFrequency: "0 0 * * 0", incrementalBackupFrequency: "30 * * * *", nextBackup: LocalTimeInUtc(10, 30), nextBackupIsFull: false,
                incrementalBackupDurationInMs: OneMinuteInMs, lastFullBackup: LocalTimeInUtc(0, 0), lastIncrementalBackup: LocalTimeInUtc(9, 30), isDatabaseIdle: true,
                maxIdleTime: TimeSpan.FromMinutes(15)),
            CreateTask("Idle", taskId: 2, fullBackupFrequency: "0 11,12 * * *", nextBackup: LocalTimeInUtc(11, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneMinuteInMs,
                lastFullBackup: LocalTimeInUtc(12, 0).AddDays(-1), isDatabaseIdle: true, maxIdleTime: TimeSpan.FromMinutes(15), taskName: "Idle-full")
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(10, 0), to: LocalTimeInUtc(12, 45), keepIdleDatabaseLoadedBeforeBackup: TimeSpan.FromMinutes(90));

        var incrementals = runs.Where(run => run.TaskId == 1).ToList();
        Assert.Equal([LocalTimeInUtc(10, 30), LocalTimeInUtc(11, 30), LocalTimeInUtc(12, 30)], incrementals.Select(run => run.EstimatedStart));
        Assert.Equal([UpcomingBackupStatus.WillLikelyBeSkipped, UpcomingBackupStatus.OnTime, UpcomingBackupStatus.WillLikelyBeSkipped], incrementals.Select(run => run.Status));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void AnIdleDatabaseWithChangesRunsItsNextIncrementalAndSkipsTheNextOnesOnceItsIdleTimePasses()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Idle", taskId: 1, fullBackupFrequency: "0 0 * * 0", incrementalBackupFrequency: "0 * * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: false,
                incrementalBackupDurationInMs: TenMinutesInMs, lastFullBackup: LocalTimeInUtc(0, 0), lastIncrementalBackup: LocalTimeInUtc(9, 0), isDatabaseIdle: true,
                hasChangesSinceLastBackup: true, maxIdleTime: TimeSpan.FromMinutes(15))
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 30), to: LocalTimeInUtc(12, 30));

        Assert.Equal([LocalTimeInUtc(10, 0), LocalTimeInUtc(11, 0), LocalTimeInUtc(12, 0)], runs.Select(run => run.EstimatedStart));
        Assert.Equal([UpcomingBackupStatus.OnTime, UpcomingBackupStatus.WillLikelyBeSkipped, UpcomingBackupStatus.WillLikelyBeSkipped], runs.Select(run => run.Status));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void AnIdleDatabaseStaysLoadedWhenAnIncrementalWithChangesIsDueSoonAfterItsIdleTime()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Idle", taskId: 1, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneMinuteInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1), isDatabaseIdle: true, maxIdleTime: TimeSpan.FromMinutes(15), taskName: "Idle-full"),
            CreateTask("Idle", taskId: 2, fullBackupFrequency: "0 0 * * 0", incrementalBackupFrequency: "0 11 * * *", nextBackup: LocalTimeInUtc(11, 0), nextBackupIsFull: false,
                incrementalBackupDurationInMs: OneMinuteInMs, lastFullBackup: LocalTimeInUtc(0, 0), lastIncrementalBackup: LocalTimeInUtc(11, 0).AddDays(-1), isDatabaseIdle: true,
                hasChangesSinceLastBackup: true, maxIdleTime: TimeSpan.FromMinutes(15), taskName: "Idle-changed"),
            CreateTask("Idle", taskId: 3, fullBackupFrequency: "0 0 * * 0", incrementalBackupFrequency: "30 * * * *", nextBackup: LocalTimeInUtc(10, 30), nextBackupIsFull: false,
                incrementalBackupDurationInMs: OneMinuteInMs, lastFullBackup: LocalTimeInUtc(0, 0), lastIncrementalBackup: LocalTimeInUtc(9, 30), isDatabaseIdle: true,
                maxIdleTime: TimeSpan.FromMinutes(15), taskName: "Idle-unchanged")
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 3, now: LocalTimeInUtc(9, 45), to: LocalTimeInUtc(11, 45), keepIdleDatabaseLoadedBeforeBackup: TimeSpan.FromMinutes(60));

        var changedRun = Assert.Single(runs, run => run.TaskId == 2);
        Assert.Equal((LocalTimeInUtc(11, 0), UpcomingBackupStatus.OnTime), (changedRun.EstimatedStart, changedRun.Status));

        var unchangedRuns = runs.Where(run => run.TaskId == 3).ToList();
        Assert.Equal([LocalTimeInUtc(10, 30), LocalTimeInUtc(11, 30)], unchangedRuns.Select(run => run.EstimatedStart));
        Assert.Equal([UpcomingBackupStatus.OnTime, UpcomingBackupStatus.WillLikelyBeSkipped], unchangedRuns.Select(run => run.Status));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void ARunningBackupWithoutATaskHoldsItsPlaceWithoutARow()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Waiting", taskId: 1, fullBackupFrequency: "59 9 * * *", nextBackup: LocalTimeInUtc(9, 59), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(9, 59).AddDays(-1)),
            UpcomingBackupsInput.BackupTaskInput.ForBackupWithoutState("OneTime", LocalTimeInUtc(9, 59))
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 59), to: LocalTimeInUtc(12, 0));

        var run = Assert.Single(runs);
        Assert.Equal(("Waiting", UpcomingBackupStatus.WillLikelyWait, LocalTimeInUtc(10, 0)), (run.DatabaseName, run.Status, run.EstimatedStart));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void AnIdleDatabaseWithTheMarkerFileSkipsItsIncrementalsWithoutChangesAndWontRunTheOtherBackupsLikeTheRunner()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Unchanged", taskId: 1, fullBackupFrequency: "0 12 * * *", incrementalBackupFrequency: "0 * * * *", nextBackup: LocalTimeInUtc(10, 0),
                nextBackupIsFull: false, incrementalBackupDurationInMs: TenMinutesInMs, lastFullBackup: LocalTimeInUtc(12, 0).AddDays(-1),
                lastIncrementalBackup: LocalTimeInUtc(9, 0), isDatabaseIdle: true, maxIdleTime: TimeSpan.FromMinutes(15), areOngoingTasksDisabledByMarker: true),
            CreateTask("Changed", taskId: 2, fullBackupFrequency: "0 0 * * 0", incrementalBackupFrequency: "30 * * * *", nextBackup: LocalTimeInUtc(10, 30),
                nextBackupIsFull: false, incrementalBackupDurationInMs: TenMinutesInMs, lastFullBackup: LocalTimeInUtc(0, 0), lastIncrementalBackup: LocalTimeInUtc(9, 30),
                isDatabaseIdle: true, hasChangesSinceLastBackup: true, maxIdleTime: TimeSpan.FromMinutes(15), areOngoingTasksDisabledByMarker: true)
        };

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 30), to: LocalTimeInUtc(14, 15));

        var unchangedRuns = runs.Where(run => run.DatabaseName == "Unchanged").ToList();
        Assert.Equal([LocalTimeInUtc(10, 0), LocalTimeInUtc(11, 0), LocalTimeInUtc(12, 0), LocalTimeInUtc(13, 0), LocalTimeInUtc(12, 0), LocalTimeInUtc(14, 0), LocalTimeInUtc(12, 0)],
            unchangedRuns.Select(run => run.ScheduledStart));
        Assert.Equal([BackupKind.Incremental, BackupKind.Incremental, BackupKind.Full, BackupKind.Incremental, BackupKind.Full, BackupKind.Incremental, BackupKind.Full],
            unchangedRuns.Select(run => run.BackupKind));
        Assert.Equal<(UpcomingBackupStatus, UpcomingBackupReason?)>(
        [
            (UpcomingBackupStatus.WillLikelyBeSkipped, UpcomingBackupReason.DatabaseIdle),
            (UpcomingBackupStatus.WillLikelyBeSkipped, UpcomingBackupReason.DatabaseIdle),
            (UpcomingBackupStatus.WontRun, UpcomingBackupReason.TasksDisabledByMarker),
            (UpcomingBackupStatus.WillLikelyBeSkipped, UpcomingBackupReason.DatabaseIdle),
            (UpcomingBackupStatus.WontRun, UpcomingBackupReason.TasksDisabledByMarker),
            (UpcomingBackupStatus.WillLikelyBeSkipped, UpcomingBackupReason.DatabaseIdle),
            (UpcomingBackupStatus.WontRun, UpcomingBackupReason.TasksDisabledByMarker)
        ], unchangedRuns.Select(run => (run.Status, run.Reason)));

        var changedRuns = runs.Where(run => run.DatabaseName == "Changed").ToList();
        Assert.Equal([LocalTimeInUtc(10, 30), LocalTimeInUtc(11, 30), LocalTimeInUtc(12, 30), LocalTimeInUtc(13, 30)], changedRuns.Select(run => run.ScheduledStart));
        Assert.All(changedRuns, run => Assert.Equal((UpcomingBackupStatus.WontRun, (UpcomingBackupReason?)UpcomingBackupReason.TasksDisabledByMarker), (run.Status, run.Reason)));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void TheTimelineCountsTheOverlapsWithARequestedRunAlsoOfRunsThatStartedBeforeIt()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Other", taskId: 1, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: ThirtyMinutesInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1), taskName: "Other-before", isRequested: false, countsForOverlaps: true),
            CreateTask("Other", taskId: 2, fullBackupFrequency: "45 10 * * *", nextBackup: LocalTimeInUtc(10, 45), nextBackupIsFull: true, fullBackupDurationInMs: ThirtyMinutesInMs,
                lastFullBackup: LocalTimeInUtc(10, 45).AddDays(-1), taskName: "Other-into", isRequested: false, countsForOverlaps: true),
            CreateTask("Matching", taskId: 3, fullBackupFrequency: "0 11 * * *", nextBackup: LocalTimeInUtc(11, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(11, 0).AddDays(-1)),
            CreateTask("Other", taskId: 4, fullBackupFrequency: "30 11 * * *", nextBackup: LocalTimeInUtc(11, 30), nextBackupIsFull: true, fullBackupDurationInMs: ThirtyMinutesInMs,
                lastFullBackup: LocalTimeInUtc(11, 30).AddDays(-1), taskName: "Other-during", isRequested: false, countsForOverlaps: true)
        };

        var timeline = CalculateTimeline(tasks, maxConcurrentBackups: 4, now: LocalTimeInUtc(10, 0), to: LocalTimeInUtc(13, 0), bucketSize: TimeSpan.FromHours(1));

        Assert.Equal("Matching", Assert.Single(timeline.Rows).DatabaseName);
        var overlap = Assert.Single(timeline.Overlaps);
        Assert.Equal((LocalTimeInUtc(11, 0), (long)TimeSpan.FromMinutes(45).TotalMilliseconds), (overlap.Start, overlap.DurationInMs));
        Assert.Equal([("Matching", "Matching-backup"), ("Other", "Other-during"), ("Other", "Other-into")], overlap.Tasks.Select(task => (task.DatabaseName, task.TaskName)));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void ATaskThatWontRunShowsEveryScheduleTimeInTheWindowAndHoldsNoPlace()
    {
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Disabled", taskId: 1, fullBackupFrequency: "0 12 * * *", incrementalBackupFrequency: "0 * * * *", nextBackup: null, isResponsible: false,
                wontRunReason: UpcomingBackupReason.BackupTaskDisabled),
            CreateTask("Other", taskId: 2, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1))
        };
        tasks[0].Configuration.Disabled = true;

        var runs = Calculate(tasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 30), to: LocalTimeInUtc(13, 0));

        var wontRunRuns = runs.Where(run => run.DatabaseName == "Disabled").ToList();
        Assert.Equal([LocalTimeInUtc(10, 0), LocalTimeInUtc(11, 0), LocalTimeInUtc(12, 0), LocalTimeInUtc(13, 0)], wontRunRuns.Select(run => run.EstimatedStart));
        Assert.Equal([BackupKind.Incremental, BackupKind.Incremental, BackupKind.Full, BackupKind.Incremental], wontRunRuns.Select(run => run.BackupKind));
        Assert.All(wontRunRuns, run =>
        {
            Assert.Equal(run.EstimatedStart, run.ScheduledStart);
            Assert.Equal((UpcomingBackupStatus.WontRun, (UpcomingBackupReason?)UpcomingBackupReason.BackupTaskDisabled), (run.Status, run.Reason));
        });

        var otherRun = Assert.Single(runs, run => run.DatabaseName == "Other");
        Assert.Equal((LocalTimeInUtc(10, 0), UpcomingBackupStatus.OnTime), (otherRun.EstimatedStart, otherRun.Status));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void ARunningBackupOfATaskDisabledWhileItRunsKeepsItsEstimateAndTheNextRunsWontRunWithoutOne()
    {
        var task = CreateTask("Disabled", taskId: 1, fullBackupFrequency: "0 12 * * *", incrementalBackupFrequency: "0 * * * *", nextBackup: null,
            fullBackupDurationInMs: OneHourInMs, incrementalBackupDurationInMs: OneHourInMs, lastFullBackup: LocalTimeInUtc(12, 0).AddDays(-1), lastIncrementalBackup: LocalTimeInUtc(8, 0),
            running: new ServerBackupRunner.RunningBackupStart(StartedAtUtc: LocalTimeInUtc(9, 0), IsFull: false, BackupTimeUtc: LocalTimeInUtc(9, 0)), isResponsible: false,
            wontRunReason: UpcomingBackupReason.BackupTaskDisabled);
        task.Configuration.Disabled = true;

        var runs = Calculate([task], maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 30), to: LocalTimeInUtc(13, 0));

        Assert.Equal([LocalTimeInUtc(9, 0), LocalTimeInUtc(10, 0), LocalTimeInUtc(11, 0), LocalTimeInUtc(12, 0), LocalTimeInUtc(13, 0)], runs.Select(run => run.EstimatedStart));
        Assert.Equal([BackupKind.Incremental, BackupKind.Incremental, BackupKind.Incremental, BackupKind.Full, BackupKind.Incremental], runs.Select(run => run.BackupKind));
        Assert.Equal([UpcomingBackupStatus.Running, UpcomingBackupStatus.WontRun, UpcomingBackupStatus.WontRun, UpcomingBackupStatus.WontRun, UpcomingBackupStatus.WontRun],
            runs.Select(run => run.Status));
        Assert.Equal([null, UpcomingBackupReason.BackupTaskDisabled, UpcomingBackupReason.BackupTaskDisabled, UpcomingBackupReason.BackupTaskDisabled, UpcomingBackupReason.BackupTaskDisabled],
            runs.Select(run => run.Reason));
        Assert.Equal([OneHourInMs, null, null, null, null], runs.Select(run => run.EstimatedDurationInMs));
        Assert.Equal([RunsForEstimate, 0, 0, 0, 0], runs.Select(run => run.EstimatedFromRunsCount));
    }

    [RavenFact(RavenTestCategory.BackupExportImport)]
    public void ACancelledCalculationStopsBeforeTheNextTaskOrTheNextEvent()
    {
        var runningTasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("Running", taskId: 1, fullBackupFrequency: "0 9 * * *", nextBackup: LocalTimeInUtc(9, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(9, 0).AddDays(-1),
                running: new ServerBackupRunner.RunningBackupStart(StartedAtUtc: LocalTimeInUtc(9, 0), IsFull: true, BackupTimeUtc: LocalTimeInUtc(9, 0)))
        };

        using (var cts = new CancellationTokenSource())
        {
            var runs = new List<UpcomingBackupRun>();
            cts.Cancel();

            Assert.Throws<OperationCanceledException>(() =>
                CreateCalculator(runningTasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 30), to: LocalTimeInUtc(18, 0), onRun: (run, _) => runs.Add(run)).Calculate(cts.Token));
            Assert.Empty(runs);
        }

        var dueTasks = new List<UpcomingBackupsInput.BackupTaskInput>
        {
            CreateTask("A", taskId: 1, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1)),
            CreateTask("B", taskId: 2, fullBackupFrequency: "0 10 * * *", nextBackup: LocalTimeInUtc(10, 0), nextBackupIsFull: true, fullBackupDurationInMs: OneHourInMs,
                lastFullBackup: LocalTimeInUtc(10, 0).AddDays(-1))
        };

        using (var cts = new CancellationTokenSource())
        {
            var runs = new List<UpcomingBackupRun>();

            Assert.Throws<OperationCanceledException>(() => CreateCalculator(dueTasks, maxConcurrentBackups: 1, now: LocalTimeInUtc(9, 30), to: LocalTimeInUtc(18, 0), onRun: (run, _) =>
            {
                runs.Add(run);
                cts.Cancel();
            }).Calculate(cts.Token));
            Assert.Equal(["A"], runs.Select(run => run.DatabaseName));
        }
    }

    private static List<UpcomingBackupRun> Calculate(List<UpcomingBackupsInput.BackupTaskInput> tasks, int maxConcurrentBackups, DateTime now, DateTime to,
        DateTime? heldUntil = null, string heldReason = null, TimeSpan keepIdleDatabaseLoadedBeforeBackup = default, DateTime? from = null)
    {
        var runs = new List<UpcomingBackupRun>();

        CreateCalculator(tasks, maxConcurrentBackups, now, to, onRun: (run, _) => runs.Add(run), heldUntil, heldReason, keepIdleDatabaseLoadedBeforeBackup, from)
            .Calculate(CancellationToken.None);

        return runs;
    }

    private static UpcomingBackupsTimeline CalculateTimeline(List<UpcomingBackupsInput.BackupTaskInput> tasks, int maxConcurrentBackups, DateTime now, DateTime to, TimeSpan bucketSize)
    {
        var timeline = UpcomingBackupsTimeline.ForQuery(new UpcomingBackupsQuery { From = now, To = to }, new BackupTimelineBuckets(now, bucketSize.Ticks, now, to));

        CreateCalculator(tasks, maxConcurrentBackups, now, to, onRun: timeline.Add).Calculate(CancellationToken.None);
        timeline.AddOverlaps();

        return timeline;
    }

    private static UpcomingBackupsCalculator CreateCalculator(List<UpcomingBackupsInput.BackupTaskInput> tasks, int maxConcurrentBackups, DateTime now, DateTime to,
        Action<UpcomingBackupRun, bool> onRun, DateTime? heldUntil = null, string heldReason = null, TimeSpan keepIdleDatabaseLoadedBeforeBackup = default, DateTime? from = null)
    {
        return new UpcomingBackupsCalculator(new UpcomingBackupsInput
        {
            NodeTag = "A",
            Now = now,
            From = from ?? now,
            To = to,
            MaxConcurrentBackups = maxConcurrentBackups,
            BackupRunnerFrequency = TimeSpan.FromMinutes(1),
            KeepIdleDatabaseLoadedBeforeBackup = keepIdleDatabaseLoadedBeforeBackup,
            HeldUntil = heldUntil,
            HeldReason = heldReason,
            TasksInQueueOrder = tasks
        }, onRun);
    }

    private static UpcomingBackupsInput.BackupTaskInput CreateTask(string database, long taskId, DateTime? nextBackup, bool nextBackupIsFull = false,
        string fullBackupFrequency = null, string incrementalBackupFrequency = null, long? fullBackupDurationInMs = null, long? incrementalBackupDurationInMs = null,
        DateTime? lastFullBackup = null, DateTime? lastIncrementalBackup = null, int? shardNumber = null, ServerBackupRunner.RunningBackupStart running = null,
        bool isResponsible = true, bool isDatabaseIdle = false, bool hasChangesSinceLastBackup = false, TimeSpan? maxIdleTime = null, string taskName = null,
        DateTime? originalBackupTime = null, DateTime? delayUntil = null, UpcomingBackupReason? wontRunReason = null, DateTime? idleSince = null,
        bool areOngoingTasksDisabledByMarker = false, bool isRequested = true, bool countsForOverlaps = false)
    {
        return new UpcomingBackupsInput.BackupTaskInput
        {
            OriginalDatabaseName = database,
            ShardNumber = shardNumber,
            Configuration = new PeriodicBackupConfiguration
            {
                TaskId = taskId,
                Name = taskName ?? $"{database}-backup",
                FullBackupFrequency = fullBackupFrequency,
                IncrementalBackupFrequency = incrementalBackupFrequency,
                LocalSettings = new LocalSettings { FolderPath = "/backups" }
            },
            IsResponsible = isResponsible,
            WontRunReason = wontRunReason,
            IsRequested = isRequested,
            CountsForOverlaps = countsForOverlaps,
            IsDatabaseIdle = isDatabaseIdle,
            AreOngoingTasksDisabledByMarker = areOngoingTasksDisabledByMarker,
            IdleSince = isDatabaseIdle ? idleSince ?? LocalTimeInUtc(1, 30) : null,
            HasChangesSinceLastBackup = hasChangesSinceLastBackup,
            MaxIdleTime = isDatabaseIdle ? maxIdleTime ?? TimeSpan.FromMinutes(15) : TimeSpan.Zero,
            NextBackup = nextBackup.HasValue
                ? new NextBackup { TaskId = taskId, DateTime = nextBackup.Value, IsFull = nextBackupIsFull, OriginalBackupTime = originalBackupTime }
                : null,
            DelayUntil = delayUntil,
            Running = running,
            LastFullBackup = lastFullBackup,
            LastIncrementalBackup = lastIncrementalBackup,
            FullBackupDurationEstimate = GetEstimate(fullBackupDurationInMs),
            IncrementalBackupDurationEstimate = GetEstimate(incrementalBackupDurationInMs)
        };
    }

    private static BackupDurationEstimate GetEstimate(long? durationInMs) => new(durationInMs, durationInMs.HasValue ? RunsForEstimate : 0);

    private static DateTime LocalTimeInUtc(int hour, int minute) => new DateTime(2026, 1, 5, hour, minute, 0, DateTimeKind.Local).ToUniversalTime();
}
