using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.IO.Compression;
using System.Threading;
using System.Threading.Tasks;
using NCrontab.Advanced;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Client.Documents.Smuggler;
using Raven.Client.Json.Serialization;
using Raven.Client.ServerWide.Operations;
using Raven.Client.Util;
using Raven.Server.Config;
using Raven.Server.Config.Settings;
using Raven.Server.Documents;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.PeriodicBackup.DirectUpload;
using Raven.Server.NotificationCenter;
using Raven.Server.Rachis;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Backups;
using Raven.Server.ServerWide.Commands.PeriodicBackup;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Server.Logging;
using Sparrow.Server.Utils;
using Sparrow.Utils;
using Voron;
using BackupConfiguration = Raven.Client.Documents.Operations.Backups.BackupConfiguration;

namespace Raven.Server.Utils;

public static class BackupUtils
{
    internal static BackupTask GetBackupTask(DocumentDatabase database, BackupParameters backupParameters, BackupConfiguration configuration, OperationCancelToken token, RavenLogger logger, ServerBackupRunner.TestingStuff forTestingPurposes = null)
    {
        return configuration.BackupUploadMode == BackupUploadMode.DirectUpload
            ? new DirectUploadBackupTask(database, backupParameters, configuration, token, logger, forTestingPurposes)
            : new BackupTask(database, backupParameters, configuration, token, logger, forTestingPurposes);
    }

    internal static async Task<Stream> GetDecompressionStreamAsync(Stream stream, CancellationToken token = default)
    {
        var buffer = new byte[4];

        var read = await stream.ReadAsync(buffer, 0, buffer.Length, token).ConfigureAwait(false);
        if (read == 0)
            throw new InvalidOperationException("Empty stream");

        var backupStream = new BackupStream(stream, buffer);

        if (read != buffer.Length)
            return backupStream;

        const uint zstdMagicNumber = 0xFD2FB528;
        var uintMagicNumber = BitConverter.ToUInt32(buffer);
        if (uintMagicNumber == zstdMagicNumber)
            return ZstdStream.Decompress(backupStream);

        if (buffer[0] == 0x1F && buffer[1] == 0x8B)
            return new GZipStream(backupStream, CompressionMode.Decompress);

        return backupStream;
    }

    /// <param name="zstdWorkers">Worker threads compressing a Zstd stream, 0 compresses on the calling thread.</param>
    internal static Stream GetCompressionStream(Stream stream, ExportCompressionAlgorithm compressionAlgorithm, CompressionLevel compressionLevel, int zstdWorkers = 0)
    {
        switch (compressionAlgorithm)
        {
            case ExportCompressionAlgorithm.Gzip:
                return new GZipStream(stream, compressionLevel, leaveOpen: true);
            case ExportCompressionAlgorithm.Zstd:
                if (compressionLevel == CompressionLevel.NoCompression)
                    return new LeaveOpenStream(stream);

                return ZstdStream.Compress(stream, compressionLevel, leaveOpen: true, zstdWorkers);
            default:
                throw new ArgumentOutOfRangeException();
        }
    }

    internal static BackupInfo GetBackupInfo(BackupInfoParameters parameters)
    {
        var oneTimeBackupStatus = GetBackupStatusFromCluster(parameters.Context, parameters.DatabaseName, taskId: 0L);

        if ((parameters.PeriodicBackups == null || parameters.PeriodicBackups.Count == 0) && oneTimeBackupStatus == null)
            return null;

        var lastBackup = 0L;
        PeriodicBackupStatus lastBackupStatus = null;
        var intervalUntilNextBackupInSec = long.MaxValue;
        if (oneTimeBackupStatus?.LastFullBackup != null && oneTimeBackupStatus.LastFullBackup.Value.Ticks > lastBackup)
        {
            lastBackup = oneTimeBackupStatus.LastFullBackup.Value.Ticks;
            lastBackupStatus = oneTimeBackupStatus;
        }

        foreach (var periodicBackup in parameters.PeriodicBackups ?? [])
        {
            // status is saved locally before it's saved to cluster, so it's guaranteed to be most up to date status for this node
            var status = ComparePeriodicBackupStatus(periodicBackup.Configuration.TaskId,
                backupStatus: GetBackupStatusFromCluster(parameters.Context, parameters.DatabaseName, periodicBackup.Configuration.TaskId),
                inMemoryBackupStatus: periodicBackup.BackupStatus);

            if (status.LastFullBackup != null && status.LastFullBackup.Value.Ticks > lastBackup)
            {
                lastBackup = status.LastFullBackup.Value.Ticks;
                lastBackupStatus = status;
            }

            if (status.LastIncrementalBackup != null && status.LastIncrementalBackup.Value.Ticks > lastBackup)
            {
                lastBackup = status.LastIncrementalBackup.Value.Ticks;
                lastBackupStatus = status;
            }

            var nextBackup = GetNextBackupDetails(new NextBackupDetailsParameters
            {
                // OnParsingError and OnMissingNextBackupInfo are null's - for skipping error messages notification and log
                Configuration = periodicBackup.Configuration,
                BackupStatus = status,
                NodeTag = RachisConsensus.ReadNodeTag(parameters.Context)
            });
            if (nextBackup == null)
                continue;

            if (nextBackup.TimeSpan.Ticks < intervalUntilNextBackupInSec)
                intervalUntilNextBackupInSec = nextBackup.TimeSpan.Ticks;
        }

        return new BackupInfo
        {
            LastBackup = lastBackup == 0L ? null : new DateTime(lastBackup),
            IntervalUntilNextBackupInSec = intervalUntilNextBackupInSec == long.MaxValue ? 0 : new TimeSpan(intervalUntilNextBackupInSec).TotalSeconds,
            BackupTaskType = lastBackupStatus?.TaskId == 0 ? BackupTaskType.OneTime : BackupTaskType.Periodic,
            Destinations = AddDestinations(lastBackupStatus)
        };
    }

    internal static PeriodicBackupStatus GetBackupStatusFromCluster(ClusterOperationContext context, string databaseName, long taskId)
    {
        using var statusBlittable = GetBackupStatusFromClusterBlittable(context, databaseName, taskId);

        if (statusBlittable == null)
            return null;

        var periodicBackupStatusJson = JsonDeserializationClient.PeriodicBackupStatus(statusBlittable);
        return periodicBackupStatusJson;
    }

    internal static BlittableJsonReaderObject GetBackupStatusFromClusterBlittable(ClusterOperationContext context, string databaseName, long taskId)
    {
        var lowerName = PeriodicBackupStatus.GenerateItemName(databaseName, taskId).ToLowerInvariant();
        using (Slice.From(context.Allocator, lowerName, out Slice key))
        {
            return ClusterStateMachine.ReadInternal(context, out _, key);
        }
    }

    internal static BlittableJsonReaderObject GetResponsibleNodeInfoFromCluster<TTransaction>(TransactionOperationContext<TTransaction> context, string databaseName, long taskId)
        where TTransaction : RavenTransaction
    {
        var lowerName = ResponsibleNodeInfo.GenerateItemName(databaseName, taskId).ToLowerInvariant();
        using (Slice.From(context.Allocator, lowerName, out Slice key))
        {
            return ClusterStateMachine.ReadInternal(context, out _, key);
        }
    }

    internal static long GetTasksCountOnNode(ServerStore serverStore, string databaseName, ClusterOperationContext context)
    {
        var count = 0L;

        var prefix = ResponsibleNodeInfo.GetPrefix(databaseName);
        foreach (var keyValue in ClusterStateMachine.ReadValuesStartingWith(context, prefix))
        {
            if (keyValue.Value.TryGet(nameof(ResponsibleNodeInfo.ResponsibleNode), out string currentResponsibleNode) == false)
                continue;

            if (currentResponsibleNode != serverStore.NodeTag)
                continue;

            count++;
        }

        return count;
    }

    internal static string GetResponsibleNodeTag(ServerStore serverStore, string databaseName, long taskId)
    {
        using (serverStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (context.OpenReadTransaction())
        {
            return GetResponsibleNodeTag(context, databaseName, taskId);
        }
    }

    internal static string GetResponsibleNodeTag<TTransaction>(TransactionOperationContext<TTransaction> context, string databaseName, long taskId)
        where TTransaction : RavenTransaction
    {
        var blittable = GetResponsibleNodeInfoFromCluster(context, databaseName, taskId);
        if (blittable == null)
            return null;

        blittable.TryGet(nameof(ResponsibleNodeInfo.ResponsibleNode), out string responsibleNodeTag);
        return responsibleNodeTag;
    }

    internal static async ValueTask<string> WaitAndGetResponsibleNodeAsync(long taskId, DocumentDatabase database)
    {
        // task id == raft index
        // we must wait here to ensure that the task was actually created on this node
        await database.ServerStore.Cluster.WaitForIndexNotification(taskId);

        var nodeTag = database.ServerStore.ServerBackupRunner.WhoseTaskIsIt(database.Name, taskId);
        if (nodeTag == null)
        {
            // this can happen if the database was just created or if a new task that was just created
            // we'll wait for the cluster observer to give more time for the database stats to become stable,
            // and then we'll wait for the cluster observer to determine the responsible node for the backup

            var task = Task.Delay(database.Configuration.Cluster.StabilizationTime.AsTimeSpan + database.Configuration.Cluster.StabilizationTime.AsTimeSpan);

            while (true)
            {
                if (Task.WaitAny(new[] { task }, millisecondsTimeout: 100) == 0)
                {
                    throw new InvalidOperationException($"Couldn't find a node which is responsible for backup task id: {taskId}");
                }

                nodeTag = database.ServerStore.ServerBackupRunner.WhoseTaskIsIt(database.Name, taskId);
                if (nodeTag != null)
                    break;
            }
        }

        return nodeTag;
    }

    internal static PeriodicBackupStatus ComparePeriodicBackupStatus(long taskId, PeriodicBackupStatus backupStatus, PeriodicBackupStatus inMemoryBackupStatus)
    {
        if (backupStatus == null)
        {
            backupStatus = inMemoryBackupStatus ?? new PeriodicBackupStatus { TaskId = taskId };
        }
        else if (inMemoryBackupStatus?.Version > backupStatus.Version && inMemoryBackupStatus.NodeTag == backupStatus.NodeTag)
        {
            // the in memory backup status is more updated
            // and is of the same node (current one)
            backupStatus = inMemoryBackupStatus;
        }

        return backupStatus;
    }

    private static List<string> AddDestinations(PeriodicBackupStatus backupStatus)
    {
        if (backupStatus == null)
            return null;

        var destinations = new List<string>();
        if (backupStatus.UploadToAzure?.Skipped == false)
            destinations.Add(nameof(BackupConfiguration.BackupDestination.Azure));
        if (backupStatus.UploadToGlacier?.Skipped == false)
            destinations.Add(nameof(BackupConfiguration.BackupDestination.AmazonGlacier));
        if (backupStatus.UploadToFtp?.Skipped == false)
            destinations.Add(nameof(BackupConfiguration.BackupDestination.FTP));
        if (backupStatus.UploadToGoogleCloud?.Skipped == false)
            destinations.Add(nameof(BackupConfiguration.BackupDestination.GoogleCloud));
        if (backupStatus.UploadToS3?.Skipped == false)
            destinations.Add(nameof(BackupConfiguration.BackupDestination.AmazonS3));
        if (backupStatus.LocalBackup?.TempFolderUsed == false)
            destinations.Add(nameof(BackupConfiguration.BackupDestination.Local));
        if (destinations.Count == 0)
            destinations.Add(nameof(BackupConfiguration.BackupDestination.None));

        return destinations;
    }

    public static NextBackup GetNextBackupDetails(NextBackupDetailsParameters parameters)
    {
        var nowUtc = DateTime.UtcNow;

        var (lastFullBackupUtc, lastIncrementalBackupUtc) = GetLastBackupTimes(parameters.Configuration,
            parameters.BackupStatus?.LastFullBackupInternal, parameters.BackupStatus?.LastIncrementalBackupInternal, nowUtc);
        var nextFullBackup = GetNextBackupOccurrence(new NextBackupOccurrenceParameters
        {
            BackupFrequency = parameters.Configuration.FullBackupFrequency,
            Configuration = parameters.Configuration,
            LastBackupUtc = lastFullBackupUtc,
            OnParsingError = parameters.OnParsingError,
        });
        var nextIncrementalBackup = GetNextBackupOccurrence(new NextBackupOccurrenceParameters
        {
            BackupFrequency = parameters.Configuration.IncrementalBackupFrequency,
            Configuration = parameters.Configuration,
            LastBackupUtc = lastIncrementalBackupUtc,
            OnParsingError = parameters.OnParsingError
        });

        if (nextFullBackup == null && nextIncrementalBackup == null)
        {
            parameters.OnMissingNextBackupInfo?.Invoke(parameters.Configuration);
            return null;
        }

        Debug.Assert(parameters.Configuration.TaskId != 0);

        var isFullBackup = IsFullBackup(parameters.BackupStatus, parameters.Configuration, nextFullBackup, nextIncrementalBackup);
        var nextBackupTimeLocal = GetNextBackupDateTime(nextFullBackup, nextIncrementalBackup, parameters.BackupStatus?.DelayUntil);
        var nextBackupTimeUtc = nextBackupTimeLocal.ToUniversalTime();
        var timeSpan = nextBackupTimeUtc - nowUtc;

        TimeSpan nextBackupTimeSpan;
        if (timeSpan.Ticks <= 0 && parameters.BackupStatus != null)
        {
            // overdue backup of current node or first backup
            if (parameters.BackupStatus.NodeTag == parameters.NodeTag || parameters.BackupStatus.NodeTag == null)
            {
                // the backup will run now
                nextBackupTimeSpan = TimeSpan.Zero;
                nextBackupTimeUtc = nowUtc;
            }
            else
            {
                // overdue backup from other node
                nextBackupTimeSpan = TimeSpan.FromMinutes(1);
                nextBackupTimeUtc = nowUtc + nextBackupTimeSpan;
            }
        }
        else
        {
            nextBackupTimeSpan = timeSpan;
        }
        nextBackupTimeUtc = DateTime.SpecifyKind(nextBackupTimeUtc, DateTimeKind.Utc);
        return new NextBackup
        {
            TimeSpan = nextBackupTimeSpan,
            DateTime = nextBackupTimeUtc,
            OriginalBackupTime = parameters.BackupStatus?.OriginalBackupTime,
            IsFull = isFullBackup,
            TaskId = parameters.Configuration.TaskId
        };
    }

    internal static DateTime? GetNextBackupOccurrence(NextBackupOccurrenceParameters parameters)
    {
        if (string.IsNullOrWhiteSpace(parameters.BackupFrequency))
            return null;

        try
        {
            var backupParser = CrontabSchedule.Parse(parameters.BackupFrequency);
            return GetNextBackupOccurrence(backupParser, parameters.LastBackupUtc);
        }
        catch (Exception e)
        {
            parameters.OnParsingError?.Invoke(new OnParsingErrorParameters
            {
                Exception = e,
                BackupFrequency = parameters.BackupFrequency,
                Configuration = parameters.Configuration
            });

            return null;
        }
    }

    internal static DateTime GetBackupStartTime(DateTime nowUtc, DateTime scheduledTimeUtc, TimeSpan backupRunnerFrequency)
    {
        return nowUtc - scheduledTimeUtc > backupRunnerFrequency ? nowUtc : scheduledTimeUtc;
    }

    internal static (DateTime LastFullBackupUtc, DateTime LastIncrementalBackupUtc) GetLastBackupTimes(PeriodicBackupConfiguration configuration,
        DateTime? lastFullBackupUtc, DateTime? lastIncrementalBackupUtc, DateTime nowUtc)
    {
        return (lastFullBackupUtc ?? configuration.CreatedAt ?? nowUtc, lastIncrementalBackupUtc ?? lastFullBackupUtc ?? nowUtc);
    }

    private static DateTime GetNextBackupOccurrence(CrontabSchedule backupFrequency, DateTime lastBackupUtc)
    {
        return backupFrequency.GetNextOccurrence(lastBackupUtc.ToLocalTime());
    }

    internal static DateTime? GetNextBackupOccurrenceUtc(CrontabSchedule fullBackupFrequency, CrontabSchedule incrementalBackupFrequency,
        DateTime lastFullBackupUtc, DateTime lastIncrementalBackupUtc, out bool isFull)
    {
        DateTime? nextFullBackup = fullBackupFrequency == null ? null : GetNextBackupOccurrence(fullBackupFrequency, lastFullBackupUtc);
        DateTime? nextIncrementalBackup = incrementalBackupFrequency == null ? null : GetNextBackupOccurrence(incrementalBackupFrequency, lastIncrementalBackupUtc);

        if (nextFullBackup == null && nextIncrementalBackup == null)
        {
            isFull = false;
            return null;
        }

        var nextBackup = GetNextBackupDateTime(nextFullBackup, nextIncrementalBackup, delayUntil: null);
        isFull = nextBackup == nextFullBackup;
        return nextBackup.ToUniversalTime();
    }

    internal static CrontabSchedule ParseBackupFrequency(string backupFrequency)
    {
        if (string.IsNullOrWhiteSpace(backupFrequency))
            return null;

        try
        {
            return CrontabSchedule.Parse(backupFrequency);
        }
        catch (Exception)
        {
            return null;
        }
    }

    public static DateTime GetNextBackupDateTime(DateTime? nextFullBackup, DateTime? nextIncrementalBackup, DateTime? delayUntil)
    {
        Debug.Assert(nextFullBackup != null || nextIncrementalBackup != null);
        DateTime? nextBackup;

        if (nextFullBackup == null)
            nextBackup = nextIncrementalBackup;
        else if (nextIncrementalBackup == null)
            nextBackup = nextFullBackup;
        else
            nextBackup = nextFullBackup <= nextIncrementalBackup ? nextFullBackup.Value : nextIncrementalBackup.Value;

        return delayUntil.HasValue && delayUntil.Value.ToLocalTime() > nextBackup.Value
            ? delayUntil.Value.ToLocalTime() : nextBackup.Value;
    }

    private static bool IsFullBackup(PeriodicBackupStatus backupStatus,
        PeriodicBackupConfiguration configuration,
        DateTime? nextFullBackup, DateTime? nextIncrementalBackup)
    {
        if (backupStatus == null ||
            backupStatus?.LastFullBackup == null ||
            backupStatus.BackupType != configuration.BackupType ||
            backupStatus.LastEtag == null)
        {
            // Reasons to start a new full backup:
            // 1. we never ran a backup on this node before
            // 2. there is no previous full backup, we are going to create one now
            // 3. the backup type changed (e.g. from backup to snapshot)
            // 4. last etag wasn't updated

            return true;
        }

        // 1. there is a full backup setup but the next incremental backup wasn't setup
        // 2. there is a full backup setup and the next full backup is before the incremental one
        return nextFullBackup != null &&
               (nextIncrementalBackup == null || nextFullBackup <= nextIncrementalBackup);
    }

    internal static bool IsFullBackupRequired(PeriodicBackupStatus backupStatus, PeriodicBackupConfiguration configuration)
    {
        // check if we need to do a new full backup
        return backupStatus.LastFullBackup == null || // no full backup was previously performed
               backupStatus.BackupType != configuration.BackupType || // the backup type has changed
               backupStatus.LastEtag == null || // last document etag wasn't updated
               BackupConfiguration.CanBackupUsing(configuration.LocalSettings) &&
               BackupTask.DirectoryContainsBackupFiles(backupStatus.LocalBackup?.BackupDirectory, Raven.Client.Documents.Smuggler.BackupUtils.IsFullBackupOrSnapshot) == false; // the local folder already includes a full backup or snapshot
    }

    internal static bool HasChangesSinceLastBackup(PeriodicBackupStatus backupStatus, long lastEtag, string lastChangeVector, long etagForBackup)
    {
        return lastEtag != backupStatus.LastEtag ||
               lastChangeVector != backupStatus.LastDatabaseChangeVector ||
               etagForBackup != backupStatus.LastRaftIndex?.LastEtag;
    }

    public static PathSetting GetBackupTempPath(RavenConfiguration configuration, string dir, out PathSetting basePath)
    {
        basePath = configuration.Backup.TempPath ?? configuration.Storage.TempPath ?? configuration.Core.DataDirectory;
        return basePath.Combine(dir);
    }

    public static void SaveBackupStatus(PeriodicBackupStatus status, string databaseName, ServerStore serverStore, RavenLogger logger,
        BackupResult backupResult = default, Action<IOperationProgress> onProgress = default, OperationCancelToken operationCancelToken = default)
    {
        try
        {
            var raftId = RaftIdGenerator.NewId();
            
            AsyncHelpers.RunSync(async () =>
            {
                var index = await BackupHelper.RunWithRetriesAsync(maxRetries: 10, async () =>
                    {
                        // update backup status both locally and in cluster
                        var command = new UpdatePeriodicBackupStatusCommand(databaseName, raftId) { PeriodicBackupStatus = status };
                        var result = await serverStore.SendToLeaderAsync(command);
                        return result.Index;
                    },
                    infoMessage: "Saving the backup status in the cluster",
                    errorMessage: "Failed to save the backup status in the cluster",
                    backupResult, onProgress, operationCancelToken);

                await BackupHelper.RunWithRetriesAsync(maxRetries: 10, async () =>
                    {
                        await serverStore.WaitForCommitIndexChange(RachisConsensus.CommitIndexModification.GreaterOrEqual, index);
                        return default;
                    },
                    infoMessage: "Verifying that the backup status was successfully saved in the cluster",
                    errorMessage: "Failed to verify that the backup status was successfully saved in the cluster",
                    backupResult, onProgress, operationCancelToken);
            });

            if (logger.IsInfoEnabled)
                logger.Info($"Periodic backup status with task id {status.TaskId} was updated");
        }
        catch (Exception e)
        {
            string message = $"Error saving the periodic backup status in {nameof(UpdatePeriodicBackupStatusCommand)}";
            Exception fullException = e;
            try
            {
                // if cluster command failed then we save the status locally on our own
                if (serverStore.DatabaseInfoCache.BackupStatusStorage.TryInsert(status, databaseName))
                    message += $"{Environment.NewLine}Saving the local backup status directly succeeded";
                else
                    message += $"{Environment.NewLine}The local backup status was not saved, because the database no longer exists";
            }
            catch (Exception innerException)
            {
                message += $"{Environment.NewLine}Attempt at saving the local status directly failed as well";
                fullException = new AggregateException(e, innerException);
            }

            if (logger.IsErrorEnabled)
                logger.Error(message, fullException);

            backupResult?.AddError($"{message}{Environment.NewLine}{fullException}");
        }
    }

    public sealed class NextBackupOccurrenceParameters
    {
        public string BackupFrequency { get; set; }

        public DateTime LastBackupUtc { get; set; }

        public PeriodicBackupConfiguration Configuration { get; set; }

        public Action<OnParsingErrorParameters> OnParsingError { get; set; }
    }

    public sealed class OnParsingErrorParameters
    {
        public Exception Exception { get; set; }

        public string BackupFrequency { get; set; }

        public PeriodicBackupConfiguration Configuration { get; set; }
    }

    public sealed class NextBackupDetailsParameters
    {
        public PeriodicBackupConfiguration Configuration { get; set; }

        public PeriodicBackupStatus BackupStatus { get; set; }

        public string NodeTag { get; set; }

        public Action<OnParsingErrorParameters> OnParsingError { get; set; }

        public Action<PeriodicBackupConfiguration> OnMissingNextBackupInfo { get; set; }
    }

    public sealed class BackupInfoParameters
    {
        public ClusterOperationContext Context { get; set; }
        public List<(PeriodicBackupConfiguration Configuration, PeriodicBackupStatus BackupStatus)> PeriodicBackups { get; set; }
        public string DatabaseName { get; set; }
    }

}
