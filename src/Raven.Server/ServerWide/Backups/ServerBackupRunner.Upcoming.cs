using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using Raven.Client.Documents.Operations.Backups;
using Raven.Server.Config;
using Raven.Server.Config.Settings;
using Raven.Server.Documents;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.ServerWide.Backups.Policies.Database;
using Raven.Server.ServerWide.Backups.Policies.Server;
using Raven.Server.ServerWide.Backups.Upcoming;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;

namespace Raven.Server.ServerWide.Backups;

public partial class ServerBackupRunner
{
    internal UpcomingBackupsNode CalculateUpcomingBackups(DateTime from, DateTime to, Func<string, int?, bool> isRequested, Func<string, bool> countsForOverlaps,
        Action<UpcomingBackupRun, bool> onRun, CancellationToken token)
    {
        var now = _serverStore.Server.Time.GetUtcNow();
        var maxConcurrentBackups = ConcurrentBackups.MaxNumberOfConcurrentBackups;
        var runningBackupsPerDatabase = ConcurrentBackups.GetRunningBackupsPerDatabase();
        var tasks = new List<UpcomingBackupsInput.BackupTaskInput>();
        var databaseRecords = new Dictionary<string, UpcomingDatabaseRecord>(StringComparer.OrdinalIgnoreCase);
        var node = new UpcomingBackupsNode { NodeTag = _serverStore.NodeTag, MaxConcurrentBackups = maxConcurrentBackups };
        var backupStates = _backupQueue.Union(BackupsPerDatabasePerTaskId.Values.SelectMany(databaseBackupStates => databaseBackupStates.Values)).ToList();

        if (backupStates.Exists(backupState => isRequested(backupState.OriginalDatabaseName, GetShardNumber(backupState)) ||
                                               countsForOverlaps(backupState.OriginalDatabaseName)) == false)
            return node;

        using (_serverStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (context.OpenReadTransaction())
        {
            foreach (var backupState in backupStates)
            {
                token.ThrowIfCancellationRequested();

                var running = backupState.Running ? backupState.RunningStart : null;
                if (running != null && runningBackupsPerDatabase.TryGetValue(backupState.OriginalDatabaseName, out var runningBackups))
                    runningBackupsPerDatabase[backupState.OriginalDatabaseName] = runningBackups - 1;

                UpcomingBackupsInput.BackupTaskInput taskInput;
                try
                {
                    taskInput = CreateUpcomingBackupTaskInput(context, backupState, running, now, isRequested, countsForOverlaps, databaseRecords);
                    if (taskInput != null)
                        backupState.UpcomingReadFailed.Lower();
                }
                catch (Exception e)
                {
                    node.UnreadableTasksCount++;

                    if (backupState.UpcomingReadFailed.Raise() && _logger.IsWarnEnabled)
                        _logger.Warn($"Could not read {backupState} for the upcoming backups. Its next backups are not shown, and the estimated times of the other backups on node '{_serverStore.NodeTag}' may not be accurate.", e);

                    if (running == null)
                        continue;

                    taskInput = CreateUnreadableRunningBackupTaskInput(backupState, running, isRequested, countsForOverlaps);
                }

                if (taskInput == null)
                    continue;

                tasks.Add(taskInput);
            }
        }

        if (tasks.Exists(task => task.IsRequested || task.CountsForOverlaps) == false)
            return node;

        foreach (var (databaseName, runningBackups) in runningBackupsPerDatabase)
        {
            for (var i = 0; i < runningBackups; i++)
                tasks.Add(UpcomingBackupsInput.BackupTaskInput.ForBackupWithoutState(databaseName, now));
        }

        var (heldUntil, heldReason) = GetUpcomingBackupsHold();

        new UpcomingBackupsCalculator(new UpcomingBackupsInput
        {
            NodeTag = _serverStore.NodeTag,
            Now = now,
            From = from,
            To = to,
            MaxConcurrentBackups = maxConcurrentBackups,
            BackupRunnerFrequency = _serverStore.Configuration.Backup.BackupRunnerFrequency.AsTimeSpan,
            KeepIdleDatabaseLoadedBeforeBackup = _serverStore.Configuration.Backup.KeepIdleDatabaseLoadedBeforeBackup.AsTimeSpan,
            HeldUntil = heldUntil,
            HeldReason = heldReason,
            TasksInQueueOrder = tasks
        }, onRun).Calculate(token);

        return node;
    }

    private UpcomingBackupsInput.BackupTaskInput CreateUpcomingBackupTaskInput(ClusterOperationContext context, DatabaseBackupState backupState, RunningBackupStart running,
        DateTime now, Func<string, int?, bool> isRequested, Func<string, bool> countsForOverlaps, Dictionary<string, UpcomingDatabaseRecord> databaseRecords)
    {
        var nextBackup = backupState.NextBackup;
        var configuration = backupState.Configuration;
        UpcomingDatabaseRecord databaseRecord = null;
        IdleDatabaseSnapshot? idleDatabase = null;
        UpcomingBackupReason? wontRunReason = null;
        var areOngoingTasksDisabledByMarker = false;
        var isResponsible = false;
        var shardNumber = GetShardNumber(backupState);
        var isTaskRequested = isRequested(backupState.OriginalDatabaseName, shardNumber);

        if (BackupDisabledPolicy.IsDisabled(configuration, out _, out _))
        {
            if (running == null && isTaskRequested == false)
                return null;

            if (BackupUtils.GetResponsibleNodeTag(context, backupState.DatabaseName, configuration.TaskId) == _serverStore.NodeTag)
                wontRunReason = configuration.Disabled ? UpcomingBackupReason.BackupTaskDisabled : UpcomingBackupReason.AllDestinationsDisabled;
        }
        else if (backupState.Stale == false && nextBackup != null && IsActiveOnThisNode(context, backupState))
        {
            if (TryGetIdleDatabase(backupState, out var idleDatabaseSnapshot))
                idleDatabase = idleDatabaseSnapshot;

            databaseRecord = GetUpcomingDatabaseRecord(context, backupState.OriginalDatabaseName, databaseRecords);
            wontRunReason = databaseRecord.WontRunReason;

            if (wontRunReason == null && AreOngoingTasksDisabledByMarker(context, backupState, idleDatabase, now))
            {
                if (idleDatabase.HasValue)
                    areOngoingTasksDisabledByMarker = true;
                else
                    wontRunReason = UpcomingBackupReason.TasksDisabledByMarker;
            }

            isResponsible = wontRunReason == null;
        }

        if (running == null && wontRunReason == null && isResponsible == false)
            return null;

        if (running == null && wontRunReason != null && isTaskRequested == false)
            return null;

        var backupStatus = BackupUtils.ComparePeriodicBackupStatus(configuration.TaskId,
            backupStatus: BackupStatusStorage.GetBackupStatus(context, backupState.DatabaseName, configuration.TaskId),
            inMemoryBackupStatus: backupState.BackupStatus);
        var isFullBackupRequired = BackupUtils.IsFullBackupRequiredByStatus(backupStatus, configuration);

        if (running == null && wontRunReason != null)
        {
            return new UpcomingBackupsInput.BackupTaskInput
            {
                OriginalDatabaseName = backupState.OriginalDatabaseName,
                ShardNumber = shardNumber,
                Configuration = configuration,
                WontRunReason = wontRunReason,
                IsRequested = true,
                IsFullBackupRequired = isFullBackupRequired
            };
        }

        var isStillLoadingDatabase = running != null && backupState.RunningCancel == null;
        if (isStillLoadingDatabase && isFullBackupRequired)
            running = running with { IsFull = true };

        var isDatabaseIdle = idleDatabase.HasValue && isResponsible;

        if (backupState.DurationAverages.IsLoadedFromHistory == false)
            LoadDurationAveragesFromHistory(backupState, configuration);

        var (fullBackupDurationEstimate, incrementalBackupDurationEstimate) = backupState.DurationAverages.GetAverages();
        var needsClusterBackupStatus = IsNeededAndMissing(fullBackupDurationEstimate, configuration.FullBackupFrequency, isFull: true) ||
                                       IsNeededAndMissing(incrementalBackupDurationEstimate, configuration.IncrementalBackupFrequency, isFull: false);
        var clusterBackupStatus = needsClusterBackupStatus
            ? BackupUtils.GetBackupStatusFromCluster(context, backupState.DatabaseName, configuration.TaskId)
            : null;

        return new UpcomingBackupsInput.BackupTaskInput
        {
            OriginalDatabaseName = backupState.OriginalDatabaseName,
            ShardNumber = shardNumber,
            Configuration = configuration,
            WontRunReason = wontRunReason,
            IsRequested = isTaskRequested,
            CountsForOverlaps = countsForOverlaps(backupState.OriginalDatabaseName),
            AreOngoingTasksDisabledByMarker = areOngoingTasksDisabledByMarker,
            IdleSince = isDatabaseIdle ? idleDatabase.Value.LastAccessTime : null,
            HasChangesSinceLastBackup = isDatabaseIdle && HasChangesSinceLastBackupWhileIdle(context, backupState, configuration, backupStatus, idleDatabase.Value, now),
            MaxIdleTime = isDatabaseIdle ? databaseRecord.GetMaxIdleTime(_serverStore.Configuration) : TimeSpan.Zero,
            NextBackup = isResponsible ? nextBackup : null,
            IsFullBackupRequired = isFullBackupRequired,
            DelayUntil = backupState.BackupStatus?.DelayUntil ?? backupStatus.DelayUntil,
            Running = running,
            LastFullBackup = backupStatus.LastFullBackupInternal,
            LastIncrementalBackup = backupStatus.LastIncrementalBackupInternal,
            FullBackupDurationEstimate = WithLastDurationIfMissing(fullBackupDurationEstimate, clusterBackupStatus, configuration.BackupType, isFull: true),
            IncrementalBackupDurationEstimate = WithLastDurationIfMissing(incrementalBackupDurationEstimate, clusterBackupStatus, configuration.BackupType, isFull: false)
        };

        bool IsNeededAndMissing(BackupDurationEstimate estimate, string frequency, bool isFull) =>
            estimate.DurationInMs.HasValue == false && (string.IsNullOrWhiteSpace(frequency) == false || running?.IsFull == isFull);
    }

    private void LoadDurationAveragesFromHistory(DatabaseBackupState backupState, PeriodicBackupConfiguration configuration)
    {
        backupState.DurationAverages.AddFromHistory(configuration.BackupType, readDurations: () =>
        {
            using (_serverStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            using (context.OpenReadTransaction())
                return BackupHistoryStorage.GetNewestCompletedDurations(context, backupState.DatabaseName, configuration.TaskId, configuration.BackupType);
        });
    }

    private static UpcomingBackupsInput.BackupTaskInput CreateUnreadableRunningBackupTaskInput(DatabaseBackupState backupState, RunningBackupStart running,
        Func<string, int?, bool> isRequested, Func<string, bool> countsForOverlaps)
    {
        var shardNumber = GetShardNumber(backupState);
        var (fullBackupDurationEstimate, incrementalBackupDurationEstimate) = backupState.DurationAverages.GetAverages();

        return new UpcomingBackupsInput.BackupTaskInput
        {
            OriginalDatabaseName = backupState.OriginalDatabaseName,
            ShardNumber = shardNumber,
            Configuration = backupState.Configuration,
            IsRequested = isRequested(backupState.OriginalDatabaseName, shardNumber),
            CountsForOverlaps = countsForOverlaps(backupState.OriginalDatabaseName),
            Running = running,
            FullBackupDurationEstimate = fullBackupDurationEstimate,
            IncrementalBackupDurationEstimate = incrementalBackupDurationEstimate
        };
    }

    private static BackupDurationEstimate WithLastDurationIfMissing(BackupDurationEstimate estimate, PeriodicBackupStatus clusterBackupStatus, BackupType backupType, bool isFull)
    {
        if (estimate.DurationInMs.HasValue || clusterBackupStatus?.DurationInMs == null)
            return estimate;

        if (clusterBackupStatus.IsFull != isFull || clusterBackupStatus.BackupType != backupType || clusterBackupStatus.Error != null)
            return estimate;

        var wasSkipped = isFull == false && (clusterBackupStatus.LocalBackup?.IncrementalBackupDurationInMs ?? 0) == 0;
        if (wasSkipped)
            return estimate;

        return new BackupDurationEstimate(clusterBackupStatus.DurationInMs, FromRunsCount: 1);
    }

    private static int? GetShardNumber(DatabaseBackupState backupState) =>
        ShardHelper.TryGetShardNumberFromDatabaseName(backupState.DatabaseName, out var shardNumber) ? shardNumber : null;

    private bool HasChangesSinceLastBackupWhileIdle(ClusterOperationContext context, DatabaseBackupState backupState, PeriodicBackupConfiguration configuration,
        PeriodicBackupStatus backupStatus, IdleDatabaseSnapshot idleDatabase, DateTime now)
    {
        var lastCheck = backupState.LastUpcomingIdleCheck;
        if (lastCheck != null && lastCheck.IdleDatabase == idleDatabase && ReferenceEquals(lastCheck.Configuration, configuration) &&
            now - lastCheck.CheckedAt < _serverStore.Configuration.Backup.BackupRunnerFrequency.AsTimeSpan)
            return lastCheck.HasChanges;

        var hasChanges = HasNoChangesSinceLastBackup(context, backupState, backupStatus, idleDatabase.LastEtag, idleDatabase.LastChangeVector) == false;
        backupState.LastUpcomingIdleCheck = new UpcomingIdleCheck(idleDatabase, configuration, now, hasChanges);

        return hasChanges;
    }

    private UpcomingDatabaseRecord GetUpcomingDatabaseRecord(ClusterOperationContext context, string databaseName, Dictionary<string, UpcomingDatabaseRecord> databaseRecords)
    {
        if (databaseRecords.TryGetValue(databaseName, out var databaseRecord))
            return databaseRecord;

        using (var rawRecord = _serverStore.Cluster.ReadRawDatabaseRecord(context, databaseName))
        {
            var blockingState = DatabaseStatePolicy.GetBlockingState(rawRecord, out _);
            UpcomingBackupReason? wontRunReason = blockingState switch
            {
                DatabaseStatePolicy.BlockingState.None => null,
                DatabaseStatePolicy.BlockingState.DatabaseDisabled => UpcomingBackupReason.DatabaseDisabled,
                DatabaseStatePolicy.BlockingState.RestoreInProgress => UpcomingBackupReason.RestoreInProgress,
                _ => throw new ArgumentOutOfRangeException(nameof(blockingState), blockingState, $"Unknown database blocking state '{blockingState}' of '{databaseName}'")
            };

            databaseRecord = new UpcomingDatabaseRecord(rawRecord?.Settings ?? [], wontRunReason);
        }

        databaseRecords.Add(databaseName, databaseRecord);
        return databaseRecord;
    }

    private bool AreOngoingTasksDisabledByMarker(ClusterOperationContext context, DatabaseBackupState backupState, IdleDatabaseSnapshot? idleDatabase, DateTime now)
    {
        if (DisableOngoingTasksPolicy.Instance.CanDoBackup(context, _serverStore, backupState, now, out _, out _) == false)
            return true;

        if (idleDatabase.HasValue)
            return idleDatabase.Value.DisableOngoingTasks;

        if (_serverStore.DatabasesLandlord.IsDatabaseLoaded(backupState.DatabaseName))
            return false;

        var hasMarker = _disableOngoingTasksMarkers.GetOrAdd(backupState.DatabaseName, static (databaseName, state) =>
        {
            using (var rawRecord = state.ServerStore.Cluster.ReadRawDatabaseRecord(state.Context, databaseName))
            {
                var configuration = DatabasesLandlord.CreateDatabaseConfiguration(state.ServerStore, databaseName, rawRecord?.Settings ?? []);
                return DocumentDatabase.HasDisableOngoingTasksMarker(configuration);
            }
        }, (Context: context, ServerStore: _serverStore));

        if (BackupsPerDatabasePerTaskId.ContainsKey(backupState.DatabaseName) == false)
            _disableOngoingTasksMarkers.TryRemove(backupState.DatabaseName, out _);

        return hasMarker;
    }

    private (DateTime HeldUntil, string Reason) GetUpcomingBackupsHold()
    {
        var heldUntil = ServerStartupPolicy.GetGracePeriodEnd(_serverStore);
        IServerBackupPolicy heldBy = ServerStartupPolicy.Instance;

        var serverHeldUntil = GetServerHeldUntil(out var serverHeldBy);
        if (serverHeldUntil.HasValue && serverHeldUntil.Value > heldUntil)
        {
            heldUntil = serverHeldUntil.Value;
            heldBy = serverHeldBy;
        }

        return (heldUntil, heldBy.GetHeldReason(heldUntil));
    }

    private sealed class UpcomingDatabaseRecord
    {
        private TimeSpan? _maxIdleTime;

        public UpcomingDatabaseRecord(Dictionary<string, string> settings, UpcomingBackupReason? wontRunReason)
        {
            Settings = settings;
            WontRunReason = wontRunReason;
        }

        public Dictionary<string, string> Settings { get; }

        public UpcomingBackupReason? WontRunReason { get; }

        public TimeSpan GetMaxIdleTime(RavenConfiguration serverConfiguration)
        {
            return _maxIdleTime ??= ((TimeSetting)RavenConfiguration.GetValue(x => x.Databases.MaxIdleTime, serverConfiguration, Settings)).AsTimeSpan;
        }
    }

    internal sealed record UpcomingIdleCheck(IdleDatabaseSnapshot IdleDatabase, PeriodicBackupConfiguration Configuration, DateTime CheckedAt, bool HasChanges);
}
