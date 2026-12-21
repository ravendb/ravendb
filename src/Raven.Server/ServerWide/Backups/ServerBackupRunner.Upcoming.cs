using System;
using System.Collections.Generic;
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
        var backupStates = GetBackupStatesInQueueOrder();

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
                }
                catch (Exception e)
                {
                    if (_logger.IsWarnEnabled)
                        _logger.Warn($"Could not include the scheduled backups of {backupState} in the upcoming backups.", e);

                    continue;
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

        var (heldUntil, heldReason) = GetUpcomingBackupsHold(now);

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

    private List<DatabaseBackupState> GetBackupStatesInQueueOrder()
    {
        var backupStates = new List<DatabaseBackupState>();
        var added = new HashSet<DatabaseBackupState>();

        foreach (var backupState in _backupQueue)
        {
            if (added.Add(backupState))
                backupStates.Add(backupState);
        }

        foreach (var databaseBackupStates in BackupsPerDatabasePerTaskId.Values)
        {
            foreach (var backupState in databaseBackupStates.Values)
            {
                if (added.Add(backupState))
                    backupStates.Add(backupState);
            }
        }

        return backupStates;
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

        var disabledState = BackupDisabledPolicy.GetDisabledState(configuration);
        if (disabledState != BackupDisabledPolicy.DisabledState.None)
        {
            if (running == null && isTaskRequested == false)
                return null;

            if (BackupUtils.GetResponsibleNodeTag(context, backupState.DatabaseName, configuration.TaskId) == _serverStore.NodeTag)
            {
                wontRunReason = disabledState switch
                {
                    BackupDisabledPolicy.DisabledState.TaskDisabled => UpcomingBackupReason.BackupTaskDisabled,
                    BackupDisabledPolicy.DisabledState.AllDestinationsDisabled => UpcomingBackupReason.AllDestinationsDisabled,
                    _ => throw new ArgumentOutOfRangeException(nameof(disabledState), disabledState, $"Unknown disabled state '{disabledState}' of {backupState}")
                };
            }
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

        if (running == null && wontRunReason != null)
        {
            if (isTaskRequested == false)
                return null;

            return new UpcomingBackupsInput.BackupTaskInput
            {
                OriginalDatabaseName = backupState.OriginalDatabaseName,
                ShardNumber = shardNumber,
                Configuration = configuration,
                WontRunReason = wontRunReason,
                IsRequested = true
            };
        }

        var backupStatus = backupState.GetMostUpdatedLocalBackupStatus(context, inMemoryBackupStatus: backupState.BackupStatus);
        var isDatabaseIdle = idleDatabase.HasValue && isResponsible;

        if (backupState.DurationAverages.IsLoadedFromHistory == false)
        {
            var durations = BackupHistoryStorage.GetNewestCompletedDurations(context, backupState.DatabaseName, configuration.TaskId, configuration.Name, configuration.BackupType);
            backupState.DurationAverages.AddFromHistory(configuration.BackupType, durations);
        }

        var (fullBackupDurationEstimate, incrementalBackupDurationEstimate) = backupState.DurationAverages.GetAverages();
        var clusterBackupStatus = fullBackupDurationEstimate.DurationInMs.HasValue && incrementalBackupDurationEstimate.DurationInMs.HasValue
            ? null
            : BackupUtils.GetBackupStatusFromCluster(context, backupState.DatabaseName, configuration.TaskId);

        return new UpcomingBackupsInput.BackupTaskInput
        {
            OriginalDatabaseName = backupState.OriginalDatabaseName,
            ShardNumber = shardNumber,
            Configuration = configuration,
            IsResponsible = isResponsible,
            WontRunReason = wontRunReason,
            IsRequested = isTaskRequested,
            CountsForOverlaps = countsForOverlaps(backupState.OriginalDatabaseName),
            IsDatabaseIdle = isDatabaseIdle,
            AreOngoingTasksDisabledByMarker = areOngoingTasksDisabledByMarker,
            IdleSince = isDatabaseIdle ? idleDatabase.Value.LastAccessTime : null,
            HasChangesSinceLastBackup = isDatabaseIdle && HasChangesSinceLastBackupWhileIdle(context, backupState, configuration, backupStatus, idleDatabase.Value, now),
            MaxIdleTime = isDatabaseIdle ? databaseRecord.GetMaxIdleTime(_serverStore.Configuration) : TimeSpan.Zero,
            NextBackup = nextBackup,
            DelayUntil = backupStatus.DelayUntil,
            Running = running,
            LastFullBackup = backupStatus.LastFullBackupInternal,
            LastIncrementalBackup = backupStatus.LastIncrementalBackupInternal,
            FullBackupDurationEstimate = WithLastDurationIfMissing(fullBackupDurationEstimate, clusterBackupStatus, isFull: true),
            IncrementalBackupDurationEstimate = WithLastDurationIfMissing(incrementalBackupDurationEstimate, clusterBackupStatus, isFull: false)
        };
    }

    private static BackupDurationEstimate WithLastDurationIfMissing(BackupDurationEstimate estimate, PeriodicBackupStatus clusterBackupStatus, bool isFull)
    {
        if (estimate.DurationInMs.HasValue || clusterBackupStatus?.DurationInMs == null || clusterBackupStatus.IsFull != isFull)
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

        var hasChanges = HasNoChangesSinceLastBackup(context, backupState, configuration, backupStatus, idleDatabase.LastEtag, idleDatabase.LastChangeVector) == false;
        backupState.LastUpcomingIdleCheck = new UpcomingIdleCheck(idleDatabase, configuration, now, hasChanges);

        return hasChanges;
    }

    private UpcomingDatabaseRecord GetUpcomingDatabaseRecord(ClusterOperationContext context, string databaseName, Dictionary<string, UpcomingDatabaseRecord> databaseRecords)
    {
        if (databaseRecords.TryGetValue(databaseName, out var databaseRecord))
            return databaseRecord;

        using (var rawRecord = _serverStore.Cluster.ReadRawDatabaseRecord(context, databaseName))
        {
            var blockingState = DatabaseStatePolicy.GetBlockingState(rawRecord);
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

        if (_serverStore.DatabasesLandlord.DatabasesCache.TryGetValue(backupState.DatabaseName, out var databaseTask) &&
            databaseTask.IsCompletedSuccessfully)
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

    private (DateTime? HeldUntil, string Reason) GetUpcomingBackupsHold(DateTime now)
    {
        var heldUntil = ServerStartupPolicy.GetGracePeriodEnd(_serverStore);
        IServerBackupPolicy heldBy = ServerStartupPolicy.Instance;

        var serverHeldUntil = GetServerHeldUntil(out var serverHeldBy);
        if (serverHeldUntil.HasValue && serverHeldUntil.Value > heldUntil)
        {
            heldUntil = serverHeldUntil.Value;
            heldBy = serverHeldBy;
        }

        return heldUntil > now ? (heldUntil, heldBy.GetHeldReason(heldUntil)) : (null, null);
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
