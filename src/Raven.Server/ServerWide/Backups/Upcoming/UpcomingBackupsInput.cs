using System;
using System.Collections.Generic;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.OngoingTasks;
using static Raven.Server.ServerWide.Backups.ServerBackupRunner;

namespace Raven.Server.ServerWide.Backups.Upcoming;

internal sealed class UpcomingBackupsInput
{
    public string NodeTag { get; init; }
    public DateTime Now { get; init; }
    public DateTime From { get; init; }
    public DateTime To { get; init; }
    public int MaxConcurrentBackups { get; init; }
    public TimeSpan BackupRunnerFrequency { get; init; }
    public TimeSpan KeepIdleDatabaseLoadedBeforeBackup { get; init; }
    public DateTime? HeldUntil { get; init; }
    public string HeldReason { get; init; }
    public List<BackupTaskInput> TasksInQueueOrder { get; init; } = [];

    internal sealed class BackupTaskInput
    {
        public string OriginalDatabaseName { get; init; }
        public int? ShardNumber { get; init; }
        public PeriodicBackupConfiguration Configuration { get; init; }
        public bool IsResponsible { get; init; }
        public bool IsRequested { get; init; }
        public bool CountsForOverlaps { get; init; }
        public UpcomingBackupReason? WontRunReason { get; init; }
        public bool IsDatabaseIdle { get; init; }
        public bool AreOngoingTasksDisabledByMarker { get; init; }
        public DateTime? IdleSince { get; init; }
        public bool HasChangesSinceLastBackup { get; init; }
        public TimeSpan MaxIdleTime { get; init; }
        public NextBackup NextBackup { get; init; }
        public DateTime? DelayUntil { get; init; }
        public RunningBackupStart Running { get; init; }
        public DateTime? LastFullBackup { get; init; }
        public DateTime? LastIncrementalBackup { get; init; }
        public BackupDurationEstimate FullBackupDurationEstimate { get; init; }
        public BackupDurationEstimate IncrementalBackupDurationEstimate { get; init; }

        internal static BackupTaskInput ForBackupWithoutState(string databaseName, DateTime now) =>
            new()
            {
                OriginalDatabaseName = databaseName,
                Configuration = new PeriodicBackupConfiguration(),
                Running = new RunningBackupStart(StartedAtUtc: now, IsFull: true, BackupTimeUtc: now)
            };
    }
}
