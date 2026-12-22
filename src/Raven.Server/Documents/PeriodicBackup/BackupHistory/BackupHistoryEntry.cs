using System;
using Raven.Client.Documents.Operations.Backups;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public class BackupHistoryEntry : IDynamicJson
{
    public BackupHistoryEntry() { }

    public BackupHistoryEntry(PeriodicBackupStatus status, string taskName, BackupTrigger trigger, bool skipped)
    {
        CreatedAt = (status.IsFull ? status.LastFullBackupInternal : status.LastIncrementalBackupInternal)
                    ?? throw new ArgumentException($"The backup status of task {status.TaskId} has no {(status.IsFull ? "full" : "incremental")} backup start time", nameof(status));

        DurationInMs = status.DurationInMs;
        Error = status.Error?.Exception;
        BackupType = status.BackupType;
        BackupKind = status.IsFull ? BackupKind.Full : BackupKind.Incremental;
        NodeTag = status.NodeTag;
        LastFullBackup = status.LastFullBackup;
        TaskName = taskName;
        Trigger = trigger;
        Status = Error != null ? BackupRunStatus.Failed : skipped ? BackupRunStatus.Skipped : BackupRunStatus.Completed;
    }

    protected BackupHistoryEntry(BackupHistoryEntry entry)
    {
        CreatedAt = entry.CreatedAt;
        DurationInMs = entry.DurationInMs;
        Error = entry.Error;
        BackupType = entry.BackupType;
        BackupKind = entry.BackupKind;
        NodeTag = entry.NodeTag;
        LastFullBackup = entry.LastFullBackup;
        TaskName = entry.TaskName;
        Trigger = entry.Trigger;
        Status = entry.Status;
        LastSkippedAt = entry.LastSkippedAt;
        SkippedCount = entry.SkippedCount;
    }

    internal static BackupHistoryEntry CreateForInterruptedBackup(PeriodicBackupStatus status, DateTime startTimeUtc, bool isFullBackup, long durationInMs, string nodeTag,
        string taskName, BackupTrigger trigger, string error) =>
        new()
        {
            CreatedAt = startTimeUtc,
            DurationInMs = durationInMs,
            Error = error,
            BackupType = status.BackupType,
            BackupKind = isFullBackup ? BackupKind.Full : BackupKind.Incremental,
            NodeTag = nodeTag,
            LastFullBackup = status.LastFullBackup,
            TaskName = taskName,
            Trigger = trigger,
            Status = error == null ? BackupRunStatus.Canceled : BackupRunStatus.Failed
        };

    internal static BackupHistoryEntry CreateForSkippedIncrementalBackup(PeriodicBackupStatus status, DateTime skippedAtUtc, string nodeTag, string taskName) =>
        new()
        {
            CreatedAt = skippedAtUtc,
            DurationInMs = 0,
            BackupType = status.BackupType,
            BackupKind = BackupKind.Incremental,
            NodeTag = nodeTag,
            LastFullBackup = status.LastFullBackup,
            TaskName = taskName,
            Trigger = BackupTrigger.Scheduled,
            Status = BackupRunStatus.Skipped
        };

    public DateTime CreatedAt { get; set; }
    public long? DurationInMs { get; set; }
    public string Error { get; set; }
    public BackupType BackupType { get; set; }
    public BackupKind BackupKind { get; set; }
    public string NodeTag { get; set; }
    public DateTime? LastFullBackup { get; set; }
    public string TaskName { get; set; }
    public BackupTrigger? Trigger { get; set; }
    public BackupRunStatus? Status { get; set; }
    public DateTime? LastSkippedAt { get; set; }
    public long? SkippedCount { get; set; }

    internal long GetFullBackupTicks() => GetFullBackupTicks(BackupKind, CreatedAt.Ticks, LastFullBackup?.Ticks);

    internal static long GetFullBackupTicks(BackupKind backupKind, long createdAtTicks, long? lastFullBackupTicks) =>
        backupKind == BackupKind.Full ? createdAtTicks : lastFullBackupTicks.Value;

    internal long GetRunsCount() => SkippedCount ?? 1;

    internal bool CanJoinSkipSeries(BackupHistoryEntry series) =>
        series.Status == BackupRunStatus.Skipped && series.GetFullBackupTicks() == GetFullBackupTicks() && series.Trigger == Trigger && series.TaskName == TaskName;

    internal BackupRunType GetRunType() => GetRunType(BackupKind, BackupType);

    internal static BackupRunType GetRunType(BackupKind backupKind, BackupType backupType)
    {
        if (backupKind == BackupKind.Incremental)
            return BackupRunType.Incremental;

        return backupType == BackupType.Snapshot ? BackupRunType.Snapshot : BackupRunType.Full;
    }

    public virtual DynamicJsonValue ToJson() =>
        new()
        {
            [nameof(CreatedAt)] = CreatedAt,
            [nameof(DurationInMs)] = DurationInMs,
            [nameof(Error)] = Error,
            [nameof(BackupType)] = BackupType,
            [nameof(BackupKind)] = BackupKind,
            [nameof(NodeTag)] = NodeTag,
            [nameof(LastFullBackup)] = LastFullBackup,
            [nameof(TaskName)] = TaskName,
            [nameof(Trigger)] = Trigger,
            [nameof(Status)] = Status,
            [nameof(LastSkippedAt)] = LastSkippedAt,
            [nameof(SkippedCount)] = SkippedCount,
        };
}
