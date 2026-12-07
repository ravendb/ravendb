using System;
using System.Collections.Generic;
using Raven.Server.ServerWide.Commands;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupGroup
{
    public BackupGroup() { }

    internal BackupGroup(BackupHistoryEntry entry, BackupHistoryTask task)
    {
        DatabaseName = task.DatabaseName;
        TaskId = task.TaskId;
        ShardNumber = task.ShardNumber;
        IsTaskDeleted = task.IsDeleted;
        SetTaskName(entry.TaskName);

        if (entry.BackupKind == BackupKind.Incremental)
        {
            FullBackup = new BackupHistoryEntry
            {
                CreatedAt = entry.LastFullBackup ?? DateTime.MinValue,
                DurationInMs = null,
                Error = null,
                BackupKind = BackupKind.Full,
                LastFullBackup = entry.LastFullBackup,
            };
        }
    }
    
    public string DatabaseName { get; init; }
    public long TaskId { get; init; }
    public int? ShardNumber { get; init; }
    public string TaskName { get; set; }
    public bool IsTaskDeleted { get; set; }
    public string ServerWideTaskName { get; set; }
    public BackupHistoryEntry FullBackup { get; set; }
    public bool FullBackupInHistory { get; set; }
    public long IncrementalBackupsCount { get; set; }
    public Dictionary<string, long> IncrementalBackupsByStatus { get; set; } = [];

    internal void CountIncrementalBackup(BackupHistoryEntry entry)
    {
        var runsCount = entry.GetRunsCount();
        IncrementalBackupsCount += runsCount;

        BackupHistoryCounts.AddCount(IncrementalBackupsByStatus, entry.Status.Value.ToString(), runsCount);
    }

    internal (string DatabaseName, long TaskId, int? ShardNumber, long FullBackupTicks) Key => (DatabaseName, TaskId, ShardNumber, FullBackup.CreatedAt.Ticks);

    internal void SetFullBackup(BackupHistoryEntry fullBackup)
    {
        FullBackup = fullBackup;
        FullBackupInHistory = true;
        SetTaskName(fullBackup.TaskName);
    }

    private void SetTaskName(string taskName)
    {
        TaskName = taskName;
        ServerWideTaskName = PutServerWideBackupConfigurationCommand.GetBackupConfigurationName(taskName);
    }

    internal void Join(BackupGroup other)
    {
        if (FullBackupInHistory == false && other.FullBackupInHistory)
            SetFullBackup(other.FullBackup);

        TaskName ??= other.TaskName;
        IncrementalBackupsCount += other.IncrementalBackupsCount;

        BackupHistoryCounts.AddCounts(IncrementalBackupsByStatus, other.IncrementalBackupsByStatus);
    }
    
    public DynamicJsonValue ToJson()
    {
        var json = new DynamicJsonValue
        {
            [nameof(DatabaseName)] = DatabaseName,
            [nameof(TaskId)] = TaskId,
            [nameof(TaskName)] = TaskName,
            [nameof(IsTaskDeleted)] = IsTaskDeleted,
            [nameof(ServerWideTaskName)] = ServerWideTaskName,
            [nameof(FullBackup)] = FullBackup,
            [nameof(FullBackupInHistory)] = FullBackupInHistory,
            [nameof(IncrementalBackupsCount)] = IncrementalBackupsCount,
            [nameof(IncrementalBackupsByStatus)] = DynamicJsonValue.Convert(IncrementalBackupsByStatus),
        };

        if (ShardNumber.HasValue)
            json[nameof(ShardNumber)] = ShardNumber;

        return json;
    }
}
