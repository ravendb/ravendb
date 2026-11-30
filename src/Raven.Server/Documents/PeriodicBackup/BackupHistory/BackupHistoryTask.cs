using Raven.Client.Documents.Operations.Backups;
using Raven.Server.ServerWide.Commands;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

internal readonly record struct BackupHistoryTask(string DatabaseName, long TaskId, int? ShardNumber, string CurrentName, bool IsDeleted, string ServerWideTaskName)
{
    private const long OneTimeBackupTaskId = 0;

    internal static BackupHistoryTask Create(string databaseName, long taskId, int? shardNumber, PeriodicBackupConfiguration configuration) =>
        new(databaseName, taskId, shardNumber,
            CurrentName: configuration?.Name,
            IsDeleted: configuration == null && taskId != OneTimeBackupTaskId,
            ServerWideTaskName: PutServerWideBackupConfigurationCommand.GetBackupConfigurationName(configuration?.Name));

    internal bool IsOneTimeBackup => TaskId == OneTimeBackupTaskId;

    internal string GetTaskName(BackupHistoryEntry entry) => CurrentName ?? entry.TaskName;
}
