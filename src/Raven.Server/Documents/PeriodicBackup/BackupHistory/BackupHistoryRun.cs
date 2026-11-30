using Raven.Server.ServerWide.Commands;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryRun : BackupHistoryEntry
{
    public BackupHistoryRun() { }

    internal BackupHistoryRun(BackupHistoryEntry entry, BackupHistoryTask task, string taskName) : base(entry)
    {
        DatabaseName = task.DatabaseName;
        TaskId = task.TaskId;
        ShardNumber = task.ShardNumber;
        TaskName = taskName;
        IsTaskDeleted = task.IsDeleted;
        ServerWideTaskName = PutServerWideBackupConfigurationCommand.GetBackupConfigurationName(taskName);
    }

    public string DatabaseName { get; set; }
    public long TaskId { get; set; }
    public int? ShardNumber { get; set; }
    public bool IsTaskDeleted { get; set; }
    public string ServerWideTaskName { get; set; }

    public override DynamicJsonValue ToJson()
    {
        var json = base.ToJson();
        json[nameof(DatabaseName)] = DatabaseName;
        json[nameof(TaskId)] = TaskId;
        json[nameof(IsTaskDeleted)] = IsTaskDeleted;
        json[nameof(ServerWideTaskName)] = ServerWideTaskName;

        if (ShardNumber.HasValue)
            json[nameof(ShardNumber)] = ShardNumber;

        return json;
    }
}
