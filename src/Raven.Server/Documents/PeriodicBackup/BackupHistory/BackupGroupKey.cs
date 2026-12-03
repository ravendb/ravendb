using System;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupGroupKey : IDynamicJson
{
    public string DatabaseName { get; set; }
    public long TaskId { get; set; }
    public int? ShardNumber { get; set; }
    public DateTime FullBackupCreatedAt { get; set; }

    internal (string DatabaseName, long TaskId, int? ShardNumber, long FullBackupTicks) Key => (DatabaseName, TaskId, ShardNumber, FullBackupCreatedAt.Ticks);

    internal static BackupGroupKey From(BackupGroup group) =>
        new() { DatabaseName = group.DatabaseName, TaskId = group.TaskId, ShardNumber = group.ShardNumber, FullBackupCreatedAt = group.FullBackup.CreatedAt };

    public DynamicJsonValue ToJson()
    {
        var json = new DynamicJsonValue
        {
            [nameof(DatabaseName)] = DatabaseName,
            [nameof(TaskId)] = TaskId,
            [nameof(FullBackupCreatedAt)] = FullBackupCreatedAt
        };

        if (ShardNumber.HasValue)
            json[nameof(ShardNumber)] = ShardNumber;

        return json;
    }
}
