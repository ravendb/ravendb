using System;
using System.Collections.Generic;
using System.Linq;
using Raven.Client.Documents.Operations.Backups;
using Raven.Server.ServerWide.Commands;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupTimelineRow : IDynamicJson
{
    internal const string OneTimeBackupsTaskName = "One-time backups";

    public string NodeTag { get; set; }
    public string DatabaseName { get; set; }
    public long TaskId { get; set; }
    public int? ShardNumber { get; set; }
    public string TaskName { get; set; }
    public BackupType? BackupType { get; set; }
    public bool IsTaskDeleted { get; set; }
    public string ServerWideTaskName { get; set; }
    public List<BackupTimelineBucket> Buckets { get; set; } = [];

    internal void SetTaskName(string taskName)
    {
        TaskName = taskName;
        ServerWideTaskName = PutServerWideBackupConfigurationCommand.GetBackupConfigurationName(taskName);
    }

    internal void Add(BackupTimelineCell cell, BackupTimelineBuckets buckets)
    {
        SetTaskName(cell.TaskName);

        var firstIndex = buckets.GetIndex(Math.Max(cell.FirstRunAt.Ticks, buckets.From.Ticks));
        var lastIndex = buckets.GetIndex(Math.Clamp(cell.LastRunAt.Ticks, buckets.From.Ticks, buckets.To.Ticks));

        for (var index = firstIndex; index <= lastIndex; index++)
        {
            var start = buckets.GetStart(index);
            var bucket = Buckets.Count > 0 && Buckets[^1].Start == start ? Buckets[^1] : null;
            if (bucket == null)
            {
                bucket = new BackupTimelineBucket { Start = start, FirstRunAt = cell.FirstRunAt > start ? cell.FirstRunAt : start };
                Buckets.Add(bucket);
            }

            bucket.Add(cell);
        }
    }

    public DynamicJsonValue ToJson()
    {
        var json = new DynamicJsonValue
        {
            [nameof(NodeTag)] = NodeTag,
            [nameof(DatabaseName)] = DatabaseName,
            [nameof(TaskId)] = TaskId,
            [nameof(TaskName)] = TaskName,
            [nameof(BackupType)] = BackupType,
            [nameof(IsTaskDeleted)] = IsTaskDeleted,
            [nameof(ServerWideTaskName)] = ServerWideTaskName,
            [nameof(Buckets)] = new DynamicJsonArray(Buckets.Select(bucket => bucket.ToJson()))
        };

        if (ShardNumber.HasValue)
            json[nameof(ShardNumber)] = ShardNumber;

        return json;
    }
}
