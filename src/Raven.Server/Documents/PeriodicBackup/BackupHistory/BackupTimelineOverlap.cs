using System;
using System.Collections.Generic;
using System.Linq;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupTimelineOverlap : IDynamicJson
{
    public string NodeTag { get; set; }
    public DateTime Start { get; set; }
    public long DurationInMs { get; set; }
    public List<BackupTimelineOverlapTask> Tasks { get; set; } = [];

    public DynamicJsonValue ToJson() =>
        new()
        {
            [nameof(NodeTag)] = NodeTag,
            [nameof(Start)] = Start,
            [nameof(DurationInMs)] = DurationInMs,
            [nameof(Tasks)] = new DynamicJsonArray(Tasks.Select(task => task.ToJson()))
        };
}

public sealed class BackupTimelineOverlapTask : IDynamicJson
{
    public string DatabaseName { get; set; }
    public string TaskName { get; set; }

    public DynamicJsonValue ToJson() =>
        new()
        {
            [nameof(DatabaseName)] = DatabaseName,
            [nameof(TaskName)] = TaskName
        };
}
