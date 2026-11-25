using System;
using System.Collections.Generic;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupTimelineOverlap : IDynamicJson
{
    public string NodeTag { get; set; }
    public DateTime Start { get; set; }
    public long DurationInMs { get; set; }
    public List<string> TaskNames { get; set; } = [];

    public DynamicJsonValue ToJson() =>
        new()
        {
            [nameof(NodeTag)] = NodeTag,
            [nameof(Start)] = Start,
            [nameof(DurationInMs)] = DurationInMs,
            [nameof(TaskNames)] = new DynamicJsonArray(TaskNames)
        };
}
