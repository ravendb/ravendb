using System;
using System.Collections.Generic;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupTimelineBucket : IDynamicJson
{
    public DateTime Start { get; set; }
    public DateTime FirstRunAt { get; set; }
    public long SnapshotsCount { get; set; }
    public long? MaxDurationInMs { get; set; }
    public Dictionary<string, long> ByStatus { get; set; } = [];

    internal void Add(BackupTimelineCell cell)
    {
        BackupActivityCounts.AddCount(ByStatus, cell.Status);

        if (cell.RunType == BackupRunType.Snapshot)
            SnapshotsCount++;

        if (cell.DurationInMs.HasValue)
            MaxDurationInMs = Math.Max(MaxDurationInMs ?? 0, cell.DurationInMs.Value);
    }

    public DynamicJsonValue ToJson() =>
        new()
        {
            [nameof(Start)] = Start,
            [nameof(FirstRunAt)] = FirstRunAt,
            [nameof(SnapshotsCount)] = SnapshotsCount,
            [nameof(MaxDurationInMs)] = MaxDurationInMs,
            [nameof(ByStatus)] = DynamicJsonValue.Convert(ByStatus)
        };
}
