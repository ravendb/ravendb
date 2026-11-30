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

    internal void Add(BackupHistoryEntry entry)
    {
        BackupHistoryCounts.AddCount(ByStatus, entry.Status.Value.ToString());

        if (entry.GetRunType() == BackupRunType.Snapshot)
            SnapshotsCount++;

        if (entry.DurationInMs.HasValue)
            MaxDurationInMs = Math.Max(MaxDurationInMs ?? 0, entry.DurationInMs.Value);

        if (entry.CreatedAt < FirstRunAt)
            FirstRunAt = entry.CreatedAt;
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
