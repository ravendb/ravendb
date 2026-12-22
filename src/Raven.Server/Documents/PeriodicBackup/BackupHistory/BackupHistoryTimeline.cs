using System;
using System.Collections.Generic;
using System.Linq;
using Raven.Client.Documents.Operations.Backups;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryTimeline
{
    public List<BackupTimelineRow> Rows { get; init; } = [];
    public List<BackupTimelineOverlap> Overlaps { get; init; } = [];
    public BackupHistoryCounts Counts { get; init; } = new();
    public int RetentionPeriodInDays { get; set; }
    public List<BackupActivityUnreachableNode> UnreachableNodes { get; init; } = [];
    public List<string> NonExistingDatabases { get; init; } = [];

    private readonly Dictionary<(string NodeTag, string DatabaseName, long TaskId, int? ShardNumber), BackupTimelineRow> _rowsByKey = [];

    private readonly BackupTimelineOverlaps _overlaps = new();

    internal void AddCell(BackupHistoryEntry entry, BackupHistoryTask task, BackupType? backupType, BackupTimelineBuckets buckets)
    {
        if (_rowsByKey.TryGetValue(GetRowKey(entry.NodeTag, task), out var row) == false)
            row = AddRow(entry.NodeTag, task, backupType);

        row.Add(new BackupTimelineCell(GetRowTaskName(task, entry.TaskName), entry.CreatedAt, entry.LastSkippedAt ?? entry.CreatedAt, entry.Status.Value.ToString(),
            entry.GetRunType(), entry.DurationInMs), buckets);
    }

    internal void AddRowIfMissing(string nodeTag, BackupHistoryTask task, string taskName, BackupType? backupType)
    {
        if (_rowsByKey.ContainsKey(GetRowKey(nodeTag, task)))
            return;

        AddRow(nodeTag, task, backupType).SetTaskName(GetRowTaskName(task, taskName));
    }

    private BackupTimelineRow AddRow(string nodeTag, BackupHistoryTask task, BackupType? backupType)
    {
        var row = new BackupTimelineRow
        {
            NodeTag = nodeTag,
            DatabaseName = task.DatabaseName,
            TaskId = task.TaskId,
            ShardNumber = task.ShardNumber,
            BackupType = task.IsOneTimeBackup ? null : backupType,
            IsTaskDeleted = task.IsDeleted
        };
        _rowsByKey.Add(GetRowKey(nodeTag, task), row);
        Rows.Add(row);

        return row;
    }

    private static (string NodeTag, string DatabaseName, long TaskId, int? ShardNumber) GetRowKey(string nodeTag, BackupHistoryTask task) =>
        (nodeTag, task.DatabaseName, task.TaskId, task.ShardNumber);

    private static string GetRowTaskName(BackupHistoryTask task, string taskName) =>
        task.IsOneTimeBackup ? BackupTimelineRow.OneTimeBackupsTaskName : taskName;

    internal void AddRun(BackupHistoryEntry entry, BackupHistoryTask task, bool isMatching, BackupTimelineBuckets buckets)
    {
        var status = entry.Status.Value;
        if (status == BackupRunStatus.Skipped || (status == BackupRunStatus.Failed && entry.DurationInMs == 0))
            return;

        _overlaps.Add(entry.NodeTag, entry.CreatedAt, entry.DurationInMs.Value, task.DatabaseName, entry.TaskName, task.IsOneTimeBackup, isMatching, buckets);
    }

    internal void CollectMatchingSpans()
    {
        _overlaps.CollectMatchingSpans();
    }

    internal bool MayOverlapMatchingRun(long startTicks, long durationInMs) =>
        _overlaps.MayOverlapMatchingRun(startTicks, durationInMs);

    internal void AddRunIfOverlapsMatchingRun(BackupHistoryEntry entry, BackupHistoryTask task, BackupTimelineBuckets buckets)
    {
        if (_overlaps.OverlapsMatchingRunOfNode(entry.NodeTag, entry.CreatedAt.Ticks, entry.DurationInMs.Value))
            AddRun(entry, task, isMatching: false, buckets);
    }

    internal void AddOverlaps(BackupTimelineBuckets buckets)
    {
        Overlaps.AddRange(_overlaps.GetOverlapsPerBucket(buckets));
    }

    internal void Join(BackupHistoryTimeline other)
    {
        Counts.Add(other.Counts);
        Rows.AddRange(other.Rows);
        Overlaps.AddRange(other.Overlaps);
        RetentionPeriodInDays = Math.Max(RetentionPeriodInDays, other.RetentionPeriodInDays);
    }

    public DynamicJsonValue ToJson() =>
        new()
        {
            [nameof(Rows)] = new DynamicJsonArray(Rows.Select(row => row.ToJson())),
            [nameof(Overlaps)] = new DynamicJsonArray(Overlaps.Select(overlap => overlap.ToJson())),
            [nameof(Counts)] = Counts.ToJson(),
            [nameof(RetentionPeriodInDays)] = RetentionPeriodInDays,
            [nameof(UnreachableNodes)] = new DynamicJsonArray(UnreachableNodes.Select(node => node.ToJson())),
            [nameof(NonExistingDatabases)] = new DynamicJsonArray(NonExistingDatabases)
        };
}
