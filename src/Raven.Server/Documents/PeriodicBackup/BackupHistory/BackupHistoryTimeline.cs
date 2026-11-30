using System;
using System.Collections.Generic;
using System.Linq;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryTimeline
{
    private static readonly long MinRunDurationInTicks = TimeSpan.TicksPerMillisecond;

    public List<BackupTimelineRow> Rows { get; init; } = [];
    public List<BackupTimelineOverlap> Overlaps { get; init; } = [];
    public BackupHistoryCounts Counts { get; init; } = new();
    public int RetentionPeriodInDays { get; set; }
    public List<BackupHistoryUnreachableNode> UnreachableNodes { get; init; } = [];

    private readonly Dictionary<(string NodeTag, string DatabaseName, long TaskId, int? ShardNumber), BackupTimelineRow> _rowsByKey = [];
    private readonly Dictionary<string, List<TimedRun>> _runsByNode = [];

    internal void AddCell(BackupHistoryEntry entry, BackupHistoryTask task, string taskName, BackupTimelineBuckets buckets)
    {
        var key = (entry.NodeTag, task.DatabaseName, task.TaskId, task.ShardNumber);
        if (_rowsByKey.TryGetValue(key, out var row) == false)
        {
            row = new BackupTimelineRow
            {
                NodeTag = entry.NodeTag,
                DatabaseName = task.DatabaseName,
                TaskId = task.TaskId,
                ShardNumber = task.ShardNumber,
                IsTaskDeleted = task.IsDeleted
            };
            _rowsByKey.Add(key, row);
            Rows.Add(row);
        }

        row.Add(entry, task.IsOneTimeBackup ? BackupTimelineRow.OneTimeBackupsTaskName : taskName, buckets);
    }

    internal void AddRun(BackupHistoryEntry entry, string databaseName, string taskName, bool isMatching, BackupTimelineBuckets buckets)
    {
        var status = entry.Status.Value;
        if (status == BackupRunStatus.Skipped || (status == BackupRunStatus.Failed && (entry.DurationInMs ?? 0) == 0))
            return;

        var startTicks = entry.CreatedAt.Ticks;
        var durationInTicks = (entry.DurationInMs ?? 0) * TimeSpan.TicksPerMillisecond;
        var endTicks = startTicks + Math.Max(durationInTicks, MinRunDurationInTicks);
        if (endTicks <= buckets.From.Ticks)
            return;

        var nodeTag = entry.NodeTag ?? string.Empty;
        if (_runsByNode.TryGetValue(nodeTag, out var runs) == false)
            _runsByNode.Add(nodeTag, runs = []);

        runs.Add(new TimedRun(startTicks, endTicks, new OverlapTaskKey(databaseName, taskName ?? string.Empty), isMatching));
    }

    internal void AddOverlaps(BackupTimelineBuckets buckets)
    {
        var overlapsByKey = new Dictionary<(string NodeTag, long Index), (long DurationInTicks, HashSet<OverlapTaskKey> Tasks)>();

        foreach (var (nodeTag, runs) in _runsByNode)
        {
            foreach (var overlap in FindOverlaps(runs))
            {
                var startTicks = Math.Max(overlap.StartTicks, buckets.From.Ticks);
                var endTicks = Math.Min(overlap.EndTicks, buckets.To.Ticks);
                if (startTicks >= endTicks)
                    continue;

                var lastIndex = buckets.GetIndex(endTicks - 1);
                for (var index = buckets.GetIndex(startTicks); index <= lastIndex; index++)
                {
                    var bucketStartTicks = buckets.GetStartTicks(index);
                    var durationInTicks = Math.Min(endTicks, bucketStartTicks + buckets.SizeInTicks) - Math.Max(startTicks, bucketStartTicks);

                    var key = (nodeTag, index);
                    var (totalDurationInTicks, tasks) = overlapsByKey.TryGetValue(key, out var existing) ? existing : (0, new HashSet<OverlapTaskKey>());
                    tasks.UnionWith(overlap.Tasks);
                    overlapsByKey[key] = (totalDurationInTicks + durationInTicks, tasks);
                }
            }
        }

        foreach (var ((nodeTag, index), (durationInTicks, tasks)) in overlapsByKey)
        {
            Overlaps.Add(new BackupTimelineOverlap
            {
                NodeTag = nodeTag.Length == 0 ? null : nodeTag,
                Start = buckets.GetStart(index),
                DurationInMs = durationInTicks / TimeSpan.TicksPerMillisecond,
                Tasks = tasks
                    .OrderBy(task => task.DatabaseName, StringComparer.OrdinalIgnoreCase)
                    .ThenBy(task => task.TaskName, StringComparer.OrdinalIgnoreCase)
                    .Select(task => new BackupTimelineOverlapTask { DatabaseName = task.DatabaseName, TaskName = task.TaskName })
                    .ToList()
            });
        }
    }

    internal void Join(BackupHistoryTimeline other)
    {
        Counts.Add(other.Counts);
        Rows.AddRange(other.Rows);
        Overlaps.AddRange(other.Overlaps);
        RetentionPeriodInDays = Math.Max(RetentionPeriodInDays, other.RetentionPeriodInDays);
    }

    internal static List<(long StartTicks, long EndTicks, HashSet<OverlapTaskKey> Tasks)> FindOverlaps(List<TimedRun> runs)
    {
        var events = runs
            .SelectMany(run => new[] { (Ticks: run.StartTicks, IsStart: true, Run: run), (Ticks: run.EndTicks, IsStart: false, Run: run) })
            .OrderBy(e => e.Ticks)
            .ThenBy(e => e.IsStart)
            .ToList();

        var overlaps = new List<(long StartTicks, long EndTicks, HashSet<OverlapTaskKey> Tasks)>();
        var activeRunsCountByTask = new Dictionary<OverlapTaskKey, int>();
        var activeMatchingRunsCount = 0;
        long? overlapStartTicks = null;
        HashSet<OverlapTaskKey> tasks = null;

        foreach (var (ticks, isStart, run) in events)
        {
            var change = isStart ? 1 : -1;
            if (run.IsMatching)
                activeMatchingRunsCount += change;

            var activeRunsCount = activeRunsCountByTask.GetValueOrDefault(run.Task) + change;
            if (activeRunsCount == 0)
                activeRunsCountByTask.Remove(run.Task);
            else
                activeRunsCountByTask[run.Task] = activeRunsCount;

            if (activeRunsCountByTask.Count >= 2 && activeMatchingRunsCount > 0)
            {
                if (overlapStartTicks.HasValue == false)
                {
                    overlapStartTicks = ticks;
                    tasks = [];
                }

                tasks.UnionWith(activeRunsCountByTask.Keys);
            }
            else if (overlapStartTicks.HasValue)
            {
                overlaps.Add((overlapStartTicks.Value, ticks, tasks));
                overlapStartTicks = null;
            }
        }

        return overlaps;
    }

    public DynamicJsonValue ToJson() =>
        new()
        {
            [nameof(Rows)] = new DynamicJsonArray(Rows.Select(row => row.ToJson())),
            [nameof(Overlaps)] = new DynamicJsonArray(Overlaps.Select(overlap => overlap.ToJson())),
            [nameof(Counts)] = Counts.ToJson(),
            [nameof(RetentionPeriodInDays)] = RetentionPeriodInDays,
            [nameof(UnreachableNodes)] = new DynamicJsonArray(UnreachableNodes.Select(node => node.ToJson()))
        };

    internal readonly record struct OverlapTaskKey(string DatabaseName, string TaskName);

    internal readonly record struct TimedRun(long StartTicks, long EndTicks, OverlapTaskKey Task, bool IsMatching);
}
