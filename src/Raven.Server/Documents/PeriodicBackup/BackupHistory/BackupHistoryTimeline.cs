using System;
using System.Collections.Generic;
using System.Linq;
using Raven.Client.Documents.Operations.Backups;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryTimeline
{
    private const long MinRunDurationInTicks = TimeSpan.TicksPerMillisecond;

    public List<BackupTimelineRow> Rows { get; init; } = [];
    public List<BackupTimelineOverlap> Overlaps { get; init; } = [];
    public BackupHistoryCounts Counts { get; init; } = new();
    public int RetentionPeriodInDays { get; set; }
    public List<BackupHistoryUnreachableNode> UnreachableNodes { get; init; } = [];
    public List<string> NonExistingDatabases { get; init; } = [];

    private readonly Dictionary<(string NodeTag, string DatabaseName, long TaskId, int? ShardNumber), BackupTimelineRow> _rowsByKey = [];
    private readonly Dictionary<string, List<TimedRun>> _runsByNode = [];
    private readonly Dictionary<string, List<MatchingSpan>> _matchingSpansByNode = [];
    private readonly List<MatchingSpan> _matchingSpans = [];
    private readonly Dictionary<OverlapTaskKey, string> _oneTimeBackupNames = [];

    internal void AddCell(BackupHistoryEntry entry, BackupHistoryTask task, BackupType? backupType, BackupTimelineBuckets buckets)
    {
        if (_rowsByKey.TryGetValue(GetRowKey(entry.NodeTag, task), out var row) == false)
            row = AddRow(entry.NodeTag, task, backupType);

        row.Add(entry, GetRowTaskName(task, entry.TaskName), buckets);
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

        var startTicks = entry.CreatedAt.Ticks;
        var endTicks = GetEndTicks(startTicks, entry.DurationInMs.Value);
        if (endTicks <= buckets.From.Ticks)
            return;

        if (_runsByNode.TryGetValue(entry.NodeTag, out var runs) == false)
            _runsByNode.Add(entry.NodeTag, runs = []);

        runs.Add(new TimedRun(startTicks, endTicks, GetOverlapTaskKey(entry, task), isMatching));
    }

    private OverlapTaskKey GetOverlapTaskKey(BackupHistoryEntry entry, BackupHistoryTask task)
    {
        var taskName = entry.TaskName ?? string.Empty;
        if (task.IsOneTimeBackup == false)
            return new OverlapTaskKey(task.DatabaseName, taskName, OneTimeBackupStartTicks: null);

        var key = new OverlapTaskKey(task.DatabaseName, TaskName: null, entry.CreatedAt.Ticks);
        if (_oneTimeBackupNames.TryGetValue(key, out var name) == false || StringComparer.OrdinalIgnoreCase.Compare(taskName, name) < 0)
            _oneTimeBackupNames[key] = taskName;

        return key;
    }

    internal void CollectMatchingSpans()
    {
        foreach (var (nodeTag, runs) in _runsByNode)
            _matchingSpansByNode[nodeTag] = MergeSpans(runs.Where(run => run.IsMatching));

        _matchingSpans.AddRange(MergeSpans(_runsByNode.Values.SelectMany(runs => runs).Where(run => run.IsMatching)));
    }

    internal bool MayOverlapMatchingRun(long startTicks, long durationInMs) =>
        Intersects(_matchingSpans, startTicks, GetEndTicks(startTicks, durationInMs));

    internal void AddRunIfOverlapsMatchingRun(BackupHistoryEntry entry, BackupHistoryTask task, BackupTimelineBuckets buckets)
    {
        var startTicks = entry.CreatedAt.Ticks;
        if (_matchingSpansByNode.TryGetValue(entry.NodeTag, out var spans) &&
            Intersects(spans, startTicks, GetEndTicks(startTicks, entry.DurationInMs.Value)))
            AddRun(entry, task, isMatching: false, buckets);
    }

    private static long GetEndTicks(long startTicks, long durationInMs) =>
        startTicks + Math.Max(durationInMs * TimeSpan.TicksPerMillisecond, MinRunDurationInTicks);

    private static List<MatchingSpan> MergeSpans(IEnumerable<TimedRun> runs)
    {
        var spans = new List<MatchingSpan>();
        foreach (var run in runs.OrderBy(run => run.StartTicks))
        {
            if (spans.Count > 0 && run.StartTicks <= spans[^1].EndTicks)
                spans[^1] = spans[^1] with { EndTicks = Math.Max(spans[^1].EndTicks, run.EndTicks) };
            else
                spans.Add(new MatchingSpan(run.StartTicks, run.EndTicks));
        }

        return spans;
    }

    private static bool Intersects(List<MatchingSpan> spans, long startTicks, long endTicks)
    {
        var low = 0;
        var high = spans.Count;
        while (low < high)
        {
            var middle = (low + high) / 2;
            if (spans[middle].EndTicks > startTicks)
                high = middle;
            else
                low = middle + 1;
        }

        return low < spans.Count && spans[low].StartTicks < endTicks;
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
                NodeTag = nodeTag,
                Start = buckets.GetStart(index),
                DurationInMs = durationInTicks / TimeSpan.TicksPerMillisecond,
                Tasks = tasks
                    .Select(task => new BackupTimelineOverlapTask { DatabaseName = task.DatabaseName, TaskName = task.TaskName ?? _oneTimeBackupNames[task] })
                    .OrderBy(task => task.DatabaseName, StringComparer.OrdinalIgnoreCase)
                    .ThenBy(task => task.TaskName, StringComparer.OrdinalIgnoreCase)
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

    private static List<(long StartTicks, long EndTicks, OverlapTaskKey[] Tasks)> FindOverlaps(List<TimedRun> runs)
    {
        var events = runs
            .SelectMany(run => new[] { (Ticks: run.StartTicks, IsStart: true, Run: run), (Ticks: run.EndTicks, IsStart: false, Run: run) })
            .OrderBy(e => e.Ticks)
            .ThenBy(e => e.IsStart)
            .ToList();

        var overlaps = new List<(long StartTicks, long EndTicks, OverlapTaskKey[] Tasks)>();
        var activeRunsCountByTask = new Dictionary<OverlapTaskKey, int>();
        var activeMatchingRunsCount = 0;
        var previousTicks = 0L;

        foreach (var (ticks, isStart, run) in events)
        {
            if (previousTicks < ticks && activeRunsCountByTask.Count >= 2 && activeMatchingRunsCount > 0)
                overlaps.Add((previousTicks, ticks, activeRunsCountByTask.Keys.ToArray()));

            previousTicks = ticks;

            var change = isStart ? 1 : -1;
            if (run.IsMatching)
                activeMatchingRunsCount += change;

            var activeRunsCount = activeRunsCountByTask.GetValueOrDefault(run.Task) + change;
            if (activeRunsCount == 0)
                activeRunsCountByTask.Remove(run.Task);
            else
                activeRunsCountByTask[run.Task] = activeRunsCount;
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
            [nameof(UnreachableNodes)] = new DynamicJsonArray(UnreachableNodes.Select(node => node.ToJson())),
            [nameof(NonExistingDatabases)] = new DynamicJsonArray(NonExistingDatabases)
        };

    private readonly record struct OverlapTaskKey(string DatabaseName, string TaskName, long? OneTimeBackupStartTicks);

    private readonly record struct TimedRun(long StartTicks, long EndTicks, OverlapTaskKey Task, bool IsMatching);

    private readonly record struct MatchingSpan(long StartTicks, long EndTicks);
}
