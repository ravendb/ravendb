using System;
using System.Collections.Generic;
using System.Linq;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

internal sealed class BackupTimelineOverlaps
{
    private const long MinRunDurationInTicks = TimeSpan.TicksPerMillisecond;

    private readonly Dictionary<string, List<TimedRun>> _runsByNode = [];
    private readonly Dictionary<string, List<MatchingSpan>> _matchingSpansByNode = [];
    private readonly List<MatchingSpan> _matchingSpans = [];
    private readonly Dictionary<OverlapTaskKey, string> _oneTimeBackupNames = [];

    internal void Add(string nodeTag, DateTime start, long? durationInMs, string databaseName, string taskName, bool isOneTimeBackup, bool isMatching, BackupTimelineBuckets buckets)
    {
        var startTicks = start.Ticks;
        var endTicks = GetEndTicks(startTicks, durationInMs);
        if (endTicks <= buckets.From.Ticks)
            return;

        if (_runsByNode.TryGetValue(nodeTag, out var runs) == false)
            _runsByNode.Add(nodeTag, runs = []);

        runs.Add(new TimedRun(startTicks, endTicks, GetOverlapTaskKey(databaseName, taskName ?? string.Empty, isOneTimeBackup, startTicks), isMatching));
    }

    private OverlapTaskKey GetOverlapTaskKey(string databaseName, string taskName, bool isOneTimeBackup, long startTicks)
    {
        if (isOneTimeBackup == false)
            return new OverlapTaskKey(databaseName, taskName, OneTimeBackupStartTicks: null);

        var key = new OverlapTaskKey(databaseName, TaskName: null, startTicks);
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

    internal bool OverlapsMatchingRunOfNode(string nodeTag, long startTicks, long durationInMs) =>
        _matchingSpansByNode.TryGetValue(nodeTag, out var spans) && Intersects(spans, startTicks, GetEndTicks(startTicks, durationInMs));

    internal IEnumerable<BackupTimelineOverlap> GetOverlapsPerBucket(BackupTimelineBuckets buckets)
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
            yield return new BackupTimelineOverlap
            {
                NodeTag = nodeTag,
                Start = buckets.GetStart(index),
                DurationInMs = durationInTicks / TimeSpan.TicksPerMillisecond,
                Tasks = tasks
                    .Select(task => new BackupTimelineOverlapTask { DatabaseName = task.DatabaseName, TaskName = task.TaskName ?? _oneTimeBackupNames[task] })
                    .OrderBy(task => task.DatabaseName, StringComparer.OrdinalIgnoreCase)
                    .ThenBy(task => task.TaskName, StringComparer.OrdinalIgnoreCase)
                    .ToList()
            };
        }
    }

    internal static long GetEndTicks(long startTicks, long? durationInMs) =>
        startTicks + Math.Max((durationInMs ?? 0) * TimeSpan.TicksPerMillisecond, MinRunDurationInTicks);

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

    private readonly record struct OverlapTaskKey(string DatabaseName, string TaskName, long? OneTimeBackupStartTicks);

    private readonly record struct TimedRun(long StartTicks, long EndTicks, OverlapTaskKey Task, bool IsMatching);

    private readonly record struct MatchingSpan(long StartTicks, long EndTicks);
}
