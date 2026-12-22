using System;
using System.Collections.Generic;
using System.Linq;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Sparrow.Json.Parsing;

namespace Raven.Server.ServerWide.Backups.Upcoming;

public sealed class UpcomingBackupsTimeline : IDynamicJson
{
    public List<BackupTimelineRow> Rows { get; set; } = [];
    public List<BackupTimelineOverlap> Overlaps { get; set; } = [];
    public BackupActivityCounts Counts { get; set; } = new();
    public List<UpcomingBackupsNode> Nodes { get; set; } = [];
    public List<BackupActivityUnreachableNode> UnreachableNodes { get; set; } = [];
    public List<string> NonExistingDatabases { get; set; } = [];

    private UpcomingBackupsQuery _query;
    private BackupTimelineBuckets _buckets;
    private readonly Dictionary<(string DatabaseName, long TaskId, int? ShardNumber), BackupTimelineRow> _rowsByKey = [];
    private readonly BackupTimelineOverlaps _overlaps = new();
    private readonly List<(UpcomingBackupRun Run, long EndTicks)> _runsWaitingForMatchingRun = [];
    private long _matchingRunsEndTicks;

    internal static UpcomingBackupsTimeline ForQuery(UpcomingBackupsQuery query, BackupTimelineBuckets buckets) =>
        new() { _query = query, _buckets = buckets };

    internal void Add(UpcomingBackupRun run, bool isRequested)
    {
        var matchesTaskName = _query.MatchesTaskName(run.TaskName);
        var isMatching = isRequested && matchesTaskName && _query.MatchesValues(run);
        if (run.Status is not (UpcomingBackupStatus.WillLikelyBeSkipped or UpcomingBackupStatus.WontRun))
            AddRunIfMayOverlapMatchingRun(run, isMatching);

        if (isRequested == false || _query.IsInTimeRange(run) == false)
            return;

        if (matchesTaskName)
            Counts.Add(_query, run.GetRunType(), run.NodeTag, run.Status, runsCount: 1, matchesOtherFilters: true);

        if (isMatching)
            AddCell(run);
    }

    private void AddRunIfMayOverlapMatchingRun(UpcomingBackupRun run, bool isMatching)
    {
        var startTicks = run.EstimatedStart.Ticks;
        var endTicks = BackupTimelineOverlaps.GetEndTicks(startTicks, run.EstimatedDurationInMs);

        if (run.Status != UpcomingBackupStatus.Running)
            _runsWaitingForMatchingRun.RemoveAll(waiting => waiting.EndTicks <= startTicks);

        if (isMatching)
        {
            foreach (var waiting in _runsWaitingForMatchingRun)
                AddOverlapRun(waiting.Run, isMatching: false);

            _runsWaitingForMatchingRun.Clear();
            _matchingRunsEndTicks = Math.Max(_matchingRunsEndTicks, endTicks);
            AddOverlapRun(run, isMatching: true);
            return;
        }

        if (_matchingRunsEndTicks > startTicks)
        {
            AddOverlapRun(run, isMatching: false);
            return;
        }

        _runsWaitingForMatchingRun.Add((run, endTicks));
    }

    private void AddOverlapRun(UpcomingBackupRun run, bool isMatching)
    {
        _overlaps.Add(run.NodeTag, run.EstimatedStart, run.EstimatedDurationInMs, run.DatabaseName, run.TaskName, isOneTimeBackup: false, isMatching, _buckets);
    }

    private void AddCell(UpcomingBackupRun run)
    {
        var key = (run.DatabaseName, run.TaskId, run.ShardNumber);
        if (_rowsByKey.TryGetValue(key, out var row) == false)
        {
            row = new BackupTimelineRow
            {
                NodeTag = run.NodeTag,
                DatabaseName = run.DatabaseName,
                TaskId = run.TaskId,
                ShardNumber = run.ShardNumber,
                BackupType = run.BackupType
            };
            _rowsByKey.Add(key, row);
            Rows.Add(row);
        }

        var startsAfterWindow = run.EstimatedStart > _query.To;
        var bucketsCount = row.Buckets.Count;
        var cellTime = run.EstimatedStart;
        if (startsAfterWindow)
        {
            cellTime = run.ScheduledStart;
            if (row.Buckets.Count > 0 && cellTime < row.Buckets[^1].Start)
                cellTime = row.Buckets[^1].Start;
        }

        row.Add(new BackupTimelineCell(run.TaskName, cellTime, cellTime, run.Status.ToString(), run.GetRunType(), run.EstimatedDurationInMs), _buckets);

        if (startsAfterWindow && row.Buckets.Count > bucketsCount)
            row.Buckets[^1].FirstRunAt = run.EstimatedStart;
    }

    internal void AddOverlaps()
    {
        Overlaps.AddRange(_overlaps.GetOverlapsPerBucket(_buckets));
    }

    internal void SortNodes()
    {
        Nodes.Sort((x, y) => string.CompareOrdinal(x.NodeTag, y.NodeTag));
    }

    internal void Join(UpcomingBackupsTimeline other)
    {
        Rows.AddRange(other.Rows);
        Overlaps.AddRange(other.Overlaps);
        Counts.Add(other.Counts);
        Nodes.AddRange(other.Nodes);
    }

    public DynamicJsonValue ToJson() =>
        new()
        {
            [nameof(Rows)] = new DynamicJsonArray(Rows.Select(row => row.ToJson())),
            [nameof(Overlaps)] = new DynamicJsonArray(Overlaps.Select(overlap => overlap.ToJson())),
            [nameof(Counts)] = Counts.ToJson(),
            [nameof(Nodes)] = new DynamicJsonArray(Nodes.Select(node => node.ToJson())),
            [nameof(UnreachableNodes)] = new DynamicJsonArray(UnreachableNodes.Select(node => node.ToJson())),
            [nameof(NonExistingDatabases)] = new DynamicJsonArray(NonExistingDatabases)
        };
}
