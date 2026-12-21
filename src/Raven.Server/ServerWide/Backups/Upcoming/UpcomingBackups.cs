using System;
using System.Collections.Generic;
using System.Linq;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Sparrow.Json.Parsing;

namespace Raven.Server.ServerWide.Backups.Upcoming;

public sealed class UpcomingBackups : IDynamicJson
{
    public List<UpcomingBackupRun> Runs { get; set; } = [];
    public long TotalResults { get; set; }
    public UpcomingBackupsCounts Counts { get; set; } = new();
    public List<UpcomingBackupsNode> Nodes { get; set; } = [];
    public List<BackupHistoryUnreachableNode> UnreachableNodes { get; set; } = [];
    public List<string> NonExistingDatabases { get; set; } = [];

    private UpcomingBackupsQuery _query;
    private PriorityQueue<UpcomingBackupRun, UpcomingBackupRun> _pageCandidates;

    internal static UpcomingBackups ForQuery(UpcomingBackupsQuery query)
    {
        var comparison = GetComparison(query);

        return new UpcomingBackups
        {
            _query = query,
            _pageCandidates = new PriorityQueue<UpcomingBackupRun, UpcomingBackupRun>(Comparer<UpcomingBackupRun>.Create((x, y) => comparison(y, x)))
        };
    }

    internal void Add(UpcomingBackupRun run)
    {
        if (_query.IsInTimeRange(run) == false || _query.MatchesTaskName(run) == false)
            return;

        Counts.Add(run, _query);

        if (_query.MatchesValues(run) == false)
            return;

        TotalResults++;
        KeepIfInPage(run);
    }

    internal void Join(UpcomingBackups other)
    {
        foreach (var run in other.Runs)
            KeepIfInPage(run);

        TotalResults += other.TotalResults;
        Counts.Add(other.Counts);
        Nodes.AddRange(other.Nodes);
    }

    private void KeepIfInPage(UpcomingBackupRun run)
    {
        if (_pageCandidates.Count < _query.PageEnd)
        {
            _pageCandidates.Enqueue(run, run);
            return;
        }

        _pageCandidates.EnqueueDequeue(run, run);
    }

    internal void SortNodes()
    {
        Nodes.Sort((x, y) => string.CompareOrdinal(x.NodeTag, y.NodeTag));
    }

    internal void SortAndPage()
    {
        var runs = new List<UpcomingBackupRun>(_pageCandidates.Count);
        while (_pageCandidates.TryDequeue(out var run, out _))
            runs.Add(run);

        runs.Reverse();

        Runs = runs.Skip(_query.Start).ToList();
    }

    private static Comparison<UpcomingBackupRun> GetComparison(UpcomingBackupsQuery query)
    {
        Comparison<UpcomingBackupRun> compareSortValue = query.SortBy switch
        {
            BackupHistorySortBy.TaskName => GetTaskNameComparison(),
            BackupHistorySortBy.Database => (x, y) => StringComparer.OrdinalIgnoreCase.Compare(x.DatabaseName, y.DatabaseName),
            BackupHistorySortBy.Node => (x, y) => string.CompareOrdinal(x.NodeTag, y.NodeTag),
            BackupHistorySortBy.Duration => (x, y) => Nullable.Compare(x.EstimatedDurationInMs, y.EstimatedDurationInMs),
            _ => (x, y) => x.EstimatedStart.CompareTo(y.EstimatedStart)
        };

        return (x, y) =>
        {
            var result = compareSortValue(x, y);
            if (result != 0)
                return query.Descending ? -result : result;

            result = x.EstimatedStart.CompareTo(y.EstimatedStart);
            if (result != 0)
                return result;

            result = x.ScheduledStart.CompareTo(y.ScheduledStart);
            if (result != 0)
                return result;

            result = StringComparer.OrdinalIgnoreCase.Compare(x.DatabaseName, y.DatabaseName);
            if (result != 0)
                return result;

            result = x.TaskId.CompareTo(y.TaskId);
            if (result != 0)
                return result;

            result = Nullable.Compare(x.ShardNumber, y.ShardNumber);
            if (result != 0)
                return result;

            result = x.BackupKind.CompareTo(y.BackupKind);
            if (result != 0)
                return result;

            return string.CompareOrdinal(x.NodeTag, y.NodeTag);
        };
    }

    private static Comparison<UpcomingBackupRun> GetTaskNameComparison()
    {
        var sortValues = new Dictionary<string, byte[]>(StringComparer.Ordinal);

        return (x, y) => BackupHistory.SortValueComparer.Compare(GetSortValue(x.TaskName), GetSortValue(y.TaskName));

        byte[] GetSortValue(string taskName)
        {
            taskName ??= string.Empty;
            if (sortValues.TryGetValue(taskName, out var sortValue) == false)
                sortValues.Add(taskName, sortValue = BackupHistory.GetTaskNameSortValue(taskName));

            return sortValue;
        }
    }

    public DynamicJsonValue ToJson() =>
        new()
        {
            [nameof(Runs)] = new DynamicJsonArray(Runs.Select(run => run.ToJson())),
            [nameof(TotalResults)] = TotalResults,
            [nameof(Counts)] = Counts.ToJson(),
            [nameof(Nodes)] = new DynamicJsonArray(Nodes.Select(node => node.ToJson())),
            [nameof(UnreachableNodes)] = new DynamicJsonArray(UnreachableNodes.Select(node => node.ToJson())),
            [nameof(NonExistingDatabases)] = new DynamicJsonArray(NonExistingDatabases)
        };
}
