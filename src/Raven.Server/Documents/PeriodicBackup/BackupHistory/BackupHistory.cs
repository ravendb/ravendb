using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using Sparrow;
using Sparrow.Binary;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistory
{
    public List<BackupGroup> Groups { get; init; } = [];
    public List<BackupHistoryRun> Runs { get; init; } = [];
    public long TotalResults { get; set; }
    public List<BackupHistoryUnreachableNode> UnreachableNodes { get; init; } = [];
    public List<string> NonExistingDatabases { get; init; } = [];

    private readonly Dictionary<(string DatabaseName, long TaskId, int? ShardNumber, long FullBackupTicks), BackupGroup> _groupsByKey = [];
    private readonly HashSet<(string DatabaseName, long TaskId, int? ShardNumber, long FullBackupTicks)> _groupsNotLoaded = [];
    private long _resultsOfOtherNodesNotReturned;

    private const int MaxTaskNameSortValueSizeInBytes = 512;

    internal static readonly IComparer<byte[]> SortValueComparer = Comparer<byte[]>.Create((x, y) => x.AsSpan().SequenceCompareTo(y));

    internal static byte[] GetTaskNameSortValue(string taskName)
    {
        var sortValue = Encoding.UTF8.GetBytes((taskName ?? string.Empty).ToLowerInvariant());
        if (sortValue.Length <= MaxTaskNameSortValueSizeInBytes)
            return sortValue;

        var hashStartingPoint = MaxTaskNameSortValueSizeInBytes - 2 * sizeof(ulong);
        var hash = Hashing.XXHash64.Calculate(sortValue.AsSpan(hashStartingPoint));

        var shortSortValue = sortValue[..MaxTaskNameSortValueSizeInBytes];
        Numbers.FillAsHex(shortSortValue.AsSpan(hashStartingPoint), hash);

        return shortSortValue;
    }

    internal void Add(BackupHistoryEntry entry, BackupHistoryTask task)
    {
        var key = (task.DatabaseName, task.TaskId, task.ShardNumber, entry.GetFullBackupTicks());
        if (_groupsByKey.TryGetValue(key, out var group) == false)
        {
            group = new BackupGroup(entry, task);
            _groupsByKey.Add(key, group);
            Groups.Add(group);
        }

        if (entry.BackupKind == BackupKind.Full)
        {
            group.SetFullBackup(entry);
            return;
        }

        group.CountIncrementalBackup(entry);
    }

    internal bool HasGroup(BackupHistoryTask task, long fullBackupTicks) =>
        _groupsByKey.ContainsKey((task.DatabaseName, task.TaskId, task.ShardNumber, fullBackupTicks));

    internal void AddGroupNotLoaded(BackupHistoryTask task, long fullBackupTicks) =>
        _groupsNotLoaded.Add((task.DatabaseName, task.TaskId, task.ShardNumber, fullBackupTicks));

    internal void Join(BackupHistory other)
    {
        Runs.AddRange(other.Runs);
        _resultsOfOtherNodesNotReturned += other.TotalResults - other.Groups.Count - other.Runs.Count;

        foreach (var group in other.Groups)
        {
            if (_groupsNotLoaded.Contains(group.Key))
                continue;

            if (_groupsByKey.TryGetValue(group.Key, out var existingGroup))
            {
                existingGroup.Join(group);
                continue;
            }

            _groupsByKey.Add(group.Key, group);
            Groups.Add(group);
        }
    }

    internal void JoinGroupsNotReturned(BackupHistory other)
    {
        foreach (var group in other.Groups)
        {
            if (group.FullBackupInHistory == false || _groupsByKey.TryGetValue(group.Key, out var existingGroup) == false || existingGroup.FullBackupInHistory)
                continue;

            existingGroup.Join(group);
            _resultsOfOtherNodesNotReturned--;
        }
    }

    internal void AddUnreachableNode(string nodeTag, string error)
    {
        var unreachableNode = UnreachableNodes.Find(node => node.NodeTag == nodeTag);
        if (unreachableNode == null)
        {
            UnreachableNodes.Add(new BackupHistoryUnreachableNode { NodeTag = nodeTag, Error = error });
            return;
        }

        unreachableNode.Error = $"{unreachableNode.Error}{Environment.NewLine}{error}";
    }

    public void SortAndPage(BackupHistoryQuery query, bool keepGroupsWithoutFullBackup)
    {
        TotalResults = query.ShouldCountTotal ? Groups.Count + Runs.Count + _groupsNotLoaded.Count + _resultsOfOtherNodesNotReturned : -1;

        List<BackupGroup> groupsWithoutFullBackup = [];
        if (keepGroupsWithoutFullBackup)
        {
            groupsWithoutFullBackup = Groups.Where(group => group.FullBackupInHistory == false).ToList();
            Groups.RemoveAll(group => group.FullBackupInHistory == false);
        }

        SortAndPageInternal(Groups, query, group => group.FullBackup, group => group.DatabaseName, group => group.TaskName, group => group.TaskId, group => group.ShardNumber);
        SortAndPageInternal(Runs, query, run => run, run => run.DatabaseName, run => run.TaskName, run => run.TaskId, run => run.ShardNumber);

        Groups.AddRange(groupsWithoutFullBackup);
    }

    private static void SortAndPageInternal<T>(List<T> items, BackupHistoryQuery query, Func<T, BackupHistoryEntry> getEntry, Func<T, string> getDatabaseName,
        Func<T, string> getTaskName, Func<T, long> getTaskId, Func<T, int?> getShardNumber)
    {
        var page = Sort(items, query, getEntry, getDatabaseName, getTaskName, getTaskId, getShardNumber)
            .Skip(query.Start)
            .Take(query.PageSize)
            .ToList();

        items.Clear();
        items.AddRange(page);
    }

    private static IEnumerable<T> Sort<T>(IEnumerable<T> items, BackupHistoryQuery query, Func<T, BackupHistoryEntry> getEntry, Func<T, string> getDatabaseName,
        Func<T, string> getTaskName, Func<T, long> getTaskId, Func<T, int?> getShardNumber)
    {
        var ordered = query.SortBy switch
        {
            BackupHistorySortBy.TaskName => OrderBy(items, item => GetTaskNameSortValue(getTaskName(item)), SortValueComparer, query.Descending),
            BackupHistorySortBy.Database => OrderBy(items, getDatabaseName, StringComparer.OrdinalIgnoreCase, query.Descending),
            BackupHistorySortBy.Node => OrderBy(items, item => getEntry(item).NodeTag, StringComparer.Ordinal, query.Descending),
            BackupHistorySortBy.Duration => OrderBy(items, item => getEntry(item).DurationInMs, Comparer<long?>.Default, query.Descending),
            _ => OrderBy(items, item => getEntry(item).CreatedAt, Comparer<DateTime>.Default, query.Descending)
        };

        return ordered
            .ThenByDescending(item => getEntry(item).CreatedAt)
            .ThenBy(getDatabaseName, StringComparer.OrdinalIgnoreCase)
            .ThenBy(getTaskId)
            .ThenBy(getShardNumber);
    }

    internal static IOrderedEnumerable<T> OrderBy<T, TKey>(IEnumerable<T> items, Func<T, TKey> getKey, IComparer<TKey> comparer, bool descending) =>
        descending ? items.OrderByDescending(getKey, comparer) : items.OrderBy(getKey, comparer);

    public DynamicJsonValue ToJson() =>
        new()
        {
            [nameof(Groups)] = new DynamicJsonArray(Groups.Select(group => group.ToJson())),
            [nameof(Runs)] = new DynamicJsonArray(Runs.Select(run => run.ToJson())),
            [nameof(TotalResults)] = TotalResults,
            [nameof(UnreachableNodes)] = new DynamicJsonArray(UnreachableNodes.Select(node => node.ToJson())),
            [nameof(NonExistingDatabases)] = new DynamicJsonArray(NonExistingDatabases)
        };
}
