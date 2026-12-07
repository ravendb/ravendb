using System.Collections.Generic;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryCounts
{
    public long Total { get; set; }
    public Dictionary<string, long> ByTrigger { get; set; } = [];
    public Dictionary<string, long> ByRunType { get; set; } = [];
    public Dictionary<string, long> ByNode { get; set; } = [];
    public Dictionary<string, long> ByStatus { get; set; } = [];

    internal void Add(BackupHistoryEntry entry, BackupHistoryQuery query)
    {
        var runsCount = entry.GetRunsCount();
        Total += runsCount;

        var runType = entry.GetRunType();
        var matchesTrigger = query.MatchesTrigger(entry.Trigger);
        var matchesRunType = query.MatchesRunType(runType);
        var matchesNode = query.MatchesNode(entry.NodeTag);
        var matchesStatus = query.MatchesStatus(entry.Status);

        if (entry.Trigger.HasValue && matchesRunType && matchesNode && matchesStatus)
            AddCount(ByTrigger, entry.Trigger.Value.ToString(), runsCount);

        if (matchesTrigger && matchesNode && matchesStatus)
            AddCount(ByRunType, runType.ToString(), runsCount);

        if (entry.NodeTag != null && matchesTrigger && matchesRunType && matchesStatus)
            AddCount(ByNode, entry.NodeTag, runsCount);

        if (matchesTrigger && matchesRunType && matchesNode)
            AddCount(ByStatus, entry.Status.Value.ToString(), runsCount);
    }

    internal void Add(BackupHistoryCounts other)
    {
        Total += other.Total;

        AddCounts(ByTrigger, other.ByTrigger);
        AddCounts(ByRunType, other.ByRunType);
        AddCounts(ByNode, other.ByNode);
        AddCounts(ByStatus, other.ByStatus);
    }

    internal static void AddCount(Dictionary<string, long> counts, string key, long count = 1)
    {
        counts[key] = counts.GetValueOrDefault(key) + count;
    }

    internal static void AddCounts(Dictionary<string, long> counts, Dictionary<string, long> otherCounts)
    {
        foreach (var (key, count) in otherCounts)
            AddCount(counts, key, count);
    }

    public DynamicJsonValue ToJson()
    {
        return new DynamicJsonValue
        {
            [nameof(Total)] = Total,
            [nameof(ByTrigger)] = DynamicJsonValue.Convert(ByTrigger),
            [nameof(ByRunType)] = DynamicJsonValue.Convert(ByRunType),
            [nameof(ByNode)] = DynamicJsonValue.Convert(ByNode),
            [nameof(ByStatus)] = DynamicJsonValue.Convert(ByStatus)
        };
    }
}
