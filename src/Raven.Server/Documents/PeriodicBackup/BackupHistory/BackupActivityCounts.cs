using System;
using System.Collections.Generic;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public class BackupActivityCounts
{
    public long Total { get; set; }

    public Dictionary<string, long> ByRunType { get; set; } = [];

    public Dictionary<string, long> ByNode { get; set; } = [];

    public Dictionary<string, long> ByStatus { get; set; } = [];

    internal void Add<TStatus>(AbstractBackupActivityQuery<TStatus> query, BackupRunType runType, string nodeTag, TStatus status, long runsCount, bool matchesOtherFilters)
        where TStatus : struct, Enum
    {
        Total += runsCount;

        if (matchesOtherFilters == false)
            return;

        var matchesRunType = query.MatchesRunType(runType);
        var matchesNode = query.MatchesNode(nodeTag);
        var matchesStatus = query.MatchesStatus(status);

        if (matchesNode && matchesStatus)
            AddCount(ByRunType, runType.ToString(), runsCount);

        if (matchesRunType && matchesStatus)
            AddCount(ByNode, nodeTag, runsCount);

        if (matchesRunType && matchesNode)
            AddCount(ByStatus, status.ToString(), runsCount);
    }

    internal void Add(BackupActivityCounts other)
    {
        Total += other.Total;
        AddCounts(ByRunType, other.ByRunType);
        AddCounts(ByNode, other.ByNode);
        AddCounts(ByStatus, other.ByStatus);
    }

    internal static void AddCount(Dictionary<string, long> counts, string key, long count = 1)
    {
        counts[key] = counts.GetValueOrDefault(key) + count;
    }

    protected static void AddCounts(Dictionary<string, long> counts, Dictionary<string, long> otherCounts)
    {
        foreach (var (key, count) in otherCounts)
            AddCount(counts, key, count);
    }

    public virtual DynamicJsonValue ToJson()
    {
        return new DynamicJsonValue
        {
            [nameof(Total)] = Total,
            [nameof(ByRunType)] = DynamicJsonValue.Convert(ByRunType),
            [nameof(ByNode)] = DynamicJsonValue.Convert(ByNode),
            [nameof(ByStatus)] = DynamicJsonValue.Convert(ByStatus)
        };
    }
}
