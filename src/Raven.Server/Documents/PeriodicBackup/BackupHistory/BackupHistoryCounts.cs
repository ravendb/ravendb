using System.Collections.Generic;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryCounts : BackupActivityCounts
{
    public Dictionary<string, long> ByTrigger { get; set; } = [];

    internal void Add(BackupHistoryEntry entry, BackupHistoryQuery query)
    {
        var runsCount = entry.GetRunsCount();
        var runType = entry.GetRunType();

        Add(query, runType, entry.NodeTag, entry.Status.Value, runsCount, matchesOtherFilters: query.MatchesTrigger(entry.Trigger.Value));

        if (query.MatchesRunType(runType) && query.MatchesNode(entry.NodeTag) && query.MatchesStatus(entry.Status.Value))
            AddCount(ByTrigger, entry.Trigger.Value.ToString(), runsCount);
    }

    internal void Add(BackupHistoryCounts other)
    {
        base.Add(other);
        AddCounts(ByTrigger, other.ByTrigger);
    }

    public override DynamicJsonValue ToJson()
    {
        var json = base.ToJson();
        json[nameof(ByTrigger)] = DynamicJsonValue.Convert(ByTrigger);
        return json;
    }
}
