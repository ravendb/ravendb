using System.Collections.Generic;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Sparrow.Json.Parsing;

namespace Raven.Server.ServerWide.Backups.Upcoming;

public sealed class UpcomingBackupsCounts
{
    public long Total { get; set; }
    public Dictionary<string, long> ByRunType { get; set; } = [];
    public Dictionary<string, long> ByNode { get; set; } = [];
    public Dictionary<string, long> ByStatus { get; set; } = [];

    internal void Add(UpcomingBackupRun run, UpcomingBackupsQuery query)
    {
        Total++;

        var matchesRunType = query.MatchesRunType(run);
        var matchesNode = query.MatchesNode(run.NodeTag);
        var matchesStatus = query.MatchesStatus(run);

        if (matchesNode && matchesStatus)
            BackupHistoryCounts.AddCount(ByRunType, run.GetRunType().ToString());

        if (matchesRunType && matchesStatus)
            BackupHistoryCounts.AddCount(ByNode, run.NodeTag);

        if (matchesRunType && matchesNode)
            BackupHistoryCounts.AddCount(ByStatus, run.Status.ToString());
    }

    internal void Add(UpcomingBackupsCounts other)
    {
        Total += other.Total;

        BackupHistoryCounts.AddCounts(ByRunType, other.ByRunType);
        BackupHistoryCounts.AddCounts(ByNode, other.ByNode);
        BackupHistoryCounts.AddCounts(ByStatus, other.ByStatus);
    }

    public DynamicJsonValue ToJson() =>
        new()
        {
            [nameof(Total)] = Total,
            [nameof(ByRunType)] = DynamicJsonValue.Convert(ByRunType),
            [nameof(ByNode)] = DynamicJsonValue.Convert(ByNode),
            [nameof(ByStatus)] = DynamicJsonValue.Convert(ByStatus)
        };
}
