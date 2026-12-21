using System;
using System.Collections.Generic;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;

namespace Raven.Server.ServerWide.Backups.Upcoming;

internal sealed record UpcomingBackupsQuery
{
    public DateTime From { get; init; }
    public DateTime To { get; init; }
    public string TaskName { get; init; }
    public HashSet<BackupRunType> RunTypes { get; init; } = [];
    public HashSet<string> NodeTags { get; init; } = new(StringComparer.OrdinalIgnoreCase);
    public HashSet<UpcomingBackupStatus> Statuses { get; init; } = [];
    public int Start { get; init; }
    public int PageSize { get; init; } = int.MaxValue;
    public BackupHistorySortBy SortBy { get; init; }
    public bool Descending { get; init; }

    internal int PageEnd => (int)Math.Min((long)Start + PageSize, int.MaxValue);

    internal bool IsInTimeRange(UpcomingBackupRun run) => (run.EstimatedStart >= From || run.Status == UpcomingBackupStatus.Running) && run.EstimatedStart <= To;

    internal bool MatchesTaskName(UpcomingBackupRun run) => BackupHistoryQuery.MatchesTaskName(TaskName, run.TaskName);

    internal bool MatchesValues(UpcomingBackupRun run) => MatchesRunType(run) && MatchesNode(run.NodeTag) && MatchesStatus(run);

    internal bool MatchesRunType(UpcomingBackupRun run) => RunTypes.Count == 0 || RunTypes.Contains(run.GetRunType());

    internal bool MatchesNode(string nodeTag) => NodeTags.Count == 0 || NodeTags.Contains(nodeTag);

    internal bool MatchesStatus(UpcomingBackupRun run) => Statuses.Count == 0 || Statuses.Contains(run.Status);
}
