using System;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;

namespace Raven.Server.ServerWide.Backups.Upcoming;

internal sealed record UpcomingBackupsQuery : AbstractBackupActivityQuery<UpcomingBackupStatus>
{
    public DateTime From { get; init; }
    public DateTime To { get; init; }

    internal int PageEnd => (int)Math.Min((long)Start + PageSize, int.MaxValue);

    internal bool IsInTimeRange(UpcomingBackupRun run) => (run.EstimatedStart >= From || run.Status == UpcomingBackupStatus.Running) && run.EstimatedStart <= To;

    internal bool MatchesValues(UpcomingBackupRun run) => MatchesRunType(run.GetRunType()) && MatchesNode(run.NodeTag) && MatchesStatus(run.Status);
}
