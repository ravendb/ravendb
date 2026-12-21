using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.ServerWide.Backups.Upcoming;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetUpcomingBackupsTimelineOfNode : AbstractUpcomingBackupsTimelineHandlerProcessor
{
    public BackupDatabaseHandlerProcessorForGetUpcomingBackupsTimelineOfNode([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    protected override (DateTime From, DateTime To) GetTimeWindow() => GetTimeWindowSentByEntryNode();

    protected override List<string> GetNonExistingDatabases() => [];

    protected override Task<(string NodeTag, UpcomingBackupsTimeline Result, string Error)[]> GetFromOtherNodesAsync(UpcomingBackupsQuery query, BackupTimelineBuckets buckets) =>
        Task.FromResult<(string NodeTag, UpcomingBackupsTimeline Result, string Error)[]>([]);
}
