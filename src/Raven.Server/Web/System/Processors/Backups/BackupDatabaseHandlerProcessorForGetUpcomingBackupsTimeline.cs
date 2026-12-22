using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Json;
using Raven.Server.ServerWide.Backups.Upcoming;
using Sparrow.Extensions;
using static Raven.Server.Web.System.Processors.Backups.BackupActivityRequestHelper;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetUpcomingBackupsTimeline : AbstractUpcomingBackupsTimelineHandlerProcessor
{
    private const string NodePath = "/admin/periodic-backup/upcoming/timeline/node";

    public BackupDatabaseHandlerProcessorForGetUpcomingBackupsTimeline([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    protected override (DateTime From, DateTime To) GetTimeWindow() => GetValidatedTimeWindow();

    protected override List<string> GetNonExistingDatabases() => ReadNonExistingDatabases();

    protected override Task<(string NodeTag, UpcomingBackupsTimeline Result, string Error)[]> GetFromOtherNodesAsync(UpcomingBackupsQuery query, BackupTimelineBuckets buckets)
    {
        var pathAndQuery = GetNodePathAndQuery(NodePath, query, (BucketsStartParameter, buckets.Start.GetDefaultRavenFormat()));

        return GetFromNodesAsync(GetOtherNodeTags(), pathAndQuery, nameof(UpcomingBackupsTimeline), JsonDeserializationServer.UpcomingBackupsTimeline);
    }
}
