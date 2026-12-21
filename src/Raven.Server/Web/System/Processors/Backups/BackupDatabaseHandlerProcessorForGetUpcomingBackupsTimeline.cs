using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Json;
using Raven.Server.ServerWide.Backups.Upcoming;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetUpcomingBackupsTimeline : AbstractUpcomingBackupsTimelineHandlerProcessor
{
    private const string NodePath = "/admin/periodic-backup/upcoming/timeline/node";

    public BackupDatabaseHandlerProcessorForGetUpcomingBackupsTimeline([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    protected override (DateTime From, DateTime To) GetTimeWindow() => GetValidatedTimeWindow();

    protected override List<string> GetNonExistingDatabases() => ReadNonExistingDatabases();

    protected override Task<(string NodeTag, UpcomingBackupsTimeline Result, string Error)[]> GetFromOtherNodesAsync(UpcomingBackupsQuery query)
    {
        return GetFromNodesAsync(GetOtherNodeTags(), GetNodePathAndQuery(NodePath, query), nameof(UpcomingBackupsTimeline), JsonDeserializationServer.UpcomingBackupsTimeline);
    }
}
