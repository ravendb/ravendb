using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Json;
using Raven.Server.ServerWide.Backups.Upcoming;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetUpcomingBackups : AbstractUpcomingBackupsListHandlerProcessor
{
    private const string NodePath = "/admin/periodic-backup/upcoming/node";

    private const int MaxPageSize = 4096;

    public BackupDatabaseHandlerProcessorForGetUpcomingBackups([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    protected override (DateTime From, DateTime To) GetTimeWindow() => GetValidatedTimeWindow();

    protected override int LimitPageSize(int pageSize) => Math.Clamp(pageSize, 0, MaxPageSize);

    protected override List<string> GetNonExistingDatabases() => ReadNonExistingDatabases();

    protected override Task<(string NodeTag, UpcomingBackups Result, string Error)[]> GetFromOtherNodesAsync(UpcomingBackupsQuery query)
    {
        var pathAndQuery = GetNodePathAndQuery(NodePath, query, (RequestHandler.StartParameter, "0"), (RequestHandler.PageSizeParameter, query.PageEnd.ToString()));

        return GetFromNodesAsync(GetOtherNodeTags().Where(query.MatchesNode), pathAndQuery, nameof(UpcomingBackups), JsonDeserializationServer.UpcomingBackups);
    }
}
