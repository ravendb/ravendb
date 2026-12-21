using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.ServerWide.Backups.Upcoming;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetUpcomingBackupsOfNode : AbstractUpcomingBackupsListHandlerProcessor
{
    public BackupDatabaseHandlerProcessorForGetUpcomingBackupsOfNode([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    protected override (DateTime From, DateTime To) GetTimeWindow() => GetTimeWindowSentByEntryNode();

    protected override int LimitPageSize(int pageSize) => pageSize;

    protected override List<string> GetNonExistingDatabases() => [];

    protected override Task<(string NodeTag, UpcomingBackups Result, string Error)[]> GetFromOtherNodesAsync(UpcomingBackupsQuery query) =>
        Task.FromResult<(string NodeTag, UpcomingBackups Result, string Error)[]>([]);
}
