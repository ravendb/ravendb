using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client.Exceptions;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Json;
using Raven.Server.ServerWide.Backups.Upcoming;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using static Raven.Server.Web.System.Processors.Backups.BackupActivityRequestHelper;

namespace Raven.Server.Web.System.Processors.Backups;

internal abstract class AbstractUpcomingBackupsListHandlerProcessor : AbstractUpcomingBackupsHandlerProcessor
{
    private const int DefaultPageSize = 512;

    private UpcomingBackupsRequest _request;

    protected AbstractUpcomingBackupsListHandlerProcessor([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override async ValueTask ExecuteAsync()
    {
        _request = await ReadRequestAsync(RequestHandler, JsonDeserializationServer.UpcomingBackupsRequest);

        await base.ExecuteAsync();
    }

    protected override string[] RequestedDatabaseNames => _request.Databases;

    protected override DynamicJsonValue CreateRequestBodyForNode() =>
        new UpcomingBackupsRequest { Databases = DatabaseNamesForNodes }.ToJson();

    protected abstract int LimitPageSize(int pageSize);

    protected override async ValueTask HandleCurrentNodeAsync()
    {
        var start = RequestHandler.GetStart();
        if (start < 0)
            throw new BadRequestException($"'{RequestHandler.StartParameter}' cannot be negative, but it is '{start}'");

        var query = GetUpcomingBackupsQuery() with
        {
            Start = start,
            PageSize = LimitPageSize(RequestHandler.GetPageSize(DefaultPageSize)),
            SortBy = RequestHandler.GetEnumQueryString<BackupActivitySortBy>(SortByParameter, required: false),
            Descending = RequestHandler.GetBoolValueQueryString(DescendingParameter, required: false) ?? false
        };
        var nonExistingDatabases = GetNonExistingDatabases();
        var otherNodesTask = GetFromOtherNodesAsync(query);
        var upcomingBackups = UpcomingBackups.ForQuery(query);

        if (query.MatchesNode(ServerStore.NodeTag))
            upcomingBackups.Nodes.Add(CalculateRunsOfThisNode(query, countsForOverlaps: _ => false, onRun: (run, _) => upcomingBackups.Add(run), otherNodesTask));

        JoinNodeResults(await otherNodesTask, upcomingBackups.UnreachableNodes, upcomingBackups.Join);

        upcomingBackups.SortNodes();
        upcomingBackups.SortAndPage();
        upcomingBackups.NonExistingDatabases.AddRange(nonExistingDatabases);

        using (ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
            await WriteResultAsync(context, nameof(UpcomingBackups), upcomingBackups.ToJson());
    }

    protected abstract Task<(string NodeTag, UpcomingBackups Result, string Error)[]> GetFromOtherNodesAsync(UpcomingBackupsQuery query);
}
