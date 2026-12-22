using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Json;
using Raven.Server.ServerWide.Backups.Upcoming;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using static Raven.Server.Web.System.Processors.Backups.BackupActivityRequestHelper;

namespace Raven.Server.Web.System.Processors.Backups;

internal abstract class AbstractUpcomingBackupsTimelineHandlerProcessor : AbstractUpcomingBackupsHandlerProcessor
{
    private UpcomingBackupsTimelineRequest _request;

    protected AbstractUpcomingBackupsTimelineHandlerProcessor([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override async ValueTask ExecuteAsync()
    {
        _request = await ReadRequestAsync(RequestHandler, JsonDeserializationServer.UpcomingBackupsTimelineRequest);

        await base.ExecuteAsync();
    }

    protected override string[] RequestedDatabaseNames => _request.Databases;

    protected override string[] RequestedOverlapDatabaseNames => _request.OverlapDatabases;

    protected override DynamicJsonValue CreateRequestBodyForNode() =>
        new UpcomingBackupsTimelineRequest { Databases = DatabaseNamesForNodes, OverlapDatabases = OverlapDatabaseNamesForNodes }.ToJson();

    protected override async ValueTask HandleCurrentNodeAsync()
    {
        var query = GetUpcomingBackupsQuery();
        var nonExistingDatabases = GetNonExistingDatabases();
        var buckets = GetTimelineBuckets(RequestHandler, query.From, query.To);
        var otherNodesTask = GetFromOtherNodesAsync(query, buckets);
        var timeline = UpcomingBackupsTimeline.ForQuery(query, buckets);

        timeline.Nodes.Add(CalculateRunsOfThisNode(query, countsForOverlaps: databaseName => OverlapDatabaseNames == null || OverlapDatabaseNames.Contains(databaseName), onRun: timeline.Add, otherNodesTask));
        timeline.AddOverlaps();

        JoinNodeResults(await otherNodesTask, timeline.UnreachableNodes, timeline.Join);

        timeline.SortNodes();
        timeline.NonExistingDatabases.AddRange(nonExistingDatabases);

        using (ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
            await WriteResultAsync(context, nameof(UpcomingBackupsTimeline), timeline.ToJson());
    }

    protected abstract Task<(string NodeTag, UpcomingBackupsTimeline Result, string Error)[]> GetFromOtherNodesAsync(UpcomingBackupsQuery query, BackupTimelineBuckets buckets);
}
