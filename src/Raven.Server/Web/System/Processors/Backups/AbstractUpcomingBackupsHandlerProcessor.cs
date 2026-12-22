using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client.Exceptions;
using Raven.Client.Extensions;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.ServerWide.Backups.Upcoming;
using Raven.Server.ServerWide.Context;
using Sparrow.Extensions;
using static Raven.Server.Web.System.Processors.Backups.BackupActivityRequestHelper;

namespace Raven.Server.Web.System.Processors.Backups;

internal abstract class AbstractUpcomingBackupsHandlerProcessor : AbstractBackupActivityHandlerProcessor
{
    private static readonly TimeSpan DefaultTimeWindow = TimeSpan.FromHours(24);

    private static readonly TimeSpan MaxTimeWindow = TimeSpan.FromDays(7);

    protected AbstractUpcomingBackupsHandlerProcessor([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    protected UpcomingBackupsQuery GetUpcomingBackupsQuery()
    {
        var (from, to) = GetTimeWindow();

        return new UpcomingBackupsQuery
        {
            From = from,
            To = to,
            TaskName = RequestHandler.GetStringQueryString(TaskNameParameter, required: false),
            RunTypes = GetEnumValuesQueryString<BackupRunType>(RequestHandler, RunTypeParameter),
            NodeTags = GetNodeTagsQueryString(RequestHandler),
            Statuses = GetEnumValuesQueryString<UpcomingBackupStatus>(RequestHandler, StatusParameter)
        };
    }

    protected abstract (DateTime From, DateTime To) GetTimeWindow();

    protected (DateTime From, DateTime To) GetValidatedTimeWindow()
    {
        var now = ServerStore.Server.Time.GetUtcNow();
        var maxTo = now + MaxTimeWindow;
        var requestedFrom = GetUtcDateTimeQueryString(RequestHandler, FromParameter, required: false);
        var requestedTo = GetUtcDateTimeQueryString(RequestHandler, ToParameter, required: false);

        var from = requestedFrom > now ? requestedFrom.Value : now;
        if (from > maxTo)
            throw new BadRequestException($"'{FromParameter}' can be at most {MaxTimeWindow.TotalDays} days from now ('{maxTo:O}'), but it is '{from:O}'");

        var defaultTo = from + DefaultTimeWindow;
        var to = requestedTo ?? (defaultTo > maxTo ? maxTo : defaultTo);

        if (to <= now)
            throw new BadRequestException($"'{ToParameter}' must be later than now ('{now:O}'), but it is '{to:O}'");

        if (to > maxTo)
            throw new BadRequestException($"'{ToParameter}' can be at most {MaxTimeWindow.TotalDays} days from now ('{maxTo:O}'), but it is '{to:O}'");

        if (from > to)
            throw new BadRequestException($"'{FromParameter}' must not be later than '{ToParameter}' ('{to:O}'), but it is '{from:O}'");

        return (from, to);
    }

    protected (DateTime From, DateTime To) GetTimeWindowSentByEntryNode()
    {
        return (GetUtcDateTimeQueryString(RequestHandler, FromParameter, required: true).Value, GetUtcDateTimeQueryString(RequestHandler, ToParameter, required: true).Value);
    }

    protected UpcomingBackupsNode CalculateRunsOfThisNode(UpcomingBackupsQuery query, Func<string, bool> countsForOverlaps, Action<UpcomingBackupRun, bool> onRun,
        Task otherNodesTask)
    {
        try
        {
            using (var token = RequestHandler.CreateHttpRequestBoundOperationToken())
            {
                var shardNumber = GetOptionalShardNumber(RequestHandler);

                return ServerStore.ServerBackupRunner.CalculateUpcomingBackups(query.From, query.To,
                    isRequested: (databaseName, runShardNumber) => IsRequestedDatabase(databaseName) && (shardNumber.HasValue == false || runShardNumber == shardNumber),
                    countsForOverlaps, onRun, token.Token);
            }
        }
        catch
        {
            otherNodesTask.IgnoreUnobservedExceptions();
            throw;
        }
    }

    protected abstract List<string> GetNonExistingDatabases();

    protected List<string> ReadNonExistingDatabases()
    {
        if (HasDatabasesInRequest == false)
            return [];

        using (ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        using (context.OpenReadTransaction())
        using (var databaseRecords = ReadDatabaseRecords(context, DatabaseNames, GetOptionalShardNumber(RequestHandler)))
            return databaseRecords.NonExistingDatabases;
    }

    protected string GetNodePathAndQuery(string nodePath, UpcomingBackupsQuery query, params (string Name, string Value)[] replacedParameters)
    {
        return GetPathAndQueryForNode(RequestHandler, nodePath,
            replacedParameters.Append((FromParameter, query.From.GetDefaultRavenFormat())).Append((ToParameter, query.To.GetDefaultRavenFormat())).ToArray());
    }
}
