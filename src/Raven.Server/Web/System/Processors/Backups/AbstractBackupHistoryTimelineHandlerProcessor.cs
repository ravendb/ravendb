using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client.Exceptions;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Json;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Sparrow.Json.Parsing;

using static Raven.Server.Web.System.Processors.Backups.BackupActivityRequestHelper;

namespace Raven.Server.Web.System.Processors.Backups;

internal abstract class AbstractBackupHistoryTimelineHandlerProcessor : AbstractBackupHistoryHandlerProcessor
{
    private BackupHistoryTimelineRequest _request;

    protected AbstractBackupHistoryTimelineHandlerProcessor([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override async ValueTask ExecuteAsync()
    {
        _request = await ReadRequestAsync(RequestHandler, JsonDeserializationServer.BackupHistoryTimelineRequest);

        await base.ExecuteAsync();
    }

    protected override string[] RequestedDatabaseNames => _request.Databases;

    protected override string[] RequestedOverlapDatabaseNames => _request.OverlapDatabases;

    protected override DynamicJsonValue CreateRequestBodyForNode() =>
        new BackupHistoryTimelineRequest { Databases = DatabaseNamesForNodes, OverlapDatabases = OverlapDatabaseNamesForNodes }.ToJson();

    private IEnumerable<string> GetDatabaseNamesToRead(TransactionOperationContext context)
    {
        IEnumerable<string> requestedDatabaseNames = IsAllDatabases ? ServerStore.Cluster.GetDatabaseNames(context) : DatabaseNames;

        return (OverlapDatabaseNames ?? GetDatabaseNamesWithHistory(context)).Union(requestedDatabaseNames, StringComparer.OrdinalIgnoreCase);
    }

    protected override async ValueTask HandleCurrentNodeAsync()
    {
        var shardNumber = GetOptionalShardNumber(RequestHandler);
        var query = GetQuery(shardNumber);
        var buckets = GetBuckets(query);

        using (ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            BackupHistoryTimeline timeline;
            using (context.OpenReadTransaction())
            using (var databaseRecords = ReadDatabaseRecords(context, GetDatabaseNamesToRead(context), shardNumber))
            {
                timeline = BackupHistoryStorage.GetBackupHistoryTimeline(context, databaseRecords, IsRequestedDatabase, ServerStore.NodeTag, query, buckets);
                timeline.NonExistingDatabases.AddRange(databaseRecords.NonExistingDatabases);

                var requestedDatabaseRecords = databaseRecords.Where(databaseRecord => IsRequestedDatabase(databaseRecord.DatabaseName)).ToList();
                timeline.RetentionPeriodInDays = query.MatchesNode(ServerStore.NodeTag) ? GetRetentionPeriodInDays(requestedDatabaseRecords) : 0;
            }

            await JoinOtherNodesAsync(timeline);

            await WriteResultAsync(context, nameof(BackupHistoryTimeline), timeline.ToJson());
        }
    }

    private BackupTimelineBuckets GetBuckets(BackupHistoryQuery query)
    {
        if (query.FullBackupTicks.HasValue)
            throw new BadRequestException("'fullBackupCreatedAt' cannot be specified for the timeline");

        if (query.From.HasValue == false)
            throw new BadRequestException($"'{FromParameter}' must be specified");

        return GetTimelineBuckets(RequestHandler, query.From.Value, query.To ?? DateTime.UtcNow);
    }

    private int GetRetentionPeriodInDays(List<RawDatabaseRecord> databaseRecords)
    {
        var retentionPeriod = databaseRecords.Count == 0
            ? ServerRetentionPeriod
            : databaseRecords.Max(GetRetentionPeriod);

        return ToDays(retentionPeriod);
    }

    private TimeSpan GetRetentionPeriod(RawDatabaseRecord databaseRecord)
    {
        try
        {
            return BackupHistoryCleaner.GetRetentionPeriod(ServerStore, databaseRecord);
        }
        catch (Exception e)
        {
            if (Logger.IsWarnEnabled)
                Logger.Warn($"Failed to read the backup history retention period of '{databaseRecord.DatabaseName}', using the server setting instead.", e);

            return ServerRetentionPeriod;
        }
    }

    protected static int ToDays(TimeSpan retentionPeriod) => (int)Math.Ceiling(retentionPeriod.TotalDays);

    protected TimeSpan ServerRetentionPeriod => ServerStore.Configuration.Backup.BackupHistoryRetentionPeriod.AsTimeSpan;

    protected abstract Task JoinOtherNodesAsync(BackupHistoryTimeline timeline);
}
