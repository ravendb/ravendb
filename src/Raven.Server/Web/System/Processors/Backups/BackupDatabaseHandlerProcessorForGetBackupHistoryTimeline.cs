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

using static Raven.Server.Web.System.Processors.Backups.BackupHistoryRequestHelper;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetBackupHistoryTimeline : AbstractBackupHistoryHandlerProcessor
{
    private const int MaxBucketsCount = 10_000;

    private const long MaxBucketSizeInMs = 366L * 24 * 60 * 60 * 1000;

    private BackupHistoryTimelineRequest _request;

    private HashSet<string> _overlapDatabaseNames;

    public BackupDatabaseHandlerProcessorForGetBackupHistoryTimeline([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override async ValueTask ExecuteAsync()
    {
        _request = await ReadRequestAsync(RequestHandler, JsonDeserializationServer.BackupHistoryTimelineRequest);

        await base.ExecuteAsync();
    }

    protected override List<string> RequestedDatabaseNames => _request.Databases;

    protected override Func<DynamicJsonValue> GetRequestBodyForNode() =>
        () => new BackupHistoryTimelineRequest { Databases = DatabaseNamesForNodes, OverlapDatabases = _overlapDatabaseNames?.ToList() ?? [] }.ToJson();

    protected override async Task<bool> TryResolveDatabaseNamesAsync()
    {
        if (await base.TryResolveDatabaseNamesAsync() == false)
            return false;

        if (_request.OverlapDatabases.Count == 0)
        {
            (_, _overlapDatabaseNames) = await GetAllowedDatabaseNamesAsync();
            return true;
        }

        _overlapDatabaseNames = new HashSet<string>(_request.OverlapDatabases, StringComparer.OrdinalIgnoreCase);
        return await CanAccessDatabasesAsync(_overlapDatabaseNames, nameof(BackupHistoryTimelineRequest.OverlapDatabases));
    }

    protected override IEnumerable<string> GetDatabaseNamesToRead(TransactionOperationContext context) =>
        (_overlapDatabaseNames ?? GetDatabaseNamesWithHistory(context)).Union(DatabaseNames ?? [], StringComparer.OrdinalIgnoreCase);

    protected override async ValueTask HandleCurrentNodeAsync()
    {
        var shardNumber = GetOptionalShardNumber(RequestHandler);
        var query = GetQuery(shardNumber);
        var buckets = GetBuckets(query);

        using (ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            BackupHistoryTimeline timeline;
            using (context.OpenReadTransaction())
            using (var databaseRecords = ReadDatabaseRecords(context, shardNumber))
            {
                timeline = BackupHistoryStorage.GetBackupHistoryTimeline(context, databaseRecords, IsRequestedDatabase, query, buckets);

                var requestedDatabaseRecords = databaseRecords.Where(databaseRecord => IsRequestedDatabase(databaseRecord.DatabaseName)).ToList();
                timeline.RetentionPeriodInDays = query.MatchesNode(ServerStore.NodeTag) ? GetRetentionPeriodInDays(requestedDatabaseRecords) : 0;
            }

            if (IsNodeRequest() == false)
            {
                await JoinOtherNodesTimelineAsync(timeline);

                if (timeline.RetentionPeriodInDays == 0)
                    timeline.RetentionPeriodInDays = ToDays(ServerRetentionPeriod);
            }

            await WriteResultAsync(context, nameof(BackupHistoryTimeline), timeline.ToJson());
        }
    }

    private BackupTimelineBuckets GetBuckets(BackupHistoryQuery query)
    {
        if (query.FullBackupTicks.HasValue)
            throw new BadRequestException("'fullBackupCreatedAt' cannot be specified for the timeline");

        if (query.From.HasValue == false)
            throw new BadRequestException("'from' must be specified");

        var bucketSizeInMs = RequestHandler.GetLongQueryString("bucketSizeInMs", required: false);

        if (bucketSizeInMs is null or <= 0 or > MaxBucketSizeInMs)
            throw new BadRequestException($"'bucketSizeInMs' must be specified, between 1 and {MaxBucketSizeInMs}");

        var bucketsStart = GetUtcDateTimeQueryString(RequestHandler, "bucketsStart", required: false) ?? query.From.Value;
        if (bucketsStart > query.From.Value)
            throw new BadRequestException("'bucketsStart' must not be later than 'from'");

        var end = query.To ?? DateTime.UtcNow;
        if (end < query.From.Value)
            throw new BadRequestException("'to' must not be earlier than 'from'");

        var bucketSizeInTicks = bucketSizeInMs.Value * TimeSpan.TicksPerMillisecond;
        var bucketsCount = (end.Ticks - bucketsStart.Ticks) / bucketSizeInTicks + 1;
        if (bucketsCount > MaxBucketsCount)
            throw new BadRequestException($"The time from 'bucketsStart' to 'to' holds {bucketsCount} buckets of {bucketSizeInMs} ms, but the maximum is {MaxBucketsCount}");

        return new BackupTimelineBuckets(bucketsStart, bucketSizeInTicks, query.From.Value, end);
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

    private static int ToDays(TimeSpan retentionPeriod) => (int)Math.Ceiling(retentionPeriod.TotalDays);

    private TimeSpan ServerRetentionPeriod => ServerStore.Configuration.Backup.BackupHistoryRetentionPeriod.AsTimeSpan;

    private async Task JoinOtherNodesTimelineAsync(BackupHistoryTimeline timeline)
    {
        var otherNodeTags = GetOtherNodeTags();
        if (otherNodeTags.Count == 0)
            return;

        foreach (var (nodeTag, otherNodeTimeline, error) in await GetFromNodesAsync(otherNodeTags, GetPathAndQueryForNode(RequestHandler, HttpContext.Request.Path), GetRequestBodyForNode(), nameof(BackupHistoryTimeline),
                     JsonDeserializationServer.BackupHistoryTimeline))
        {
            if (otherNodeTimeline == null)
            {
                timeline.UnreachableNodes.Add(new BackupHistoryUnreachableNode { NodeTag = nodeTag, Error = error });
                continue;
            }

            timeline.Join(otherNodeTimeline);
        }
    }
}
