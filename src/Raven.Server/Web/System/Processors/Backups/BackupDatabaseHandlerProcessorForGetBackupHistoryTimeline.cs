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

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetBackupHistoryTimeline : AbstractBackupHistoryHandlerProcessor
{
    private const int MaxBucketsCount = 10_000;

    private const long MaxBucketSizeInMs = 366L * 24 * 60 * 60 * 1000;

    public BackupDatabaseHandlerProcessorForGetBackupHistoryTimeline([NotNull] RequestHandler requestHandler, [NotNull] BackupHistoryRequest request) : base(requestHandler, request ?? throw new ArgumentNullException(nameof(request)))
    {
    }

    protected override bool ShardNumberRequired => false;

    protected override bool ReadsOverlapDatabases => true;

    protected override async ValueTask HandleCurrentNodeAsync()
    {
        var shardNumber = GetOptionalShardNumber();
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

        long? bucketSizeInMs;
        try
        {
            bucketSizeInMs = RequestHandler.GetLongQueryString("bucketSizeInMs", required: false);
        }
        catch (ArgumentException e)
        {
            throw new BadRequestException(e.Message);
        }

        if (bucketSizeInMs is null or <= 0 or > MaxBucketSizeInMs)
            throw new BadRequestException($"'bucketSizeInMs' must be specified, between 1 and {MaxBucketSizeInMs}");

        var bucketsStart = GetUtcDateTimeQueryString("bucketsStart", required: false) ?? query.From.Value;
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

    private static int ToDays(TimeSpan retentionPeriod) => (int)Math.Ceiling(retentionPeriod.TotalDays);

    private TimeSpan ServerRetentionPeriod => ServerStore.Configuration.Backup.BackupHistoryRetentionPeriod.AsTimeSpan;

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

    private async Task JoinOtherNodesTimelineAsync(BackupHistoryTimeline timeline)
    {
        var otherNodeTags = GetOtherNodeTags();
        if (otherNodeTags.Count == 0)
            return;

        foreach (var (nodeTag, otherNodeTimeline, error) in await GetFromNodesAsync(otherNodeTags, GetNodeOnlyPathAndQuery(), GetRequestBody(groups: null, databaseNames: null), nameof(BackupHistoryTimeline),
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
