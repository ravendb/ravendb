using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Microsoft.AspNetCore.WebUtilities;
using Raven.Client;
using Raven.Client.Exceptions;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.ServerWide;
using Sparrow.Json;

namespace Raven.Server.Web.System.Processors.Backups;

internal static class BackupActivityRequestHelper
{
    internal const string FromParameter = "from";

    internal const string ToParameter = "to";

    internal const string TaskNameParameter = "taskName";

    internal const string RunTypeParameter = "runType";

    internal const string StatusParameter = "status";

    internal const string SortByParameter = "sortBy";

    internal const string DescendingParameter = "descending";

    internal const string BucketsStartParameter = "bucketsStart";

    internal const string BucketSizeInMsParameter = "bucketSizeInMs";

    private const int MaxBucketsCount = 10_000;

    private const long MaxBucketSizeInMs = 366L * 24 * 60 * 60 * 1000;

    internal static async Task<T> ReadRequestAsync<T>(RequestHandler requestHandler, Func<BlittableJsonReaderObject, T> deserialize)
    {
        using (requestHandler.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var json = await context.ReadForMemoryAsync(requestHandler.RequestBodyStream(), "backup-activity/request");
            return deserialize(json);
        }
    }

    internal static string GetPathAndQueryForNode(RequestHandler requestHandler, string path, params (string Name, string Value)[] replacedParameters)
    {
        var removedNames = replacedParameters.Select(parameter => parameter.Name).Append(Constants.QueryString.NodeTag).ToList();

        var parameters = requestHandler.HttpContext.Request.Query
            .Where(parameter => removedNames.Any(name => string.Equals(parameter.Key, name, StringComparison.OrdinalIgnoreCase)) == false)
            .SelectMany(parameter => parameter.Value.Select(value => KeyValuePair.Create(parameter.Key, value)))
            .Concat(replacedParameters.Select(parameter => KeyValuePair.Create(parameter.Name, parameter.Value)));

        return QueryHelpers.AddQueryString(path, parameters);
    }

    internal static DateTime? GetUtcDateTimeQueryString(RequestHandler requestHandler, string name, bool required)
    {
        var value = requestHandler.GetDateTimeQueryString(name, required);

        return value?.Kind == DateTimeKind.Local ? value.Value.ToUniversalTime() : value;
    }

    internal static HashSet<T> GetEnumValuesQueryString<T>(RequestHandler requestHandler, string name) where T : struct, Enum =>
        requestHandler.GetStringValuesQueryString(name, required: false).Select(value => Enum.Parse<T>(value, ignoreCase: true)).ToHashSet();

    internal static HashSet<string> GetNodeTagsQueryString(RequestHandler requestHandler) =>
        new(requestHandler.GetStringValuesQueryString("node", required: false), StringComparer.OrdinalIgnoreCase);

    internal static BackupTimelineBuckets GetTimelineBuckets(RequestHandler requestHandler, DateTime from, DateTime to)
    {
        var bucketSizeInMs = requestHandler.GetLongQueryString(BucketSizeInMsParameter, required: false);

        if (bucketSizeInMs is null or <= 0 or > MaxBucketSizeInMs)
            throw new BadRequestException($"'{BucketSizeInMsParameter}' must be specified, between 1 and {MaxBucketSizeInMs}");

        var bucketsStart = GetUtcDateTimeQueryString(requestHandler, BucketsStartParameter, required: false) ?? from;
        if (bucketsStart > from)
            throw new BadRequestException($"'{BucketsStartParameter}' must not be later than '{FromParameter}'");

        if (to < from)
            throw new BadRequestException($"'{ToParameter}' must not be earlier than '{FromParameter}'");

        var bucketSizeInTicks = bucketSizeInMs.Value * TimeSpan.TicksPerMillisecond;
        var bucketsCount = (to.Ticks - bucketsStart.Ticks) / bucketSizeInTicks + 1;
        if (bucketsCount > MaxBucketsCount)
            throw new BadRequestException($"The time from '{BucketsStartParameter}' to '{ToParameter}' holds {bucketsCount} buckets of {bucketSizeInMs} ms, but the maximum is {MaxBucketsCount}");

        return new BackupTimelineBuckets(bucketsStart, bucketSizeInTicks, from, to);
    }

    internal static int? GetOptionalShardNumber(RequestHandler requestHandler) =>
        requestHandler.GetIntValueQueryString(Constants.QueryString.ShardNumber, required: false);

    internal static void AssertShardNumber(RawDatabaseRecord databaseRecord, int? shardNumber, bool required)
    {
        if (shardNumber.HasValue == false)
        {
            if (required)
                throw new BadRequestException($"Database '{databaseRecord.DatabaseName}' is sharded, so 'shardNumber' must be specified");

            return;
        }

        if (databaseRecord.Sharding.Shards.ContainsKey(shardNumber.Value) == false)
            throw new BadRequestException($"Database '{databaseRecord.DatabaseName}' doesn't have shard {shardNumber.Value}");
    }
}
