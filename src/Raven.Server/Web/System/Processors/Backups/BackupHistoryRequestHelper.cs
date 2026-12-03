using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Microsoft.AspNetCore.WebUtilities;
using Raven.Client;
using Raven.Client.Exceptions;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;

namespace Raven.Server.Web.System.Processors.Backups;

internal static class BackupHistoryRequestHelper
{
    internal static async Task<T> ReadRequestAsync<T>(RequestHandler requestHandler, Func<BlittableJsonReaderObject, T> deserialize)
    {
        using (requestHandler.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var json = await context.ReadForMemoryAsync(requestHandler.RequestBodyStream(), "backup-history/request");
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
