using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Microsoft.AspNetCore.WebUtilities;
using Raven.Client;
using Raven.Client.Exceptions;
using Raven.Client.Exceptions.Database;
using Raven.Client.Extensions;
using Raven.Client.Http;
using Raven.Server.Documents.Handlers.Processors;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Logging;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Raven.Server.Web.Http;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Sparrow.Logging;
using Sparrow.Server.Logging;

namespace Raven.Server.Web.System.Processors.Backups;

internal abstract class AbstractBackupHistoryHandlerProcessor : AbstractServerHandlerProxyReadProcessor<BlittableJsonReaderObject>
{
    private const int DefaultPageSize = 50;

    protected static readonly RavenLogger Logger = RavenLogManager.Instance.GetLoggerForServer<AbstractBackupHistoryHandlerProcessor>();

    protected string DatabaseName { get; private set; }

    protected AbstractBackupHistoryHandlerProcessor([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    protected override bool SupportsCurrentNode => true;

    protected abstract bool ShardNumberRequired { get; }

    public override async ValueTask ExecuteAsync()
    {
        DatabaseName = RequestHandler.GetQueryStringValueAndAssertIfSingleAndNotEmpty("database");
        if (await RequestHandler.CanAccessDatabaseAsync(DatabaseName, requireAdmin: false, requireWrite: false) == false)
            return;

        await base.ExecuteAsync();
    }

    protected override ValueTask<RavenCommand<BlittableJsonReaderObject>> CreateCommandForNodeAsync(string nodeTag, JsonOperationContext context)
    {
        var request = RequestHandler.HttpContext.Request;
        return ValueTask.FromResult<RavenCommand<BlittableJsonReaderObject>>(new GetBackupHistoryFromNodeCommand(nodeTag, $"{request.Path}{request.QueryString}"));
    }

    protected override Task HandleRemoteNodeAsync(ProxyCommand<BlittableJsonReaderObject> command, JsonOperationContext context, OperationCancelToken token) =>
        ServerStore.ClusterRequestExecutor.ExecuteAsync(command, context, token: token.Token);

    protected int? GetOptionalShardNumber() => TryGetShardNumber(out var shardNumber) ? shardNumber : null;

    protected RawDatabaseRecord ReadDatabaseRecord(TransactionOperationContext context, int? shardNumber)
    {
        var databaseRecord = ServerStore.Cluster.ReadRawDatabaseRecord(context, DatabaseName);
        if (databaseRecord == null)
            DatabaseDoesNotExistException.Throw(DatabaseName);

        try
        {
            AssertShardNumber(databaseRecord, shardNumber);
        }
        catch
        {
            databaseRecord.Dispose();
            throw;
        }

        return databaseRecord;
    }

    protected BackupHistoryQuery GetQuery(int? shardNumber)
    {
        var requestedTaskId = RequestHandler.GetLongQueryString("taskId", required: false);
        var fullBackupCreatedAt = GetUtcDateTimeQueryString("fullBackupCreatedAt", required: false);

        if (fullBackupCreatedAt.HasValue && requestedTaskId.HasValue == false)
            throw new BadRequestException("'taskId' must be specified when 'fullBackupCreatedAt' is specified");

        return new BackupHistoryQuery
        {
            ShardNumber = shardNumber,
            TaskId = requestedTaskId,
            FullBackupTicks = fullBackupCreatedAt?.Ticks,
            From = GetUtcDateTimeQueryString("from", required: false),
            To = GetUtcDateTimeQueryString("to", required: false),
            TaskName = RequestHandler.GetStringQueryString("taskName", required: false),
            Triggers = RequestHandler.GetEnumValuesQueryString<BackupTrigger>("trigger"),
            RunTypes = RequestHandler.GetEnumValuesQueryString<BackupRunType>("runType"),
            NodeTags = new HashSet<string>(RequestHandler.GetStringValuesQueryString("node", required: false), StringComparer.OrdinalIgnoreCase),
            Statuses = RequestHandler.GetEnumValuesQueryString<BackupRunStatus>("status"),
            Start = RequestHandler.GetStart(),
            PageSize = RequestHandler.GetPageSize(DefaultPageSize),
            SortBy = RequestHandler.GetSingleEnumValueQueryString<BackupHistorySortBy>("sortBy"),
            Descending = RequestHandler.GetBoolValueQueryString("descending", required: false) ?? true,
            GroupBy = RequestHandler.GetSingleEnumValueQueryString<BackupHistoryGroupBy>("groupBy")
        };
    }

    protected DateTime? GetUtcDateTimeQueryString(string name, bool required)
    {
        DateTime? value;
        try
        {
            value = RequestHandler.GetDateTimeQueryString(name, required);
        }
        catch (ArgumentException e)
        {
            throw new BadRequestException(e.Message);
        }

        return value?.Kind == DateTimeKind.Local ? value.Value.ToUniversalTime() : value;
    }

    protected bool IsNodeRequest() => GetNodeTag(required: false) != null;

    protected List<string> GetOtherNodeTags() =>
        ServerStore.GetClusterTopology().AllNodes.Keys
            .Where(nodeTag => string.Equals(nodeTag, ServerStore.NodeTag, StringComparison.OrdinalIgnoreCase) == false)
            .ToList();

    protected async Task<(string NodeTag, T Result, string Error)[]> GetFromNodesAsync<T>(IEnumerable<string> nodeTags, string pathAndQuery, Func<DynamicJsonValue> createBody,
        string resultName, Func<BlittableJsonReaderObject, T> deserialize) where T : class
    {
        using (var token = RequestHandler.CreateHttpRequestBoundTimeLimitedOperationToken(ServerStore.Configuration.Cluster.OperationTimeout.AsTimeSpan))
            return await Task.WhenAll(nodeTags.Select(nodeTag => TryGetFromNodeAsync(nodeTag, pathAndQuery, createBody, resultName, deserialize, token.Token)));
    }

    private async Task<(string NodeTag, T Result, string Error)> TryGetFromNodeAsync<T>(string nodeTag, string pathAndQuery, Func<DynamicJsonValue> createBody,
        string resultName, Func<BlittableJsonReaderObject, T> deserialize, CancellationToken token) where T : class
    {
        try
        {
            using (ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
            {
                var body = createBody == null ? null : context.ReadObject(createBody(), resultName);
                var command = new GetBackupHistoryFromNodeCommand(nodeTag, pathAndQuery, body);
                await ServerStore.ClusterRequestExecutor.ExecuteAsync(command, context, token: token);

                return (nodeTag, deserialize(GetResultJson(command.Result, resultName)), null);
            }
        }
        catch (Exception e) when (ServerStore.ServerShutdown.IsCancellationRequested == false && RequestHandler.HttpContext.RequestAborted.IsCancellationRequested == false)
        {
            if (Logger.IsWarnEnabled)
                Logger.Warn($"Failed to get the backup history of '{DatabaseName}' from node '{nodeTag}'.", e);

            var error = token.IsCancellationRequested
                ? $"No answer within {ServerStore.Configuration.Cluster.OperationTimeout.AsTimeSpan.TotalSeconds} seconds"
                : e.AllInnerMessages();

            return (nodeTag, null, error);
        }
    }

    private static BlittableJsonReaderObject GetResultJson(BlittableJsonReaderObject response, string resultName)
    {
        if (response == null || response.TryGet(resultName, out BlittableJsonReaderObject result) == false || result == null)
            throw new InvalidOperationException($"The response has no '{resultName}'.");

        return result;
    }

    protected string GetNodeOnlyPathAndQuery(params (string Name, string Value)[] replacedParameters)
    {
        var request = RequestHandler.HttpContext.Request;
        var removedNames = replacedParameters.Select(parameter => parameter.Name).Append(Constants.QueryString.NodeTag).ToList();

        var parameters = request.Query
            .Where(parameter => removedNames.Any(name => string.Equals(parameter.Key, name, StringComparison.OrdinalIgnoreCase)) == false)
            .SelectMany(parameter => parameter.Value.Select(value => KeyValuePair.Create(parameter.Key, value)))
            .Concat(replacedParameters.Select(parameter => KeyValuePair.Create(parameter.Name, parameter.Value)));

        return QueryHelpers.AddQueryString(request.Path, parameters);
    }

    protected async Task WriteResultAsync(JsonOperationContext context, string resultName, DynamicJsonValue result)
    {
        await using (var writer = new AsyncBlittableJsonTextWriter(context, RequestHandler.ResponseBodyStream()))
        {
            writer.WriteStartObject();
            writer.WritePropertyName(resultName);
            context.Write(writer, result);
            writer.WriteEndObject();
        }
    }

    private void AssertShardNumber(RawDatabaseRecord databaseRecord, int? shardNumber)
    {
        if (databaseRecord.IsSharded == false)
        {
            if (shardNumber.HasValue)
                throw new BadRequestException($"Database '{databaseRecord.DatabaseName}' is not sharded, so 'shardNumber' cannot be specified");

            return;
        }

        if (shardNumber.HasValue == false)
        {
            if (ShardNumberRequired)
                throw new BadRequestException($"Database '{databaseRecord.DatabaseName}' is sharded, so 'shardNumber' must be specified");

            return;
        }

        if (databaseRecord.Sharding.Shards.ContainsKey(shardNumber.Value) == false)
            throw new BadRequestException($"Database '{databaseRecord.DatabaseName}' doesn't have shard {shardNumber.Value}");
    }
}
