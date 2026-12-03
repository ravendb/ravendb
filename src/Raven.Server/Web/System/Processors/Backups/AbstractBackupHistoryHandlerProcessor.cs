using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using JetBrains.Annotations;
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
using Raven.Server.Utils;
using Raven.Server.Web.Http;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Sparrow.Logging;
using Sparrow.Server.Logging;
using static Raven.Server.Web.System.Processors.Backups.BackupHistoryRequestHelper;

namespace Raven.Server.Web.System.Processors.Backups;

internal abstract class AbstractBackupHistoryHandlerProcessor : AbstractServerHandlerProxyReadProcessor<BlittableJsonReaderObject>
{
    private const string DatabasesProperty = nameof(BackupHistoryRequest.Databases);

    protected static readonly RavenLogger Logger = RavenLogManager.Instance.GetLoggerForServer<AbstractBackupHistoryHandlerProcessor>();

    private HashSet<string> _databaseNames;

    private bool _oneDatabaseInRequest;

    protected AbstractBackupHistoryHandlerProcessor([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    protected override bool SupportsCurrentNode => true;

    protected abstract List<string> RequestedDatabaseNames { get; }

    protected abstract Func<DynamicJsonValue> GetRequestBodyForNode();

    protected HashSet<string> DatabaseNames => _databaseNames;

    protected List<string> DatabaseNamesForNodes => _databaseNames?.ToList() ?? [];

    protected bool IsAllDatabases => _databaseNames == null;

    private bool HasNoDatabases => _databaseNames is { Count: 0 };

    public override async ValueTask ExecuteAsync()
    {
        if (await TryResolveDatabaseNamesAsync() == false)
            return;

        if (HasNoDatabases)
        {
            await HandleCurrentNodeAsync();
            return;
        }

        await base.ExecuteAsync();
    }

    protected virtual async Task<bool> TryResolveDatabaseNamesAsync()
    {
        var requestedNames = new HashSet<string>(RequestedDatabaseNames, StringComparer.OrdinalIgnoreCase);
        _oneDatabaseInRequest = requestedNames.Count == 1;

        if (GetOptionalShardNumber(RequestHandler).HasValue && _oneDatabaseInRequest == false)
            throw new BadRequestException($"'shardNumber' can be specified only with a single database in '{DatabasesProperty}'");

        if (requestedNames.Count > 0)
        {
            if (await CanAccessDatabasesAsync(requestedNames, DatabasesProperty) == false)
                return false;

            _databaseNames = requestedNames;
            return true;
        }

        var (hasAccess, allowedDatabaseNames) = await GetAllowedDatabaseNamesAsync();
        if (hasAccess == false)
            return false;

        _databaseNames = allowedDatabaseNames;
        return true;
    }

    protected async Task<bool> CanAccessDatabasesAsync(IEnumerable<string> databaseNames, string databasesParameterName)
    {
        foreach (var databaseName in databaseNames)
        {
            if (string.IsNullOrWhiteSpace(databaseName))
                throw new BadRequestException($"'{databasesParameterName}' must not contain an empty database name");

            if (await RequestHandler.CanAccessDatabaseAsync(databaseName, requireAdmin: false, requireWrite: false) == false)
                return false;
        }

        return true;
    }

    protected async Task<(bool HasAccess, HashSet<string> DatabaseNames)> GetAllowedDatabaseNamesAsync()
    {
        var allowedDbs = await RequestHandler.GetAllowedDbsAsync(null, requireAdmin: false, requireWrite: false);
        if (allowedDbs.HasAccess == false)
            return (false, null);

        if (allowedDbs.AuthorizedDatabases == null)
            return (true, null);

        using (ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        using (context.OpenReadTransaction())
            return (true, new HashSet<string>(allowedDbs.AuthorizedDatabases.Keys.Where(databaseName => ClusterStateMachine.DatabaseExists(context, databaseName)),
                StringComparer.OrdinalIgnoreCase));
    }

    protected bool IsRequestedDatabase(string databaseName) =>
        IsAllDatabases || _databaseNames.Contains(databaseName);

    protected override ValueTask<RavenCommand<BlittableJsonReaderObject>> CreateCommandForNodeAsync(string nodeTag, JsonOperationContext context) =>
        ValueTask.FromResult<RavenCommand<BlittableJsonReaderObject>>(CreateNodeCommand(nodeTag, GetPathAndQueryForNode(RequestHandler, HttpContext.Request.Path), GetRequestBodyForNode(), context));

    private static GetBackupHistoryFromNodeCommand CreateNodeCommand(string nodeTag, string pathAndQuery, Func<DynamicJsonValue> createBody, JsonOperationContext context) =>
        new(nodeTag, pathAndQuery, createBody == null ? null : context.ReadObject(createBody(), "backup-history/node-request"));

    protected override Task HandleRemoteNodeAsync(ProxyCommand<BlittableJsonReaderObject> command, JsonOperationContext context, OperationCancelToken token) =>
        ServerStore.ClusterRequestExecutor.ExecuteAsync(command, context, token: token.Token);

    protected DatabaseRecords ReadDatabaseRecords(TransactionOperationContext context, int? shardNumber)
    {
        var databaseRecords = new DatabaseRecords();
        try
        {
            foreach (var databaseName in GetDatabaseNamesToRead(context))
            {
                var databaseRecord = ServerStore.Cluster.ReadRawDatabaseRecord(context, databaseName);
                if (databaseRecord == null)
                {
                    if (_oneDatabaseInRequest && IsRequestedDatabase(databaseName))
                        DatabaseDoesNotExistException.Throw(databaseName);

                    continue;
                }

                databaseRecords.Add(databaseRecord);

                if (databaseRecord.IsSharded && IsRequestedDatabase(databaseRecord.DatabaseName))
                    AssertShardNumber(databaseRecord, shardNumber, required: false);
            }
        }
        catch
        {
            databaseRecords.Dispose();
            throw;
        }

        return databaseRecords;
    }

    protected virtual IEnumerable<string> GetDatabaseNamesToRead(TransactionOperationContext context) =>
        _databaseNames ?? GetDatabaseNamesWithHistory(context);

    protected static IEnumerable<string> GetDatabaseNamesWithHistory(TransactionOperationContext context) =>
        BackupHistoryStorage.GetDatabaseNames(context).Select(ShardHelper.ToDatabaseName).Distinct(StringComparer.OrdinalIgnoreCase);

    protected BackupHistoryQuery GetQuery(int? shardNumber)
    {
        var requestedTaskId = RequestHandler.GetLongQueryString("taskId", required: false);
        var fullBackupCreatedAt = GetUtcDateTimeQueryString(RequestHandler, "fullBackupCreatedAt", required: false);

        if (fullBackupCreatedAt.HasValue && requestedTaskId.HasValue == false)
            throw new BadRequestException("'taskId' must be specified when 'fullBackupCreatedAt' is specified");

        return new BackupHistoryQuery
        {
            ShardNumber = shardNumber,
            TaskId = requestedTaskId,
            FullBackupTicks = fullBackupCreatedAt?.Ticks,
            From = GetUtcDateTimeQueryString(RequestHandler, "from", required: false),
            To = GetUtcDateTimeQueryString(RequestHandler, "to", required: false),
            TaskName = RequestHandler.GetStringQueryString("taskName", required: false),
            Triggers = RequestHandler.GetStringValuesQueryString("trigger", required: false).Select(x => Enum.Parse<BackupTrigger>(x, ignoreCase: true)).ToHashSet(),
            RunTypes = RequestHandler.GetStringValuesQueryString("runType", required: false).Select(x => Enum.Parse<BackupRunType>(x, ignoreCase: true)).ToHashSet(),
            NodeTags = new HashSet<string>(RequestHandler.GetStringValuesQueryString("node", required: false), StringComparer.OrdinalIgnoreCase),
            Statuses = RequestHandler.GetStringValuesQueryString("status", required: false).Select(x => Enum.Parse<BackupRunStatus>(x, ignoreCase: true)).ToHashSet(),
            Start = RequestHandler.GetStart(),
            PageSize = RequestHandler.GetPageSize(),
            SortBy = RequestHandler.GetEnumQueryString<BackupHistorySortBy>("sortBy", required: false),
            Descending = RequestHandler.GetBoolValueQueryString("descending", required: false) ?? true,
            GroupBy = RequestHandler.GetEnumQueryString<BackupHistoryGroupBy>("groupBy", required: false),
            CountTotal = RequestHandler.GetBoolValueQueryString("countTotal", required: false) ?? true
        };
    }

    protected bool IsNodeRequest() => GetNodeTag(required: false) != null;

    protected List<string> GetOtherNodeTags() =>
        HasNoDatabases
            ? []
            : ServerStore.GetClusterTopology().AllNodes.Keys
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
                var command = CreateNodeCommand(nodeTag, pathAndQuery, createBody, context);
                await ServerStore.ClusterRequestExecutor.ExecuteAsync(command, context, token: token);

                return (nodeTag, deserialize(GetResultJson(command.Result, resultName)), null);
            }
        }
        catch (Exception e) when (ServerStore.ServerShutdown.IsCancellationRequested == false && RequestHandler.HttpContext.RequestAborted.IsCancellationRequested == false)
        {
            if (Logger.IsWarnEnabled)
                Logger.Warn($"Failed to get '{resultName}' of {(IsAllDatabases ? "all databases" : $"{_databaseNames.Count} databases")} from node '{nodeTag}' ({pathAndQuery}).", e);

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

    protected sealed class DatabaseRecords : List<RawDatabaseRecord>, IDisposable
    {
        public void Dispose()
        {
            foreach (var databaseRecord in this)
                databaseRecord.Dispose();
        }
    }
}
