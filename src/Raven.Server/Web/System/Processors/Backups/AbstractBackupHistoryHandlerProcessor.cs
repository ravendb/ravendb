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
using Raven.Server.Json;
using Raven.Server.Logging;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Raven.Server.Web.Http;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Sparrow.Logging;
using Sparrow.Server.Logging;

namespace Raven.Server.Web.System.Processors.Backups;

internal abstract class AbstractBackupHistoryHandlerProcessor : AbstractServerHandlerProxyReadProcessor<BlittableJsonReaderObject>
{
    private const int DefaultPageSize = 50;

    private const string DatabaseParameter = "database";

    private const string DatabasesProperty = nameof(BackupHistoryRequest.Databases);

    private const string OverlapDatabasesProperty = nameof(BackupHistoryRequest.OverlapDatabases);

    protected static readonly RavenLogger Logger = RavenLogManager.Instance.GetLoggerForServer<AbstractBackupHistoryHandlerProcessor>();

    private readonly BackupHistoryRequest _request;

    private HashSet<string> _databaseNames;

    private HashSet<string> _overlapDatabaseNames;

    private bool _oneDatabaseInRequest;

    protected AbstractBackupHistoryHandlerProcessor([NotNull] RequestHandler requestHandler, [CanBeNull] BackupHistoryRequest request = null) : base(requestHandler)
    {
        _request = request;
    }

    protected override bool SupportsCurrentNode => true;

    protected abstract bool ShardNumberRequired { get; }

    protected virtual bool SingleDatabaseRequired => false;

    protected virtual bool ReadsOverlapDatabases => false;

    private bool DatabaseNamesInBody => _request != null;

    internal static async Task<BackupHistoryRequest> ReadRequestAsync(RequestHandler requestHandler)
    {
        using (requestHandler.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            var json = await context.ReadForMemoryAsync(requestHandler.RequestBodyStream(), "backup-history/request");
            var request = JsonDeserializationServer.BackupHistoryRequest(json);
            request.Validate();

            return request;
        }
    }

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

    private async Task<bool> TryResolveDatabaseNamesAsync()
    {
        var requestedNames = new HashSet<string>((IEnumerable<string>)_request?.Databases ?? RequestHandler.GetStringValuesQueryString(DatabaseParameter, required: SingleDatabaseRequired),
            StringComparer.OrdinalIgnoreCase);
        if (SingleDatabaseRequired && requestedNames.Count > 1)
            throw new BadRequestException($"Only one '{DatabaseParameter}' can be specified");

        var databasesParameterName = DatabaseNamesInBody ? DatabasesProperty : DatabaseParameter;
        _oneDatabaseInRequest = requestedNames.Count == 1;

        if (GetOptionalShardNumber().HasValue && _oneDatabaseInRequest == false)
            throw new BadRequestException($"'shardNumber' can be specified only with a single database in '{databasesParameterName}'");

        if (requestedNames.Count > 0)
        {
            if (await CanAccessDatabasesAsync(requestedNames, databasesParameterName) == false)
                return false;

            _databaseNames = requestedNames;
        }
        else
        {
            var (hasAccess, allowedDatabaseNames) = await GetAllowedDatabaseNamesAsync();
            if (hasAccess == false)
                return false;

            _databaseNames = allowedDatabaseNames;
        }

        return ReadsOverlapDatabases == false || await TryResolveOverlapDatabaseNamesAsync();
    }

    private async Task<bool> TryResolveOverlapDatabaseNamesAsync()
    {
        if (_request?.OverlapDatabases is not { Count: > 0 })
        {
            (_, _overlapDatabaseNames) = await GetAllowedDatabaseNamesAsync();
            return true;
        }

        _overlapDatabaseNames = new HashSet<string>(_request.OverlapDatabases, StringComparer.OrdinalIgnoreCase);
        return await CanAccessDatabasesAsync(_overlapDatabaseNames, OverlapDatabasesProperty);
    }

    private async Task<bool> CanAccessDatabasesAsync(IEnumerable<string> databaseNames, string databasesParameterName)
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

    private async Task<(bool HasAccess, HashSet<string> DatabaseNames)> GetAllowedDatabaseNamesAsync()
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
        ValueTask.FromResult<RavenCommand<BlittableJsonReaderObject>>(CreateNodeCommand(nodeTag, GetPathAndQueryForNode(), GetRequestBody(RequestedGroups, databaseNames: null), context));

    private static GetBackupHistoryFromNodeCommand CreateNodeCommand(string nodeTag, string pathAndQuery, Func<DynamicJsonValue> createBody, JsonOperationContext context) =>
        new(nodeTag, pathAndQuery, createBody == null ? null : context.ReadObject(createBody(), "backup-history/node-request"));

    protected List<BackupGroup> RequestedGroups => _request?.Groups is { Count: > 0 } groups ? groups : null;

    protected Func<DynamicJsonValue> GetRequestBody(List<BackupGroup> groups, List<string> databaseNames)
    {
        if (DatabaseNamesInBody == false)
            return null;

        return () => new BackupHistoryRequest
        {
            Databases = databaseNames ?? _databaseNames?.ToList() ?? [],
            OverlapDatabases = ReadsOverlapDatabases ? _overlapDatabaseNames?.ToList() : null,
            Groups = groups
        }.ToJson();
    }

    protected string GetPathAndQueryForNode() => GetPathAndQuery(RequestHandler.HttpContext.Request.Path, removedNames: [], replacedParameters: []);

    protected override Task HandleRemoteNodeAsync(ProxyCommand<BlittableJsonReaderObject> command, JsonOperationContext context, OperationCancelToken token) =>
        ServerStore.ClusterRequestExecutor.ExecuteAsync(command, context, token: token.Token);

    protected int? GetOptionalShardNumber() => GetQueryStringValue(() => RequestHandler.GetIntValueQueryString(Constants.QueryString.ShardNumber, required: false));

    protected DatabaseRecords ReadDatabaseRecords(TransactionOperationContext context, int? shardNumber)
    {
        var databaseNames = ReadsOverlapDatabases
            ? (_overlapDatabaseNames ?? GetDatabaseNamesWithHistory(context)).Union(_databaseNames ?? [], StringComparer.OrdinalIgnoreCase)
            : _databaseNames ?? GetDatabaseNamesWithHistory(context);

        var databaseRecords = new DatabaseRecords();
        try
        {
            foreach (var databaseName in databaseNames)
            {
                var databaseRecord = ServerStore.Cluster.ReadRawDatabaseRecord(context, databaseName);
                if (databaseRecord == null)
                {
                    if (_oneDatabaseInRequest && IsRequestedDatabase(databaseName))
                        DatabaseDoesNotExistException.Throw(databaseName);

                    continue;
                }

                databaseRecords.Add(databaseRecord);

                if (IsRequestedDatabase(databaseRecord.DatabaseName))
                    AssertShardNumber(databaseRecord, shardNumber);
            }
        }
        catch
        {
            databaseRecords.Dispose();
            throw;
        }

        return databaseRecords;
    }

    private static IEnumerable<string> GetDatabaseNamesWithHistory(TransactionOperationContext context) =>
        BackupHistoryStorage.GetDatabaseNames(context).Select(ShardHelper.ToDatabaseName).Distinct(StringComparer.OrdinalIgnoreCase);

    protected BackupHistoryQuery GetQuery(int? shardNumber)
    {
        var requestedTaskId = GetQueryStringValue(() => RequestHandler.GetLongQueryString("taskId", required: false));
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
            Start = GetQueryStringValue(() => RequestHandler.GetStart()),
            PageSize = GetQueryStringValue(() => RequestHandler.GetPageSize(DefaultPageSize)),
            SortBy = RequestHandler.GetSingleEnumValueQueryString<BackupHistorySortBy>("sortBy"),
            Descending = GetQueryStringValue(() => RequestHandler.GetBoolValueQueryString("descending", required: false)) ?? true,
            GroupBy = RequestHandler.GetSingleEnumValueQueryString<BackupHistoryGroupBy>("groupBy"),
            CountTotal = GetQueryStringValue(() => RequestHandler.GetBoolValueQueryString("countTotal", required: false)) ?? true
        };
    }

    protected DateTime? GetUtcDateTimeQueryString(string name, bool required)
    {
        var value = GetQueryStringValue(() => RequestHandler.GetDateTimeQueryString(name, required));

        return value?.Kind == DateTimeKind.Local ? value.Value.ToUniversalTime() : value;
    }

    protected static T GetQueryStringValue<T>(Func<T> getValue)
    {
        try
        {
            return getValue();
        }
        catch (ArgumentException e)
        {
            throw new BadRequestException(e.Message);
        }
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

    protected string GetNodeOnlyPathAndQuery(params (string Name, string Value)[] replacedParameters) =>
        GetPathAndQuery(RequestHandler.HttpContext.Request.Path, removedNames: [Constants.QueryString.NodeTag], replacedParameters);

    private string GetPathAndQuery(string path, string[] removedNames, (string Name, string Value)[] replacedParameters)
    {
        var addedParameters = replacedParameters.Concat(GetDatabaseParameters()).ToList();
        var allRemovedNames = addedParameters.Select(parameter => parameter.Name).Concat(removedNames).Append(DatabaseParameter).ToList();

        var parameters = RequestHandler.HttpContext.Request.Query
            .Where(parameter => allRemovedNames.Any(name => string.Equals(parameter.Key, name, StringComparison.OrdinalIgnoreCase)) == false)
            .SelectMany(parameter => parameter.Value.Select(value => KeyValuePair.Create(parameter.Key, value)))
            .Concat(addedParameters.Select(parameter => KeyValuePair.Create(parameter.Name, parameter.Value)));

        return QueryHelpers.AddQueryString(path, parameters);
    }

    private IEnumerable<(string Name, string Value)> GetDatabaseParameters()
    {
        if (DatabaseNamesInBody)
            return [];

        return _databaseNames?.Select(databaseName => (DatabaseParameter, databaseName)) ?? [];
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
