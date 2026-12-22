using System;
using System.Net;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Exceptions.Database;
using Raven.Client.Http;
using Raven.Server.Documents.Handlers.Processors;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Raven.Server.Web.Http;
using Sparrow.Json;
using static Raven.Server.Web.System.Processors.Backups.BackupActivityRequestHelper;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetBackupResult : AbstractServerHandlerProxyReadProcessor<BlittableJsonReaderObject>
{
    private readonly BackupResultRequest _request;

    public BackupDatabaseHandlerProcessorForGetBackupResult([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
        _request = new BackupResultRequest(
            Database: requestHandler.GetQueryStringValueAndAssertIfSingleAndNotEmpty("database"),
            TaskId: requestHandler.GetLongQueryString("taskId"),
            CreatedAt: GetUtcDateTimeQueryString(requestHandler, "createdAt", required: true).Value);
    }

    protected override bool SupportsCurrentNode => true;

    public override async ValueTask ExecuteAsync()
    {
        if (await RequestHandler.CanAccessDatabaseAsync(_request.Database, requireAdmin: false, requireWrite: false) == false)
            return;

        await base.ExecuteAsync();
    }

    protected override async ValueTask HandleCurrentNodeAsync()
    {
        using (ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        using (context.OpenReadTransaction())
        using (var databaseRecord = ServerStore.Cluster.ReadRawDatabaseRecord(context, _request.Database))
        {
            if (databaseRecord == null)
                DatabaseDoesNotExistException.Throw(_request.Database);

            var databaseName = databaseRecord.DatabaseName;
            if (databaseRecord.IsSharded)
            {
                var shardNumber = GetOptionalShardNumber(RequestHandler);
                AssertShardNumber(databaseRecord, shardNumber, required: true);
                databaseName = ShardHelper.ToShardName(databaseRecord.DatabaseName, shardNumber.Value);
            }

            if (BackupHistoryStorage.TryFindBackupEntry(context, databaseName, _request.TaskId, _request.CreatedAt.Ticks, out var entry) == false)
            {
                HttpContext.Response.StatusCode = (int)HttpStatusCode.NotFound;
                return;
            }

            var backupResult = BackupHistoryStorage.GetBackupResult(context, databaseName, _request.TaskId, entry.CreatedAt.Ticks);
            if (backupResult == null && entry.Status == BackupRunStatus.Skipped)
            {
                var skippedBackupResult = new BackupResult();
                skippedBackupResult.AddInfo(BackupTask.GetSkippedIncrementalBackupMessage(entry.LastFullBackup));
                backupResult = context.ReadObject(skippedBackupResult.ToJson(), "backup-history/skipped-backup-result");
            }

            await using (var writer = new AsyncBlittableJsonTextWriter(context, RequestHandler.ResponseBodyStream()))
            {
                writer.WriteStartObject();
                writer.WritePropertyName(nameof(BackupResult));
                writer.WriteObject(backupResult);
                writer.WriteEndObject();
            }
        }
    }

    protected override ValueTask<RavenCommand<BlittableJsonReaderObject>> CreateCommandForNodeAsync(string nodeTag, JsonOperationContext context) =>
        ValueTask.FromResult<RavenCommand<BlittableJsonReaderObject>>(
            new GetBackupActivityFromNodeCommand(nodeTag, GetPathAndQueryForNode(RequestHandler, HttpContext.Request.Path), body: null));

    protected override Task HandleRemoteNodeAsync(ProxyCommand<BlittableJsonReaderObject> command, JsonOperationContext context, OperationCancelToken token) =>
        ServerStore.ClusterRequestExecutor.ExecuteAsync(command, context, token: token.Token);

    private sealed record BackupResultRequest(string Database, long TaskId, DateTime CreatedAt);
}
