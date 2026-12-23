using System.Net.Http;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client.Exceptions.Database;
using Raven.Client.Http;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Raven.Server.Web.Http;
using Sparrow.Json;

namespace Raven.Server.Documents.Handlers.Processors.OngoingTasks;

internal sealed class OngoingTasksHandlerProcessorForHoldBackupPlace : AbstractDatabaseHandlerProcessor<DatabaseRequestHandler, DocumentsOperationContext>
{
    public OngoingTasksHandlerProcessorForHoldBackupPlace([NotNull] DatabaseRequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override async ValueTask ExecuteAsync()
    {
        var taskId = RequestHandler.GetLongQueryString("taskId");
        var operationId = RequestHandler.GetLongQueryString("operationId");
        var ignoreConcurrencyLimit = RequestHandler.GetBoolValueQueryString("ignoreConcurrencyLimit", required: false) ?? false;

        var responsibleNode = await BackupUtils.WaitAndGetResponsibleNodeAsync(taskId, RequestHandler.Database);

        if (responsibleNode == ServerStore.NodeTag)
        {
            var limitReached = false;

            try
            {
                ServerStore.ServerBackupRunner.HoldPlaceForBackupNow(RequestHandler.Database.Name, taskId, operationId, ignoreConcurrencyLimit);
            }
            catch (ConcurrentBackupsLimitReachedException)
            {
                limitReached = true;
            }

            using (ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
            await using (var writer = new AsyncBlittableJsonTextWriter(context, RequestHandler.ResponseBodyStream()))
            {
                writer.WriteStartObject();
                writer.WritePropertyName(nameof(HoldBackupPlaceResult.NodeTag));
                writer.WriteString(ServerStore.NodeTag);
                writer.WriteComma();
                writer.WritePropertyName(nameof(HoldBackupPlaceResult.LimitReached));
                writer.WriteBool(limitReached);
                writer.WriteEndObject();
            }

            return;
        }

        var cmd = new HoldBackupPlaceCommand(taskId, operationId, ignoreConcurrencyLimit) { SelectedNodeTag = responsibleNode };
        await RequestHandler.ExecuteRemoteAsync(new ProxyCommand<HoldBackupPlaceResult>(cmd, HttpContext));
    }
}

internal sealed class HoldBackupPlaceResult
{
    public string NodeTag { get; set; }
    public bool LimitReached { get; set; }
}

internal sealed class HoldBackupPlaceCommand : RavenCommand<HoldBackupPlaceResult>
{
    public override bool IsReadRequest => false;

    private readonly long _taskId;
    private readonly long _operationId;
    private readonly bool _ignoreConcurrencyLimit;

    public HoldBackupPlaceCommand(long taskId, long operationId, bool ignoreConcurrencyLimit)
    {
        _taskId = taskId;
        _operationId = operationId;
        _ignoreConcurrencyLimit = ignoreConcurrencyLimit;
    }

    public override HttpRequestMessage CreateRequest(JsonOperationContext ctx, ServerNode node, out string url)
    {
        url = $"{node.Url}/databases/{node.Database}/admin/backup/place?taskId={_taskId}&operationId={_operationId}";

        if (_ignoreConcurrencyLimit)
            url += "&ignoreConcurrencyLimit=true";

        return new HttpRequestMessage
        {
            Method = HttpMethod.Post
        };
    }

    public override void SetResponse(JsonOperationContext context, BlittableJsonReaderObject response, bool fromCache)
    {
        if (response == null)
            ThrowInvalidResponse();

        response.TryGet(nameof(HoldBackupPlaceResult.NodeTag), out string nodeTag);
        response.TryGet(nameof(HoldBackupPlaceResult.LimitReached), out bool limitReached);

        Result = new HoldBackupPlaceResult { NodeTag = nodeTag, LimitReached = limitReached };
    }
}
