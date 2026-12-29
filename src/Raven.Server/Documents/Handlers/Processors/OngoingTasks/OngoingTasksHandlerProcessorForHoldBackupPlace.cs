using System.Net.Http;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client.Exceptions.Database;
using Raven.Client.Http;
using Raven.Server.Json;
using Raven.Server.ServerWide.Context;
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

        string limitReachedMessage = null;

        try
        {
            ServerStore.ServerBackupRunner.HoldPlaceForBackupNow(RequestHandler.Database.Name, taskId, operationId, ignoreConcurrencyLimit, RequestHandler.AbortRequestToken);
        }
        catch (ConcurrentBackupsLimitReachedException e)
        {
            limitReachedMessage = e.Message;
        }

        using (ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        await using (var writer = new AsyncBlittableJsonTextWriter(context, RequestHandler.ResponseBodyStream()))
        {
            writer.WriteStartObject();
            writer.WritePropertyName(nameof(HoldBackupPlaceResult.LimitReachedMessage));
            writer.WriteString(limitReachedMessage);
            writer.WriteEndObject();
        }
    }
}

internal sealed class HoldBackupPlaceResult
{
    public string LimitReachedMessage { get; set; }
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
        url = $"{node.Url}/databases/{node.Database}/admin/backup/concurrency-place?taskId={_taskId}&operationId={_operationId}";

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

        Result = JsonDeserializationServer.HoldBackupPlaceResult(response);
    }
}
