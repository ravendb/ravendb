using System.Net.Http;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client.Http;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Raven.Server.Web.Http;
using Sparrow.Json;

namespace Raven.Server.Documents.Handlers.Processors.OngoingTasks;

internal sealed class OngoingTasksHandlerProcessorForGiveBackBackupPlace : AbstractDatabaseHandlerProcessor<DatabaseRequestHandler, DocumentsOperationContext>
{
    public OngoingTasksHandlerProcessorForGiveBackBackupPlace([NotNull] DatabaseRequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override async ValueTask ExecuteAsync()
    {
        var taskId = RequestHandler.GetLongQueryString("taskId");
        var operationId = RequestHandler.GetLongQueryString("operationId");

        ServerStore.ServerBackupRunner.GiveBackHeldPlace(RequestHandler.Database.Name, taskId, operationId);

        var responsibleNode = BackupUtils.GetResponsibleNodeTag(ServerStore, RequestHandler.Database.Name, taskId);
        if (responsibleNode == null || responsibleNode == ServerStore.NodeTag)
        {
            RequestHandler.NoContentStatus();
            return;
        }

        var cmd = new GiveBackBackupPlaceCommand(taskId, operationId);
        cmd.SelectedNodeTag = responsibleNode;
        using (var token = RequestHandler.CreateHttpRequestBoundOperationToken())
            await RequestHandler.ExecuteRemoteAsync(new ProxyCommand(cmd, HttpContext), token.Token);
    }
}

internal sealed class GiveBackBackupPlaceCommand : RavenCommand
{
    private readonly long _taskId;
    private readonly long _operationId;

    public GiveBackBackupPlaceCommand(long taskId, long operationId)
    {
        _taskId = taskId;
        _operationId = operationId;
    }

    public override HttpRequestMessage CreateRequest(JsonOperationContext ctx, ServerNode node, out string url)
    {
        url = $"{node.Url}/databases/{node.Database}/admin/backup/concurrency-place?taskId={_taskId}&operationId={_operationId}";

        return new HttpRequestMessage
        {
            Method = HttpMethod.Delete
        };
    }
}
