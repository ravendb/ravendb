using System.Net.Http;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client.Http;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;

namespace Raven.Server.Documents.Handlers.Processors.OngoingTasks;

internal sealed class OngoingTasksHandlerProcessorForGiveBackBackupPlace : AbstractDatabaseHandlerProcessor<DatabaseRequestHandler, DocumentsOperationContext>
{
    public OngoingTasksHandlerProcessorForGiveBackBackupPlace([NotNull] DatabaseRequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override ValueTask ExecuteAsync()
    {
        var taskId = RequestHandler.GetLongQueryString("taskId");
        var operationId = RequestHandler.GetLongQueryString("operationId");

        var backupState = ServerStore.ServerBackupRunner.GetDatabaseStateByTaskId(RequestHandler.Database.Name, taskId);
        ServerStore.ServerBackupRunner.GiveBackHeldPlace(backupState, operationId);

        RequestHandler.NoContentStatus();
        return ValueTask.CompletedTask;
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
