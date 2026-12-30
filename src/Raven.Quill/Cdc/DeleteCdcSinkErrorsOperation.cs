using System;
using System.Net.Http;
using Raven.Client.Documents.Conventions;
using Raven.Client.Documents.Operations;
using Raven.Client.Http;
using Sparrow.Json;

namespace Raven.Quill.Cdc;

/// <summary>
/// Deletes the stored errors of one CDC sink task through
/// <c>DELETE /databases/{db}/cdc-sink/errors?name={task}</c>. The server matches the name exactly and
/// answers success when no task has it, so pass the name the task is stored under.
/// </summary>
internal sealed class DeleteCdcSinkErrorsOperation : IMaintenanceOperation
{
    private readonly string _taskName;

    public DeleteCdcSinkErrorsOperation(string taskName)
    {
        _taskName = taskName;
    }

    public RavenCommand GetCommand(DocumentConventions conventions, JsonOperationContext ctx) =>
        new Command(_taskName);

    private sealed class Command : RavenCommand
    {
        private readonly string _taskName;

        public Command(string taskName)
        {
            _taskName = taskName;
        }

        public override bool IsReadRequest => false;

        public override HttpRequestMessage CreateRequest(JsonOperationContext ctx, ServerNode node, out string url)
        {
            // The errors are kept on the node that runs the sink and the server deletes them on the node
            // that answers. The appliance has a single node, so one request is enough.
            url = $"{node.Url}/databases/{node.Database}/cdc-sink/errors?name={Uri.EscapeDataString(_taskName)}";
            return new HttpRequestMessage { Method = HttpMethod.Delete };
        }
    }
}
