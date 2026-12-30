using System;
using System.Net.Http;
using Raven.Client.Documents.Conventions;
using Raven.Client.Exceptions.Documents;
using Raven.Client.Http;
using Raven.Client.Json;
using Raven.Client.Json.Serialization;
using Raven.Client.Util;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Client.Documents.Operations.AI.Agents;

/// <inheritdoc cref="Raven.Client.Documents.AI.AiOperations.ForkConversationAsync"/>
public class ForkConversationOperation : IMaintenanceOperation<AiForkConversationResult>
{
    private readonly string _sourceConversationId;
    private readonly string _snapshotToken;
    private readonly string _newConversationId;
    private readonly string _expectedChangeVector;

    public ForkConversationOperation(string sourceConversationId, string snapshotToken, string newConversationId = null, string expectedChangeVector = null)
    {
        ValidationMethods.AssertNotNullOrEmpty(sourceConversationId, nameof(sourceConversationId));
        _sourceConversationId = sourceConversationId;
        _snapshotToken = snapshotToken;
        _newConversationId = newConversationId;
        _expectedChangeVector = expectedChangeVector;
    }

    public RavenCommand<AiForkConversationResult> GetCommand(DocumentConventions conventions, JsonOperationContext context)
    {
        return new ForkConversationCommand(_sourceConversationId, _snapshotToken, _newConversationId, _expectedChangeVector, conventions);
    }

    // a rewind is a fork of the conversation onto itself, so both operations send this command
    internal sealed class ForkConversationCommand : RavenCommand<AiForkConversationResult>, IRaftCommand
    {
        private readonly string _sourceConversationId;
        private readonly string _snapshotToken;
        private readonly string _newConversationId;
        private readonly string _expectedChangeVector;
        private readonly DocumentConventions _conventions;
        private readonly string _action;

        public ForkConversationCommand(string sourceConversationId, string snapshotToken, string newConversationId, string expectedChangeVector, DocumentConventions conventions, bool isRewind = false)
        {
            _sourceConversationId = sourceConversationId;
            _snapshotToken = snapshotToken;
            _newConversationId = newConversationId;
            _expectedChangeVector = expectedChangeVector;
            _conventions = conventions;
            _action = isRewind ? "rewind" : "fork";

            if (_newConversationId?.EndsWith("|") == true)
            {
                _raftId = Guid.NewGuid().ToString();
            }
        }

        public override bool IsReadRequest => false;

        public override HttpRequestMessage CreateRequest(JsonOperationContext ctx, ServerNode node, out string url)
        {
            url = $"{node.Url}/databases/{node.Database}/ai/agent/{_action}";

            var body = new ForkConversationRequestBody
            {
                SourceConversationId = _sourceConversationId,
                SnapshotToken = _snapshotToken,
                NewConversationId = _newConversationId,
                ExpectedChangeVector = _expectedChangeVector
            }.ToJson();

            var request = new HttpRequestMessage
            {
                Method = HttpMethod.Post,
                Content = new BlittableJsonContent(async stream =>
                {
                    await ctx.WriteAsync(stream, ctx.ReadObject(body, $"{_action}-conversation")).ConfigureAwait(false);
                }, _conventions)
            };

            return request;
        }

        public override void SetResponse(JsonOperationContext context, BlittableJsonReaderObject response, bool fromCache)
        {
            if (response == null)
                throw new DocumentDoesNotExistException(_sourceConversationId, $"There is nothing to {_action}.");

            Result = JsonDeserializationClient.AiForkConversationResult(response);
        }

        private string _raftId = string.Empty;
        public string RaftUniqueRequestId => _raftId;
    }
}
