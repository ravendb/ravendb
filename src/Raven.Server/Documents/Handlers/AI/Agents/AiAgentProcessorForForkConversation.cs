using System;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Exceptions;
using Raven.Server.Documents.Handlers.Processors;
using Raven.Server.Json;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// Forks a conversation from a snapshot token. A rewind is a fork of the conversation onto itself.
/// </summary>
internal sealed class AiAgentProcessorForForkConversation : AbstractDatabaseHandlerProcessor<DatabaseRequestHandler, DocumentsOperationContext>
{
    private readonly bool _isRewind;

    public AiAgentProcessorForForkConversation([NotNull] DatabaseRequestHandler requestHandler, bool isRewind) : base(requestHandler)
    {
        _isRewind = isRewind;
    }

    private string What => _isRewind ? "rewound" : "forked";

    public override async ValueTask ExecuteAsync()
    {
        using (ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
        {
            var json = await context.ReadForMemoryAsync(RequestHandler.RequestBodyStream(), "fork-conversation");
            var body = JsonDeserializationServer.ForkConversationRequestBody(json);
            body.Validate(_isRewind);

            var sourceConversationId = body.SourceConversationId;
            var expectedChangeVector = body.ExpectedChangeVector;

            using (context.OpenReadTransaction())
            {
                using var document = RequestHandler.Database.DocumentsStorage.Get(context, sourceConversationId);
                if (document?.Data == null)
                {
                    RequestHandler.HttpContext.Response.StatusCode = (int)System.Net.HttpStatusCode.NotFound;
                    return;
                }

                if (document.Data.TryGet(Constants.Documents.Metadata.Key, out BlittableJsonReaderObject metadata) == false ||
                    metadata.TryGet(Constants.Documents.Metadata.Collection, out string collection) == false ||
                    string.Equals(collection, Constants.Documents.Collections.AiAgentConversationCollection, StringComparison.OrdinalIgnoreCase) == false)
                {
                    throw new BadRequestException($"'{sourceConversationId}' is not a conversation; only a conversation can be {What}.");
                }

                if (SnapshotToken.IsSubConversation(context, RequestHandler.Database.DocumentsStorage, sourceConversationId))
                    throw new BadRequestException($"'{sourceConversationId}' is a sub-conversation, so it cannot be {What} on its own, only with the conversation it belongs to.");

                // an empty token starts the conversation over, so it may not be accepted where no message carries one
                if (body.SnapshotToken == string.Empty &&
                    (document.Data.TryGet(nameof(ConversationDocument.SnapshotEachTurn), out bool snapshots) == false || snapshots == false))
                    throw new BadRequestException($"Conversation '{sourceConversationId}' takes no snapshots, so it cannot be {What}.");

                if (body.SnapshotToken != string.Empty &&
                    string.Equals(SnapshotToken.Parse(body.SnapshotToken).ConversationId, sourceConversationId, StringComparison.OrdinalIgnoreCase) == false)
                    throw new BadRequestException($"The snapshot token is not of conversation '{sourceConversationId}', so it cannot be {What} to it.");
            }

            var targetId = sourceConversationId;
            if (_isRewind == false)
            {
                // resolving a cluster identity is a raft command, so it has to happen before the transaction
                targetId = await ConversationHandler.GetDocumentIdAsync(
                    RequestHandler.ServerStore, RequestHandler.Database, body.NewConversationId, RequestHandler.GetRaftRequestIdFromQuery());
            }

            var cmd = new ForkConversationCommand(RequestHandler.Database, sourceConversationId, targetId, body.SnapshotToken, expectedChangeVector);
            await RequestHandler.Database.TxMerger.Enqueue(cmd);

            await using (var writer = new AsyncBlittableJsonTextWriter(context, RequestHandler.ResponseBodyStream()))
            {
                writer.WriteStartObject();

                writer.WritePropertyName(nameof(AiForkConversationResult.ConversationId));
                writer.WriteString(cmd.ResultConversationId);

                writer.WriteComma();
                writer.WritePropertyName(nameof(AiForkConversationResult.ChangeVector));
                writer.WriteString(cmd.ResultChangeVector);

                writer.WriteEndObject();
            }
        }
    }
}
