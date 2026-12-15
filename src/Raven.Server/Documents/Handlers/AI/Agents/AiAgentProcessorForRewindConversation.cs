using System;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Exceptions;
using Raven.Server.Documents.Handlers.Processors;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// Processor for POST /ai/agent/rewind - takes the conversation back to the state the
/// named message was written into, so that message and everything after it are discarded.
/// </summary>
internal sealed class AiAgentProcessorForRewindConversation : AbstractDatabaseHandlerProcessor<DatabaseRequestHandler, DocumentsOperationContext>
{
    public AiAgentProcessorForRewindConversation([NotNull] DatabaseRequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override async ValueTask ExecuteAsync()
    {
        using (ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
        {
            var body = await context.ReadForMemoryAsync(RequestHandler.RequestBodyStream(), "rewind-conversation");

            body.TryGet(nameof(RewindConversationRequestBody.ConversationId), out string conversationId);
            body.TryGet(nameof(RewindConversationRequestBody.Seq), out long seq);
            body.TryGet(nameof(RewindConversationRequestBody.ExpectedChangeVector), out string expectedChangeVector);

            ConversationPoints.Point point;

            using (context.OpenReadTransaction())
            {
                var storage = RequestHandler.Database.DocumentsStorage;

                using var document = storage.Get(context, conversationId);
                if (document?.Data == null)
                {
                    RequestHandler.HttpContext.Response.StatusCode = (int)System.Net.HttpStatusCode.NotFound;
                    return;
                }

                if (document.Data.TryGet(Constants.Documents.Metadata.Key, out BlittableJsonReaderObject metadata) == false ||
                    metadata.TryGet(Constants.Documents.Metadata.Collection, out string collection) == false ||
                    string.Equals(collection, Constants.Documents.Collections.AiAgentConversationCollection, StringComparison.OrdinalIgnoreCase) == false)
                {
                    throw new BadRequestException($"'{conversationId}' is not a conversation; only a conversation can be rewound.");
                }

                var conversation = ConversationDocument.ToDocument(conversationId, document.Data, maxModelIterationsPerCall: 0, cloneMessages: false);

                point = ConversationPoints.Before(context, storage, conversation, seq);
            }

            var cmd = new ForkConversationCommand(RequestHandler.Database, conversationId, conversationId, point.Revisions, expectedChangeVector,
                point.SnapshotToken, seq);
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
