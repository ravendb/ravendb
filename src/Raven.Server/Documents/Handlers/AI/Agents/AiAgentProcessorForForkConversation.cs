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

internal sealed class AiAgentProcessorForForkConversation : AbstractDatabaseHandlerProcessor<DatabaseRequestHandler, DocumentsOperationContext>
{
    public AiAgentProcessorForForkConversation([NotNull] DatabaseRequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override async ValueTask ExecuteAsync()
    {
        using (ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
        {
            var body = await context.ReadForMemoryAsync(RequestHandler.RequestBodyStream(), "fork-conversation");

            body.TryGet(nameof(ForkConversationRequestBody.SourceConversationId), out string sourceConversationId);
            body.TryGet(nameof(ForkConversationRequestBody.NewConversationId), out string newConversationId);
            body.TryGet(nameof(ForkConversationRequestBody.ExpectedChangeVector), out string expectedChangeVector);

            body.TryGet(nameof(ForkConversationRequestBody.Seq), out long? seq);

            ConversationPoints.Point point;

            using (context.OpenReadTransaction())
            {
                var storage = RequestHandler.Database.DocumentsStorage;

                using var document = storage.Get(context, sourceConversationId);
                if (document?.Data == null)
                {
                    RequestHandler.HttpContext.Response.StatusCode = (int)System.Net.HttpStatusCode.NotFound;
                    return;
                }

                if (document.Data.TryGet(Constants.Documents.Metadata.Key, out BlittableJsonReaderObject metadata) == false ||
                    metadata.TryGet(Constants.Documents.Metadata.Collection, out string collection) == false ||
                    string.Equals(collection, Constants.Documents.Collections.AiAgentConversationCollection, StringComparison.OrdinalIgnoreCase) == false)
                {
                    throw new BadRequestException($"'{sourceConversationId}' is not a conversation; only a conversation can be forked.");
                }

                var conversation = ConversationDocument.ToDocument(sourceConversationId, document.Data, maxModelIterationsPerCall: 0, cloneMessages: false);

                point = seq.HasValue
                    ? ConversationPoints.Before(context, storage, conversation, seq.Value)
                    : ConversationPoints.Latest(context, storage, conversation);
            }

            // resolving a cluster identity is a raft command, so it has to happen before the transaction
            newConversationId = await ConversationHandler.GetDocumentIdAsync(
                RequestHandler.ServerStore, RequestHandler.Database, newConversationId, RequestHandler.GetRaftRequestIdFromQuery());

            var cmd = new ForkConversationCommand(RequestHandler.Database, sourceConversationId, newConversationId, point.Revisions,
                expectedChangeVector, point.SnapshotToken, seq ?? 0);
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
