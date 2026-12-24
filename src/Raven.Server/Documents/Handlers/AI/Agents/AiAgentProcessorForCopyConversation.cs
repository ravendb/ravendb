using System;
using System.Collections.Generic;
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
/// Copies a conversation as it stood when the named question was asked. A rewind is the same thing
/// written back over the conversation it came from, so the two differ by one question: whether the
/// caller may name where the copy goes.
/// </summary>
internal sealed class AiAgentProcessorForCopyConversation : AbstractDatabaseHandlerProcessor<DatabaseRequestHandler, DocumentsOperationContext>
{
    private readonly bool _theTargetIsTheSource;

    public AiAgentProcessorForCopyConversation([NotNull] DatabaseRequestHandler requestHandler, bool theTargetIsTheSource) : base(requestHandler)
    {
        _theTargetIsTheSource = theTargetIsTheSource;
    }

    private string What => _theTargetIsTheSource ? "rewound" : "forked";

    public override async ValueTask ExecuteAsync()
    {
        using (ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
        {
            var json = await context.ReadForMemoryAsync(RequestHandler.RequestBodyStream(), "copy-conversation");
            var body = JsonDeserializationServer.ForkConversationRequestBody(json);
            body.Validate(_theTargetIsTheSource);

            var sourceConversationId = body.SourceConversationId;
            var expectedChangeVector = body.ExpectedChangeVector;
            var seq = body.Seq;

            List<SnapshotRevisionEntry> point;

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
                    throw new BadRequestException($"'{sourceConversationId}' is not a conversation; only a conversation can be {What}.");
                }

                var conversation = ConversationDocument.ToDocument(sourceConversationId, document.Data, maxModelIterationsPerCall: 0, cloneMessages: false);

                point = ConversationPoints.Of(context, storage, conversation, seq);
            }

            var targetId = sourceConversationId;
            if (_theTargetIsTheSource == false)
            {
                // resolving a cluster identity is a raft command, so it has to happen before the transaction
                targetId = await ConversationHandler.GetDocumentIdAsync(
                    RequestHandler.ServerStore, RequestHandler.Database, body.NewConversationId, RequestHandler.GetRaftRequestIdFromQuery());
            }

            var cmd = new ForkConversationCommand(RequestHandler.Database, sourceConversationId, targetId, point, expectedChangeVector, seq);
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
