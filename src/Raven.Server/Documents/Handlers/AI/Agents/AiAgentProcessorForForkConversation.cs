using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client.Documents.Operations.AI.Agents;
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

            body.TryGet(nameof(ForkConversationRequestBody.SnapshotToken), out string snapshotToken);
            body.TryGet(nameof(ForkConversationRequestBody.NewConversationId), out string newConversationId);
            body.TryGet(nameof(ForkConversationRequestBody.ExpectedChangeVector), out string expectedChangeVector);

            var token = SnapshotToken.Parse(snapshotToken);
            List<SnapshotRevisionEntry> revisions;
            using (context.OpenReadTransaction())
                revisions = token.GetRevisions(context, RequestHandler.Database.DocumentsStorage.RevisionsStorage);

            // Resolve cluster identity before entering the transaction
            if (newConversationId?.EndsWith("|") == true)
            {
                var r = await RequestHandler.ServerStore.GenerateClusterIdentityAsync(
                    newConversationId,
                    RequestHandler.Database.IdentityPartsSeparator,
                    RequestHandler.Database.Name,
                    RequestHandler.GetRaftRequestIdFromQuery() ?? Guid.NewGuid().ToString());
                newConversationId = r.ClusterId;
            }

            newConversationId = RequestHandler.Database.DocumentsStorage.DocumentPut.BuildDocumentId(
                newConversationId, RequestHandler.Database.DocumentsStorage.GenerateNextEtag(), out _);

            // Execute the fork
            var cmd = new ForkConversationCommand(RequestHandler.Database, token.ConversationId, newConversationId, revisions, expectedChangeVector, snapshotToken);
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
