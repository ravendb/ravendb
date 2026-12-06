using System.Collections.Generic;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Exceptions.Documents;
using Raven.Server.Documents.AI;
using Raven.Server.Documents.Handlers.Processors;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// Processor for POST /ai/agent/conversation/rewind - takes the conversation back to the state the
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

            string snapshotToken;
            List<SnapshotRevisionEntry> revisions;

            using (context.OpenReadTransaction())
            {
                snapshotToken = FindTheTokenBeforeTheMessage(context, conversationId, seq);

                revisions = snapshotToken == null
                    ? new List<SnapshotRevisionEntry>()
                    : SnapshotToken.Parse(snapshotToken).GetRevisions(context, RequestHandler.Database.DocumentsStorage.RevisionsStorage);
            }

            var cmd = new ForkConversationCommand(RequestHandler.Database, conversationId, conversationId, revisions, expectedChangeVector, snapshotToken);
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

    /// <summary>
    /// The nearest message before <paramref name="seq"/> that carries a token, or null when there is
    /// none - which means the rewind lands at the beginning, on the system prompt alone.
    /// </summary>
    private string FindTheTokenBeforeTheMessage(DocumentsOperationContext context, string conversationId, long seq)
    {
        var storage = RequestHandler.Database.DocumentsStorage;

        using var document = storage.Get(context, conversationId);
        if (document?.Data == null)
            throw new DocumentDoesNotExistException(conversationId);

        var conversation = ConversationDocument.ToDocument(conversationId, document.Data, maxModelIterationsPerCall: 0, cloneMessages: false);

        var token = TheTokenBefore(conversation.Messages, seq);
        if (token != null)
            return token;

        // the live document holds only what trimming left; the point asked for can be in an archive
        for (int i = conversation.LinkedConversations.Count - 1; i >= 0; i--)
        {
            using var archive = storage.Get(context, conversation.LinkedConversations[i]);
            if (archive?.Data == null)
                continue;

            var archived = ConversationDocument.ToDocument(conversation.LinkedConversations[i], archive.Data, maxModelIterationsPerCall: 0, cloneMessages: false);

            token = TheTokenBefore(archived.Messages, seq);
            if (token != null)
                return token;
        }

        return null;
    }

    private static string TheTokenBefore(ConversationDocument.MessagesList messages, long seq)
    {
        for (int i = messages.Count - 1; i >= 0; i--)
        {
            if (messages[i].TryGet(ConversationDocument.SeqProperty, out long messageSeq) == false || messageSeq >= seq)
                continue;

            if (messages[i].TryGet(ChatCompletionClient.Constants.ResponseFields.SnapshotToken, out string token))
                return token;
        }

        return null;
    }
}
