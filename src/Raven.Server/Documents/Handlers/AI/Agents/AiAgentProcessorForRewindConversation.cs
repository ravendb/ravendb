using System.Collections.Generic;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Exceptions;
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
                var storage = RequestHandler.Database.DocumentsStorage;

                using var document = storage.Get(context, conversationId);
                if (document?.Data == null)
                {
                    RequestHandler.HttpContext.Response.StatusCode = (int)System.Net.HttpStatusCode.NotFound;
                    return;
                }

                var conversation = ConversationDocument.ToDocument(conversationId, document.Data, maxModelIterationsPerCall: 0, cloneMessages: false);

                AssertTheMessageIsOneToRewindTo(context, conversation, conversationId, seq);

                snapshotToken = TheTokenBefore(conversation.Messages, seq) ?? TheTokenInTheArchives(context, conversation, seq);

                if (snapshotToken == null && TheMessageOpensTheConversation(conversation, seq) == false)
                {
                    throw new BadRequestException(
                        $"Cannot rewind conversation '{conversationId}' to message {seq}: no snapshot was taken before it, " +
                        "so the state it would come back to was never kept. Only the conversation's first question can be " +
                        "rewound to without one, which empties it.");
                }

                revisions = snapshotToken == null
                    ? new List<SnapshotRevisionEntry>()
                    : SnapshotToken.Parse(snapshotToken).GetRevisions(context, storage.RevisionsStorage);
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
    /// A rewind names the question to drop, so the message has to be there - in the live document or
    /// in an archive trimming left behind, since the caller names what it was shown - and it has to
    /// be the user's.
    /// </summary>
    private void AssertTheMessageIsOneToRewindTo(DocumentsOperationContext context, ConversationDocument conversation, string conversationId, long seq)
    {
        var message = TheMessage(conversation.Messages, seq);

        if (message == null)
        {
            var storage = RequestHandler.Database.DocumentsStorage;

            for (int i = conversation.LinkedConversations.Count - 1; i >= 0 && message == null; i--)
            {
                using var archive = storage.Get(context, conversation.LinkedConversations[i]);
                if (archive?.Data == null)
                    continue;

                var archived = ConversationDocument.ToDocument(conversation.LinkedConversations[i], archive.Data, maxModelIterationsPerCall: 0, cloneMessages: false);
                message = TheMessage(archived.Messages, seq);
            }
        }

        if (message == null)
            throw new BadRequestException($"Conversation '{conversationId}' has no message numbered {seq} to rewind to.");

        if (IsTheUsers(message) == false)
        {
            throw new BadRequestException(
                $"Message {seq} of conversation '{conversationId}' is not one of the user's; a rewind names the question to drop.");
        }
    }

    private static BlittableJsonReaderObject TheMessage(ConversationDocument.MessagesList messages, long seq)
    {
        for (int i = messages.Count - 1; i >= 0; i--)
        {
            if (messages[i].TryGet(ConversationDocument.SeqProperty, out long messageSeq) && messageSeq == seq)
                return messages[i];
        }

        return null;
    }

    /// <summary>
    /// True when nothing but the conversation's opening messages comes before it: the system prompt,
    /// and the block of the agent's parameters that a conversation with parameters is given next.
    /// </summary>
    private static bool TheMessageOpensTheConversation(ConversationDocument conversation, long seq)
    {
        var usersBefore = 0;

        for (int i = 0; i < conversation.Messages.Count; i++)
        {
            if (conversation.Messages[i].TryGet(ConversationDocument.SeqProperty, out long messageSeq) == false || messageSeq >= seq)
                continue;

            if (IsTheUsers(conversation.Messages[i]) == false)
                continue;

            usersBefore++;

            if (usersBefore > 1 || i != 1 || conversation.Parameters == null)
                return false;
        }

        return true;
    }

    private static bool IsTheUsers(BlittableJsonReaderObject message)
    {
        return message.TryGet(ChatCompletionClient.Constants.RequestFields.Role, out string role) &&
               role == ChatCompletionClient.Constants.RequestFields.RoleUserValue;
    }

    private string TheTokenInTheArchives(DocumentsOperationContext context, ConversationDocument conversation, long seq)
    {
        var storage = RequestHandler.Database.DocumentsStorage;

        // the live document holds only what trimming left; the point asked for can be in an archive
        for (int i = conversation.LinkedConversations.Count - 1; i >= 0; i--)
        {
            using var archive = storage.Get(context, conversation.LinkedConversations[i]);
            if (archive?.Data == null)
                continue;

            var archived = ConversationDocument.ToDocument(conversation.LinkedConversations[i], archive.Data, maxModelIterationsPerCall: 0, cloneMessages: false);

            var token = TheTokenBefore(archived.Messages, seq);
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
