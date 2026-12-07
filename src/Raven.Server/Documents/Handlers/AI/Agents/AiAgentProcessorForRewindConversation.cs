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

                var target = FindTheMessageToRewindTo(context, conversation, seq);

                if (target.Found == false)
                    throw new BadRequestException($"Conversation '{conversationId}' has no message numbered {seq} to rewind to.");

                if (seq >= conversation.FirstOpeningSeq && seq <= conversation.LastOpeningSeq)
                {
                    throw new BadRequestException(
                        $"Message {seq} of conversation '{conversationId}' is one the conversation opens with, not a question it was asked.");
                }

                if (target.IsTheUsers == false)
                {
                    throw new BadRequestException(
                        $"Message {seq} of conversation '{conversationId}' is not one of the user's; a rewind names the question to drop.");
                }

                snapshotToken = target.TokenBefore;

                if (snapshotToken == null && seq != conversation.LastOpeningSeq + 1)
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
    /// A rewind names the question to drop, and comes back to the point the turn before it left
    /// behind. Trimming moves both out of the live document, so the archives it left answer the
    /// same two questions.
    /// </summary>
    private (bool Found, bool IsTheUsers, string TokenBefore) FindTheMessageToRewindTo(
        DocumentsOperationContext context, ConversationDocument conversation, long seq)
    {
        var (found, isTheUsers, tokenBefore) = ReadTheMessages(conversation.Messages, seq);

        var storage = RequestHandler.Database.DocumentsStorage;

        for (int i = conversation.LinkedConversations.Count - 1; i >= 0 && (found == false || tokenBefore == null); i--)
        {
            using var archive = storage.Get(context, conversation.LinkedConversations[i]);
            if (archive?.Data == null)
                continue;

            var archived = ConversationDocument.ToDocument(conversation.LinkedConversations[i], archive.Data, maxModelIterationsPerCall: 0, cloneMessages: false);
            var inTheArchive = ReadTheMessages(archived.Messages, seq);

            if (found == false)
                (found, isTheUsers) = (inTheArchive.Found, inTheArchive.IsTheUsers);

            tokenBefore ??= inTheArchive.TokenBefore;
        }

        return (found, isTheUsers, tokenBefore);
    }

    private static (bool Found, bool IsTheUsers, string TokenBefore) ReadTheMessages(ConversationDocument.MessagesList messages, long seq)
    {
        var found = false;
        var isTheUsers = false;
        string tokenBefore = null;

        for (int i = messages.Count - 1; i >= 0; i--)
        {
            if (messages[i].TryGet(ConversationDocument.SeqProperty, out long messageSeq) == false || messageSeq > seq)
                continue;

            if (messageSeq == seq)
            {
                found = true;
                isTheUsers = IsTheUsers(messages[i]);
                continue;
            }

            if (messages[i].TryGet(ChatCompletionClient.Constants.ResponseFields.SnapshotToken, out tokenBefore))
                break;
        }

        return (found, isTheUsers, tokenBefore);
    }

    private static bool IsTheUsers(BlittableJsonReaderObject message)
    {
        return message.TryGet(ChatCompletionClient.Constants.RequestFields.Role, out string role) &&
               role == ChatCompletionClient.Constants.RequestFields.RoleUserValue;
    }
}
