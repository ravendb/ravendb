using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Exceptions;
using Raven.Server.Documents.AI;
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

                if (document.Data.TryGet(Constants.Documents.Metadata.Key, out BlittableJsonReaderObject metadata) == false ||
                    metadata.TryGet(Constants.Documents.Metadata.Collection, out string collection) == false ||
                    string.Equals(collection, Constants.Documents.Collections.AiAgentConversationCollection, StringComparison.OrdinalIgnoreCase) == false)
                {
                    throw new BadRequestException($"'{conversationId}' is not a conversation; only a conversation can be rewound.");
                }

                var conversation = ConversationDocument.ToDocument(conversationId, document.Data, maxModelIterationsPerCall: 0, cloneMessages: false);

                var target = FindTheMessageToRewindTo(context, conversation, seq);

                if (target.Found == false)
                    throw new BadRequestException($"Conversation '{conversationId}' has no message numbered {seq} to rewind to.");

                if (target.IsAnOpeningMessage)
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

                if (snapshotToken == null && conversation.OnlyTheOpeningComesBefore(seq) == false)
                {
                    throw new BadRequestException(
                        $"Cannot rewind conversation '{conversationId}' to message {seq}: no snapshot was taken before it, " +
                        "so the state it would come back to was never kept. Only a message the conversation still holds " +
                        "everything before can be rewound to without one, which takes it back to its opening.");
                }

                revisions = snapshotToken == null
                    ? new List<SnapshotRevisionEntry>()
                    : SnapshotToken.Parse(snapshotToken).GetRevisions(context, storage.RevisionsStorage);
            }

            var cmd = new ForkConversationCommand(RequestHandler.Database, conversationId, conversationId, revisions, expectedChangeVector, snapshotToken, seq);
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

    private Target FindTheMessageToRewindTo(DocumentsOperationContext context, ConversationDocument conversation, long seq)
    {
        var target = ReadTheMessages(conversation.Messages, seq);

        var storage = RequestHandler.Database.DocumentsStorage;

        for (int i = conversation.LinkedConversations.Count - 1; i >= 0; i--)
        {
            if (target.HoldsTheMessageAndItsPoint)
                break;

            using var historyDocument = storage.Get(context, conversation.LinkedConversations[i]);
            if (historyDocument?.Data == null)
                continue;

            var history = ConversationDocument.ToDocument(conversation.LinkedConversations[i], historyDocument.Data, maxModelIterationsPerCall: 0, cloneMessages: false);

            // everything this one holds was written after the message we are looking for
            if (history.Messages.Count > 0 &&
                history.Messages[0].TryGet(ConversationDocument.SeqProperty, out long firstSeq) &&
                firstSeq > seq)
                continue;

            target = target.MergedWith(ReadTheMessages(history.Messages, seq));
        }

        return target;
    }

    private static Target ReadTheMessages(ConversationDocument.MessagesList messages, long seq)
    {
        var target = new Target();

        for (int i = messages.Count - 1; i >= 0; i--)
        {
            if (messages[i].TryGet(ConversationDocument.SeqProperty, out long messageSeq) == false || messageSeq > seq)
                continue;

            if (messageSeq == seq)
            {
                target.Found = true;
                target.IsTheUsers = ConversationDocument.IsTheUsers(messages[i]);
                target.IsAnOpeningMessage = ConversationDocument.OpensTheConversation(messages[i]);
                continue;
            }

            if (messages[i].TryGet(ChatCompletionClient.Constants.ResponseFields.SnapshotToken, out string token))
            {
                target.TokenBefore = token;
                break;
            }
        }

        return target;
    }

    private struct Target
    {
        public bool Found;
        public bool IsTheUsers;
        public bool IsAnOpeningMessage;
        public string TokenBefore;

        // Found names the message to drop, TokenBefore the state to come back to; trimming can
        // leave them in different documents, so finding one does not end the search
        public bool HoldsTheMessageAndItsPoint => Found && TokenBefore != null;

        public Target MergedWith(Target fromHistory)
        {
            if (Found == false)
            {
                Found = fromHistory.Found;
                IsTheUsers = fromHistory.IsTheUsers;
                IsAnOpeningMessage = fromHistory.IsAnOpeningMessage;
            }

            TokenBefore ??= fromHistory.TokenBefore;

            return this;
        }
    }
}
