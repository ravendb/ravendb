using System.Collections.Generic;
using Raven.Client.Exceptions;
using Raven.Server.Documents.AI;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// A point is a set of frozen revisions, named by a snapshot token written onto the message that
/// ends the turn. Callers name a message instead, and this is where that becomes a point.
/// </summary>
internal static class ConversationPoints
{
    internal readonly struct Point(string snapshotToken, List<SnapshotRevisionEntry> revisions)
    {
        public readonly string SnapshotToken = snapshotToken;
        public readonly List<SnapshotRevisionEntry> Revisions = revisions;
    }

    /// <summary>
    /// The point the conversation would come back to if the named message were dropped: the nearest
    /// one before it. An empty set of revisions means there is none and the conversation still holds
    /// everything before that message, so what lies before it is its opening.
    /// </summary>
    internal static Point Before(DocumentsOperationContext context, DocumentsStorage storage, ConversationDocument conversation, long seq)
    {
        return Resolve(context, storage, TokenBefore(context, storage, conversation, seq));
    }

    /// <summary>The token <see cref="Before"/> resolves: resolving reads every revision in the set and throws on a missing one, refusing a reader that wanted one document out of it.</summary>
    internal static string TokenBefore(DocumentsOperationContext context, DocumentsStorage storage, ConversationDocument conversation, long seq)
    {
        var target = FindTheMessage(context, storage, conversation, seq);

        if (target.Found == false)
            throw new BadRequestException($"Conversation '{conversation.Id}' has no message numbered {seq}.");

        if (target.IsAnOpeningMessage)
        {
            throw new BadRequestException(
                $"Message {seq} of conversation '{conversation.Id}' is one the conversation opens with, not a question it was asked.");
        }

        if (target.IsTheUsers == false)
        {
            throw new BadRequestException(
                $"Message {seq} of conversation '{conversation.Id}' is not one of the user's; a point is named by the question that follows it.");
        }

        if (conversation.SnapshotEachTurn == false)
        {
            throw new BadRequestException(
                $"Conversation '{conversation.Id}' keeps no points, so there is nothing to go back to. " +
                "A conversation keeps them only when created with SnapshotEachTurn; a sub-conversation never does, " +
                "and comes back when its root is taken back.");
        }

        if (target.TokenBefore == null && conversation.OnlyTheOpeningComesBefore(seq) == false)
        {
            throw new BadRequestException(
                $"Conversation '{conversation.Id}' has no point before message {seq}: no snapshot was taken before it, " +
                "so the state it names was never kept. Without one, only a message the conversation still holds " +
                "everything before can be named, and the state is then its opening.");
        }

        return target.TokenBefore;
    }

    /// <summary>
    /// The most recent point the conversation still carries, which is the one its last turn left
    /// unless trimming has since taken that message into history.
    /// </summary>
    internal static Point Latest(DocumentsOperationContext context, DocumentsStorage storage, ConversationDocument conversation)
    {
        var token = TheLastToken(conversation.Messages);

        // trimming moves the messages that carry the points into history, leaving the live document with none
        for (int i = conversation.LinkedConversations.Count - 1; i >= 0 && token == null; i--)
        {
            using var historyDocument = storage.Get(context, conversation.LinkedConversations[i]);
            if (historyDocument?.Data == null)
                continue;

            var history = ConversationDocument.ToDocument(conversation.LinkedConversations[i], historyDocument.Data, maxModelIterationsPerCall: 0, cloneMessages: false);
            token = TheLastToken(history.Messages);
        }

        if (token == null)
        {
            throw new BadRequestException(
                $"Conversation '{conversation.Id}' has no point to copy: none of its turns took a snapshot. " +
                "Name the message to copy the conversation as it was before, or run a turn with snapshots on.");
        }

        return Resolve(context, storage, token);
    }

    private static string TheLastToken(ConversationDocument.MessagesList messages)
    {
        for (int i = messages.Count - 1; i >= 0; i--)
        {
            if (messages[i].TryGet(ChatCompletionClient.Constants.ResponseFields.SnapshotToken, out string token))
                return token;
        }

        return null;
    }

    /// <summary>
    /// Whether the conversation holds a point before the named message - the one a rewind by it
    /// would come back to.
    /// </summary>
    internal static bool APointComesBefore(DocumentsOperationContext context, DocumentsStorage storage, ConversationDocument conversation, long seq)
    {
        return FindTheMessage(context, storage, conversation, seq).TokenBefore != null;
    }

    private static Point Resolve(DocumentsOperationContext context, DocumentsStorage storage, string snapshotToken)
    {
        return new Point(snapshotToken, snapshotToken == null
            ? new List<SnapshotRevisionEntry>()
            : SnapshotToken.Parse(snapshotToken).GetRevisions(context, storage.RevisionsStorage));
    }

    private static Target FindTheMessage(DocumentsOperationContext context, DocumentsStorage storage, ConversationDocument conversation, long seq)
    {
        var target = ReadTheMessages(conversation.Messages, seq);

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
