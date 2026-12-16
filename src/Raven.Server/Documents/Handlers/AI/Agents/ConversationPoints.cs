using System.Collections.Generic;
using Raven.Client.Exceptions;
using Raven.Server.Documents.AI;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// A point is a set of frozen revisions, named by a snapshot token written onto the question that was
/// asked while the conversation stood there. Callers name the question instead, and this is where that
/// becomes a point.
/// </summary>
internal static class ConversationPoints
{
    /// <summary>
    /// The point on a conversation's first question: nothing stood before it to freeze, so coming back
    /// to it leaves the conversation at its opening.
    /// </summary>
    internal const string TheOpening = "";

    internal readonly struct Point(string snapshotToken, List<SnapshotRevisionEntry> revisions)
    {
        public readonly string SnapshotToken = snapshotToken;
        public readonly List<SnapshotRevisionEntry> Revisions = revisions;
    }

    /// <summary>
    /// The state the conversation stood at when the named question was asked. An empty set of revisions
    /// means the question was its first, and what stood before it is its opening.
    /// </summary>
    internal static Point Of(DocumentsOperationContext context, DocumentsStorage storage, ConversationDocument conversation, long seq)
    {
        return Resolve(context, storage, TokenOf(context, storage, conversation, seq));
    }

    /// <summary>The token <see cref="Of"/> resolves: resolving reads every revision in the set and throws on a missing one, refusing a reader that wanted one document out of it.</summary>
    internal static string TokenOf(DocumentsOperationContext context, DocumentsStorage storage, ConversationDocument conversation, long seq)
    {
        if (conversation.SnapshotEachTurn == false)
        {
            throw new BadRequestException(
                $"Conversation '{conversation.Id}' keeps no points, so there is nothing to go back to. " +
                "A conversation keeps them only when created with SnapshotEachTurn; a sub-conversation never does, " +
                "and comes back when its root is taken back.");
        }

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
                $"Message {seq} of conversation '{conversation.Id}' is not one of the user's; a conversation comes back to a question it was asked.");
        }

        if (target.Point == null)
        {
            throw new BadRequestException(
                $"Conversation '{conversation.Id}' kept no point for message {seq}: no snapshot was taken when it was asked, " +
                "so the state it stood at was never kept.");
        }

        return target.Point;
    }

    private static Point Resolve(DocumentsOperationContext context, DocumentsStorage storage, string snapshotToken)
    {
        return new Point(snapshotToken, snapshotToken == TheOpening
            ? new List<SnapshotRevisionEntry>()
            : SnapshotToken.Parse(snapshotToken).GetRevisions(context, storage.RevisionsStorage));
    }

    private static Target FindTheMessage(DocumentsOperationContext context, DocumentsStorage storage, ConversationDocument conversation, long seq)
    {
        if (ReadTheMessages(conversation.Messages, seq, out var target))
            return target;

        for (int i = conversation.LinkedConversations.Count - 1; i >= 0; i--)
        {
            using var historyDocument = storage.Get(context, conversation.LinkedConversations[i]);
            if (historyDocument?.Data == null)
                continue;

            var history = ConversationDocument.ToDocument(conversation.LinkedConversations[i], historyDocument.Data, maxModelIterationsPerCall: 0, cloneMessages: false);

            if (ReadTheMessages(history.Messages, seq, out target))
                return target;
        }

        return default;
    }

    private static bool ReadTheMessages(ConversationDocument.MessagesList messages, long seq, out Target target)
    {
        target = default;

        for (int i = messages.Count - 1; i >= 0; i--)
        {
            if (messages[i].TryGet(ConversationDocument.SeqProperty, out long messageSeq) == false || messageSeq != seq)
                continue;

            target.Found = true;
            target.IsTheUsers = ConversationDocument.IsTheUsers(messages[i]);
            target.IsAnOpeningMessage = ConversationDocument.OpensTheConversation(messages[i]);
            messages[i].TryGet(ChatCompletionClient.Constants.ResponseFields.SnapshotToken, out target.Point);

            return true;
        }

        return false;
    }

    private struct Target
    {
        public bool Found;
        public bool IsTheUsers;
        public bool IsAnOpeningMessage;
        public string Point;
    }
}
