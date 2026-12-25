using System;
using System.Buffers.Text;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text;
using Raven.Client.Documents.Commands.Batches;
using Raven.Client.Exceptions;
using Raven.Server.Documents.Handlers.Batches;
using Raven.Server.Documents.Handlers.Batches.Commands;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// Names the revisions a conversation and its sub-conversations stood at when a question was asked:
/// "{conversation ID}.{revision keys}", each key being the revision's primary key in base64url (32 characters),
/// the root conversation's first. Base64url has no '.', so the token splits at its last '.'.
/// Only the keys are stored on the message. The ID is that of the conversation the message is read from, so a fork,
/// which holds the same messages and shares the same history, gives tokens of its own.
/// An empty token means nothing was said before the question.
/// </summary>
internal readonly struct SnapshotToken
{
    public const int RevisionKeyLength = 32;
    private const char Separator = '.';

    private readonly string _token;
    private readonly int _separator;

    private SnapshotToken(string token, int separator)
    {
        _token = token;
        _separator = separator;
    }

    public string ConversationId => _token[.._separator];

    /// <summary>
    /// The revision keys to store for the conversation as it is now, or null when its state, or that of one of its
    /// sub-conversations, is not in a revision: see <see cref="CreateRevisions"/>.
    /// </summary>
    public static string Take(DocumentsOperationContext context, DocumentsStorage storage, string conversationId, Document conversation)
    {
        if (conversation.Data.TryGet(nameof(ConversationDocument.Messages), out BlittableJsonReaderArray messages) && messages is { Length: 0 })
            return string.Empty;

        var keys = new StringBuilder();
        if (TryAppend(conversation) == false)
            return null;

        foreach (var id in GetSubConversations(context, storage, conversationId))
        {
            using var document = storage.Get(context, id);
            if (TryAppend(document) == false)
                return null;
        }

        return keys.ToString();

        bool TryAppend(Document document)
        {
            var key = storage.RevisionsStorage.GetRevisionTokenKey(context, document.ChangeVector);
            keys.Append(key);
            return key != null;
        }
    }

    /// <summary>
    /// Saves the state a turn or a rewind leaves, which is what the token of the next question names.
    /// It works whatever the revisions configuration is.
    /// </summary>
    public static void CreateRevisions(DocumentsOperationContext context, DocumentDatabase database, params IEnumerable<string> ids)
    {
        new MergedBatchCommand(database)
        {
            ParsedCommands = ids.Select(id => new BatchRequestParser.CommandData { Id = id, Type = CommandType.ForceRevisionCreation }).ToArray()
        }.ExecuteDirectly(context);
    }

    /// <summary>The token of a message of <paramref name="conversationId"/>, given what is stored on it.</summary>
    public static string For(string conversationId, string storedKeys) =>
        string.IsNullOrEmpty(storedKeys) ? storedKeys : conversationId + Separator + storedKeys;

    /// <summary>
    /// Whether another conversation lists this one as its sub-conversation. It goes back only together with that one.
    /// </summary>
    public static bool IsSubConversation(DocumentsOperationContext context, DocumentsStorage storage, string conversationId)
    {
        for (var i = conversationId.IndexOf('/'); i > 0; i = conversationId.IndexOf('/', i + 1))
        {
            using var parent = storage.Get(context, conversationId[..i]);
            if (parent != null &&
                parent.Data.TryGet(nameof(ConversationDocument.SubConversationIds), out BlittableJsonReaderArray ids) && ids != null &&
                ids.Any(id => string.Equals(id.ToString(), conversationId, StringComparison.OrdinalIgnoreCase)))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Every existing sub-conversation, at any depth. SubConversationIds is an ordinary
    /// field, so ids outside the conversation are ignored.
    /// </summary>
    public static HashSet<string> GetSubConversations(DocumentsOperationContext context, DocumentsStorage storage, string conversationId)
    {
        var found = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        Walk(conversationId);
        return found;

        void Walk(string id)
        {
            RuntimeHelpers.EnsureSufficientExecutionStack();

            using var document = storage.Get(context, id);
            if (document == null)
                return;

            if (id != conversationId)
                found.Add(id);

            if (document.Data.TryGet(nameof(ConversationDocument.SubConversationIds), out BlittableJsonReaderArray subIds) == false || subIds == null)
                return;

            var ids = new List<string>(subIds.Length);
            foreach (var subId in subIds)
                ids.Add(subId.ToString());

            foreach (var subId in ids)
            {
                if (found.Contains(subId) == false && IsUnder(subId, conversationId))
                    Walk(subId);
            }
        }
    }

    public static bool IsUnder(string id, string conversationId) =>
        id.Length > conversationId.Length &&
        id.StartsWith(conversationId, StringComparison.OrdinalIgnoreCase) &&
        id[conversationId.Length] == '/';

    /// <summary>The id a document of the conversation <paramref name="from"/> has in the conversation <paramref name="to"/>; other ids stay as they are.</summary>
    public static string ReplaceRoot(string id, string from, string to) =>
        string.Equals(id, from, StringComparison.OrdinalIgnoreCase) || IsUnder(id, from) ? to + id[from.Length..] : id;

    public static SnapshotToken Parse(string token)
    {
        var separator = token.LastIndexOf(Separator);
        var keys = token.AsSpan(separator + 1);

        // every key is 24 bytes, a whole number of base64 groups, so the keys are valid if their concatenation is
        if (separator <= 0 || keys.IsEmpty || keys.Length % RevisionKeyLength != 0 || Base64Url.IsValid(keys) == false)
        {
            // the token itself stays out of the message - it is caller-supplied and unbounded
            throw new BadRequestException($"Invalid snapshot token format: got {token.Length} chars, expected \"{{conversation ID}}.{{revision keys}}\".");
        }

        return new SnapshotToken(token, separator);
    }

    /// <summary>
    /// The revisions the token names, the root conversation's first. In a fork that is the root of the conversation
    /// it was made from, and the rest are sub-conversations of that one.
    /// </summary>
    public IEnumerable<Document> GetRevisions(DocumentsOperationContext context, DocumentsStorage storage)
    {
        string root = null;
        for (var i = _separator + 1; i < _token.Length; i += RevisionKeyLength)
        {
            var key = _token.Substring(i, RevisionKeyLength);
            var revision = storage.RevisionsStorage.GetRevisionByTokenKey(context, key);
            if (revision == null)
            {
                throw new BadRequestException($"The snapshot token references a revision that no longer exists (key: '{key}').");
            }

            var id = revision.Id.ToString();
            root ??= id;
            if (id != root && IsUnder(id, root) == false)
                throw new BadRequestException($"Invalid snapshot token: '{id}' is not part of the conversation '{root}'.");

            yield return revision;
        }
    }
}
