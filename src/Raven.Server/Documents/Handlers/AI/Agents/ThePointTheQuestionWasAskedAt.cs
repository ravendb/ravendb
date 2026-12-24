using System;
using System.Buffers.Text;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Text;
using Raven.Client.Exceptions;
using Raven.Server.Documents.Revisions;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// The point to put on the question a turn answers: the tree as the turn before this one left it,
/// named by the change vectors the request read before anything of this turn was written. A key
/// resolves only through a revision, and the revisions are the ones the database's own configuration
/// writes - a conversation in a collection that keeps none keeps no points either.
/// </summary>
internal static class ThePointTheQuestionWasAskedAt
{
    /// <returns>
    /// The token; empty when the conversation has no stored version to name, what stood before the
    /// request being written being its opening; null when a document of the tree is named by no
    /// revision, which leaves the question without a point rather than with one that would delete a
    /// sub-conversation on the way back.
    /// </returns>
    public static string Of(DocumentsOperationContext context, DocumentDatabase database, string conversationId,
        IReadOnlyDictionary<string, string> whatTheTurnBeforeLeft)
    {
        var storage = database.DocumentsStorage;

        using var stored = storage.Get(context, conversationId);
        if (stored == null)
            return string.Empty;

        var rootKey = storage.RevisionsStorage.GetRevisionTokenKey(context, stored.ChangeVector);
        if (rootKey == null)
            return TheQuestionGoesWithoutAPoint(database, conversationId, conversationId);

        if (whatTheTurnBeforeLeft == null || whatTheTurnBeforeLeft.Count == 0)
            return SnapshotToken.Build(conversationId, rootKey, null);

        var keys = new List<string>(whatTheTurnBeforeLeft.Count);
        foreach (var (subId, changeVector) in whatTheTurnBeforeLeft)
        {
            // a token that does not name a sub-conversation has it deleted rather than restored, so
            // one unnameable document leaves the whole question without a point
            var key = storage.RevisionsStorage.GetRevisionTokenKey(context, changeVector);
            if (key == null)
                return TheQuestionGoesWithoutAPoint(database, conversationId, subId);

            keys.Add(key);
        }

        return SnapshotToken.Build(conversationId, rootKey, keys);
    }

    private static string TheQuestionGoesWithoutAPoint(DocumentDatabase database, string conversationId, string documentId)
    {
        var logger = database.Loggers.GetLogger(typeof(ThePointTheQuestionWasAskedAt));
        if (logger.IsInfoEnabled)
        {
            logger.Info($"Conversation '{conversationId}' is left without a point: no revision names the version " +
                        $"'{documentId}' stands at. Points are kept only where the revisions configuration covers " +
                        "the conversations collection, and a retention policy can remove a revision a point needs.");
        }

        return null;
    }

    /// <summary>
    /// The change vector of every sub-conversation of the tree, read before the turn writes anything:
    /// what the turn before this one left, and so the state the question being answered is asked at.
    /// </summary>
    public static Dictionary<string, string> TheTreeAsTheTurnBeforeLeftIt(DocumentsOperationContext context, DocumentsStorage storage,
        string conversationId, BlittableJsonReaderObject conversation)
    {
        var found = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        Walk(TheSubConversationsNamedIn(conversation));
        return found;

        void Walk(List<string> subConversationIds)
        {
            // a stack overflow cannot be caught and takes the process with it; SubConversationIds is
            // an ordinary field and can name a tree of any depth
            RuntimeHelpers.EnsureSufficientExecutionStack();

            if (subConversationIds == null)
                return;

            foreach (var subId in subConversationIds)
            {
                // the list can hold a duplicate, a cycle, the conversation itself, or a document the
                // conversation does not own - and the walk follows the live tree
                if (string.Equals(subId, conversationId, StringComparison.OrdinalIgnoreCase) ||
                    found.ContainsKey(subId) ||
                    TheIdLiesUnder(conversationId, subId) == false)
                    continue;

                using var sub = storage.Get(context, subId);
                if (sub?.Data == null)
                    continue;

                found[subId] = sub.ChangeVector;
                Walk(TheSubConversationsNamedIn(sub.Data));
            }
        }
    }

    internal static bool TheIdLiesUnder(string conversationId, string id)
    {
        return id.Length > conversationId.Length &&
               id.StartsWith(conversationId, StringComparison.OrdinalIgnoreCase) &&
               id[conversationId.Length] == '/';
    }

    internal static List<string> TheSubConversationsNamedIn(BlittableJsonReaderObject conversation)
    {
        if (conversation?.TryGet(nameof(ConversationDocument.SubConversationIds), out BlittableJsonReaderArray subIds) != true || subIds == null)
            return null;

        var ids = new List<string>(subIds.Length);
        foreach (var subId in subIds)
            ids.Add(subId.ToString());

        return ids;
    }
}

/// <summary>
/// "{conversation ID}.{revision keys}": each revision is referenced by its primary key in base64url (32 characters),
/// the root conversation's revision first. Base64url has no '.', so the token splits at its last '.'.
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

    public int RevisionCount => (_token.Length - _separator - 1) / RevisionKeyLength;

    public ReadOnlySpan<char> GetRevisionKey(int index) => _token.AsSpan(_separator + 1 + index * RevisionKeyLength, RevisionKeyLength);

    /// <summary>Whether a revision can be named by a key at all is settled before this is called.</summary>
    public static string Build(string conversationId, string rootKey, List<string> subConversationKeys)
    {
        var sb = new StringBuilder(conversationId.Length + 1 + ((subConversationKeys?.Count ?? 0) + 1) * RevisionKeyLength);
        sb.Append(conversationId).Append(Separator).Append(rootKey);

        foreach (var key in subConversationKeys ?? [])
            sb.Append(key);

        return sb.ToString();
    }

    public static SnapshotToken Parse(string token)
    {
        if (string.IsNullOrEmpty(token))
            throw new BadRequestException("Snapshot token is empty.");

        if (TryParse(token, out var parsed) == false)
        {
            // the token itself stays out of the message - it is caller-supplied and unbounded
            throw new BadRequestException($"Invalid snapshot token format: got {token.Length} chars, expected \"{{conversation ID}}.{{revision keys}}\".");
        }

        return parsed;
    }

    public static bool TryParse(string token, out SnapshotToken parsed)
    {
        parsed = default;

        if (string.IsNullOrEmpty(token))
            return false;

        ReadOnlySpan<char> span = token;
        var separator = span.LastIndexOf(Separator);
        var keys = separator < 0 ? ReadOnlySpan<char>.Empty : span[(separator + 1)..];

        // every key is 24 bytes, a whole number of base64 groups, so the keys are valid if their concatenation is
        if (separator <= 0 || keys.IsEmpty || keys.Length % RevisionKeyLength != 0 || Base64Url.IsValid(keys) == false)
            return false;

        parsed = new SnapshotToken(token, separator);
        return true;
    }

    /// <summary>
    /// The revisions the token references, read from storage; the root conversation's revision first.
    /// </summary>
    public List<SnapshotRevisionEntry> GetRevisions(DocumentsOperationContext context, RevisionsStorage revisionsStorage)
    {
        var entries = new List<SnapshotRevisionEntry>(RevisionCount);
        for (var i = 0; i < RevisionCount; i++)
        {
            using var revision = revisionsStorage.GetRevisionByTokenKey(context, GetRevisionKey(i));
            if (revision == null)
            {
                throw new BadRequestException(
                    $"The snapshot token references a revision that no longer exists (key: '{GetRevisionKey(i)}'). " +
                    "The revision may have been purged by the revisions retention policy or by an explicit purge operation.");
            }

            entries.Add(new SnapshotRevisionEntry { Id = revision.Id.ToString(), ChangeVector = revision.ChangeVector });
        }

        if (string.Equals(entries[0].Id, ConversationId, StringComparison.OrdinalIgnoreCase) == false)
            throw new BadRequestException($"Invalid snapshot token: its first revision is of '{entries[0].Id}', not of the conversation '{ConversationId}'.");

        return entries;
    }
}

internal sealed class SnapshotRevisionEntry
{
    public string Id { get; set; }
    public string ChangeVector { get; set; }
}
