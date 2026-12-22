using System;
using System.Buffers.Text;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Text;
using Raven.Client.Exceptions;
using Raven.Server.Documents.Revisions;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Server.Logging;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// Freezes a conversation and its sub-conversations as revisions, and names in a token the state the
/// conversation's next question will have been asked at: the root as it stands before this request is
/// written, and each sub-conversation as the request before this one left it - a sub-conversation is
/// written by its own turn, inside this one, so by now its live document holds this request's work.
/// What this request leaves is frozen too, and reported in <see cref="TheRevisionsThisRequestLeaves"/>
/// for the conversation to carry until the next question is asked.
/// </summary>
internal sealed class CreateConversationSnapshotCommand : MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>
{
    private readonly DocumentDatabase _database;
    private readonly string _conversationId;
    private readonly List<string> _subConversationIds;
    private readonly Dictionary<string, string> _whatTheRequestBeforeLeft;
    private readonly bool _aQuestionIsWaitingForThePoint;
    private readonly RavenLogger _logger;

    private string _outsideTheConversation;
    private bool _aSubConversationCannotBeNamed;

    /// <summary>
    /// The point taken, empty when it names no revisions: the conversation has no stored version to
    /// make one of, so what stood before the request being written is its opening. Null when a revision
    /// cannot be named by a token, which leaves the conversation without a point here.
    /// </summary>
    public string SnapshotToken { get; private set; }

    /// <summary>What this request leaves, by sub-conversation: the key a token names its revision with.</summary>
    public Dictionary<string, string> TheRevisionsThisRequestLeaves { get; private set; }

    /// <param name="subConversationIds">
    /// The sub-conversations to freeze, as the conversation being written names them. Null reads them
    /// off the stored conversation, which is what a caller holding no newer version has.
    /// </param>
    /// <param name="whatTheRequestBeforeLeft">The keys the token names, from the conversation as it is stored.</param>
    /// <param name="aQuestionIsWaitingForThePoint">
    /// False for a request that asks nothing - it records what it leaves for the question after it, and
    /// needs no revision of the conversation itself, which only a token names.
    /// </param>
    public CreateConversationSnapshotCommand(DocumentDatabase database, string conversationId,
        List<string> subConversationIds = null, Dictionary<string, string> whatTheRequestBeforeLeft = null,
        bool aQuestionIsWaitingForThePoint = true)
    {
        _database = database;
        _conversationId = conversationId;
        _subConversationIds = subConversationIds;
        _whatTheRequestBeforeLeft = whatTheRequestBeforeLeft;
        _aQuestionIsWaitingForThePoint = aQuestionIsWaitingForThePoint;
        _logger = database.Loggers.GetLogger<CreateConversationSnapshotCommand>();
    }

    protected override long ExecuteCmd(DocumentsOperationContext context)
    {
        SnapshotToken = string.Empty;
        TheRevisionsThisRequestLeaves = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        _outsideTheConversation = null;
        _aSubConversationCannotBeNamed = false;

        var subConversationIds = _subConversationIds;
        if (subConversationIds == null)
        {
            using var storedConversation = _database.DocumentsStorage.Get(context, _conversationId);
            subConversationIds = TheSubConversationsNamedIn(storedConversation?.Data);
        }

        FreezeTheSubConversations(context, subConversationIds);

        if (_outsideTheConversation != null && _logger.IsInfoEnabled)
        {
            _logger.Info($"Conversation '{_conversationId}' names '{_outsideTheConversation}' as a sub-conversation, which lies " +
                         "outside the conversation - the snapshot leaves it alone and does not name it.");
        }

        if (_aQuestionIsWaitingForThePoint == false)
            return 1;

        var rootDocument = _database.DocumentsStorage.RevisionsStorage.ForceCreateRevision(context, _conversationId, out _);

        if (rootDocument == null)
            return 0;

        var rootKey = _aSubConversationCannotBeNamed
            ? null
            : _database.DocumentsStorage.RevisionsStorage.GetRevisionTokenKey(context, rootDocument.ChangeVector);

        // the request is kept and answered without a point rather than rolled back: the model has
        // already been paid for, and the caller sees the missing token in its own answer
        SnapshotToken = rootKey == null ? null : Agents.SnapshotToken.Build(_conversationId, rootKey, TheKeysTheQuestionWasAskedAt(context));

        if (SnapshotToken == null && _logger.IsInfoEnabled)
        {
            _logger.Info($"Conversation '{_conversationId}' was left without a snapshot: its revision cannot be named by a token - " +
                         "it is stored in the legacy revision format, or a revisions policy removed it as it was created.");
        }

        return 1;
    }

    /// <summary>
    /// A key for every sub-conversation the conversation holds - the point names them all, because one
    /// left out of the token is deleted rather than restored. Each is named as the request before this
    /// one left it, which is the state this question was asked at; where that is not to be had - a
    /// sub-conversation this request is the first to record, or a revision a policy has since removed -
    /// what this request froze stands in, one request too new.
    /// </summary>
    private List<string> TheKeysTheQuestionWasAskedAt(DocumentsOperationContext context)
    {
        var keys = new List<string>(TheRevisionsThisRequestLeaves.Count);
        foreach (var (subId, thisRequests) in TheRevisionsThisRequestLeaves)
        {
            if (_whatTheRequestBeforeLeft != null && _whatTheRequestBeforeLeft.TryGetValue(subId, out var carried))
            {
                using var frozen = _database.DocumentsStorage.RevisionsStorage.GetRevisionByTokenKey(context, carried);
                if (frozen != null)
                {
                    keys.Add(carried);
                    continue;
                }

                if (_logger.IsInfoEnabled)
                {
                    _logger.Info($"The point on this question of conversation '{_conversationId}' names '{subId}' as this request " +
                                 "leaves it, one request later than the question found it: the revision it was recorded at is gone, " +
                                 "which a revisions policy does when it keeps fewer than the conversation has turns.");
                }
            }

            keys.Add(thisRequests);
        }

        return keys;
    }

    private void FreezeTheSubConversations(DocumentsOperationContext context, List<string> subConversationIds)
    {
        RuntimeHelpers.EnsureSufficientExecutionStack();

        if (subConversationIds == null)
            return;

        foreach (var subId in subConversationIds)
        {
            if (TheRevisionsThisRequestLeaves.ContainsKey(subId) || string.Equals(subId, _conversationId, StringComparison.OrdinalIgnoreCase))
                continue;

            // SubConversationIds is an ordinary field: anything may be named there, and a revision of it
            // would be written to a document the conversation does not own
            if (subId.Length <= _conversationId.Length ||
                subId.StartsWith(_conversationId, StringComparison.OrdinalIgnoreCase) == false ||
                subId[_conversationId.Length] != '/')
            {
                _outsideTheConversation ??= subId;
                continue;
            }

            FreezeTheSubConversations(context, FreezeAsThisRequestLeavesIt(context, subId));
        }
    }

    /// <summary>
    /// Freezes the sub-conversation as it stands, which is as this request leaves it, and returns the
    /// sub-conversations it names - the live tree, because what is being recorded is the live state.
    /// </summary>
    private List<string> FreezeAsThisRequestLeavesIt(DocumentsOperationContext context, string subId)
    {
        // the sub-conversation can be gone of its own accord: it inherits the root's expiration,
        // and the root is written and given a new one on every turn
        var subDocument = _database.DocumentsStorage.RevisionsStorage.ForceCreateRevision(context, subId, out _);
        if (subDocument == null)
        {
            // gone, but the question was asked while it was there, and the key it was recorded at
            // still names that state - the point goes on naming it, and a rewind brings it back
            if (_whatTheRequestBeforeLeft != null && _whatTheRequestBeforeLeft.TryGetValue(subId, out var beforeItWent))
                TheRevisionsThisRequestLeaves[subId] = beforeItWent;

            return null;
        }

        // a sub-conversation whose revision has no key is left out of the record and of the token,
        // and a token that does not name it would have it deleted rather than restored - so the
        // conversation goes without a point this request, the way it does when the root has none
        var key = _database.DocumentsStorage.RevisionsStorage.GetRevisionTokenKey(context, subDocument.ChangeVector);
        if (key == null)
        {
            _aSubConversationCannotBeNamed = true;
            return null;
        }

        TheRevisionsThisRequestLeaves[subId] = key;

        // the document ForceCreateRevision returns points at memory its own write replaced
        using var stored = _database.DocumentsStorage.Get(context, subId);
        return TheSubConversationsNamedIn(stored?.Data);
    }

    private static List<string> TheSubConversationsNamedIn(BlittableJsonReaderObject conversation)
    {
        if (conversation?.TryGet(nameof(ConversationDocument.SubConversationIds), out BlittableJsonReaderArray subIds) != true || subIds == null)
            return null;

        var ids = new List<string>(subIds.Length);
        foreach (var subId in subIds)
            ids.Add(subId.ToString());

        return ids;
    }

    public override IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>> ToDto(DocumentsOperationContext context)
    {
        return new CreateConversationSnapshotCommandDto { ConversationId = _conversationId };
    }

    internal class CreateConversationSnapshotCommandDto : IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, CreateConversationSnapshotCommand>
    {
        public string ConversationId;

        public CreateConversationSnapshotCommand ToCommand(DocumentsOperationContext context, DocumentDatabase database)
        {
            return new CreateConversationSnapshotCommand(database, ConversationId);
        }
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
