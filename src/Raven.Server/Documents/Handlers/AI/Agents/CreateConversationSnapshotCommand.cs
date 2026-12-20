using System;
using System.Buffers.Text;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Text;
using Raven.Client.Exceptions;
using Raven.Server.Documents.AI;
using Raven.Server.Documents.Revisions;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Server.Logging;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// Transaction merger command that creates revisions (snapshots) for a conversation
/// and all its sub-conversations recursively, then builds the snapshot token.
/// </summary>
internal sealed class CreateConversationSnapshotCommand : MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>
{
    private readonly DocumentDatabase _database;
    private readonly string _conversationId;
    private readonly RavenLogger _logger;

    private Dictionary<string, string> _atThePreviousPoint;
    private string _thePreviousPointWasTakenFrom;
    private string _outsideTheConversation;

    /// <summary>
    /// The point taken, empty when it names no revisions: the conversation has no stored version to
    /// make one of, so what stood before the turn being written is its opening. Null when a revision
    /// cannot be named by a token, which leaves the conversation without a point here.
    /// </summary>
    public string SnapshotToken { get; private set; }

    public CreateConversationSnapshotCommand(DocumentDatabase database, string conversationId)
    {
        _database = database;
        _conversationId = conversationId;
        _logger = database.Loggers.GetLogger<CreateConversationSnapshotCommand>();
    }

    protected override long ExecuteCmd(DocumentsOperationContext context)
    {
        SnapshotToken = ConversationPoints.TheOpening;
        _atThePreviousPoint = null;
        _thePreviousPointWasTakenFrom = null;
        _outsideTheConversation = null;

        List<string> subConversationIds;
        string thePreviousPoint;

        using (var storedConversation = _database.DocumentsStorage.Get(context, _conversationId))
        {
            subConversationIds = TheSubConversationsNamedIn(storedConversation?.Data);
            thePreviousPoint = ThePointOnTheLastQuestionIn(storedConversation?.Data);
        }

        ReadTheRevisionsItNames(context, thePreviousPoint);

        var revisions = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        FreezeTheSubConversations(context, subConversationIds, revisions);

        if (_outsideTheConversation != null && _logger.IsInfoEnabled)
        {
            _logger.Info($"Conversation '{_conversationId}' names '{_outsideTheConversation}' as a sub-conversation, which lies " +
                         "outside the conversation - the snapshot leaves it alone and does not name it.");
        }

        var rootDocument = _database.DocumentsStorage.RevisionsStorage.ForceCreateRevision(context, _conversationId, out _);

        if (rootDocument == null)
            return 0;

        revisions[_conversationId] = rootDocument.ChangeVector;

        // the turn is kept and answered without a point rather than rolled back: the model has
        // already been paid for, and the caller sees the missing token in its own answer
        SnapshotToken = Agents.SnapshotToken.Build(context, _database.DocumentsStorage.RevisionsStorage, _conversationId, revisions);

        if (SnapshotToken == null && _logger.IsInfoEnabled)
        {
            _logger.Info($"Conversation '{_conversationId}' was left without a snapshot: one of its revisions cannot be named by a token - " +
                         "it is stored in the legacy revision format, or a revisions policy removed it as it was created.");
        }

        return 1;
    }

    private void FreezeTheSubConversations(DocumentsOperationContext context, List<string> subConversationIds, Dictionary<string, string> revisions)
    {
        RuntimeHelpers.EnsureSufficientExecutionStack();

        if (subConversationIds == null)
            return;

        foreach (var subId in subConversationIds)
        {
            if (revisions.ContainsKey(subId) || string.Equals(subId, _conversationId, StringComparison.OrdinalIgnoreCase))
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

            FreezeTheSubConversations(context, FreezeAsTheQuestionFoundIt(context, subId, revisions), revisions);
        }
    }

    /// <summary>
    /// Names the sub-conversation as it stood when the question was asked, and returns what it named
    /// as its own sub-conversations then. The point the previous question carries was taken at the end
    /// of the turn that answered it, which is the moment this question was asked, so the revision it
    /// names is the state wanted here: this turn's sub-agents have run since, and a revision made now
    /// would hold their work. A sub-conversation that point does not name is frozen as it stands.
    /// </summary>
    private List<string> FreezeAsTheQuestionFoundIt(DocumentsOperationContext context, string subId, Dictionary<string, string> revisions)
    {
        if (_atThePreviousPoint != null && _atThePreviousPoint.TryGetValue(subId, out var changeVector))
        {
            using var frozen = _database.DocumentsStorage.RevisionsStorage.GetRevision(context, changeVector);
            if (frozen != null)
            {
                revisions[subId] = changeVector;
                return UnderOurIds(TheSubConversationsNamedIn(frozen.Data));
            }
        }

        // the sub-conversation can be gone of its own accord: it inherits the root's expiration,
        // and the root is written and given a new one on every turn
        var subDocument = _database.DocumentsStorage.RevisionsStorage.ForceCreateRevision(context, subId, out _);
        if (subDocument == null)
            return null;

        revisions[subId] = subDocument.ChangeVector;

        // the document ForceCreateRevision returns points at memory its own write replaced
        using var stored = _database.DocumentsStorage.Get(context, subId);
        return TheSubConversationsNamedIn(stored?.Data);
    }

    /// <summary>The revisions a point names, under this conversation's ids: an inherited point names another's.</summary>
    private void ReadTheRevisionsItNames(DocumentsOperationContext context, string point)
    {
        if (Agents.SnapshotToken.TryParse(point, out var token) == false)
            return;

        var revisions = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        for (var i = 0; i < token.RevisionCount; i++)
        {
            using var revision = _database.DocumentsStorage.RevisionsStorage.GetRevisionByTokenKey(context, token.GetRevisionKey(i));
            if (revision == null)
                continue;

            revisions[ForkConversationCommand.AdjustId(revision.Id.ToString(), token.ConversationId, _conversationId)] = revision.ChangeVector;
        }

        _atThePreviousPoint = revisions;
        _thePreviousPointWasTakenFrom = token.ConversationId;
    }

    private List<string> UnderOurIds(List<string> subConversationIds)
    {
        if (subConversationIds == null || string.Equals(_thePreviousPointWasTakenFrom, _conversationId, StringComparison.OrdinalIgnoreCase))
            return subConversationIds;

        for (var i = 0; i < subConversationIds.Count; i++)
            subConversationIds[i] = ForkConversationCommand.AdjustId(subConversationIds[i], _thePreviousPointWasTakenFrom, _conversationId);

        return subConversationIds;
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

    private static string ThePointOnTheLastQuestionIn(BlittableJsonReaderObject conversation)
    {
        if (conversation?.TryGet(nameof(ConversationDocument.Messages), out BlittableJsonReaderArray messages) != true || messages == null)
            return null;

        for (var i = messages.Length - 1; i >= 0; i--)
        {
            if (messages[i] is BlittableJsonReaderObject message &&
                message.TryGet(ChatCompletionClient.Constants.ResponseFields.SnapshotToken, out string point))
                return point;
        }

        return null;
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

    /// <summary>
    /// Returns null when a revision cannot be referenced: it is missing, or is stored under its legacy key.
    /// </summary>
    public static string Build(DocumentsOperationContext context, RevisionsStorage revisionsStorage, string conversationId, Dictionary<string, string> revisions)
    {
        if (revisions.TryGetValue(conversationId, out var rootCv) == false)
            return null;

        var sb = new StringBuilder(conversationId.Length + 1 + revisions.Count * RevisionKeyLength);
        sb.Append(conversationId).Append(Separator);

        if (AppendKey(rootCv) == false)
            return null;

        foreach (var (id, cv) in revisions)
        {
            if (string.Equals(id, conversationId, StringComparison.OrdinalIgnoreCase))
                continue;

            if (AppendKey(cv) == false)
                return null;
        }

        return sb.ToString();

        bool AppendKey(string changeVector)
        {
            var key = revisionsStorage.GetRevisionTokenKey(context, changeVector);
            if (key == null)
                return false;

            sb.Append(key);
            return true;
        }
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
