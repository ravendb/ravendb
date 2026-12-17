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
/// Transaction merger command that creates revisions (snapshots) for a conversation
/// and all its sub-conversations recursively, then builds the snapshot token.
/// </summary>
internal sealed class CreateConversationSnapshotCommand : MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>
{
    private readonly DocumentDatabase _database;
    private readonly string _conversationId;
    private readonly RavenLogger _logger;

    public string SnapshotToken { get; private set; }

    /// <summary>
    /// The conversation has no stored version to make a revision of, so the turn being written is its first.
    /// </summary>
    public bool NothingToSnapshot { get; private set; }

    public CreateConversationSnapshotCommand(DocumentDatabase database, string conversationId)
    {
        _database = database;
        _conversationId = conversationId;
        _logger = database.Loggers.GetLogger<CreateConversationSnapshotCommand>();
    }

    protected override long ExecuteCmd(DocumentsOperationContext context)
    {
        var subRevisions = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        CollectSubConversationRevisions(_database, context, _conversationId, _conversationId, subRevisions, out var outsideTheConversation);

        if (outsideTheConversation != null && _logger.IsInfoEnabled)
        {
            _logger.Info($"Conversation '{_conversationId}' names '{outsideTheConversation}' as a sub-conversation, which lies " +
                         "outside the conversation - the snapshot leaves it alone and does not name it.");
        }

        var rootDocument = _database.DocumentsStorage.RevisionsStorage.ForceCreateRevision(context, _conversationId, out _);

        if (rootDocument == null)
        {
            NothingToSnapshot = true;
            return 0;
        }

        var rootCv = rootDocument.ChangeVector;

        var revisions = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { [_conversationId] = rootCv };
        foreach (var (id, cv) in subRevisions)
            revisions[id] = cv;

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

    /// <param name="outsideTheConversation">The first id named as a sub-conversation that the conversation does not own, if any</param>
    internal static void CollectSubConversationRevisions(DocumentDatabase database, DocumentsOperationContext context,
        string rootConversationId, string documentId, Dictionary<string, string> revisions, out string outsideTheConversation)
    {
        RuntimeHelpers.EnsureSufficientExecutionStack();

        outsideTheConversation = null;

        List<string> subConversationIds = null;
        using (var document = database.DocumentsStorage.Get(context, documentId))
        {
            if (document?.Data.TryGet(nameof(ConversationDocument.SubConversationIds), out BlittableJsonReaderArray subIds) == true && subIds != null)
            {
                subConversationIds = new List<string>(subIds.Length);
                foreach (var subId in subIds)
                {
                    subConversationIds.Add(subId.ToString());
                }
            }
        }

        if (subConversationIds == null)
            return;

        foreach (var subId in subConversationIds)
        {
            if (revisions.ContainsKey(subId) || string.Equals(subId, rootConversationId, StringComparison.OrdinalIgnoreCase))
                continue;

            // SubConversationIds is an ordinary field: anything may be named there, and a revision of it
            // would be written to a document the conversation does not own
            if (subId.Length <= rootConversationId.Length ||
                subId.StartsWith(rootConversationId, StringComparison.OrdinalIgnoreCase) == false ||
                subId[rootConversationId.Length] != '/')
            {
                outsideTheConversation ??= subId;
                continue;
            }

            // the sub-conversation can be gone of its own accord: it inherits the root's expiration,
            // and the root is written and given a new one on every turn
            var subDocument = database.DocumentsStorage.RevisionsStorage.ForceCreateRevision(context, subId, out _);
            if (subDocument == null)
                continue;

            revisions[subId] = subDocument.ChangeVector;

            CollectSubConversationRevisions(database, context, rootConversationId, subId, revisions, out var deeper);
            outsideTheConversation ??= deeper;
        }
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

        ReadOnlySpan<char> span = token;
        var separator = span.LastIndexOf(Separator);
        var keys = separator < 0 ? ReadOnlySpan<char>.Empty : span[(separator + 1)..];

        // every key is 24 bytes, a whole number of base64 groups, so the keys are valid if their concatenation is
        if (separator <= 0 || keys.IsEmpty || keys.Length % RevisionKeyLength != 0 || Base64Url.IsValid(keys) == false)
        {
            // the token itself stays out of the message - it is caller-supplied and unbounded
            throw new BadRequestException($"Invalid snapshot token format: got {token.Length} chars, expected \"{{conversation ID}}.{{revision keys}}\".");
        }

        return new SnapshotToken(token, separator);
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
