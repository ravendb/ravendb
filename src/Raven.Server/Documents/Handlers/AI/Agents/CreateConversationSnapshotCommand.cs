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
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// Transaction merger command that creates revisions (snapshots) for a conversation
/// and all its sub-conversations recursively, then builds the snapshot token.
/// </summary>
internal sealed class CreateConversationSnapshotCommand : MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>
{
    private readonly DocumentDatabase _database;
    private readonly string _conversationId;
    private readonly string _expectedChangeVector;

    public string SnapshotToken { get; private set; }
    public DateTime CreatedAt { get; private set; }
    public string RootChangeVector { get; private set; }

    /// <param name="expectedChangeVector">
    /// The version the caller is working from, or null not to check. The whole tree is frozen in this
    /// one transaction, so a conversation that moved since then - or that is gone - would produce a
    /// snapshot of someone else's work.
    /// </param>
    public CreateConversationSnapshotCommand(DocumentDatabase database, string conversationId,
        string expectedChangeVector = null)
    {
        _database = database;
        _conversationId = conversationId;
        _expectedChangeVector = expectedChangeVector;
    }

    internal const string SubConversationRevisionsField = "SubConversationRevisions";

    protected override long ExecuteCmd(DocumentsOperationContext context)
    {
        AssertExpectedChangeVector(context);

        var subRevisions = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        CollectSubConversationRevisions(_database, context, _conversationId, _conversationId, subRevisions);

        var recorded = new DynamicJsonValue();
        foreach (var (id, cv) in subRevisions)
            recorded[id] = cv;

        // The record marks the revision as a snapshot
        var rootDocument = _database.DocumentsStorage.RevisionsStorage.ForceCreateRevision(context, _conversationId,
            out _, SubConversationRevisionsField, recorded);

        if (rootDocument == null)
            return 0;

        var rootCv = rootDocument.ChangeVector;

        var revisions = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { [_conversationId] = rootCv };
        foreach (var (id, cv) in subRevisions)
            revisions[id] = cv;

        using var rootRevision = _database.DocumentsStorage.RevisionsStorage.GetRevision(context, rootCv);
        CreatedAt = rootRevision?.LastModified ?? _database.Time.GetUtcNow();
        RootChangeVector = rootCv;

        SnapshotToken = Agents.SnapshotToken.Build(context, _database.DocumentsStorage.RevisionsStorage, _conversationId, revisions) ??
                        throw new NotSupportedException($"Cannot take a snapshot of conversation '{_conversationId}': one of its revisions is stored in the legacy revision format.");
        return 1;
    }

    private void AssertExpectedChangeVector(DocumentsOperationContext context)
    {
        if (_expectedChangeVector == null)
            return;

        using var current = _database.DocumentsStorage.Get(context, _conversationId, DocumentFields.ChangeVector);
        if (current?.ChangeVector == _expectedChangeVector)
            return;

        throw new ConcurrencyException(
            $"The conversation '{_conversationId}' was updated and doesn't match the expected change vector. Reload the conversation and try again.")
        {
            Id = _conversationId,
            ExpectedChangeVector = _expectedChangeVector,
            ActualChangeVector = current?.ChangeVector ?? string.Empty
        };
    }

    internal static void CollectSubConversationRevisions(DocumentDatabase database, DocumentsOperationContext context,
        string rootConversationId, string documentId, Dictionary<string, string> revisions)
    {
        RuntimeHelpers.EnsureSufficientExecutionStack();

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

            // SubConversationIds is an ordinary field: anything may be named there, and freezing it
            // would write a revision to a document the conversation does not own - and the fork
            // would refuse the token for naming it
            if (subId.Length <= rootConversationId.Length ||
                subId.StartsWith(rootConversationId, StringComparison.OrdinalIgnoreCase) == false ||
                subId[rootConversationId.Length] != '/')
                continue;

            var subDocument = database.DocumentsStorage.RevisionsStorage.ForceCreateRevision(context, subId, out _);
            if (subDocument == null)
                continue;

            revisions[subId] = subDocument.ChangeVector;

            CollectSubConversationRevisions(database, context, rootConversationId, subId, revisions);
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

    public override string ToString() => _token;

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
            // the token itself stays out of the message - it comes from the request body, which has no size limit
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

internal sealed class SnapshotRevisionEntry : IDynamicJson
{
    public string Id { get; set; }
    public string ChangeVector { get; set; }

    public DynamicJsonValue ToJson()
    {
        return new DynamicJsonValue
        {
            [nameof(Id)] = Id,
            [nameof(ChangeVector)] = ChangeVector
        };
    }
}
