using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Text;
using Raven.Client.Exceptions;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Sparrow.Server.Json.Sync;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// Transaction merger command that creates revisions (snapshots) for a conversation
/// and all its sub-conversations recursively, then builds a JSON snapshot token.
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
    /// The version the caller is working from. The whole tree is frozen in this one transaction,
    /// so a conversation that moved since then would produce a snapshot of someone else's work.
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

        SnapshotToken = SnapshotTokenDto.Build(context, _conversationId, CreatedAt, revisions);
        return 1;
    }

    private void AssertExpectedChangeVector(DocumentsOperationContext context)
    {
        if (string.IsNullOrEmpty(_expectedChangeVector))
            return;

        using var current = _database.DocumentsStorage.Get(context, _conversationId, DocumentFields.ChangeVector);
        if (current == null || current.ChangeVector == _expectedChangeVector)
            return;

        throw new ConcurrencyException(
            $"The conversation '{_conversationId}' was updated and doesn't match the expected change vector. Reload the conversation and try again.")
        {
            Id = _conversationId,
            ExpectedChangeVector = _expectedChangeVector,
            ActualChangeVector = current.ChangeVector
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

internal sealed class SnapshotTokenDto : IDynamicJson
{
    public string ConversationId { get; set; }
    public DateTime CreatedAt { get; set; }
    public List<SnapshotRevisionEntry> Revisions { get; set; }

    public DynamicJsonValue ToJson()
    {
        var revisionArray = new DynamicJsonArray();
        foreach (var rev in Revisions)
            revisionArray.Add(rev.ToJson());

        return new DynamicJsonValue
        {
            [nameof(ConversationId)] = ConversationId,
            [nameof(CreatedAt)] = CreatedAt,
            [nameof(Revisions)] = revisionArray
        };
    }

    public static string Build(JsonOperationContext context, string conversationId, DateTime createdAt, Dictionary<string, string> revisions)
    {
        var dto = new SnapshotTokenDto
        {
            ConversationId = conversationId,
            CreatedAt = createdAt,
            Revisions = new List<SnapshotRevisionEntry>(revisions.Count)
        };

        // Root conversation first, then sub-conversations
        if (revisions.Remove(conversationId, out var rootCv))
            dto.Revisions.Add(new SnapshotRevisionEntry { Id = conversationId, ChangeVector = rootCv });

        foreach (var (id, cv) in revisions)
            dto.Revisions.Add(new SnapshotRevisionEntry { Id = id, ChangeVector = cv });

        using var blittable = context.ReadObject(dto.ToJson(), "snapshot-token");
        return Convert.ToBase64String(Encoding.UTF8.GetBytes(blittable.ToString()));
    }

    public static SnapshotTokenDto Parse(JsonOperationContext context, string token)
    {
        if (string.IsNullOrEmpty(token))
            throw new BadRequestException("Snapshot token is empty.");

        SnapshotTokenDto dto;
        try
        {
            using var obj = context.Sync.ReadForMemory(Encoding.UTF8.GetString(Convert.FromBase64String(token)), "snapshot-token");
            dto = Raven.Server.Json.JsonDeserializationServer.SnapshotTokenDto(obj);
        }
        catch (Exception e)
        {
            // The token itself stays out of the message - it comes from the request body, which has no size limit
            throw new BadRequestException(
                $"Invalid snapshot token format. Expected a valid JSON string, got {token.Length} chars that failed to parse.", e);
        }

        if (string.IsNullOrEmpty(dto.ConversationId))
            throw new BadRequestException("Invalid snapshot token: missing ConversationId.");

        if (dto.Revisions == null || dto.Revisions.Count == 0)
            throw new BadRequestException(
                "Invalid snapshot token: Revisions array is missing or empty. At least one revision (the main conversation) is required.");

        foreach (var rev in dto.Revisions)
        {
            if (rev == null || string.IsNullOrEmpty(rev.Id) || string.IsNullOrEmpty(rev.ChangeVector))
                throw new BadRequestException("Invalid snapshot token: each revision must have an Id and ChangeVector.");
        }

        return dto;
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
