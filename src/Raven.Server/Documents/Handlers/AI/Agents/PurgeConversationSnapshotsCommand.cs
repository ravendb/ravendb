using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using Raven.Client;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Voron;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// Deletes the snapshots of a conversation and of its sub-conversations (found via SubConversationIds
/// recursively) - the revisions this feature force-created, never the history a revisions policy keeps.
/// When <c>Before</c> is specified, only the snapshots older than that date are deleted.
/// </summary>
internal sealed class PurgeConversationSnapshotsCommand : MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>
{
    private readonly DocumentDatabase _database;
    private readonly string _conversationId;
    private readonly DateTime? _before;

    public PurgeConversationSnapshotsCommand(DocumentDatabase database, string conversationId, DateTime? before = null)
    {
        _database = database;
        _conversationId = conversationId;
        _before = before;
    }

    protected override long ExecuteCmd(DocumentsOperationContext context)
    {
        // Validate the root document belongs to the @conversations collection
        using (var rootDoc = _database.DocumentsStorage.Get(context, _conversationId))
        {
            if (rootDoc == null)
                return 0;

            if (rootDoc.Data.TryGet(Constants.Documents.Metadata.Key, out BlittableJsonReaderObject metadata) && metadata != null)
            {
                metadata.TryGet(Constants.Documents.Metadata.Collection, out string collection);
                if (collection != null &&
                    string.Equals(collection, Constants.Documents.Collections.AiAgentConversationCollection, StringComparison.OrdinalIgnoreCase) == false)
                {
                    throw new InvalidOperationException(
                        $"Cannot purge snapshots for '{_conversationId}': document belongs to collection '{collection}', " +
                        $"not '{Constants.Documents.Collections.AiAgentConversationCollection}'.");
                }
            }
        }

        // Collect all document IDs to purge: the main conversation + all sub-conversations.
        var documentIds = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        CollectSubConversationIdsRecursive(context, _conversationId, documentIds);

        foreach (var documentId in documentIds)
            PurgeRevisionsFor(context, documentId);

        return documentIds.Count;
    }

    /// <summary>
    /// Recursively collects the document ID and all SubConversationIds from the current document.
    /// </summary>
    private void CollectSubConversationIdsRecursive(DocumentsOperationContext context, string documentId, HashSet<string> collected)
    {
        RuntimeHelpers.EnsureSufficientExecutionStack();

        if (collected.Add(documentId) == false)
            return;

        List<string> subConversationIds = null;
        using (var doc = _database.DocumentsStorage.Get(context, documentId))
        {
            if (doc?.Data.TryGet(nameof(ConversationDocument.SubConversationIds), out BlittableJsonReaderArray subIds) == true && subIds != null)
            {
                subConversationIds = new List<string>(subIds.Length);
                foreach (var subIdValue in subIds)
                {
                    subConversationIds.Add(subIdValue.ToString());
                }
            }
        }

        if (subConversationIds != null)
        {
            foreach (var subId in subConversationIds)
            {
                if (IsWithinConversation(subId) == false)
                    continue;

                CollectSubConversationIdsRecursive(context, subId, collected);
            }
        }
    }

    private bool IsWithinConversation(string documentId)
    {
        return documentId.Length > _conversationId.Length &&
               documentId.StartsWith(_conversationId, StringComparison.OrdinalIgnoreCase) &&
               documentId[_conversationId.Length] == '/';
    }

    private void PurgeRevisionsFor(DocumentsOperationContext context, string documentId)
    {
        var changeVectorsToDelete = new List<string>();

        var (revisions, _) = _database.DocumentsStorage.RevisionsStorage.GetRevisions(context, documentId, start: 0, take: long.MaxValue);

        foreach (var revision in revisions)
        {
            if (revision.Flags.Contain(DocumentFlags.ForceCreated) == false)
                continue;

            if (_before.HasValue && revision.LastModified >= _before.Value)
                continue;

            changeVectorsToDelete.Add(revision.ChangeVector);
        }

        if (changeVectorsToDelete.Count == 0)
            return;

        var lastModifiedTicks = _database.Time.GetUtcNow().Ticks;
        string collection = Constants.Documents.Collections.AiAgentConversationCollection;

        foreach (string changeVector in changeVectorsToDelete)
        {
            _database.DocumentsStorage.RevisionsStorage.DeleteRevision(context, documentId, collection, changeVector, lastModifiedTicks);
        }
    }

    public override IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>> ToDto(DocumentsOperationContext context)
    {
        return new PurgeConversationSnapshotsCommandDto
        {
            ConversationId = _conversationId,
            Before = _before
        };
    }

    internal class PurgeConversationSnapshotsCommandDto : IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, PurgeConversationSnapshotsCommand>
    {
        public string ConversationId;
        public DateTime? Before;

        public PurgeConversationSnapshotsCommand ToCommand(DocumentsOperationContext context, DocumentDatabase database)
        {
            return new PurgeConversationSnapshotsCommand(database, ConversationId, Before);
        }
    }
}
