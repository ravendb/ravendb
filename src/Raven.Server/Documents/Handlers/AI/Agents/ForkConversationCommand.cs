using System;
using System.Collections.Generic;
using System.Diagnostics;
using Raven.Client;
using Raven.Client.Exceptions;
using Raven.Server.Documents.AI;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// Writes the state a snapshot token names over the target: the revisions it references, or an empty
/// conversation for an empty token. The target may be the source itself, which is how a rewind works.
/// </summary>
internal sealed class ForkConversationCommand : MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>
{
    private readonly DocumentDatabase _database;
    private readonly string _sourceConversationId;
    private readonly string _newConversationId;
    private readonly string _snapshotToken;
    private readonly string _expectedChangeVector;

    public string ResultConversationId { get; private set; }
    public string ResultChangeVector { get; private set; }

    public ForkConversationCommand(
        DocumentDatabase database,
        string sourceConversationId,
        string newConversationId,
        string snapshotToken,
        string expectedChangeVector = null)
    {
        _database = database;
        _sourceConversationId = sourceConversationId;
        _newConversationId = newConversationId;
        _snapshotToken = snapshotToken;
        _expectedChangeVector = expectedChangeVector;
    }

    protected override long ExecuteCmd(DocumentsOperationContext context)
    {
        var targetId = _newConversationId;
        Debug.Assert(string.IsNullOrEmpty(targetId) == false && targetId.EndsWith("|") == false,
            $"The target id must be settled before ForkConversationCommand. Got: '{targetId}'");

        VerifyExpectedChangeVector(context, targetId);

        // read before anything is deleted: a document this command replaces may be the one it reads
        var documents = new Dictionary<string, BlittableJsonReaderObject>(StringComparer.OrdinalIgnoreCase);
        if (_snapshotToken == string.Empty)
        {
            AssertTargetIsNotUnder(_sourceConversationId);
            documents[targetId] = AnEmptyConversation(context, targetId);
        }
        else
        {
            var token = SnapshotToken.Parse(_snapshotToken);

            // in a fork, the revisions can be of the conversation it was made from
            string source = null;
            foreach (var revision in token.GetRevisions(context, _database.DocumentsStorage))
            {
                if (source == null)
                {
                    source = revision.Id;
                    AssertTargetIsNotUnder(source);
                }

                var conversation = ConversationDocument.ToDocument(revision.Id, revision.Data, maxModelIterationsPerCall: 0);
                conversation.ReplaceRoot(context, source, targetId);

                BlittableJsonReaderArray attachments = null;
                if (revision.Data.TryGet(Constants.Documents.Metadata.Key, out BlittableJsonReaderObject metadata))
                    metadata.TryGet(Constants.Documents.Metadata.Attachments, out attachments);

                documents[SnapshotToken.ReplaceRoot(revision.Id, source, targetId)] = conversation.ToBlittable(context, attachments);
            }
        }

        foreach (var id in SnapshotToken.GetSubConversations(context, _database.DocumentsStorage, targetId))
        {
            if (documents.ContainsKey(id))
                continue; // overwritten below

            using (DocumentIdWorker.GetLoweredIdSliceFromId(context, id, out var lowerId))
                _database.DocumentsStorage.Delete(context, lowerId, id, expectedChangeVector: null);
        }

        foreach (var (id, data) in documents)
        {
            var idLsv = context.GetLazyString(id);

            // the attachments are replaced, not merged
            _database.DocumentsStorage.AttachmentsStorage.DeleteAttachmentBeforeRevert(context, idLsv);
            _database.DocumentsStorage.AttachmentsStorage.PutAttachmentRevert(context, idLsv, data, out var hasAttachments);

            var flags = hasAttachments ? DocumentFlags.HasAttachments : DocumentFlags.None;
            using (var existing = _database.DocumentsStorage.Get(context, id))
            {
                // a reverted document gets a revision even if its content did not change, and the next question's token needs one
                if (existing != null)
                    flags |= DocumentFlags.Reverted | (existing.Flags & (DocumentFlags.HasRevisions | DocumentFlags.HasCounters | DocumentFlags.HasTimeSeries));
            }

            _database.DocumentsStorage.Put(context, id, null, data,
                flags: flags,
                nonPersistentFlags: NonPersistentDocumentFlags.SkipSchemaValidation);
        }

        // re-read for the final change vector: the attachments above move it
        using (var final = _database.DocumentsStorage.Get(context, targetId))
        {
            ResultConversationId = final.Id;
            ResultChangeVector = final.ChangeVector;
        }

        return documents.Count;
    }

    private void AssertTargetIsNotUnder(string source)
    {
        if (SnapshotToken.IsUnder(_newConversationId, source))
            throw new BadRequestException($"Cannot fork conversation '{source}' into '{_newConversationId}', which is one of its own sub-conversations.");
    }

    private BlittableJsonReaderObject AnEmptyConversation(DocumentsOperationContext context, string targetId)
    {
        using var document = _database.DocumentsStorage.Get(context, _sourceConversationId);
        if (document == null)
            throw new BadRequestException($"Conversation '{_sourceConversationId}' no longer exists, so it cannot be started over.");

        var source = ConversationDocument.ToDocument(_sourceConversationId, document.Data, maxModelIterationsPerCall: 0);
        return ConversationDocument.StartOver(targetId, source).ToBlittable(context);
    }

    private void VerifyExpectedChangeVector(DocumentsOperationContext context, string targetId)
    {
        if (_expectedChangeVector == null)
            return;

        using var existingDoc = _database.DocumentsStorage.Get(context, targetId);

        if (_expectedChangeVector == string.Empty)
        {
            if (existingDoc != null)
            {
                throw new ConcurrencyException(
                    $"Expected the conversation '{targetId}' to not exist, but it already exists with change vector '{existingDoc.ChangeVector}'.")
                {
                    ExpectedChangeVector = _expectedChangeVector,
                    ActualChangeVector = existingDoc.ChangeVector,
                    Id = targetId
                };
            }
        }
        else if (existingDoc == null)
        {
            throw new ConcurrencyException(
                $"The conversation '{targetId}' does not exist, but an expected change vector was provided.")
            {
                ExpectedChangeVector = _expectedChangeVector,
                ActualChangeVector = string.Empty,
                Id = targetId
            };
        }
        else if (existingDoc.ChangeVector != _expectedChangeVector)
        {
            throw new ConcurrencyException(
                $"The conversation '{targetId}' was updated and doesn't match the expected change vector. Reload the conversation and try again.")
            {
                ExpectedChangeVector = _expectedChangeVector,
                ActualChangeVector = existingDoc.ChangeVector,
                Id = targetId
            };
        }
    }

    public override IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>> ToDto(DocumentsOperationContext context)
    {
        return new ForkConversationCommandDto
        {
            SourceConversationId = _sourceConversationId,
            NewConversationId = _newConversationId,
            SnapshotToken = _snapshotToken,
            ExpectedChangeVector = _expectedChangeVector
        };
    }

    internal class ForkConversationCommandDto : IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, ForkConversationCommand>
    {
        public string SourceConversationId;
        public string NewConversationId;
        public string SnapshotToken;
        public string ExpectedChangeVector;

        public ForkConversationCommand ToCommand(DocumentsOperationContext context, DocumentDatabase database)
        {
            return new ForkConversationCommand(database, SourceConversationId, NewConversationId, SnapshotToken, ExpectedChangeVector);
        }
    }
}
