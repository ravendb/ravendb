using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using Raven.Client;
using Raven.Client.Exceptions;
using Raven.Server.Documents.AI;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// Writes a conversation as one of its points has it: the revisions that point froze, mapped onto
/// the target, or - when the named question was the conversation's first - the source's opening,
/// taken from its live document. The target may be the source itself, which is how a rewind works.
/// </summary>
internal sealed class ForkConversationCommand : MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>
{
    private readonly DocumentDatabase _database;
    private readonly string _sourceConversationId;
    private readonly string _newConversationId;
    private readonly List<SnapshotRevisionEntry> _revisions;
    private readonly string _expectedChangeVector;
    private readonly long _rewindFromSeq;

    public string ResultConversationId { get; private set; }
    public string ResultChangeVector { get; private set; }

    public ForkConversationCommand(
        DocumentDatabase database,
        string sourceConversationId,
        string newConversationId,
        List<SnapshotRevisionEntry> revisions,
        string expectedChangeVector = null,
        long rewindFromSeq = 0)
    {
        _database = database;
        _sourceConversationId = sourceConversationId;
        _newConversationId = newConversationId;
        _revisions = revisions;
        _expectedChangeVector = expectedChangeVector;
        _rewindFromSeq = rewindFromSeq;
    }

    protected override long ExecuteCmd(DocumentsOperationContext context)
    {
        var targetId = _newConversationId;
        Debug.Assert(string.IsNullOrEmpty(targetId) == false && targetId.EndsWith("|") == false,
            $"The target id must be settled before ForkConversationCommand. Got: '{targetId}'");

        // AdjustId maps the source onto the target, so a target inside the source's own subtree
        // lands the root on an existing sub-conversation and nests the rest one level deeper
        if (IsNestedUnder(targetId, _sourceConversationId))
        {
            throw new BadRequestException(
                $"Cannot fork conversation '{_sourceConversationId}' into '{targetId}', which is one of its own " +
                "sub-conversations. Choose a target outside the conversation, or the conversation itself to rewind it in place.");
        }

        VerifyExpectedChangeVector(context, targetId);

        // an empty list means the named question was the conversation's first, and the state it was
        // asked in is the opening - the one state that needs no revision to rebuild
        if (_revisions.Count == 0)
            return TakeTheOpeningFromTheSource(context, targetId);

        // a copy inherits the points of the conversation it was made from, so this is not always _sourceConversationId
        var source = _revisions[0].Id;

        // and it is that conversation, not the one named in the request, whose subtree the target
        // must stay out of - AdjustId maps from here
        if (IsNestedUnder(targetId, source))
        {
            throw new BadRequestException(
                $"Cannot copy conversation '{_sourceConversationId}' into '{targetId}': the point it stands at was " +
                $"taken from '{source}', and the target is one of that conversation's sub-conversations.");
        }

        var revisionDocs = new List<(string OriginalId, BlittableJsonReaderObject Data)>(_revisions.Count);
        foreach (var rev in _revisions)
        {
            var revision = _database.DocumentsStorage.RevisionsStorage.GetRevision(context, rev.ChangeVector);
            if (revision == null)
            {
                throw new BadRequestException(
                    $"The snapshot token references a revision (document: '{rev.Id}', change vector: '{rev.ChangeVector}') that no longer exists. " +
                    "The revision may have been purged by the revisions retention policy or by an explicit purge operation.");
            }

            var revisionId = revision.Id.ToString();

            // a revision of something else has no id to map onto the target, and copying it untouched
            // would write over a document the fork was never asked about
            if (IsWithin(revisionId, source) == false)
                continue;

            // The cleanup below releases the memory a revision read here points at
            revisionDocs.Add((revisionId, revision.Data.Clone(context)));
        }

        var restoredFromTheToken = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (originalId, _) in revisionDocs)
            restoredFromTheToken.Add(AdjustId(originalId, source, targetId));

        CleanupExistingSubConversations(context, targetId, targetId, new HashSet<string>(StringComparer.OrdinalIgnoreCase), restoredFromTheToken);

        // what matters below is whether the document being written is the one whose revisions the
        // point names, which is not the same as the request naming its own source
        var thePointNamesTheTarget = string.Equals(targetId, source, StringComparison.OrdinalIgnoreCase);

        // a copy cannot keep the keys it inherits - they name revisions of the source's documents -
        // so it is given the keys of the revisions it is restored at, which means writing the
        // sub-conversations before the conversation that has to record them
        var theCopysRevisions = thePointNamesTheTarget ? null : new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (theCopysRevisions != null)
            revisionDocs.Sort((first, second) => TheRootComesLast(first.OriginalId, second.OriginalId, source));

        for (int i = 0; i < revisionDocs.Count; i++)
        {
            var (originalId, data) = revisionDocs[i];
            var adjustedId = AdjustId(originalId, source, targetId);
            var adjustedData = AdjustDocumentIds(context, data, source, targetId);
            adjustedData = RefreshExpiration(context, adjustedData, _database.Time.GetUtcNow());

            if (theCopysRevisions != null && string.Equals(originalId, source, StringComparison.OrdinalIgnoreCase))
                adjustedData = RecordingTheRevisions(context, adjustedData, theCopysRevisions);

            var adjustedIdLsv = context.GetLazyString(adjustedId);

            // the set is replaced, not merged: whatever hangs on the document now goes, and the
            // revision's own attachments take its place
            _database.DocumentsStorage.AttachmentsStorage.DeleteAttachmentBeforeRevert(context, adjustedIdLsv);
            _database.DocumentsStorage.AttachmentsStorage.PutAttachmentRevert(context, adjustedIdLsv, adjustedData, out var hasAttachments);

            // versioning this write would evict the oldest revision of the document being written,
            // which can be the one the point names; writing anywhere else has nothing to lose
            var nonPersistentFlags = thePointNamesTheTarget
                ? NonPersistentDocumentFlags.SkipSchemaValidation | NonPersistentDocumentFlags.SkipRevisionCreation
                : NonPersistentDocumentFlags.SkipSchemaValidation;

            var putResult = _database.DocumentsStorage.Put(context, adjustedId, null, adjustedData,
                flags: hasAttachments ? DocumentFlags.HasAttachments : DocumentFlags.None, nonPersistentFlags: nonPersistentFlags);

            if (theCopysRevisions != null && string.Equals(originalId, source, StringComparison.OrdinalIgnoreCase) == false)
            {
                // the state the copy is restored at is frozen here, where it stands alone: the write
                // above makes no revision of a document that has none, and the copy's first point has
                // nothing else to name - the keys it inherited are the original's
                var restored = _database.DocumentsStorage.RevisionsStorage.ForceCreateRevision(context, adjustedId, out _);
                var key = restored == null
                    ? null
                    : _database.DocumentsStorage.RevisionsStorage.GetRevisionTokenKey(context, restored.ChangeVector);

                if (key != null)
                    theCopysRevisions[adjustedId] = key;
            }

            if (string.Equals(originalId, source, StringComparison.OrdinalIgnoreCase))
            {
                // Re-read to get the final change vector (may have changed due to attachment copies)
                var final = _database.DocumentsStorage.Get(context, adjustedId);
                ResultConversationId = final.Id;
                ResultChangeVector = final.ChangeVector;
            }
        }

        return revisionDocs.Count;
    }

    private static bool IsNestedUnder(string documentId, string conversationId)
    {
        return documentId.Length > conversationId.Length &&
               documentId.StartsWith(conversationId, StringComparison.OrdinalIgnoreCase) &&
               documentId[conversationId.Length] == '/';
    }

    private static bool IsWithin(string documentId, string conversationId)
    {
        return documentId.StartsWith(conversationId, StringComparison.OrdinalIgnoreCase) &&
               (documentId.Length == conversationId.Length || documentId[conversationId.Length] == '/');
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

    /// <summary>
    /// The state before the named message was never stored, so the opening is taken from the source's
    /// live document, which trimming is not allowed to take the opening from.
    /// </summary>
    private long TakeTheOpeningFromTheSource(DocumentsOperationContext context, string targetId)
    {
        using var document = _database.DocumentsStorage.Get(context, _sourceConversationId);
        if (document == null)
            throw new BadRequestException($"Conversation '{_sourceConversationId}' no longer exists, so its opening cannot be restored.");

        var conversation = ConversationDocument.ToDocument(_sourceConversationId, document.Data, maxModelIterationsPerCall: 0);
        if (conversation.Messages.Count == 0)
            throw new BadRequestException($"Conversation '{_sourceConversationId}' has no messages, so there is no opening to restore.");

        CleanupExistingSubConversations(context, targetId, targetId, new HashSet<string>(StringComparer.OrdinalIgnoreCase),
            new HashSet<string>(StringComparer.OrdinalIgnoreCase));

        conversation.TakeBackToTheOpening(_rewindFromSeq);

        var data = conversation.ToBlittable(context);

        var targetIdLsv = context.GetLazyString(targetId);
        _database.DocumentsStorage.AttachmentsStorage.DeleteAttachmentBeforeRevert(context, targetIdLsv);

        var putResult = _database.DocumentsStorage.Put(context, targetId, null, data,
            nonPersistentFlags: NonPersistentDocumentFlags.SkipSchemaValidation | NonPersistentDocumentFlags.SkipRevisionCreation);

        ResultConversationId = putResult.Id;
        ResultChangeVector = putResult.ChangeVector;
        return 1;
    }

    /// <summary>
    /// Documents not tracked in SubConversationIds are left untouched.
    /// </summary>
    private void CleanupExistingSubConversations(DocumentsOperationContext context, string rootConversationId, string documentId,
        HashSet<string> visited, HashSet<string> restoredFromTheToken)
    {
        RuntimeHelpers.EnsureSufficientExecutionStack();

        if (visited.Add(documentId) == false)
            return;

        List<string> subConversationIds = null;
        using (var existingDoc = _database.DocumentsStorage.Get(context, documentId))
        {
            if (existingDoc == null)
                return;

            if (existingDoc.Data.TryGet(nameof(ConversationDocument.SubConversationIds), out BlittableJsonReaderArray subIds) && subIds != null)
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
                // SubConversationIds is an ordinary field: a document the conversation does not own
                // may be named there, and it is not the fork's to delete
                if (IsWithin(subId, rootConversationId) == false)
                    continue;

                CleanupExistingSubConversations(context, rootConversationId, subId, visited, restoredFromTheToken);

                // the fork rewrites this one in a moment, so it is replaced rather than deleted:
                // a delete under PurgeOnDelete would take the revisions the token points at with it
                var nonPersistentFlags = restoredFromTheToken.Contains(subId)
                    ? NonPersistentDocumentFlags.SkipRevisionCreation
                    : NonPersistentDocumentFlags.None;

                using (DocumentIdWorker.GetLoweredIdSliceFromId(context, subId, out var lowerSubId))
                {
                    _database.DocumentsStorage.Delete(context, lowerSubId, subId, expectedChangeVector: null, nonPersistentFlags: nonPersistentFlags);
                }
            }
        }
    }

    /// <summary>
    /// Replaces only the leading conversation ID prefix in a sub-conversation ID.
    /// For example: "chats/42/Search/abc" with source "chats/42" and target "forked/1"
    /// becomes "forked/1/Search/abc". A second occurrence of "chats/42" deeper in the ID
    /// (e.g. "chats/42/chats/42/foo") is NOT replaced — only the leading prefix.
    /// </summary>
    internal static string AdjustId(string originalId, string sourcePrefix, string targetPrefix)
    {
        if (string.Equals(originalId, sourcePrefix, StringComparison.OrdinalIgnoreCase))
            return targetPrefix;

        if (originalId.StartsWith(sourcePrefix, StringComparison.OrdinalIgnoreCase) &&
            originalId.Length > sourcePrefix.Length &&
            originalId[sourcePrefix.Length] == '/')
        {
            return targetPrefix + originalId.Substring(sourcePrefix.Length);
        }

        return originalId;
    }

    internal static BlittableJsonReaderObject AdjustDocumentIds(DocumentsOperationContext context, BlittableJsonReaderObject data,
        string sourcePrefix, string targetPrefix)
    {
        if (string.Equals(sourcePrefix, targetPrefix, StringComparison.OrdinalIgnoreCase))
            return data;

        bool modified = false;
        data.Modifications = new DynamicJsonValue(data);

        if (data.TryGet(nameof(ConversationDocument.SubConversationIds), out BlittableJsonReaderArray subIds) && subIds != null)
        {
            var adjustedSubIds = new DynamicJsonArray();
            foreach (var item in subIds)
                adjustedSubIds.Add(AdjustId(item.ToString(), sourcePrefix, targetPrefix));

            data.Modifications[nameof(ConversationDocument.SubConversationIds)] = adjustedSubIds;
            modified = true;
        }

        // A sub-agent's tool response carries the sub-conversation it came from
        if (data.TryGet(nameof(ConversationDocument.Messages), out BlittableJsonReaderArray messages) && messages != null)
        {
            bool messagesModified = false;
            var adjustedMessages = new DynamicJsonArray();

            foreach (var item in messages)
            {
                if (item is BlittableJsonReaderObject message)
                {
                    if (message.TryGet(ChatCompletionClient.Constants.ResponseFields.SubConversationId, out string messageSubId) &&
                        string.IsNullOrEmpty(messageSubId) == false)
                    {
                        var adjustedMessageSubId = AdjustId(messageSubId, sourcePrefix, targetPrefix);
                        if (adjustedMessageSubId != messageSubId)
                        {
                            message.Modifications ??= new DynamicJsonValue(message);
                            message.Modifications[ChatCompletionClient.Constants.ResponseFields.SubConversationId] = adjustedMessageSubId;
                            messagesModified = true;
                        }
                    }

                }

                adjustedMessages.Add(item);
            }

            if (messagesModified)
            {
                data.Modifications[nameof(ConversationDocument.Messages)] = adjustedMessages;
                modified = true;
            }
        }

        if (data.TryGet(nameof(ConversationDocument.OpenActionCalls), out BlittableJsonReaderObject openCalls) && openCalls != null && openCalls.Count > 0)
        {
            bool callsModified = false;

            foreach (var callId in openCalls.GetPropertyNames())
            {
                if (openCalls[callId] is BlittableJsonReaderObject callObj &&
                    callObj.TryGet("SubConversationId", out string subConvId) &&
                    string.IsNullOrEmpty(subConvId) == false)
                {
                    var adjustedSubConvId = AdjustId(subConvId, sourcePrefix, targetPrefix);
                    if (adjustedSubConvId != subConvId)
                    {
                        // Modify the child blittable in place and store it in the parent, since nesting a source-backed DynamicJsonValue is invalid.
                        callObj.Modifications = new DynamicJsonValue(callObj)
                        {
                            ["SubConversationId"] = adjustedSubConvId
                        };
                        openCalls.Modifications ??= new DynamicJsonValue(openCalls);
                        openCalls.Modifications[callId] = callObj;
                        callsModified = true;
                    }
                }
            }

            if (callsModified)
            {
                data.Modifications[nameof(ConversationDocument.OpenActionCalls)] = openCalls;
                modified = true;
            }
        }

        if (modified == false)
        {
            data.Modifications = null;
            return data;
        }

        return context.ReadObject(data, "adjusted-conversation");
    }

    /// <summary>The conversation is written last, so by now every sub-conversation it names has been restored.</summary>
    private static int TheRootComesLast(string first, string second, string source)
    {
        var theFirstIsTheRoot = string.Equals(first, source, StringComparison.OrdinalIgnoreCase);
        var theSecondIsTheRoot = string.Equals(second, source, StringComparison.OrdinalIgnoreCase);

        return theFirstIsTheRoot == theSecondIsTheRoot ? 0 : theFirstIsTheRoot ? 1 : -1;
    }

    private static BlittableJsonReaderObject RecordingTheRevisions(DocumentsOperationContext context,
        BlittableJsonReaderObject data, Dictionary<string, string> theCopysRevisions)
    {
        data.Modifications ??= new DynamicJsonValue(data);
        data.Modifications[nameof(ConversationDocument.SubConversationRevisions)] = DynamicJsonValue.Convert(theCopysRevisions);

        return context.ReadObject(data, "copied-conversation");
    }

    private static BlittableJsonReaderObject RefreshExpiration(DocumentsOperationContext context, BlittableJsonReaderObject data, DateTime now)
    {
        if (data.TryGet(nameof(ConversationDocument.Expires), out TimeSpan? expires) == false || expires == null)
            return data;

        if (data.TryGet(Constants.Documents.Metadata.Key, out BlittableJsonReaderObject metadata) == false || metadata == null)
            return data;

        // Set modifications on the metadata blittable and place the blittable itself in the parent.
        // Nesting a DynamicJsonValue that carries a source as a value is invalid (asserted in
        // ObjectJsonParser) — only a blittable's own .Modifications may carry a source.
        metadata.Modifications = new DynamicJsonValue(metadata)
        {
            [Constants.Documents.Metadata.Expires] = now.Add(expires.Value)
        };

        data.Modifications ??= new DynamicJsonValue(data);
        data.Modifications[Constants.Documents.Metadata.Key] = metadata;

        return context.ReadObject(data, "refreshed-expiration");
    }

    public override IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>> ToDto(DocumentsOperationContext context)
    {
        return new ForkConversationCommandDto
        {
            SourceConversationId = _sourceConversationId,
            NewConversationId = _newConversationId,
            Revisions = _revisions,
            ExpectedChangeVector = _expectedChangeVector,
            RewindFromSeq = _rewindFromSeq
        };
    }

    internal class ForkConversationCommandDto : IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, ForkConversationCommand>
    {
        public string SourceConversationId;
        public string NewConversationId;
        public List<SnapshotRevisionEntry> Revisions;
        public string ExpectedChangeVector;
        public long RewindFromSeq;

        public ForkConversationCommand ToCommand(DocumentsOperationContext context, DocumentDatabase database)
        {
            return new ForkConversationCommand(database, SourceConversationId, NewConversationId, Revisions, ExpectedChangeVector, RewindFromSeq);
        }
    }
}
