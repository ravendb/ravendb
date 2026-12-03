using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using Raven.Client;
using Raven.Client.Documents.Attachments;
using Raven.Client.Documents.Operations.Attachments;
using Raven.Client.Exceptions;
using Raven.Server.Documents.AI;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// Creates a forked conversation from revision data referenced by a snapshot token.
///
/// The fork process:
/// 1. Load all revisions referenced by the token — fail atomically if any are missing.
/// 2. If the target ID already has a document, delete all its sub-conversations
///    (using SubConversationIds recursively) to clean up orphans.
/// 3. Write the forked documents with adjusted IDs (only the leading prefix is replaced).
/// 4. Adjust SubConversationIds within each document to match the new prefix.
/// </summary>
internal sealed class ForkConversationCommand : MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>
{
    private readonly DocumentDatabase _database;
    private readonly string _sourceConversationId;
    private readonly string _newConversationId;
    private readonly List<SnapshotRevisionEntry> _revisions;
    private readonly string _expectedChangeVector;
    private readonly string _snapshotToken;

    public string ResultConversationId { get; private set; }
    public string ResultChangeVector { get; private set; }

    public ForkConversationCommand(
        DocumentDatabase database,
        string sourceConversationId,
        string newConversationId,
        List<SnapshotRevisionEntry> revisions,
        string expectedChangeVector = null,
        string snapshotToken = null)
    {
        _database = database;
        _sourceConversationId = sourceConversationId;
        _newConversationId = newConversationId;
        _revisions = revisions;
        _expectedChangeVector = expectedChangeVector;
        _snapshotToken = snapshotToken;
    }

    protected override long ExecuteCmd(DocumentsOperationContext context)
    {
        // Step 1: Determine the target conversation ID
        var targetId = _newConversationId;
        Debug.Assert(string.IsNullOrEmpty(targetId) == false && targetId.EndsWith("|") == false,
            $"The target id must be settled before ForkConversationCommand. Got: '{targetId}'");

        // AdjustId maps the source onto the target, so a target inside the source's own subtree
        // lands the root on an existing sub-conversation and nests the rest one level deeper
        if (targetId.Length > _sourceConversationId.Length &&
            targetId.StartsWith(_sourceConversationId, StringComparison.OrdinalIgnoreCase) &&
            targetId[_sourceConversationId.Length] == '/')
        {
            throw new BadRequestException(
                $"Cannot fork conversation '{_sourceConversationId}' into '{targetId}', which is one of its own " +
                "sub-conversations. Choose a target outside the conversation, or the conversation itself to rewind it in place.");
        }

        VerifyExpectedChangeVector(context, targetId);

        // Step 2: Load all revisions — fail atomically if any are missing.
        // Note: we trust the token to an extent — there is no trust boundary between generating
        // and consuming it. The scope validation below is a defense against accidental misuse
        // or corruption, not a security boundary.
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

            // Verify the revision ID is within the source conversation's scope
            if (revisionId.StartsWith(_sourceConversationId, StringComparison.OrdinalIgnoreCase) == false ||
                (revisionId.Length > _sourceConversationId.Length && revisionId[_sourceConversationId.Length] != '/'))
            {
                throw new BadRequestException(
                    $"The snapshot token contains a revision for document '{revisionId}' which is outside " +
                    $"the scope of conversation '{_sourceConversationId}'. Only the root conversation " +
                    "and its sub-conversations (prefixed with the root ID) are allowed.");
            }

            // Verify the revision belongs to the @conversations collection
            if (revision.Data.TryGet(Constants.Documents.Metadata.Key, out BlittableJsonReaderObject metadata) && metadata != null)
            {
                metadata.TryGet(Constants.Documents.Metadata.Collection, out string collection);
                if (collection != null &&
                    string.Equals(collection, Constants.Documents.Collections.AiAgentConversationCollection, StringComparison.OrdinalIgnoreCase) == false)
                {
                    throw new BadRequestException(
                        $"The snapshot token references a revision for document '{revisionId}' which belongs to collection '{collection}', " +
                        $"not the expected '{Constants.Documents.Collections.AiAgentConversationCollection}' collection.");
                }
            }

            // The cleanup below releases the memory a revision read here points at
            revisionDocs.Add((revisionId, revision.Data.Clone(context)));
        }

        var restoredFromTheToken = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (originalId, _) in revisionDocs)
        {
            restoredFromTheToken.Add(AdjustId(originalId, _sourceConversationId, targetId));
        }

        // Step 3: If the target already has a document, clean up all sub-conversation documents
        // by reading SubConversationIds from the existing document and recursively deleting them.
        CleanupExistingSubConversations(context, targetId, new HashSet<string>(StringComparer.OrdinalIgnoreCase), restoredFromTheToken);

        // Step 4: Write the forked documents with adjusted IDs
        var rewindingInPlace = string.Equals(targetId, _sourceConversationId, StringComparison.OrdinalIgnoreCase);

        for (int i = 0; i < revisionDocs.Count; i++)
        {
            var (originalId, data) = revisionDocs[i];
            var adjustedId = AdjustId(originalId, _sourceConversationId, targetId);

            // Adjust SubConversationIds within the document to reflect the new prefix
            var adjustedData = AdjustDocumentIds(context, data, _sourceConversationId, targetId);

            // Update @expires metadata if the document has an Expires field
            adjustedData = RefreshExpiration(context, adjustedData, _database.Time.GetUtcNow());

            if (rewindingInPlace && string.Equals(originalId, _sourceConversationId, StringComparison.OrdinalIgnoreCase))
                adjustedData = PutTheTokenBackOnTheLastMessage(context, adjustedData);

            // before the put, or it would rebuild @attachments from the ones still in storage and the
            // delete below - which does not touch the document - would leave it naming a file that is gone
            DeleteExistingAttachments(context, adjustedId);

            // a rewind's own version would evict the oldest revision, which can be the one its token
            // names; a copy names the source's revisions and has nothing to lose, so it versions as usual
            var nonPersistentFlags = rewindingInPlace
                ? NonPersistentDocumentFlags.SkipSchemaValidation | NonPersistentDocumentFlags.SkipRevisionCreation
                : NonPersistentDocumentFlags.SkipSchemaValidation;

            var putResult = _database.DocumentsStorage.Put(context, adjustedId, null, adjustedData, nonPersistentFlags: nonPersistentFlags);

            CopyAttachmentsFromRevision(context, originalId, _revisions[i].ChangeVector, adjustedId);

            if (string.Equals(originalId, _sourceConversationId, StringComparison.OrdinalIgnoreCase))
            {
                // Re-read to get the final change vector (may have changed due to attachment copies)
                var final = _database.DocumentsStorage.Get(context, adjustedId);
                ResultConversationId = final.Id;
                ResultChangeVector = final.ChangeVector;
            }
        }

        return revisionDocs.Count;
    }

    /// <summary>
    /// A rewind in place puts the token back, or the message it lands on would no longer offer the
    /// point it is standing at. A copy under another id gets nothing: the token names revisions of the source.
    /// </summary>
    private BlittableJsonReaderObject PutTheTokenBackOnTheLastMessage(DocumentsOperationContext context, BlittableJsonReaderObject data)
    {
        if (_snapshotToken == null)
            return data;

        if (data.TryGet(nameof(ConversationDocument.Messages), out BlittableJsonReaderArray messages) == false ||
            messages is not { Length: > 0 } ||
            messages[messages.Length - 1] is not BlittableJsonReaderObject lastMessage)
        {
            return data;
        }

        // the state being restored can be one trimming left with nothing but the system prompt, which
        // is the one message a conversation never comes back to
        if (lastMessage.TryGet(ChatCompletionClient.Constants.RequestFields.Role, out string role) &&
            role == ChatCompletionClient.Constants.RequestFields.RoleSystemValue)
        {
            return data;
        }

        lastMessage.Modifications ??= new DynamicJsonValue(lastMessage);
        lastMessage.Modifications[ChatCompletionClient.Constants.ResponseFields.SnapshotToken] = _snapshotToken;

        var withTheToken = new DynamicJsonArray();
        foreach (var message in messages)
            withTheToken.Add(message);

        data.Modifications ??= new DynamicJsonValue(data);
        data.Modifications[nameof(ConversationDocument.Messages)] = withTheToken;

        return context.ReadObject(data, "rewound-conversation");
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

    private void DeleteExistingAttachments(DocumentsOperationContext context, string documentId)
    {
        using (DocumentIdWorker.GetLoweredIdSliceFromId(context, documentId, out var lowerId))
        {
            var existing = _database.DocumentsStorage.AttachmentsStorage.GetAttachmentDetailsForDocument(context, lowerId);
            if (existing == null || existing.Count == 0)
                return;

            foreach (var attachment in existing)
            {
                _database.DocumentsStorage.AttachmentsStorage.DeleteAttachment(context, documentId, attachment.Name, null, out _, updateDocument: false);
            }
        }
    }

    /// <summary>
    /// Copies attachments from a revision to the target document using <c>CopyAttachment</c>,
    /// which properly updates the target document's HasAttachments flag.
    /// Reads the revision's <c>@metadata.@attachments</c> to find attachment names,
    /// then copies each one from the revision's attachment storage.
    /// </summary>
    private void CopyAttachmentsFromRevision(DocumentsOperationContext context, string sourceId, string revisionChangeVector, string targetId)
    {
        // Get the revision's attachment list from its metadata
        using var revision = _database.DocumentsStorage.RevisionsStorage.GetRevision(context, revisionChangeVector);
        if (revision == null)
            return;

        if (revision.Data.TryGet(Constants.Documents.Metadata.Key, out BlittableJsonReaderObject metadata) == false || metadata == null)
            return;

        if (metadata.TryGet(Constants.Documents.Metadata.Attachments, out BlittableJsonReaderArray attachments) == false || attachments == null)
            return;

        using var changeVectorLsv = context.GetLazyString(revisionChangeVector);

        foreach (BlittableJsonReaderObject attachment in attachments)
        {
            if (attachment.TryGet(nameof(AttachmentName.Name), out string name) == false)
                continue;

            _database.DocumentsStorage.AttachmentsStorage.CopyAttachment(context, sourceId, name,
                targetId, name, changeVectorLsv, AttachmentType.Revision);
        }
    }

    /// <summary>
    /// Recursively deletes sub-conversations tracked by the document at <paramref name="documentId"/>.
    /// Reads the SubConversationIds array from the existing document and recurses into each
    /// sub-conversation before deleting it, ensuring nested sub-conversations are also cleaned up.
    /// Documents not tracked in SubConversationIds are left untouched.
    /// </summary>
    private void CleanupExistingSubConversations(DocumentsOperationContext context, string documentId, HashSet<string> visited,
        HashSet<string> restoredFromTheToken)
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
                CleanupExistingSubConversations(context, subId, visited, restoredFromTheToken);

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

    private static BlittableJsonReaderObject AdjustDocumentIds(DocumentsOperationContext context, BlittableJsonReaderObject data,
        string sourcePrefix, string targetPrefix)
    {
        if (string.Equals(sourcePrefix, targetPrefix, StringComparison.OrdinalIgnoreCase))
            return data;

        bool modified = false;
        data.Modifications = new DynamicJsonValue(data);

        // Adjust SubConversationIds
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

                    // the token names revisions of the source tree, as the record on the root does
                    if (message.TryGet(ChatCompletionClient.Constants.ResponseFields.SnapshotToken, out string _))
                    {
                        message.Modifications ??= new DynamicJsonValue(message);
                        message.Modifications.Remove(ChatCompletionClient.Constants.ResponseFields.SnapshotToken);
                        messagesModified = true;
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

        // Adjust OpenActionCalls — entries with SubConversationId need their IDs updated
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
            return data;

        return context.ReadObject(data, "adjusted-conversation");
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
            SnapshotToken = _snapshotToken
        };
    }

    internal class ForkConversationCommandDto : IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, ForkConversationCommand>
    {
        public string SourceConversationId;
        public string NewConversationId;
        public List<SnapshotRevisionEntry> Revisions;
        public string ExpectedChangeVector;
        public string SnapshotToken;

        public ForkConversationCommand ToCommand(DocumentsOperationContext context, DocumentDatabase database)
        {
            return new ForkConversationCommand(database, SourceConversationId, NewConversationId, Revisions, ExpectedChangeVector, SnapshotToken);
        }
    }
}
