using System;
using System.Collections.Generic;
using System.Linq;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using Raven.Client;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Exceptions;
using Raven.Server.Documents.AI;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// Creates a forked conversation from revision data referenced by a snapshot token.
/// </summary>
internal sealed class ForkConversationCommand : MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>
{
    private readonly DocumentDatabase _database;
    private readonly string _sourceConversationId;
    private readonly string _newConversationId;
    private readonly List<SnapshotRevisionEntry> _revisions;
    private readonly string _expectedChangeVector;
    private readonly string _snapshotToken;
    private readonly long _rewindFromSeq;

    public string ResultConversationId { get; private set; }
    public string ResultChangeVector { get; private set; }

    public ForkConversationCommand(
        DocumentDatabase database,
        string sourceConversationId,
        string newConversationId,
        List<SnapshotRevisionEntry> revisions,
        string expectedChangeVector = null,
        string snapshotToken = null,
        long rewindFromSeq = 0)
    {
        _database = database;
        _sourceConversationId = sourceConversationId;
        _newConversationId = newConversationId;
        _revisions = revisions;
        _expectedChangeVector = expectedChangeVector;
        _snapshotToken = snapshotToken;
        _rewindFromSeq = rewindFromSeq;
    }

    protected override long ExecuteCmd(DocumentsOperationContext context)
    {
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

        // no revisions means there is no earlier state to come back to, so only what the conversation
        // already holds before the named message is kept
        if (_revisions.Count == 0)
            return RewindToTheOpening(context, targetId);

        // Note: we trust the token to an extent — there is no trust boundary between generating
        // and consuming it. The scope validation below is a defense against accidental misuse
        // or corruption, not a security boundary.
        var origins = ReadTheConversationsThisOneCameFrom(context, _sourceConversationId);

        var revisionDocs = new List<(string OriginalId, string Prefix, BlittableJsonReaderObject Data)>(_revisions.Count);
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

            var itBelongsTo = IsWithin(revisionId, _sourceConversationId)
                ? _sourceConversationId
                : origins.FirstOrDefault(origin => IsWithin(revisionId, origin));

            if (itBelongsTo == null)
            {
                throw new BadRequestException(
                    $"The snapshot token contains a revision for document '{revisionId}' which belongs neither to " +
                    $"conversation '{_sourceConversationId}' nor to any conversation it was copied from. Only those, " +
                    "and their sub-conversations, are allowed.");
            }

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
            revisionDocs.Add((revisionId, itBelongsTo, revision.Data.Clone(context)));
        }

        var restoredFromTheToken = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (originalId, prefix, _) in revisionDocs)
        {
            if (restoredFromTheToken.Add(AdjustId(originalId, prefix, targetId)) == false)
            {
                throw new BadRequestException(
                    $"The snapshot token names two revisions for document '{originalId}' of conversation '{targetId}'. " +
                    "A snapshot freezes each document once.");
            }
        }

        CleanupExistingSubConversations(context, targetId, new HashSet<string>(StringComparer.OrdinalIgnoreCase), restoredFromTheToken);

        var rewindingInPlace = string.Equals(targetId, _sourceConversationId, StringComparison.OrdinalIgnoreCase);

        for (int i = 0; i < revisionDocs.Count; i++)
        {
            var (originalId, prefix, data) = revisionDocs[i];
            var adjustedId = AdjustId(originalId, prefix, targetId);
            var adjustedData = AdjustDocumentIds(context, data, prefix, targetId);
            adjustedData = RefreshExpiration(context, adjustedData, _database.Time.GetUtcNow());

            if (string.Equals(originalId, prefix, StringComparison.OrdinalIgnoreCase))
            {
                adjustedData = PutTheTokenBackOnTheLastMessage(context, adjustedData);
                adjustedData = SayWhereTheCopyCameFrom(context, adjustedData, rewindingInPlace ? origins : WhereTheRestoredStateCameFrom(data, prefix));
            }

            var adjustedIdLsv = context.GetLazyString(adjustedId);

            // the set is replaced, not merged: whatever hangs on the document now goes, and the
            // revision's own attachments take its place
            _database.DocumentsStorage.AttachmentsStorage.DeleteAttachmentBeforeRevert(context, adjustedIdLsv);
            _database.DocumentsStorage.AttachmentsStorage.PutAttachmentRevert(context, adjustedIdLsv, adjustedData, out var hasAttachments);

            // a rewind's own version would evict the oldest revision, which can be the one its token
            // names; a copy names the source's revisions and has nothing to lose, so it versions as usual
            var nonPersistentFlags = rewindingInPlace
                ? NonPersistentDocumentFlags.SkipSchemaValidation | NonPersistentDocumentFlags.SkipRevisionCreation
                : NonPersistentDocumentFlags.SkipSchemaValidation;

            var putResult = _database.DocumentsStorage.Put(context, adjustedId, null, adjustedData,
                flags: hasAttachments ? DocumentFlags.HasAttachments : DocumentFlags.None, nonPersistentFlags: nonPersistentFlags);

            if (string.Equals(originalId, prefix, StringComparison.OrdinalIgnoreCase))
            {
                // Re-read to get the final change vector (may have changed due to attachment copies)
                var final = _database.DocumentsStorage.Get(context, adjustedId);
                ResultConversationId = final.Id;
                ResultChangeVector = final.ChangeVector;
            }
        }

        return revisionDocs.Count;
    }

    private static bool IsWithin(string documentId, string conversationId)
    {
        return documentId.StartsWith(conversationId, StringComparison.OrdinalIgnoreCase) &&
               (documentId.Length == conversationId.Length || documentId[conversationId.Length] == '/');
    }

    private List<string> ReadTheConversationsThisOneCameFrom(DocumentsOperationContext context, string conversationId)
    {
        var origins = new List<string>();

        using var document = _database.DocumentsStorage.Get(context, conversationId);
        if (document?.Data == null ||
            document.Data.TryGet(nameof(ConversationDocument.CameFrom), out BlittableJsonReaderArray ids) == false || ids == null)
        {
            return origins;
        }

        foreach (var id in ids)
            origins.Add(id.ToString());

        return origins;
    }

    /// <summary>
    /// The revision is frozen before the token is written onto the message, so the state restored from
    /// it carries no point of its own. It is put back, or the message landed on would no longer offer
    /// the point it is standing at.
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

    /// <summary>
    /// The state before the named message was never stored, so it is taken from the live document,
    /// which has to hold it whole - checked again here, since the caller checked it on the version it
    /// read and a turn can have committed since.
    /// </summary>
    private long RewindToTheOpening(DocumentsOperationContext context, string targetId)
    {
        using var document = _database.DocumentsStorage.Get(context, targetId);
        if (document == null)
            throw new BadRequestException($"Cannot rewind conversation '{targetId}': it does not exist.");

        var conversation = ConversationDocument.ToDocument(targetId, document.Data, maxModelIterationsPerCall: 0);
        if (conversation.Messages.Count == 0)
            throw new BadRequestException($"Cannot rewind conversation '{targetId}': it has no messages.");

        // the caller checked this against the version it read; a turn can have committed since, and
        // what it wrote decides whether there is still anything to come back to
        if (conversation.HoldsEverythingBefore(_rewindFromSeq) == false)
        {
            throw new ConcurrencyException(
                $"Cannot rewind conversation '{targetId}' to message {_rewindFromSeq}: the conversation changed and no " +
                "longer holds what came before that message. Read it again and decide where to rewind to.");
        }

        CleanupExistingSubConversations(context, targetId, new HashSet<string>(StringComparer.OrdinalIgnoreCase),
            new HashSet<string>(StringComparer.OrdinalIgnoreCase));

        var opening = 0;
        while (opening < conversation.Messages.Count &&
               (conversation.Messages[opening].TryGet(ConversationDocument.SeqProperty, out long messageSeq) == false ||
                messageSeq < _rewindFromSeq))
        {
            opening++;
        }

        conversation.Messages.RemoveRange(opening, conversation.Messages.Count - opening);
        conversation.OpenActionCalls.Clear();
        conversation.SubConversationIds.Clear();
        conversation.CurrentUsage = new AiUsage();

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

    /// <summary>
    /// A conversation inherits the messages of the ones it was copied from, and the points on them name
    /// revisions of those conversations. Writing down where it came from is what lets it spend them.
    /// </summary>
    private static BlittableJsonReaderObject SayWhereTheCopyCameFrom(DocumentsOperationContext context, BlittableJsonReaderObject data,
        List<string> cameFrom)
    {
        var ids = new DynamicJsonArray();
        foreach (var id in cameFrom)
            ids.Add(id);

        data.Modifications ??= new DynamicJsonValue(data);
        data.Modifications[nameof(ConversationDocument.CameFrom)] = ids;

        return context.ReadObject(data, "copied-conversation");
    }

    /// <summary>
    /// Read from the revision being restored rather than from the conversation it came from, which may
    /// have been rewound or deleted since: what the copy is entitled to is what that state knew.
    /// </summary>
    private static List<string> WhereTheRestoredStateCameFrom(BlittableJsonReaderObject revision, string prefix)
    {
        var cameFrom = new List<string>();

        if (revision.TryGet(nameof(ConversationDocument.CameFrom), out BlittableJsonReaderArray ids) && ids != null)
        {
            foreach (var id in ids)
                cameFrom.Add(id.ToString());
        }

        cameFrom.Add(prefix);

        return cameFrom;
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
            SnapshotToken = _snapshotToken,
            RewindFromSeq = _rewindFromSeq
        };
    }

    internal class ForkConversationCommandDto : IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, ForkConversationCommand>
    {
        public string SourceConversationId;
        public string NewConversationId;
        public List<SnapshotRevisionEntry> Revisions;
        public string ExpectedChangeVector;
        public string SnapshotToken;
        public long RewindFromSeq;

        public ForkConversationCommand ToCommand(DocumentsOperationContext context, DocumentDatabase database)
        {
            return new ForkConversationCommand(database, SourceConversationId, NewConversationId, Revisions, ExpectedChangeVector, SnapshotToken, RewindFromSeq);
        }
    }
}
