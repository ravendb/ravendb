using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client.Documents.Operations.Attachments;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Exceptions;
using Raven.Server.Documents.Handlers.Processors;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;

namespace Raven.Server.Documents.Handlers.AI.Agents;

internal sealed partial class AiAgentProcessorForGetConversationMessages : AbstractDatabaseHandlerProcessor<DatabaseRequestHandler, DocumentsOperationContext>
{
    public AiAgentProcessorForGetConversationMessages([NotNull] DatabaseRequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override async ValueTask ExecuteAsync()
    {
        using var token = RequestHandler.CreateHttpRequestBoundOperationToken();

        var conversationId = RequestHandler.GetStringQueryString("conversationId", required: true);
        var seq = RequestHandler.GetLongQueryString("seq", required: false);
        var pointIn = RequestHandler.GetStringQueryString("pointIn", required: false) ?? conversationId;
        var pageSize = RequestHandler.GetPageSize();
        var detailLevel = RequestHandler.GetEnumQueryString<AiConversationDetailLevel>("detailLevel", required: false);
        var before = RequestHandler.GetDateTimeQueryString("before", required: false);
        var after = RequestHandler.GetDateTimeQueryString("after", required: false);

        if (before.HasValue && after.HasValue)
            throw new BadRequestException("Cannot specify both 'before' and 'after' parameters.");

        using (ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
        using (context.OpenReadTransaction())
        {
            var storage = RequestHandler.Database.DocumentsStorage;

            Document document;
            var theOpening = false;
            string pointTakenFrom = null;

            if (seq.HasValue == false)
            {
                document = storage.Get(context, conversationId);
            }
            else
            {
                // not disposed: the opening path below reads on from it, and disposing one of two
                // handles on the same document would release the decompressed buffer both share
                var pointInDocument = storage.Get(context, pointIn);
                if (pointInDocument?.Data == null)
                {
                    RequestHandler.HttpContext.Response.StatusCode = (int)System.Net.HttpStatusCode.NotFound;
                    return;
                }

                var pointInConversation = ConversationDocument.ToDocument(pointIn, pointInDocument.Data, maxModelIterationsPerCall: 0, cloneMessages: false);
                var pointToken = ConversationPoints.TokenOf(context, storage, pointInConversation, seq.Value);

                if (pointToken == ConversationPoints.TheOpening)
                {
                    // only the conversation's own live document holds its opening, so a sub-conversation
                    // read at that point has nothing to show
                    theOpening = string.Equals(conversationId, pointIn, StringComparison.OrdinalIgnoreCase);
                    document = theOpening ? pointInDocument : null;
                }
                else
                {
                    var point = SnapshotToken.Parse(pointToken);
                    pointTakenFrom = point.ConversationId;
                    document = GetSnapshotRevision(context, point, pointIn, conversationId);
                }
            }

            if (document == null)
            {
                RequestHandler.HttpContext.Response.StatusCode = (int)System.Net.HttpStatusCode.NotFound;
                return;
            }

            // the revision of an inherited point names the original's sub-conversations; a reader of
            // the copy has to be told its own, the way the fork rewrites them when it restores
            var content = pointTakenFrom == null
                ? document.Data
                : ForkConversationCommand.AdjustDocumentIds(context, document.Data, pointTakenFrom, pointIn);

            // Intentionally not catching exceptions here — if the document is not a valid conversation
            // (wrong format, missing fields, corrupted), we want to surface a clear error to the caller.
            // cloneMessages: false — read-only flow, the read transaction stays open through the response write,
            // so we borrow the source array reference instead of paying for a full-array clone.
            var conversation = ConversationDocument.ToDocument(conversationId, content, maxModelIterationsPerCall: 0, cloneMessages: false);

            if (theOpening)
            {
                // the opening is not stored anywhere: it is what is left of the live document once the
                // questions are cut away, so the document has to still hold the path back to it
                if (conversation.OnlyTheOpeningComesBefore(seq.Value) == false)
                {
                    throw new BadRequestException(
                        $"Conversation '{conversationId}' no longer holds what came before message {seq.Value}: " +
                        "the messages it opened with were trimmed away, and its opening cannot be shown.");
                }

                conversation.TakeBackToTheOpening(seq.Value);
            }

            var collector = new Collector(context, RequestHandler.Database.DocumentsStorage, conversation, pageSize, detailLevel, before, after);
            collector.Collect();
            var messages = collector.GetResults();

            var result = new AiConversationMessagesResult
            {
                ConversationId = conversationId,
                Agent = conversation.Agent,
                Parameters = GetParameters(conversation),
                TotalUsage = conversation.TotalUsage,
                LastMessageAt = conversation.LastMessageAt,
                HasMoreMessages = collector.HasMoreMessages,
                SubConversationIds = conversation.SubConversationIds.ToList(),
                SnapshotEachTurn = conversation.SnapshotEachTurn,
                Messages = messages,
                // coming back to the opening takes the attachments with it, the way the rewind does
                Attachments = seq.HasValue == false
                    ? ConversationHandlerAttachments.GetConversationPersistedAttachmentsNames(RequestHandler.Database, context, conversationId)
                    : theOpening
                        ? new List<string>()
                        : GetAttachmentNames(document)
            };

            await using (var writer = new AsyncBlittableJsonTextWriter(context, RequestHandler.ResponseBodyStream(), token.Token))
            {
                context.Write(writer, result.ToJson());
            }
        }
    }

    /// <summary>
    /// The revision in the snapshot that becomes <paramref name="conversationId"/> once the point's own
    /// conversation is mapped onto <paramref name="pointIn"/>, or null. For an inherited point the two
    /// differ, and the revision carries the id of the conversation the point was taken from.
    /// </summary>
    private Document GetSnapshotRevision(DocumentsOperationContext context, SnapshotToken snapshot, string pointIn, string conversationId)
    {
        for (var i = 0; i < snapshot.RevisionCount; i++)
        {
            var revision = RequestHandler.Database.DocumentsStorage.RevisionsStorage.GetRevisionByTokenKey(context, snapshot.GetRevisionKey(i));

            // an inherited point names the revisions of the conversation it was taken from, under its ids
            if (revision != null &&
                string.Equals(ForkConversationCommand.AdjustId(revision.Id.ToString(), snapshot.ConversationId, pointIn), conversationId,
                    StringComparison.OrdinalIgnoreCase))
                return revision;

            revision?.Dispose();
        }

        return null;
    }

    // a revision keeps the attachment names it had in its metadata
    private static List<string> GetAttachmentNames(Document revision)
    {
        var names = new List<string>();
        foreach (var attachment in AttachmentsStorage.GetAttachmentsFromDocumentMetadata(revision.Data))
        {
            if (attachment.TryGet(nameof(AttachmentName.Name), out string name))
                names.Add(name);
        }

        return names;
    }

    private static Dictionary<string, object> GetParameters(ConversationDocument conversation)
    {
        var parameters = new Dictionary<string, object>();
        if (conversation.Parameters == null)
            return parameters;

        var keys = conversation.Parameters.GetPropertyNames();
        foreach (var paramName in keys)
        {
            conversation.Parameters.TryGetMember(paramName, out object value);
            parameters[paramName] = ConversationHandler.GetAiConversationParameter(paramName, value).Value;
        }

        return parameters;
    }
}
