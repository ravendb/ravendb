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
            Document document;
            if (seq.HasValue == false)
            {
                document = RequestHandler.Database.DocumentsStorage.Get(context, conversationId);
            }
            else
            {
                var storage = RequestHandler.Database.DocumentsStorage;

                using var pointInDocument = storage.Get(context, pointIn);
                if (pointInDocument?.Data == null)
                {
                    RequestHandler.HttpContext.Response.StatusCode = (int)System.Net.HttpStatusCode.NotFound;
                    return;
                }

                var pointInConversation = ConversationDocument.ToDocument(pointIn, pointInDocument.Data, maxModelIterationsPerCall: 0, cloneMessages: false);
                var point = ConversationPoints.Before(context, storage, pointInConversation, seq.Value);

                document = point.SnapshotToken == null
                    ? null
                    : GetSnapshotRevision(context, SnapshotToken.Parse(point.SnapshotToken), conversationId);
            }

            if (document == null)
            {
                RequestHandler.HttpContext.Response.StatusCode = (int)System.Net.HttpStatusCode.NotFound;
                return;
            }

            // Intentionally not catching exceptions here — if the document is not a valid conversation
            // (wrong format, missing fields, corrupted), we want to surface a clear error to the caller.
            // cloneMessages: false — read-only flow, the read transaction stays open through the response write,
            // so we borrow the source array reference instead of paying for a full-array clone.
            var conversation = ConversationDocument.ToDocument(conversationId, document.Data, maxModelIterationsPerCall: 0, cloneMessages: false);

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
                Messages = messages,
                Attachments = seq.HasValue == false
                    ? ConversationHandlerAttachments.GetConversationPersistedAttachmentsNames(RequestHandler.Database, context, conversationId)
                    : GetAttachmentNames(document)
            };

            await using (var writer = new AsyncBlittableJsonTextWriter(context, RequestHandler.ResponseBodyStream(), token.Token))
            {
                context.Write(writer, result.ToJson());
            }
        }
    }

    /// <summary>The revision of <paramref name="conversationId"/> (the root or a sub-conversation) in the snapshot, or null</summary>
    private Document GetSnapshotRevision(DocumentsOperationContext context, SnapshotToken snapshot, string conversationId)
    {
        for (var i = 0; i < snapshot.RevisionCount; i++)
        {
            var revision = RequestHandler.Database.DocumentsStorage.RevisionsStorage.GetRevisionByTokenKey(context, snapshot.GetRevisionKey(i));
            if (revision != null && string.Equals(revision.Id, conversationId, StringComparison.OrdinalIgnoreCase))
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
