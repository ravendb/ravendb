using System;
using System.Collections.Generic;
using System.Net;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client.Documents.AI;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Server.Documents.Handlers.Processors;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;

namespace Raven.Server.Documents.Handlers.AI.Agents;

/// <summary>
/// Processor for GET /ai/agent/snapshots — lists available snapshots for a conversation.
/// </summary>
internal sealed class AiAgentProcessorForGetConversationSnapshots : AbstractDatabaseHandlerProcessor<DatabaseRequestHandler, DocumentsOperationContext>
{
    public AiAgentProcessorForGetConversationSnapshots([NotNull] DatabaseRequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override async ValueTask ExecuteAsync()
    {
        using var operationToken = RequestHandler.CreateHttpRequestBoundOperationToken();

        var conversationId = RequestHandler.GetStringQueryString("conversationId");
        var start = RequestHandler.GetStart();
        var pageSize = RequestHandler.GetPageSize(25);

        using (ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
        using (context.OpenReadTransaction())
        {
            var revisionsStorage = RequestHandler.Database.DocumentsStorage.RevisionsStorage;

            // A deleted conversation keeps its revisions and can still be forked back to life,
            // so only a conversation that left nothing behind is missing
            using (var document = RequestHandler.Database.DocumentsStorage.Get(context, conversationId))
            {
                if (document == null && revisionsStorage.GetRevisionsCount(context, conversationId) == 0)
                {
                    RequestHandler.HttpContext.Response.StatusCode = (int)HttpStatusCode.NotFound;
                    return;
                }
            }

            var snapshots = new List<(string Token, DateTime CreatedAt)>();

            var skipped = 0;

            // start and the page are counted over the snapshots this call can hand out, not over the
            // revisions read: a revision that yields no token must neither shorten a page nor shift
            // the ones after it, or a caller walking start sees the same snapshot twice
            foreach (var revision in revisionsStorage.GetRevisionsInReverseEtagOrder(context, conversationId))
            {
                using (revision)
                {
                    if (snapshots.Count >= pageSize)
                        break;

                    var revisionEntries = ReadSnapshotRecord(revision, conversationId);
                    if (revisionEntries == null)
                        continue;

                    // a revision in the legacy format, or one purged since, cannot be referenced
                    var token = SnapshotToken.Build(context, revisionsStorage, conversationId, revisionEntries);
                    if (token == null)
                        continue;

                    if (skipped < start)
                    {
                        skipped++;
                        continue;
                    }

                    snapshots.Add((token, revision.LastModified));
                }
            }

            await using (var writer = new AsyncBlittableJsonTextWriter(context, RequestHandler.ResponseBodyStream(), operationToken.Token))
            {
                writer.WriteStartObject();
                writer.WritePropertyName(nameof(GetConversationSnapshotsResponse.Snapshots));
                writer.WriteStartArray();

                bool first = true;
                foreach (var (token, createdAt) in snapshots)
                {
                    if (first == false)
                        writer.WriteComma();
                    first = false;

                    writer.WriteStartObject();
                    writer.WritePropertyName(nameof(AiConversationSnapshot.Token));
                    writer.WriteString(token);
                    writer.WriteComma();
                    writer.WritePropertyName(nameof(AiConversationSnapshot.CreatedAt));
                    writer.WriteDateTime(createdAt, isUtc: true);
                    writer.WriteEndObject();
                }

                writer.WriteEndArray();
                writer.WriteEndObject();
            }
        }
    }

    /// <summary>
    /// Returns the revisions a snapshot froze, the root's own first, or null when the revision
    /// carries no record - it was not taken as a snapshot. A revision the collection's revisions
    /// policy made carries none, and neither does the one a delete leaves behind.
    /// </summary>
    private static Dictionary<string, string> ReadSnapshotRecord(Document revision, string conversationId)
    {
        if (revision.Data.TryGet(CreateConversationSnapshotCommand.SubConversationRevisionsField, out BlittableJsonReaderObject recorded) == false || recorded == null)
            return null;

        var revisionEntries = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            [conversationId] = revision.ChangeVector
        };

        foreach (var subId in recorded.GetPropertyNames())
        {
            if (recorded.TryGet(subId, out string cv) && string.IsNullOrEmpty(cv) == false)
                revisionEntries[subId] = cv;
        }

        return revisionEntries;
    }
}
