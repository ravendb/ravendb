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

            // We return all revisions, not just force-created snapshots. Users may also
            // have collection-level revisions configured, and those are equally valid fork points.
            var skipped = 0;

            // start and the page are counted after the skipping below, so a skipped revision
            // neither shortens a page nor shifts the ones after it
            foreach (var revision in revisionsStorage.GetRevisionsByDate(context, conversationId))
            {
                using (revision)
                {
                    // Deleting a conversation leaves a revision holding nothing but the collection
                    // name; forking it would restore an empty conversation
                    if (revision.Flags.Contain(DocumentFlags.DeleteRevision))
                        continue;

                    if (skipped < start)
                    {
                        skipped++;
                        continue;
                    }

                    var revisionEntries = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
                    {
                        [conversationId] = revision.ChangeVector
                    };

                    // Revisions the collection's revisions policy made carry no record
                    if (TryReadRecordedSubConversationRevisions(revision, revisionEntries) == false)
                        CollectSubConversationRevisions(context, revisionsStorage, revision, revisionEntries);

                    var token = SnapshotTokenDto.Build(context, conversationId, revision.LastModified, revisionEntries);
                    snapshots.Add((token, revision.LastModified));

                    if (snapshots.Count == pageSize)
                        break;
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
    /// Returns false when the revision carries no such record - it was not taken as a snapshot.
    /// </summary>
    private static bool TryReadRecordedSubConversationRevisions(Document revision, Dictionary<string, string> revisionEntries)
    {
        if (revision.Data.TryGet(CreateConversationSnapshotCommand.SubConversationRevisionsField, out BlittableJsonReaderObject recorded) == false || recorded == null)
            return false;

        foreach (var subId in recorded.GetPropertyNames())
        {
            if (recorded.TryGet(subId, out string cv) && string.IsNullOrEmpty(cv) == false)
                revisionEntries[subId] = cv;
        }

        return true;
    }

    /// <summary>
    /// Recursively collects sub-conversation revisions from a revision's SubConversationIds.
    /// Sub-conversations whose revision is not found are skipped — the resulting token will
    /// be partial but still usable for forking the sub-conversations that are available.
    /// </summary>
    private static void CollectSubConversationRevisions(
        DocumentsOperationContext context,
        Raven.Server.Documents.Revisions.RevisionsStorage revisionsStorage,
        Document revision,
        Dictionary<string, string> revisionEntries)
    {
        System.Runtime.CompilerServices.RuntimeHelpers.EnsureSufficientExecutionStack();

        if (revision.Data.TryGet(nameof(ConversationDocument.SubConversationIds), out BlittableJsonReaderArray subIds) == false || subIds == null)
            return;

        foreach (var subIdValue in subIds)
        {
            var subId = subIdValue.ToString();
            if (revisionEntries.ContainsKey(subId))
                continue;

            using var subRevision = revisionsStorage.GetRevisionBefore(context, subId, revision.LastModified.AddTicks(1));
            if (subRevision == null)
                continue; // skip this sub-conversation, collect the rest

            revisionEntries[subId] = subRevision.ChangeVector;

            CollectSubConversationRevisions(context, revisionsStorage, subRevision, revisionEntries);
        }
    }
}
