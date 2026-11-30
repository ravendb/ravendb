using System;
using System.Collections.Generic;
using System.Net.Http;
using Raven.Client.Documents.AI;
using Raven.Client.Documents.Conventions;
using Raven.Client.Http;
using Raven.Client.Util;
using Sparrow.Json;

namespace Raven.Client.Documents.Operations.AI.Agents;

/// <summary>
/// Returns the snapshots taken for a conversation, newest first, paging with <c>start</c>
/// and <c>pageSize</c>. Revisions the collection's revisions policy made are not snapshots
/// and are not listed.
/// A conversation that was never there and left no revisions behind yields <c>null</c>,
/// as opposed to the empty list a conversation without snapshots yields.
/// </summary>
public class GetConversationSnapshotsOperation : IMaintenanceOperation<List<AiConversationSnapshot>>
{
    private readonly string _conversationId;
    private readonly int _start;
    private readonly int _pageSize;

    public GetConversationSnapshotsOperation(string conversationId, int start = 0, int pageSize = 25)
    {
        ValidationMethods.AssertNotNullOrEmpty(conversationId, nameof(conversationId));
        _conversationId = conversationId;
        _start = start;
        _pageSize = pageSize;
    }

    public RavenCommand<List<AiConversationSnapshot>> GetCommand(DocumentConventions conventions, JsonOperationContext context)
    {
        return new GetConversationSnapshotsCommand(_conversationId, _start, _pageSize);
    }

    private sealed class GetConversationSnapshotsCommand : RavenCommand<List<AiConversationSnapshot>>
    {
        private readonly string _conversationId;
        private readonly int _start;
        private readonly int _pageSize;

        public GetConversationSnapshotsCommand(string conversationId, int start, int pageSize)
        {
            _conversationId = conversationId;
            _start = start;
            _pageSize = pageSize;
        }

        public override bool IsReadRequest => true;

        public override HttpRequestMessage CreateRequest(JsonOperationContext ctx, ServerNode node, out string url)
        {
            url = $"{node.Url}/databases/{node.Database}/ai/agent/snapshots?conversationId={Uri.EscapeDataString(_conversationId)}&start={_start}&pageSize={_pageSize}";

            return new HttpRequestMessage
            {
                Method = HttpMethod.Get
            };
        }

        public override void SetResponse(JsonOperationContext context, BlittableJsonReaderObject response, bool fromCache)
        {
            if (response == null)
                return; // 404 — conversation not found

            Result = [];

            if (response.TryGet(nameof(GetConversationSnapshotsResponse.Snapshots), out BlittableJsonReaderArray snapshots) == false || snapshots == null)
                return;

            foreach (BlittableJsonReaderObject item in snapshots)
            {
                item.TryGet(nameof(AiConversationSnapshot.Token), out string token);
                item.TryGet(nameof(AiConversationSnapshot.CreatedAt), out DateTime createdAt);

                Result.Add(new AiConversationSnapshot
                {
                    Token = token,
                    CreatedAt = createdAt
                });
            }
        }
    }
}
