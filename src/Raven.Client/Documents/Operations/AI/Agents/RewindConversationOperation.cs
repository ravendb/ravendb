using System.Net.Http;
using Raven.Client.Documents.Conventions;
using Raven.Client.Exceptions.Documents;
using Raven.Client.Http;
using Raven.Client.Json;
using Raven.Client.Json.Serialization;
using Raven.Client.Util;
using Sparrow.Json;

namespace Raven.Client.Documents.Operations.AI.Agents;

/// <summary>
/// Takes a conversation back to the state the named message was written into: that message and
/// everything after it are discarded, and so are the sub-conversations and attachments that came
/// with them.
///
/// <para>
/// The message is named by its <see cref="AiConversationMessage.Seq"/> and has to be the user's own.
/// The server rewinds to the snapshot the turn before it left behind; with no earlier point the rewind
/// is refused, unless the conversation still holds every message before the named one - then it is
/// taken back to its opening, there being nothing to restore. A conversation created without
/// <see cref="AiConversationCreationOptions.SnapshotEachTurn"/> keeps no points and is always refused.
/// </para>
///
/// <para>
/// Under the hood this forks the conversation onto itself, so it requires the revisions behind that
/// snapshot to still exist. Once they are purged the rewind is refused. For a copy going back past
/// the point it was made at, those are the revisions of the conversation it was made from, which it
/// has no claim on: they live as long as that conversation's own revisions policy keeps them.
/// </para>
/// </summary>
public class RewindConversationOperation : IMaintenanceOperation<AiForkConversationResult>
{
    private readonly string _conversationId;
    private readonly long _seq;
    private readonly string _expectedChangeVector;

    public RewindConversationOperation(string conversationId, long seq, string expectedChangeVector = null)
    {
        ValidationMethods.AssertNotNullOrEmpty(conversationId, nameof(conversationId));
        _conversationId = conversationId;
        _seq = seq;
        _expectedChangeVector = expectedChangeVector;
    }

    public RavenCommand<AiForkConversationResult> GetCommand(DocumentConventions conventions, JsonOperationContext context)
    {
        return new RewindConversationCommand(_conversationId, _seq, _expectedChangeVector, conventions);
    }

    private sealed class RewindConversationCommand : RavenCommand<AiForkConversationResult>
    {
        private readonly string _conversationId;
        private readonly long _seq;
        private readonly string _expectedChangeVector;
        private readonly DocumentConventions _conventions;

        public RewindConversationCommand(string conversationId, long seq, string expectedChangeVector, DocumentConventions conventions)
        {
            _conversationId = conversationId;
            _seq = seq;
            _expectedChangeVector = expectedChangeVector;
            _conventions = conventions;
        }

        public override bool IsReadRequest => false;

        public override HttpRequestMessage CreateRequest(JsonOperationContext ctx, ServerNode node, out string url)
        {
            url = $"{node.Url}/databases/{node.Database}/ai/agent/rewind";

            // a rewind is a copy of the conversation into itself, and says so
            var body = new ForkConversationRequestBody
            {
                SourceConversationId = _conversationId,
                NewConversationId = _conversationId,
                Seq = _seq,
                ExpectedChangeVector = _expectedChangeVector
            }.ToJson();

            return new HttpRequestMessage
            {
                Method = HttpMethod.Post,
                Content = new BlittableJsonContent(async stream =>
                {
                    await ctx.WriteAsync(stream, ctx.ReadObject(body, "rewind-conversation")).ConfigureAwait(false);
                }, _conventions)
            };
        }

        public override void SetResponse(JsonOperationContext context, BlittableJsonReaderObject response, bool fromCache)
        {
            if (response == null)
                throw new DocumentDoesNotExistException(_conversationId, "There is nothing to rewind.");

            Result = JsonDeserializationClient.AiForkConversationResult(response);
        }
    }
}
