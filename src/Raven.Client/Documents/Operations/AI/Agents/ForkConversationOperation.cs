using System;
using System.Net.Http;
using Raven.Client.Documents.Conventions;
using Raven.Client.Exceptions.Documents;
using Raven.Client.Http;
using Raven.Client.Json;
using Raven.Client.Json.Serialization;
using Raven.Client.Util;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Client.Documents.Operations.AI.Agents;

/// <summary>
/// Copies a conversation into a new one, as it was at one of its points. The point is named by
/// the message it comes before - <c>seq</c>, one of the user's own - or, with no <c>seq</c>, is the
/// most recent point the conversation still carries. The copy receives a new document ID.
///
/// <para>
/// Sub-conversation documents (including nested sub-conversations) are copied from their
/// revisions and linked to the new parent with adjusted IDs. Existing history documents are
/// shared (not duplicated) between the original and the copy, and so are the points on the
/// messages the copy inherits: they name the original's revisions, and the copy comes back to
/// them under its own IDs.
/// </para>
///
/// <para>
/// If <c>newConversationId</c> resolves to an ID where a conversation document already exists
/// (whether the original conversation or a different one), the existing document is overwritten
/// with the copied state, and <c>expectedChangeVector</c> decides whether that is checked first.
/// Rewinding a conversation in place takes this path. Any sub-conversations tracked by the
/// overwritten document that do not exist in the copy are deleted.
/// </para>
///
/// <para>
/// The target may not be a sub-conversation of the source, nor of the conversation the point was
/// taken from when the two differ: the copy would land the root on top of it. The source
/// conversation itself is allowed - that is how <see cref="RewindConversationOperation"/> rewinds
/// in place.
/// </para>
///
/// <para>
/// <strong>Important:</strong> This operation requires that the revisions the point names still
/// exist. If they are gone, this operation fails with an error identifying the missing revision.
/// A copy's inherited points name revisions of the conversation it was made from, and it has no
/// claim on them: whatever removes one there - that conversation's own turns under a revisions
/// policy, a purge, a delete under <c>PurgeOnDelete</c> - takes that point with it.
/// </para>
/// </summary>
public class ForkConversationOperation : IMaintenanceOperation<AiForkConversationResult>
{
    private readonly string _sourceConversationId;
    private readonly long? _seq;
    private readonly string _newConversationId;
    private readonly string _expectedChangeVector;

    public ForkConversationOperation(string sourceConversationId, string newConversationId = null, long? seq = null, string expectedChangeVector = null)
    {
        ValidationMethods.AssertNotNullOrEmpty(sourceConversationId, nameof(sourceConversationId));
        _sourceConversationId = sourceConversationId;
        _seq = seq;
        _newConversationId = newConversationId;
        _expectedChangeVector = expectedChangeVector;
    }

    public RavenCommand<AiForkConversationResult> GetCommand(DocumentConventions conventions, JsonOperationContext context)
    {
        return new ForkConversationCommand(_sourceConversationId, _seq, _newConversationId, _expectedChangeVector, conventions);
    }

    private sealed class ForkConversationCommand : RavenCommand<AiForkConversationResult>, IRaftCommand
    {
        private readonly string _sourceConversationId;
        private readonly long? _seq;
        private readonly string _newConversationId;
        private readonly string _expectedChangeVector;
        private readonly DocumentConventions _conventions;

        public ForkConversationCommand(string sourceConversationId, long? seq, string newConversationId, string expectedChangeVector, DocumentConventions conventions)
        {
            _sourceConversationId = sourceConversationId;
            _seq = seq;
            _newConversationId = newConversationId;
            _expectedChangeVector = expectedChangeVector;
            _conventions = conventions;

            if (_newConversationId?.EndsWith("|") == true)
            {
                _raftId = Guid.NewGuid().ToString();
            }
        }

        public override bool IsReadRequest => false;

        public override HttpRequestMessage CreateRequest(JsonOperationContext ctx, ServerNode node, out string url)
        {
            url = $"{node.Url}/databases/{node.Database}/ai/agent/fork";

            var body = new ForkConversationRequestBody
            {
                SourceConversationId = _sourceConversationId,
                Seq = _seq,
                NewConversationId = _newConversationId,
                ExpectedChangeVector = _expectedChangeVector
            }.ToJson();

            var request = new HttpRequestMessage
            {
                Method = HttpMethod.Post,
                Content = new BlittableJsonContent(async stream =>
                {
                    await ctx.WriteAsync(stream, ctx.ReadObject(body, "fork-conversation")).ConfigureAwait(false);
                }, _conventions)
            };

            return request;
        }

        public override void SetResponse(JsonOperationContext context, BlittableJsonReaderObject response, bool fromCache)
        {
            if (response == null)
                throw new DocumentDoesNotExistException(_sourceConversationId, "There is nothing to fork.");

            Result = JsonDeserializationClient.AiForkConversationResult(response);
        }

        private string _raftId = string.Empty;
        public string RaftUniqueRequestId => _raftId;
    }
}
