using Raven.Client.Documents.Conventions;
using Raven.Client.Http;
using Raven.Client.Util;
using Sparrow.Json;

namespace Raven.Client.Documents.Operations.AI.Agents;

/// <inheritdoc cref="Raven.Client.Documents.AI.AiOperations.RewindConversationAsync"/>
public class RewindConversationOperation : IMaintenanceOperation<AiForkConversationResult>
{
    private readonly string _conversationId;
    private readonly string _snapshotToken;
    private readonly string _expectedChangeVector;

    public RewindConversationOperation(string conversationId, string snapshotToken, string expectedChangeVector = null)
    {
        ValidationMethods.AssertNotNullOrEmpty(conversationId, nameof(conversationId));
        _conversationId = conversationId;
        _snapshotToken = snapshotToken;
        _expectedChangeVector = expectedChangeVector;
    }

    public RavenCommand<AiForkConversationResult> GetCommand(DocumentConventions conventions, JsonOperationContext context)
    {
        return new ForkConversationOperation.ForkConversationCommand(_conversationId, _snapshotToken, _conversationId, _expectedChangeVector, conventions, isRewind: true);
    }
}
