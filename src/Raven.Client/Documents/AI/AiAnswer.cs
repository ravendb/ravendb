using System;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.AI.Agents;

namespace Raven.Client.Documents.AI;

/// <summary>
/// Represents a typed answer returned from an AI conversation turn.
/// Contains the model-produced content and a status indicating whether
/// the conversation is complete or requires additional action.
/// </summary>
public class AiAnswer<TAnswer>
{
    /// <summary>
    /// The answer content produced by the AI.
    /// </summary>
    public TAnswer Answer;

    /// <summary>
    /// The status of the conversation.
    /// </summary>
    public AiConversationResult Status;

    /// <summary>
    /// Token usage reported by the model for generating this answer (prompt/completion/total).
    /// </summary>
    public AiUsage Usage;

    /// <summary>
    /// The total time elapsed to produce the answer(measured from the server's request to the LLM until the response was received).
    /// </summary>
    public TimeSpan Elapsed;

    /// <summary>
    /// An opaque token that captures the conversation state this turn left behind, this answer
    /// included. Pass it to <see cref="AiOperations.ForkConversationAsync"/> to copy the conversation
    /// as it stands here, or to
    /// <see cref="AiOperations.RewindConversationAsync(string, string, string, System.Threading.CancellationToken)"/>
    /// to take the conversation itself back to this point, discarding what came after. Unless chat
    /// trimming archived the whole turn, the same token is also kept on this answer in the
    /// conversation itself, see <see cref="AiConversationMessage.SnapshotToken"/>.
    ///
    /// <para>
    /// To undo this turn rather than return to it, rewind by the message it answered -
    /// <see cref="AiOperations.RewindConversationAsync(string, long, string, System.Threading.CancellationToken)"/>
    /// with that message's <see cref="AiConversationMessage.Seq"/>.
    /// </para>
    ///
    /// <para>
    /// This property is only populated when the conversation was opened with
    /// <see cref="AiConversationCreationOptions.SnapshotEachTurn"/> set to <c>true</c>.
    /// </para>
    ///
    /// <para>
    /// The token references document revisions. If those revisions are purged (by the revisions
    /// retention policy or by <see cref="AiOperations.PurgeConversationSnapshotsAsync"/>),
    /// the token becomes invalid and <see cref="AiOperations.ForkConversationAsync"/> will fail.
    /// </para>
    /// </summary>
    public string SnapshotToken;
}
