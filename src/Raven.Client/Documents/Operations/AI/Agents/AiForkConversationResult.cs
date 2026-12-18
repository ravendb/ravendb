namespace Raven.Client.Documents.Operations.AI.Agents;

/// <summary>
/// The result of a <see cref="ForkConversationOperation"/>.
/// </summary>
public sealed class AiForkConversationResult
{
    /// <summary>
    /// The id of the copy: the one the request named, or the one the server chose when asked to.
    /// </summary>
    public string ConversationId { get; set; }

    /// <summary>
    /// The change vector of the forked conversation document.
    /// Pass this to <see cref="AI.AiOperations.Conversation"/> for optimistic concurrency control
    /// on the first turn after forking.
    /// </summary>
    public string ChangeVector { get; set; }
}
