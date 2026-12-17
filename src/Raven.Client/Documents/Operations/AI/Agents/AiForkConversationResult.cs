namespace Raven.Client.Documents.Operations.AI.Agents;

/// <summary>
/// The result of a <see cref="ForkConversationOperation"/>.
/// </summary>
public sealed class AiForkConversationResult
{
    /// <summary>
    /// The id of the copy, always settled: a request that asked the server to choose one - by naming
    /// nothing, or an id ending in <c>"/"</c> or <c>"|"</c> - gets the id it chose, and any other
    /// request gets back the id it named.
    /// </summary>
    public string ConversationId { get; set; }

    /// <summary>
    /// The change vector of the forked conversation document.
    /// Pass this to <see cref="AI.AiOperations.Conversation"/> for optimistic concurrency control
    /// on the first turn after forking.
    /// </summary>
    public string ChangeVector { get; set; }
}
