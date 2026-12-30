using System;
using Raven.Client.Exceptions;
using Sparrow.Json.Parsing;

namespace Raven.Client.Documents.Operations.AI.Agents;

internal class ForkConversationRequestBody
{
    public string SourceConversationId { get; set; }
    public string SnapshotToken { get; set; }
    public string NewConversationId { get; set; }
    public string ExpectedChangeVector { get; set; }

    /// <summary>
    /// A rewind is a copy of the conversation into itself, so it sends the same id in both fields.
    /// </summary>
    public void Validate(bool theTargetMustBeTheSource)
    {
        if (string.IsNullOrWhiteSpace(SourceConversationId))
            throw new BadRequestException("The conversation to copy was not named.");

        if (SnapshotToken == null)
            throw new BadRequestException("No snapshot token was given. A message without one has no state to go back to.");

        if (theTargetMustBeTheSource == false ||
            string.IsNullOrEmpty(NewConversationId) ||
            string.Equals(NewConversationId, SourceConversationId, StringComparison.OrdinalIgnoreCase))
            return;

        throw new BadRequestException(
            $"A rewind writes the conversation it is given, so it cannot name '{NewConversationId}' as its target. " +
            "Copy it with a fork instead.");
    }

    public DynamicJsonValue ToJson()
    {
        return new DynamicJsonValue
        {
            [nameof(SourceConversationId)] = SourceConversationId,
            [nameof(SnapshotToken)] = SnapshotToken,
            [nameof(NewConversationId)] = NewConversationId,
            [nameof(ExpectedChangeVector)] = ExpectedChangeVector
        };
    }
}
