using Sparrow.Json.Parsing;

namespace Raven.Client.Documents.Operations.AI.Agents;

internal class ForkConversationRequestBody
{
    public string SnapshotToken { get; set; }
    public string NewConversationId { get; set; }
    public string ExpectedChangeVector { get; set; }

    public DynamicJsonValue ToJson()
    {
        return new DynamicJsonValue
        {
            [nameof(SnapshotToken)] = SnapshotToken,
            [nameof(NewConversationId)] = NewConversationId,
            [nameof(ExpectedChangeVector)] = ExpectedChangeVector
        };
    }
}
