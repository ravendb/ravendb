using Sparrow.Json.Parsing;

namespace Raven.Client.Documents.Operations.AI.Agents;

internal class RewindConversationRequestBody
{
    public string ConversationId { get; set; }
    public long Seq { get; set; }
    public string ExpectedChangeVector { get; set; }

    public DynamicJsonValue ToJson()
    {
        return new DynamicJsonValue
        {
            [nameof(ConversationId)] = ConversationId,
            [nameof(Seq)] = Seq,
            [nameof(ExpectedChangeVector)] = ExpectedChangeVector
        };
    }
}
