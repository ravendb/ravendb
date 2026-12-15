using Sparrow.Json.Parsing;

namespace Raven.Client.Documents.Operations.AI.Agents;

internal class ForkConversationRequestBody
{
    public string SourceConversationId { get; set; }
    public long? Seq { get; set; }
    public string NewConversationId { get; set; }
    public string ExpectedChangeVector { get; set; }

    public DynamicJsonValue ToJson()
    {
        return new DynamicJsonValue
        {
            [nameof(SourceConversationId)] = SourceConversationId,
            [nameof(Seq)] = Seq,
            [nameof(NewConversationId)] = NewConversationId,
            [nameof(ExpectedChangeVector)] = ExpectedChangeVector
        };
    }
}
