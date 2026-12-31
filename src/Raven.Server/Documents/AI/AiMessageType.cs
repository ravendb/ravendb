using System.Collections.Generic;
using Sparrow.Json;

namespace Raven.Server.Documents.AI;

public enum AiResponseType
{
    Result,
    Tool
}

public record AiResponse(AiResponseType Type)
{
    public object Result;
    // the backend that actually served the call, when the provider names one
    public string ServedBy;
    public List<AiToolCall> ToolCalls;
    public BlittableJsonReaderObject Message;
}

public record AiToolCall(string Id, string Name, string Arguments);
