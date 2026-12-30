using System.ComponentModel.DataAnnotations;
using System.Text.Json.Serialization;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Quill.AiHelper.Migration;

namespace Raven.Quill.AiHelper.AiAgentPlanner;

[JsonPolymorphic(TypeDiscriminatorPropertyName = "type")]
[JsonDerivedType(typeof(ScenariosFrame), "scenarios")]
[JsonDerivedType(typeof(AgentFrame), "agent")]
[JsonDerivedType(typeof(TransientToolErrorFrame), "transientToolError")]
[JsonDerivedType(typeof(RejectedToolFrame), "rejectedTool")]
[JsonDerivedType(typeof(NoteFrame), "note")]
[JsonDerivedType(typeof(ReplyFrame), "reply")]
[JsonDerivedType(typeof(DoneFrame), "done")]
[JsonDerivedType(typeof(ErrorFrame), "error")]
public interface IAiAgentPlannerFrame;

public sealed class ScenariosFrame : IAiAgentPlannerFrame
{
    [Required]
    public AiAgentProposal Proposal { get; set; } = new();
}

public sealed class AgentFrame : IAiAgentPlannerFrame
{
    [Required]
    public string Agent { get; set; } = string.Empty;
    [Required]
    public int Version { get; set; }
    [Required]
    public AiAgentConfiguration Config { get; set; } = new();
}

public sealed class TransientToolErrorFrame : IAiAgentPlannerFrame
{
    [Required]
    public string Agent { get; set; } = string.Empty;
    [Required]
    public string Tool { get; set; } = string.Empty;
    [Required]
    public string Error { get; set; } = string.Empty;
}

public sealed class RejectedToolFrame : IAiAgentPlannerFrame
{
    [Required]
    public string Agent { get; set; } = string.Empty;
    [Required]
    public string Tool { get; set; } = string.Empty;
    [Required]
    public string Error { get; set; } = string.Empty;
    public AiAgentToolQuery? Query { get; set; }
}

public sealed class AiAgentProposal
{
    [Required]
    public ProposedScenario[] Scenarios { get; set; } = [];
}

public sealed class ProposedScenario
{
    public string? Title { get; set; }

    public string? Description { get; set; }

    public string? UsedBy { get; set; }

    [Required]
    public string[] ExampleQuestions { get; set; } = [];

    [Required]
    public string[] Collections { get; set; } = [];

    public string? ActsAs { get; set; }

    public string? DataReach { get; set; }
}
