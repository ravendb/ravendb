using System.Text.Json.Serialization;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Quill.Agents;
using Raven.Quill.AiHelper.AiAgentPlanner;

namespace Raven.Quill.Contracts;

public sealed record AiAgentPlannerState(bool HasPlan, Dictionary<string, int>? AppliedVersions);

public sealed record AiAgentPlannerProposalStartRequest(string? Prompt = null);

public sealed record AiAgentPlannerProposalAskRequest(string Prompt);

public sealed record AiAgentPlannerAgentStartRequest(string Agent, ProposedScenario Scenario);

public sealed record AiAgentPlannerAgentAskRequest(string Agent, string Prompt);

public sealed record AiAgentPlannerStopRequest([property: JsonRequired] PlannerAgent Agent, string? Name = null);

public sealed record AiAgentPlanGetResponse(AiAgentPlanDocument Plan, AiAgentProposal? Proposal);

public sealed class AiAgentPlanDocument
{
    public string Id { get; set; } = string.Empty;

    public string? Slug { get; set; }

    public Dictionary<string, AiAgentPlanEntry> Entries { get; set; } = new();
}

public sealed class AiAgentPlanEntry
{
    public ProposedScenario? Scenario { get; set; }

    public AiAgentConfiguration? Config { get; set; }

    public AiAgentToolError[] Errors { get; set; } = [];

    public int Version { get; set; }

    public AiAgentPlanEntryStatus Status { get; set; }
}

public sealed class AiAgentToolError
{
    public string? Tool { get; set; }

    public string? Error { get; set; }

    public AiAgentToolQuery? Query { get; set; }
}

public enum AiAgentPlanEntryStatus
{
    Registered,
    Removed
}

public sealed record AiAgentPlannerPlanSaveRequest(AiAgentPlanChange[] Changes);

public enum AiAgentPlanChangeKind
{
    Edit,
    Delete
}

public sealed record AiAgentPlanChange(AiAgentPlanChangeKind Kind, string Agent, AiAgentConfiguration? Config = null);

public sealed record AiAgentPlanSaveOutcome(AiAgentPlanIssue[] Issues);

public sealed record AiAgentPlanIssue(string Message, string? Path = null);

public sealed record AiAgentPlannerApplyRequest(
    string? ConnectionStringName = null,
    Dictionary<string, Dictionary<string, WebhookBinding>>? ActionBindings = null);

public sealed record AiAgentPlannerApplyResponse(List<AiAgentPlannerAppliedAgent> Agents);

public sealed record AiAgentPlannerAppliedAgent(
    string Agent,
    AiAgentApplyStatus Status,
    string? AgentId = null,
    string? Error = null,
    string[]? Errors = null);

public enum AiAgentApplyStatus
{
    Saved,
    Failed,
    Skipped
}

public sealed record AiAgentPlannerCollection(string Name, long Documents, bool InitialLoadCompleted);
