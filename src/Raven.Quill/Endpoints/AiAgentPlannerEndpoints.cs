using Raven.Quill.AiHelper.AiAgentPlanner;
using Raven.Quill.AiHelper.Migration;
using Raven.Quill.Contracts;

namespace Raven.Quill.Endpoints;

public static class AiAgentPlannerEndpoints
{
    public static void Map(WebApplication app)
    {
        var group = app.MapGroup("/api/apps/{slug}/ai-agent-planner").WithTags("ai-agent-planner").RequireAuthorization();
        group.MapGet("", StateAsync)
            .WithName("aiAgentPlanner.state")
            .WithDescription(
                "Whether the app has an AI Agent plan. An app has one plan: the planner reopens it until it is discarded " +
                "or the app's mapping is saved again.")
            .Produces<AiAgentPlannerState>()
            .Produces<ApiErrorResponse>(StatusCodes.Status404NotFound);
        group.MapGet("/collections", CollectionsAsync)
            .WithName("aiAgentPlanner.collections")
            .WithDescription(
                "The collections the planner works on: each enabled collection of the app's CDC task with its document " +
                "count at this moment and whether its initial load is complete.")
            .Produces<List<AiAgentPlannerCollection>>()
            .Produces<ApiErrorResponse>(StatusCodes.Status400BadRequest)
            .Produces<ApiErrorResponse>(StatusCodes.Status404NotFound);
        group.MapPost("/proposal/start", ProposalStartAsync)
            .WithName("aiAgentPlanner.proposalStart")
            .WithDescription(
                "Begins the AI Agent planner of an app: the proposal agent suggests scenarios from the app's CDC " +
                "configuration and the document count of each collection. Streams NDJSON frames; the done frame, or the " +
                "error frame of a start that failed after the api created the plan, carries the plan id. " +
                "409 while a proposal turn or a save of the plan runs.")
            .Accepts<AiAgentPlannerProposalStartRequest>("application/json")
            .Produces<IAiAgentPlannerFrame>(StatusCodes.Status200OK, contentType: "application/x-ndjson");
        group.MapPost("/proposal/ask", ProposalAskAsync)
            .WithName("aiAgentPlanner.proposalAsk")
            .WithDescription("One more turn with the proposal agent: a question or a re-proposal. 409 while a proposal turn or a save of the plan runs.")
            .Accepts<AiAgentPlannerProposalAskRequest>("application/json")
            .Produces<IAiAgentPlannerFrame>(StatusCodes.Status200OK, contentType: "application/x-ndjson");
        group.MapPost("/agent/start", AgentStartAsync)
            .WithName("aiAgentPlanner.agentStart")
            .WithDescription(
                "Adds an agent to the plan under the given name and lets the agent creator build it from the scenario. " +
                "A name the plan already has, or a scenario with a missing answer, ends the stream with an error frame. " +
                "400 for a name another agent of the app has. " +
                "The turn finishes even if the browser leaves. 409 while the agent's turn or a save of the plan runs.")
            .Accepts<AiAgentPlannerAgentStartRequest>("application/json")
            .Produces<IAiAgentPlannerFrame>(StatusCodes.Status200OK, contentType: "application/x-ndjson");
        group.MapPost("/agent/ask", AgentAskAsync)
            .WithName("aiAgentPlanner.agentAsk")
            .WithDescription("One more turn with the creator of an agent. 409 while the agent's turn or a save of the plan runs.")
            .Accepts<AiAgentPlannerAgentAskRequest>("application/json")
            .Produces<IAiAgentPlannerFrame>(StatusCodes.Status200OK, contentType: "application/x-ndjson");
        group.MapPost("/stop", Stop)
            .WithName("aiAgentPlanner.stop")
            .WithDescription(
                "Stops the running turn of the proposal (agent Proposal), or of one agent (agent Agent, the agent's name in name), in the api too; " +
                "its stream ends with an error frame. Leaving the page does not stop a turn. 204 also when none runs.")
            .Accepts<AiAgentPlannerStopRequest>("application/json")
            .Produces(StatusCodes.Status204NoContent)
            .Produces<ApiErrorResponse>(StatusCodes.Status400BadRequest);
        group.MapGet("/plan", PlanGetAsync)
            .WithName("aiAgentPlanner.planGet")
            .WithDescription("The AI Agent plan as the api stores it and the scenarios it proposed. 400 when the app has no plan yet.")
            .Produces<AiAgentPlanGetResponse>()
            .Produces<ApiErrorResponse>(StatusCodes.Status400BadRequest)
            .Produces<ApiErrorResponse>(StatusCodes.Status401Unauthorized)
            .Produces<ApiErrorResponse>(StatusCodes.Status404NotFound)
            .Produces<ApiErrorResponse>(StatusCodes.Status502BadGateway);
        group.MapPost("/plan/save", PlanSaveAsync)
            .WithName("aiAgentPlanner.planSave")
            .WithDescription(
                "Saves the edited and removed agents together, or none of them. 409 while a turn of the AI Agent planner or " +
                "another save of the app runs; 422 with the issues the api found, each located in the changes.")
            .Accepts<AiAgentPlannerPlanSaveRequest>("application/json")
            .Produces<AiAgentPlanSaveOutcome>()
            .Produces<ApiErrorResponse>(StatusCodes.Status400BadRequest)
            .Produces<ApiErrorResponse>(StatusCodes.Status401Unauthorized)
            .Produces<ApiErrorResponse>(StatusCodes.Status404NotFound)
            .Produces<ApiErrorResponse>(StatusCodes.Status409Conflict)
            .Produces<AiAgentPlanSaveOutcome>(StatusCodes.Status422UnprocessableEntity)
            .Produces<ApiErrorResponse>(StatusCodes.Status502BadGateway);
        group.MapPost("/plan/discard", PlanDiscardAsync)
            .WithName("aiAgentPlanner.planDiscard")
            .WithDescription(
                "Stops every running turn of the AI Agent planner for the app and forgets its plan, so the planner starts over " +
                "instead of reopening it. Agents the app already has stay. 204 also when the app has no plan.")
            .Produces(StatusCodes.Status204NoContent);
        group.MapPost("/apply", ApplyAsync)
            .WithName("aiAgentPlanner.apply")
            .WithDescription(
                "Saves the agents of the plan into the app: every agent that is built and not removed is registered, or updated " +
                "when this plan saved it before. The answer has one item per agent: Saved with its id, Failed with the message " +
                "(the app already has another agent of that name, or the configuration was refused), or Skipped when nothing was built. " +
                "The connection string of an agent is the one in its plan configuration, else the request's.")
            .Accepts<AiAgentPlannerApplyRequest>("application/json")
            .Produces<AiAgentPlannerApplyResponse>()
            .Produces<ApiErrorResponse>(StatusCodes.Status400BadRequest)
            .Produces<ApiErrorResponse>(StatusCodes.Status401Unauthorized)
            .Produces<ApiErrorResponse>(StatusCodes.Status404NotFound)
            .Produces<ApiErrorResponse>(StatusCodes.Status502BadGateway);
    }

    private static async Task<IResult> ApplyAsync(string slug, AiAgentPlannerApplyRequest body, AiAgentPlannerService service, HttpContext ctx, CancellationToken ct)
    {
        var (response, refusal) = await service.ApplyAsync(slug, body, ctx, ct);
        return refusal is null ? Results.Ok(response) : WizardEndpoints.Refused(refusal);
    }

    private static async Task<IResult> StateAsync(string slug, AiAgentPlannerService service, CancellationToken ct)
    {
        var (state, refusal) = await service.StateAsync(slug, ct);
        return refusal is null ? Results.Ok(state) : WizardEndpoints.Refused(refusal);
    }

    private static async Task<IResult> CollectionsAsync(string slug, AiAgentPlannerService service, CancellationToken ct)
    {
        var (collections, refusal) = await service.CollectionsAsync(slug, ct);
        return refusal is null ? Results.Ok(collections) : WizardEndpoints.Refused(refusal);
    }

    private static async Task ProposalStartAsync(string slug, AiAgentPlannerProposalStartRequest body, AiAgentPlannerService service, HttpContext ctx, CancellationToken ct)
    {
        var stream = new MigrationStream<IAiAgentPlannerFrame>(ctx);
        var refusal = await service.ProposalStartAsync(slug, body, stream, ct);
        await WizardEndpoints.RefuseAsync(ctx, stream, refusal);
    }

    private static async Task ProposalAskAsync(string slug, AiAgentPlannerProposalAskRequest body, AiAgentPlannerService service, HttpContext ctx, CancellationToken ct)
    {
        var stream = new MigrationStream<IAiAgentPlannerFrame>(ctx);
        var refusal = await service.ProposalAskAsync(slug, body, stream, ct);
        await WizardEndpoints.RefuseAsync(ctx, stream, refusal);
    }

    private static async Task AgentStartAsync(string slug, AiAgentPlannerAgentStartRequest body, AiAgentPlannerService service, HttpContext ctx, CancellationToken ct)
    {
        var stream = new MigrationStream<IAiAgentPlannerFrame>(ctx);
        var refusal = await service.AgentStartAsync(slug, body, stream, ct);
        await WizardEndpoints.RefuseAsync(ctx, stream, refusal);
    }

    private static async Task AgentAskAsync(string slug, AiAgentPlannerAgentAskRequest body, AiAgentPlannerService service, HttpContext ctx, CancellationToken ct)
    {
        var stream = new MigrationStream<IAiAgentPlannerFrame>(ctx);
        var refusal = await service.AgentAskAsync(slug, body, stream, ct);
        await WizardEndpoints.RefuseAsync(ctx, stream, refusal);
    }

    private static IResult Stop(string slug, AiAgentPlannerStopRequest body, AiAgentPlannerService service) =>
        service.Stop(new MigrationStopRequest(slug, body.Agent, body.Name)) is { } refusal ? WizardEndpoints.Refused(refusal) : Results.NoContent();

    private static async Task<IResult> PlanGetAsync(string slug, AiAgentPlannerService service, CancellationToken ct)
    {
        var (plan, refusal) = await service.PlanGetAsync(slug, ct);
        return refusal is null ? Results.Ok(plan) : WizardEndpoints.Refused(refusal);
    }

    private static async Task<IResult> PlanSaveAsync(string slug, AiAgentPlannerPlanSaveRequest body, AiAgentPlannerService service, CancellationToken ct)
    {
        var (outcome, refusal) = await service.PlanSaveAsync(slug, body, ct);
        if (refusal is not null)
            return WizardEndpoints.Refused(refusal);

        return Results.Json(outcome, statusCode: outcome!.Issues is { Length: > 0 }
            ? StatusCodes.Status422UnprocessableEntity
            : StatusCodes.Status200OK);
    }

    private static async Task<IResult> PlanDiscardAsync(string slug, AiAgentPlannerService service, CancellationToken ct)
    {
        await service.PlanDiscardAsync(slug, ct);
        return Results.NoContent();
    }
}
