using System.Text;
using System.Text.Json;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Raven.Client.ServerWide;
using Raven.Quill.AiHelper.Migration;
using Raven.Quill.AiHelper.Planning;
using Raven.Quill.Contracts;
using Raven.Quill.Endpoints.Helpers;
using Raven.Quill.Logging;
using Raven.Quill.Raven;
using Raven.Quill.Wizard;
using Sparrow.Json;

namespace Raven.Quill.AiHelper.AiAgentPlanner;

public sealed class AiAgentPlannerService(
    HttpClient httpClient,
    IDocumentStore store,
    IAiHelperClient aiClient,
    [FromKeyedServices(AiAgentPlannerService.TurnsKey)] MigrationTurns turns,
    QuillLogger<AiAgentPlannerService> logger) : PlannerServiceBase(httpClient, aiClient, turns, logger.RavenLogger)
{
    public const string TurnsKey = "ai-agent-planner";

    private static readonly Refusal NoPlanYet = new("no plan yet; call proposal/start first");

    protected override string TooLargeMessage => "The CDC configuration of the app is too large for the AI service.";

    public async Task<Refusal?> ProposalStartAsync(string slug, AiAgentPlannerProposalStartRequest request, MigrationStream<IAiAgentPlannerFrame> browserStream, CancellationToken token)
    {
        var (context, refusal) = await LoadContextAsync(slug, token);
        if (refusal is not null)
            return refusal;

        string contextJson;
        using (var json = JsonOperationContext.ShortTermSingleUse())
            contextJson = store.Conventions.Serialization.DefaultConverter.ToBlittable(context, json).ToString();

        var plannerRequest = new PlannerStartRequest
        {
            Slug = slug,
            ContextGzip = Gzip(Encoding.UTF8.GetBytes(contextJson)),
            Prompt = request.Prompt
        };
        var turn = new TurnParameters
        {
            Path = "/assistant/ai-agent-planner/proposal/start",
            Slug = slug,
            Key = MigrationTurns.GetKey(PlannerAgent.Proposal, null),
            IsOpening = true,
            PlannerRequest = JsonSerializer.Serialize(plannerRequest, ApiJson)
        };

        return await TurnAsync(turn, browserStream, token);
    }

    public async Task<Refusal?> ProposalAskAsync(string slug, AiAgentPlannerProposalAskRequest request, MigrationStream<IAiAgentPlannerFrame> browserStream, CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(request.Prompt))
            return new Refusal("prompt is required");

        var (planId, refusal) = await LoadPlanIdAsync(slug, token);
        if (refusal is not null)
            return refusal;

        var turn = new TurnParameters
        {
            Path = "/assistant/ai-agent-planner/proposal/ask",
            Slug = slug,
            Key = MigrationTurns.GetKey(PlannerAgent.Proposal, null),
            PlannerRequest = JsonSerializer.Serialize(new PlannerAskRequest { PlanId = planId, Prompt = request.Prompt }, ApiJson)
        };

        return await TurnAsync(turn, browserStream, token);
    }

    public async Task<Refusal?> AgentStartAsync(string slug, AiAgentPlannerAgentStartRequest request, MigrationStream<IAiAgentPlannerFrame> browserStream, CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(request.Agent))
            return new Refusal("agent is required");

        var app = await AppLookup.LoadAppAsync(store, slug, token);
        if (app is null)
            return NoApp(slug);
        if (app.AiAgentPlanId is null)
            return NoPlanYet;

        var applied = app.AiAgentAppliedVersions ?? [];
        if (applied.ContainsKey(request.Agent) == false)
        {
            foreach (var agent in (await store.AI.ForDatabase(app.Database).GetAgentsAsync(token)).AiAgents ?? [])
            {
                if (string.Equals(agent.Name, request.Agent, StringComparison.OrdinalIgnoreCase))
                    return new Refusal($"the app already has an agent named '{agent.Name}'");
            }
        }

        var turn = new TurnParameters
        {
            Path = "/assistant/ai-agent-planner/agent/start",
            Slug = slug,
            Key = MigrationTurns.GetKey(PlannerAgent.Agent, request.Agent),
            PlannerRequest = JsonSerializer.Serialize(new PlannerAgentStartRequest { PlanId = app.AiAgentPlanId, Name = request.Agent, Scenario = request.Scenario }, ApiJson)
        };

        return await TurnAsync(turn, browserStream, token);
    }

    public async Task<Refusal?> AgentAskAsync(string slug, AiAgentPlannerAgentAskRequest request, MigrationStream<IAiAgentPlannerFrame> browserStream, CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(request.Agent))
            return new Refusal("agent is required");
        if (string.IsNullOrWhiteSpace(request.Prompt))
            return new Refusal("prompt is required");

        var (planId, refusal) = await LoadPlanIdAsync(slug, token);
        if (refusal is not null)
            return refusal;

        var turn = new TurnParameters
        {
            Path = "/assistant/ai-agent-planner/agent/ask",
            Slug = slug,
            Key = MigrationTurns.GetKey(PlannerAgent.Agent, request.Agent),
            PlannerRequest = JsonSerializer.Serialize(new PlannerAskRequest { PlanId = planId, Agent = request.Agent, Prompt = request.Prompt }, ApiJson)
        };

        return await TurnAsync(turn, browserStream, token);
    }

    public async Task<(AiAgentPlannerState? State, Refusal? Refusal)> StateAsync(string slug, CancellationToken token)
    {
        var app = await AppLookup.LoadAppAsync(store, slug, token);
        if (app is null)
            return (null, NoApp(slug));

        return (new AiAgentPlannerState(app.AiAgentPlanId is not null, app.AiAgentAppliedVersions), null);
    }

    public async Task<(AiAgentPlanGetResponse? Response, Refusal? Refusal)> PlanGetAsync(string slug, CancellationToken token)
    {
        var (planId, refusal) = await LoadPlanIdAsync(slug, token);
        if (refusal is not null)
            return (null, refusal);

        return await ReadPlanAsync(planId!, token);
    }

    public async Task<(AiAgentPlannerApplyResponse? Response, Refusal? Refusal)> ApplyAsync(string slug, AiAgentPlannerApplyRequest request, HttpContext ctx, CancellationToken token)
    {
        using var save = Turns.TryBeginSave(slug);
        if (save.Refusal is not null)
            return (null, save.Refusal);

        var app = await AppLookup.LoadAppAsync(store, slug, token);
        if (app is null)
            return (null, NoApp(slug));
        if (app.AiAgentPlanId is null)
            return (null, NoPlanYet);

        var (plan, refusal) = await ReadPlanAsync(app.AiAgentPlanId, token);
        if (refusal is not null)
            return (null, refusal);

        var existing = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var agent in (await store.AI.ForDatabase(app.Database).GetAgentsAsync(token)).AiAgents ?? [])
            existing.Add(agent.Name);

        var applied = app.AiAgentAppliedVersions ?? [];
        var descriptions = app.AiAgentDescriptions ?? [];
        var agents = new List<AiAgentPlannerAppliedAgent>();
        try
        {
            foreach (var (name, entry) in plan!.Plan.Entries)
            {
                token.ThrowIfCancellationRequested();

                var config = entry.Config;
                if (string.IsNullOrWhiteSpace(config?.SystemPrompt))
                {
                    agents.Add(new AiAgentPlannerAppliedAgent(name, AiAgentApplyStatus.Skipped));
                    continue;
                }

                if (applied.ContainsKey(config.Name) == false && existing.Contains(config.Name))
                {
                    agents.Add(new AiAgentPlannerAppliedAgent(name, AiAgentApplyStatus.Failed, Error: $"the app already has an agent named '{config.Name}'"));
                    continue;
                }

                if (string.IsNullOrWhiteSpace(config.ConnectionStringName))
                    config.ConnectionStringName = request.ConnectionStringName;

                var bindings = request.ActionBindings?.GetValueOrDefault(name);
                var (agentId, error) = await AiAgentRegistrar.ProvisionAsync(store, app, new EditAgentRequest(config, bindings), logger, ctx, CancellationToken.None);
                if (error is not null)
                {
                    agents.Add(new AiAgentPlannerAppliedAgent(name, AiAgentApplyStatus.Failed, Error: error.Error, Errors: error.Errors));
                    continue;
                }

                applied[config.Name] = entry.Version;
                descriptions[config.Name] = entry.Scenario?.Description ?? string.Empty;
                agents.Add(new AiAgentPlannerAppliedAgent(name, AiAgentApplyStatus.Saved, agentId));
            }
        }
        finally
        {
            using var session = store.OpenAsyncSession();
            session.Advanced.Patch<App, Dictionary<string, int>?>(AppLookup.DocumentIdFor(slug), saved => saved.AiAgentAppliedVersions, applied);
            session.Advanced.Patch<App, Dictionary<string, string>?>(AppLookup.DocumentIdFor(slug), saved => saved.AiAgentDescriptions, descriptions);
            await session.SaveChangesAsync();
        }

        return (new AiAgentPlannerApplyResponse(agents), null);
    }

    public async Task<(AiAgentPlanSaveOutcome? Outcome, Refusal? Refusal)> PlanSaveAsync(string slug, AiAgentPlannerPlanSaveRequest request, CancellationToken token)
    {
        if (request.Changes is not { Length: > 0 })
            return (null, new Refusal("changes are required"));

        using var save = Turns.TryBeginSave(slug);
        if (save.Refusal is not null)
            return (null, save.Refusal);

        var (planId, refusal) = await LoadPlanIdAsync(slug, token);
        if (refusal is not null)
            return (null, refusal);

        var plannerRequest = JsonSerializer.Serialize(new PlannerPlanRequest { PlanId = planId, Changes = request.Changes }, ApiJson);
        return await ReadAsync<AiAgentPlanSaveOutcome>("/assistant/ai-agent-planner/plan/save", plannerRequest, token);
    }

    public async Task PlanDiscardAsync(string slug, CancellationToken token)
    {
        Turns.StopAll(slug);

        using var session = store.OpenAsyncSession();
        AppLookup.ForgetAiAgentPlan(session, slug);
        await session.SaveChangesAsync(token);
    }

    public async Task<(List<AiAgentPlannerCollection>? Collections, Refusal? Refusal)> CollectionsAsync(string slug, CancellationToken token)
    {
        var (context, refusal) = await LoadContextAsync(slug, token);
        return (context?.Collections, refusal);
    }

    protected override async Task StorePlanAsync(TurnParameters turn, string planId)
    {
        using var session = store.OpenAsyncSession();
        session.Advanced.Patch<App, string?>(AppLookup.DocumentIdFor(turn.Slug), app => app.AiAgentPlanId, planId);
        session.Advanced.Patch<App, Dictionary<string, int>?>(AppLookup.DocumentIdFor(turn.Slug), app => app.AiAgentAppliedVersions, null);
        await session.SaveChangesAsync();
    }

    private async Task<(PlannerContext? Context, Refusal? Refusal)> LoadContextAsync(string slug, CancellationToken token)
    {
        var app = await AppLookup.LoadAppAsync(store, slug, token);
        if (app is null)
            return (null, NoApp(slug));

        var cdc = await AppLookup.LoadCdcTaskAsync(store, app, token);
        if (cdc is null)
            return (null, new Refusal($"no cdc task for '{slug}' found"));

        var maintenance = store.Maintenance.ForDatabase(app.Database);
        var connectionStrings = await maintenance.SendAsync(new GetConnectionStringsOperation(cdc.ConnectionStringName, ConnectionStringType.Sql), token);
        var source = connectionStrings.SqlConnectionStrings[cdc.ConnectionStringName];

        var defaultSchema = CdcSinkDefaultSchema.Resolve(source.FactoryName, source.ConnectionString);
        var statistics = await maintenance.SendAsync(new GetCollectionStatisticsOperation(), token);
        var (loadState, _) = await AppLookup.LoadCdcStateAsync(store, app.Database, app.CdcTaskName, token);

        var collections = new List<AiAgentPlannerCollection>();
        foreach (var table in cdc.Configuration.Tables)
        {
            if (table.Disabled)
                continue;

            statistics.Collections.TryGetValue(table.CollectionName, out var documents);

            var schema = string.IsNullOrEmpty(table.SourceTableSchema) ? defaultSchema : table.SourceTableSchema;
            var initialLoadCompleted = loadState is not null &&
                                       loadState.Tables.TryGetValue($"{schema}.{table.SourceTableName}", out var tableState) &&
                                       tableState.InitialLoadCompleted;

            collections.Add(new AiAgentPlannerCollection(table.CollectionName, documents, initialLoadCompleted));
        }

        var descriptions = app.AiAgentDescriptions ?? [];
        var existingAgents = new Dictionary<string, string>();
        foreach (var agent in (await store.AI.ForDatabase(app.Database).GetAgentsAsync(token)).AiAgents ?? [])
            existingAgents[agent.Name] = descriptions.GetValueOrDefault(agent.Name) ?? string.Empty;

        return (new PlannerContext { CdcConfig = cdc.Configuration, Collections = collections, ExistingAgents = existingAgents }, null);
    }

    private async Task<(string? PlanId, Refusal? Refusal)> LoadPlanIdAsync(string slug, CancellationToken token)
    {
        var app = await AppLookup.LoadAppAsync(store, slug, token);
        if (app is null)
            return (null, NoApp(slug));

        return app.AiAgentPlanId is null ? (null, NoPlanYet) : (app.AiAgentPlanId, null);
    }

    private async Task<(AiAgentPlanGetResponse? Plan, Refusal? Refusal)> ReadPlanAsync(string planId, CancellationToken token)
    {
        var plannerRequest = JsonSerializer.Serialize(new PlannerPlanRequest { PlanId = planId }, ApiJson);
        var (plan, refusal) = await ReadAsync<AiAgentPlanGetResponse>("/assistant/ai-agent-planner/plan/get", plannerRequest, token);
        if (refusal is null && plan!.Plan is null)
            return (null, UnreadableAnswer);

        return (plan, refusal);
    }

    private static Refusal NoApp(string slug) => new($"no app with slug '{slug}'", IsNotFound: true);

    private sealed class PlannerContext
    {
        public required CdcSinkConfiguration CdcConfig { get; init; }

        public required List<AiAgentPlannerCollection> Collections { get; init; }

        public required Dictionary<string, string> ExistingAgents { get; init; }
    }

    private sealed class PlannerStartRequest
    {
        public string? Slug { get; init; }

        public byte[]? ContextGzip { get; init; }

        public string? Prompt { get; init; }
    }

    private sealed class PlannerAskRequest
    {
        public string? PlanId { get; init; }

        public string? Agent { get; init; }

        public string? Prompt { get; init; }
    }

    private sealed class PlannerPlanRequest
    {
        public string? PlanId { get; init; }

        public AiAgentPlanChange[]? Changes { get; init; }
    }

    private sealed class PlannerAgentStartRequest
    {
        public string? PlanId { get; init; }

        public string? Name { get; init; }

        public ProposedScenario? Scenario { get; init; }
    }
}
