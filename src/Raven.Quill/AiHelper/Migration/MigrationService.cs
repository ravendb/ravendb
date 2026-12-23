using System.Text.Json;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.CdcSink.Schema;
using Raven.Quill.AiHelper.Migration.Planning;
using Raven.Quill.AiHelper.Planning;
using Raven.Quill.Contracts;
using Raven.Quill.Endpoints;
using Raven.Quill.Endpoints.Helpers;
using Raven.Quill.Logging;
using Raven.Quill.Wizard;

namespace Raven.Quill.AiHelper.Migration;

public sealed class MigrationService(
    HttpClient httpClient,
    IDocumentStore store,
    IAiHelperClient aiClient,
    [FromKeyedServices(MigrationService.TurnsKey)] MigrationTurns turns,
    QuillLogger<MigrationService> logger) : PlannerServiceBase(httpClient, aiClient, turns, logger.RavenLogger)
{
    public const string TurnsKey = "cdc-planner";

    public const string DefaultStartPrompt =
        "Look at the set of tables, propose key areas to migrate, the specific collections to create " +
        "(and the tables they include). Explain briefly the reasoning and what sort of agents and " +
        "behaviours this allows.";

    private static readonly Refusal NoPlanYet = new("no plan yet; call /api/setup/migration/proposal/start first");

    protected override string TooLargeMessage => "The selected schema is too large for the AI service. Select fewer tables.";

    public async Task<Refusal?> ProposalStartAsync(MigrationProposalStartRequest request, MigrationStream<IMigrationFrame> browserStream, CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(request.Slug))
            return new Refusal("slug is required");

        var (schema, refusal) = await LoadSchemaAsync(request.Slug, request.SelectedTables, token);
        if (refusal is not null)
            return refusal;

        var prompt = string.IsNullOrWhiteSpace(request.Prompt) ? DefaultStartPrompt : request.Prompt!;
        var schemaGzip = Gzip(JsonSerializer.SerializeToUtf8Bytes(schema!, ApiJson));
        var turn = new OpeningTurn
        {
            Path = "/assistant/migration/proposal/start",
            Slug = request.Slug,
            Key = MigrationTurns.GetKey(PlannerAgent.Proposal, null),
            IsOpening = true,
            SelectedTables = request.SelectedTables,
            PlannerRequest = JsonSerializer.Serialize(new PlannerStartRequest { Slug = request.Slug, SchemaGzip = schemaGzip, Prompt = prompt }, ApiJson)
        };

        return await TurnAsync(turn, browserStream, token);
    }

    public async Task<Refusal?> ProposalAskAsync(MigrationProposalAskRequest request, MigrationStream<IMigrationFrame> browserStream, CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(request.Slug))
            return new Refusal("slug is required");
        if (string.IsNullOrWhiteSpace(request.Prompt))
            return new Refusal("prompt is required");

        var (planId, refusal) = await LoadPlanIdAsync(request.Slug, token);
        if (refusal is not null)
            return refusal;

        var turn = new TurnParameters
        {
            Path = "/assistant/migration/proposal/ask",
            Slug = request.Slug,
            Key = MigrationTurns.GetKey(PlannerAgent.Proposal, null),
            PlannerRequest = JsonSerializer.Serialize(new PlannerAskRequest { PlanId = planId, Prompt = request.Prompt }, ApiJson)
        };

        return await TurnAsync(turn, browserStream, token);
    }

    public async Task<Refusal?> AreaStartAsync(MigrationAreaStartRequest request, MigrationStream<IMigrationFrame> browserStream, CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(request.Slug))
            return new Refusal("slug is required");
        if (string.IsNullOrWhiteSpace(request.Area))
            return new Refusal("area is required");

        var (planId, refusal) = await LoadPlanIdAsync(request.Slug, token);
        if (refusal is not null)
            return refusal;

        var turn = new TurnParameters
        {
            Path = "/assistant/migration/area/start",
            Slug = request.Slug,
            Key = MigrationTurns.GetKey(PlannerAgent.Area, request.Area),
            PlannerRequest = JsonSerializer.Serialize(new PlannerAskRequest { PlanId = planId, Area = request.Area }, ApiJson)
        };

        return await TurnAsync(turn, browserStream, token);
    }

    public async Task<Refusal?> AreaAskAsync(MigrationAreaAskRequest request, MigrationStream<IMigrationFrame> browserStream, CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(request.Slug))
            return new Refusal("slug is required");
        if (string.IsNullOrWhiteSpace(request.Area))
            return new Refusal("area is required");
        if (string.IsNullOrWhiteSpace(request.Prompt))
            return new Refusal("prompt is required");

        var (planId, refusal) = await LoadPlanIdAsync(request.Slug, token);
        if (refusal is not null)
            return refusal;

        var turn = new TurnParameters
        {
            Path = "/assistant/migration/area/ask",
            Slug = request.Slug,
            Key = MigrationTurns.GetKey(PlannerAgent.Area, request.Area),
            PlannerRequest = JsonSerializer.Serialize(new PlannerAskRequest { PlanId = planId, Area = request.Area, Prompt = request.Prompt }, ApiJson)
        };

        return await TurnAsync(turn, browserStream, token);
    }

    public async Task<(MigrationPlanGetResponse? Response, Refusal? Refusal)> PlanGetAsync(MigrationPlanGetRequest request, CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(request.Slug))
            return (null, new Refusal("slug is required"));

        var (planId, refusal) = await LoadPlanIdAsync(request.Slug, token);
        if (refusal is not null)
            return (null, refusal);

        return await ReadPlanAsync(planId!, token);
    }

    public async Task<(MigrationPlanSaveOutcome? Outcome, Refusal? Refusal)> PlanSaveAsync(MigrationPlanSaveRequest request, CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(request.Slug))
            return (null, new Refusal("slug is required"));
        if (request.Changes is not { Length: > 0 })
            return (null, new Refusal("changes are required"));

        using var save = Turns.TryBeginSave(request.Slug);
        if (save.Refusal is not null)
            return (null, save.Refusal);

        var (planId, refusal) = await LoadPlanIdAsync(request.Slug, token);
        if (refusal is not null)
            return (null, refusal);

        var plannerRequest = JsonSerializer.Serialize(new PlannerPlanRequest { PlanId = planId, Changes = request.Changes }, ApiJson);
        return await ReadAsync<MigrationPlanSaveOutcome>("/assistant/migration/plan/save", plannerRequest, token);
    }

    public async Task<Refusal?> PlanDiscardAsync(MigrationPlanDiscardRequest request, CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(request.Slug))
            return new Refusal("slug is required");

        // patches, not a load and save: the wizard writes its other fields while the discard is on its way
        using var session = store.OpenAsyncSession();
        var id = WizardState.DocumentIdFor(request.Slug);
        session.Advanced.Patch<WizardState, string?>(id, state => state.PlanId, null);
        session.Advanced.Patch<WizardState, SelectedSourceTable[]?>(id, state => state.PlanSelectedTables, null);
        session.Advanced.Patch<WizardState, Dictionary<string, int>?>(id, state => state.LastMapPlanVersions, null);
        session.Advanced.Patch<WizardState, Dictionary<string, int>?>(id, state => state.AppliedPlanVersions, null);
        AppLookup.ForgetAiAgentPlan(session, request.Slug);
        await session.SaveChangesAsync(token);

        return null;
    }

    public async Task<(MigrationApplyResponse? Response, Refusal? Refusal)> ApplyAsync(MigrationApplyRequest request, CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(request.Slug))
            return (null, new Refusal("slug is required"));

        using var session = store.OpenAsyncSession();
        var state = await session.LoadAsync<WizardState>(WizardState.DocumentIdFor(request.Slug), token);
        if (state?.PlanId is null)
            return (null, NoPlanYet);
        if (state.LastDiscoveredSchema is null)
            return (null, new Refusal("no discovered schema found; call /api/setup/discover first"));

        var (plan, refusal) = await ReadPlanAsync(state.PlanId, token);
        if (refusal is not null)
            return (null, refusal);

        var registered = plan!.Plan.Entries.Values.Where(entry => entry.Status == PlanEntryStatus.Registered).ToArray();
        if (registered.Length == 0)
            return (null, new Refusal("the plan has no collections yet"));

        var configuration = PlanToCdcConfiguration.Build(registered, state.LastMapConfiguration);

        if (configuration.Validate(out var errors, validateName: false, validateConnection: false) == false)
            return (new MigrationApplyResponse(null, [], errors.ToArray()), null);

        PlanToCdcConfiguration.ValidateJoinColumnsAgainstSchema(configuration, state.LastDiscoveredSchema, errors);
        if (errors.Count > 0)
            return (new MigrationApplyResponse(null, [], errors.ToArray()), null);

        var coverageSchema = state.PlanSelectedTables is { Length: > 0 }
            ? WizardEndpoints.SelectTables(state.LastDiscoveredSchema, state.PlanSelectedTables)
            : state.LastDiscoveredSchema;

        var defaultSchema = CdcSinkDefaultSchema.Resolve(state.Provider!, state.SourceConnectionString!);
        var unmapped = PlanToCdcConfiguration.UnmappedTables(configuration, coverageSchema, defaultSchema);

        state.LastMapConfiguration = configuration;
        state.LastMapAt = DateTime.UtcNow;
        state.LastMapPlanVersions = plan.Plan.Entries
            .Where(pair => pair.Value.Status == PlanEntryStatus.Registered)
            .ToDictionary(pair => pair.Key, pair => pair.Value.Version);
        await session.SaveChangesAsync(token);

        return (new MigrationApplyResponse(configuration, unmapped, []), null);
    }

    protected override async Task StorePlanAsync(TurnParameters turn, string planId)
    {
        using var session = store.OpenAsyncSession();
        var id = WizardState.DocumentIdFor(turn.Slug);
        session.Advanced.Patch<WizardState, string?>(id, state => state.PlanId, planId);
        session.Advanced.Patch<WizardState, SelectedSourceTable[]?>(id, state => state.PlanSelectedTables, ((OpeningTurn)turn).SelectedTables);
        await session.SaveChangesAsync();
    }

    private async Task<(MigrationPlanGetResponse? Plan, Refusal? Refusal)> ReadPlanAsync(string planId, CancellationToken token)
    {
        var plannerRequest = JsonSerializer.Serialize(new PlannerPlanRequest { PlanId = planId }, ApiJson);
        var (plan, refusal) = await ReadAsync<MigrationPlanGetResponse>("/assistant/migration/plan/get", plannerRequest, token);
        if (refusal is null && plan!.Plan is null)
            return (null, UnreadableAnswer);

        return (plan, refusal);
    }

    private async Task<(CdcSinkSourceSchema? Schema, Refusal? Refusal)> LoadSchemaAsync(string slug, SelectedSourceTable[]? selected, CancellationToken token)
    {
        var state = await LoadWizardStateAsync(slug, token);
        if (state?.LastDiscoveredSchema is null)
            return (null, new Refusal("no discovered schema found; call /api/setup/discover first"));

        if (selected is not { Length: > 0 })
            return (state.LastDiscoveredSchema, null);

        var narrowed = WizardEndpoints.SelectTables(state.LastDiscoveredSchema, selected);

        return narrowed.Tables.Count == 0
            ? (null, new Refusal("none of the selected tables are part of the discovered schema"))
            : (narrowed, null);
    }

    private async Task<(string? PlanId, Refusal? Refusal)> LoadPlanIdAsync(string slug, CancellationToken token)
    {
        var state = await LoadWizardStateAsync(slug, token);
        return state?.PlanId is null ? (null, NoPlanYet) : (state.PlanId, null);
    }

    private async Task<WizardState?> LoadWizardStateAsync(string slug, CancellationToken token)
    {
        using var session = store.OpenAsyncSession();
        return await session.LoadAsync<WizardState>(WizardState.DocumentIdFor(slug), token);
    }

    private sealed class OpeningTurn : TurnParameters
    {
        public SelectedSourceTable[]? SelectedTables { get; init; }
    }

    private sealed class PlannerStartRequest
    {
        public string? Slug { get; init; }

        public byte[]? SchemaGzip { get; init; }

        public string? Prompt { get; init; }
    }

    private sealed class PlannerAskRequest
    {
        public string? PlanId { get; init; }

        public string? Area { get; init; }

        public string? Prompt { get; init; }
    }

    private sealed class PlannerPlanRequest
    {
        public string? PlanId { get; init; }

        public MigrationPlanChange[]? Changes { get; init; }
    }
}
