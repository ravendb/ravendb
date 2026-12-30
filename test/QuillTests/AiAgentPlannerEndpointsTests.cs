using System.IO.Compression;
using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using QuillTests.E2E.Fixtures;
using Raven.Client;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Quill.AiHelper;
using Raven.Quill.AiHelper.AiAgentPlanner;
using Raven.Quill.AiHelper.Migration;
using Raven.Quill.Contracts;
using Raven.Quill.Endpoints.Helpers;
using Raven.Quill.Wizard;
using Raven.Server.Documents.AI.AiAssistant.Handlers;
using Tests.Infrastructure;
using Xunit;

namespace QuillTests;

public class AiAgentPlannerEndpointsTests(ITestOutputHelper output) : QuillTestBase(output)
{
    private const string PlanId = "ai-agent-planner/22222222-2222-2222-2222-222222222222";

    private const string CdcPlanId = MigrationSamples.PlanId;

    private static readonly object ClientLoans = new
    {
        title = "Client loans",
        description = "A client asks about their own loans.",
        usedBy = "Clients signed in to our banking app",
        exampleQuestions = new[] { "Which loans do I have?" },
        collections = new[] { "Loans" },
        actsAs = "Clients",
        dataReach = "A client sees only their own loans."
    };

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Proposal_start_streams_the_frames_and_stores_the_plan_id_beside_the_cdc_one()
    {
        const string scenarios =
            """{"type":"scenarios","proposal":{"scenarios":[{"title":"My orders","description":"Orders of one client.","usedBy":"My website clients","exampleQuestions":["Where is my order?"],"collections":["Orders"],"actsAs":"Customers","dataReach":"A customer sees only their own orders."}]}}""";
        var rest = MigrationSamples.Sse(
            new NoteFrame { Text = "reading" },
            new ReplyFrame { Reply = "One scenario." },
            MigrationSamples.Done(PlanId + "/proposal", PlanId));
        var planner = new StubPlannerHandler(HttpStatusCode.OK, $"data: {scenarios}\n\n{rest}", "text/event-stream");
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, "ai-agent-planner/replaced");
        await SetSavedVersionsAsync(host, app.Slug);

        var resp = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/proposal/start"), new { });

        Assert.Equal(HttpStatusCode.OK, resp.StatusCode);
        Assert.Equal("application/x-ndjson", resp.Content.Headers.ContentType?.MediaType);

        var frames = await ReadFramesAsync(resp);
        Assert.Equal(["scenarios", "note", "reply", "done"], frames.Select(f => (string?)f["type"]));
        Assert.Equal(JsonNode.Parse(scenarios)!.ToJsonString(), frames[0].ToJsonString());
        Assert.Equal(PlanId, (string?)frames[3]["planId"]);

        Assert.Equal(MigrationSamples.ServerPath(nameof(AiAssistantHandler.AiAgentPlannerProposalStart)), planner.LastPath);
        var sent = JsonNode.Parse(planner.LastBody)!;
        Assert.Equal(app.Slug, (string?)sent["Slug"]);
        Assert.Null(sent["Prompt"]);
        Assert.Null(sent["PlanId"]);

        var stored = await AppLookup.LoadAppAsync(host.Config, app.Slug, CancellationToken.None);
        Assert.Equal(PlanId, stored!.AiAgentPlanId);
        Assert.Null(stored.AiAgentAppliedVersions);
        Assert.Equal(CdcPlanId, (await MigrationSamples.LoadStateAsync(host.Config, app.Slug))!.PlanId);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task The_context_carries_the_applied_cdc_configuration_and_each_enabled_collection_with_its_count_and_load_flag()
    {
        var planner = StubPlannerHandler.Replying(MigrationSamples.Done(PlanId + "/proposal", PlanId));
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host, CdcWithDefaultSchemaAndDisabledTable());
        await SeedOrdersAsync(app, documents: 2);

        await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/proposal/start"), new { prompt = "only for my clients" });

        Assert.Equal("only for my clients", (string?)JsonNode.Parse(planner.LastBody)!["Prompt"]);

        var context = JsonNode.Parse(SentContextJson(planner.LastBody))!;
        Assert.Equal(["Orders", "AuditLog"], context["CdcConfig"]!["Tables"]!.AsArray().Select(table => (string?)table!["CollectionName"]));

        var collection = Assert.Single(context["Collections"]!.AsArray())!;
        Assert.Equal("Orders", (string?)collection["Name"]);
        Assert.Equal(2, (long)collection["Documents"]!);
        Assert.True((bool)collection["InitialLoadCompleted"]!);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Proposal_ask_posts_the_plan_id_and_the_prompt_and_keeps_the_stored_plan_id()
    {
        var planner = StubPlannerHandler.Replying(MigrationSamples.Done(PlanId + "/proposal", "ai-agent-planner/other"));
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var resp = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/proposal/ask"), new { prompt = "others" });

        Assert.Equal(HttpStatusCode.OK, resp.StatusCode);
        Assert.Equal(MigrationSamples.ServerPath(nameof(AiAssistantHandler.AiAgentPlannerProposalAsk)), planner.LastPath);
        var sent = JsonNode.Parse(planner.LastBody)!.AsObject();
        Assert.Equal(PlanId, (string?)sent["PlanId"]);
        Assert.Equal("others", (string?)sent["Prompt"]);
        Assert.Null(sent["Agent"]);
        Assert.Equal(PlanId, await LoadPlanIdAsync(host, app.Slug));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Agent_start_relays_the_creators_frames_and_posts_the_plan_id_the_name_and_the_scenario()
    {
        const string agent =
            """{"type":"agent","agent":"Client loans","version":3,"config":{"name":"Client loans","systemPrompt":"You help one client.","sampleObject":"{\"reply\":\"\"}","queries":[{"name":"loansOfClient","description":"The loans of the client.","query":"from Loans where Client = $clientId limit 10","parametersSampleObject":"{}"}],"actions":[],"subAgents":[],"parameters":[{"sendToModel":false,"name":"clientId","description":"The client.","policy":"Default","type":"Default"}],"chatTrimming":{"tokens":{}},"disabled":false}}""";
        const string transient =
            """{"type":"transientToolError","agent":"Client loans","tool":"loanTransactionsOfClient","error":"1:96 Expected end of query but got: order"}""";
        const string rejected =
            """{"type":"rejectedTool","agent":"Client loans","tool":"loanTransactionsOfClient","error":"1:96 Expected end of query but got: order","query":{"name":"loanTransactionsOfClient","query":"from LoanTransactions order"}}""";
        var rest = MigrationSamples.Sse(new ReplyFrame { Reply = "Built." }, MigrationSamples.Done(PlanId + "/agent/Client loans", PlanId));
        var planner = new StubPlannerHandler(HttpStatusCode.OK, $"data: {agent}\n\ndata: {transient}\n\ndata: {rejected}\n\n{rest}", "text/event-stream");
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var resp = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/start"), new { agent = "Client loans", scenario = ClientLoans });

        var frames = await ReadFramesAsync(resp);
        Assert.Equal(["agent", "transientToolError", "rejectedTool", "reply", "done"], frames.Select(f => (string?)f["type"]));
        Assert.Equal(3, (int)frames[0]["version"]!);
        var config = frames[0]["config"]!;
        Assert.Equal("You help one client.", (string?)config["systemPrompt"]);
        Assert.Equal("from Loans where Client = $clientId limit 10", (string?)config["queries"]![0]!["query"]);
        Assert.False((bool)config["parameters"]![0]!["sendToModel"]!);
        Assert.Equal("loanTransactionsOfClient", (string?)frames[1]["tool"]);
        Assert.Equal("from LoanTransactions order", (string?)frames[2]["query"]!["query"]);

        Assert.Equal(MigrationSamples.ServerPath(nameof(AiAssistantHandler.AiAgentPlannerAgentStart)), planner.LastPath);
        var sent = JsonNode.Parse(planner.LastBody)!;
        Assert.Equal(PlanId, (string?)sent["PlanId"]);
        Assert.Equal("Client loans", (string?)sent["Name"]);
        Assert.Equal("Clients", (string?)sent["Scenario"]!["ActsAs"]);
        Assert.Equal("Which loans do I have?", (string?)sent["Scenario"]!["ExampleQuestions"]![0]);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Agent_start_with_the_name_of_an_agent_the_app_already_has_is_400_and_does_not_reach_the_planner()
    {
        var planner = StubPlannerHandler.Replying(MigrationSamples.Done(PlanId + "/agent/Client loans/1", PlanId));
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);
        await app.ProvisionAgentAsync(new AiAgentConfiguration { Name = "Client loans", SystemPrompt = "Made by hand.", ConnectionStringName = host.ConnectionStringName });

        var resp = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/start"), new { agent = "client LOANS", scenario = ClientLoans });

        Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode);
        Assert.Contains("the app already has an agent named 'Client loans'", await resp.Content.ReadAsStringAsync());
        Assert.Null(planner.LastPath);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Agent_start_with_the_name_of_an_agent_this_plan_saved_reaches_the_planner()
    {
        var planner = StubPlannerHandler.Replying(MigrationSamples.Done(PlanId + "/agent/Client loans/1", PlanId));
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);
        await SetSavedVersionsAsync(host, app.Slug);
        await app.ProvisionAgentAsync(new AiAgentConfiguration { Name = "Client loans", SystemPrompt = "Saved by this plan.", ConnectionStringName = host.ConnectionStringName });

        var resp = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/start"), new { agent = "Client loans", scenario = ClientLoans });

        Assert.Equal(["done"], (await ReadFramesAsync(resp)).Select(f => (string?)f["type"]));
        Assert.Equal(MigrationSamples.ServerPath(nameof(AiAssistantHandler.AiAgentPlannerAgentStart)), planner.LastPath);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task An_agent_start_the_api_refuses_reaches_the_browser_as_an_error_frame_with_the_apis_messages()
    {
        const string refusal =
            """{"Issues":[{"Message":"An agent named Client loans is already in this plan.","Path":"name"},{"Message":"Say who uses the agent.","Path":"scenario.usedBy"}]}""";
        await using var host = await NewPlannerHostAsync(new StubPlannerHandler(HttpStatusCode.UnprocessableEntity, refusal));
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var resp = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/start"), new { agent = "Client loans", scenario = ClientLoans });

        var frame = Assert.Single(await ReadFramesAsync(resp));
        Assert.Equal("error", (string?)frame["type"]);
        Assert.Equal("An agent named Client loans is already in this plan. Say who uses the agent.", (string?)frame["message"]);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Agent_ask_posts_the_plan_id_the_agent_and_the_prompt()
    {
        var planner = StubPlannerHandler.Replying(MigrationSamples.Done(PlanId + "/agent/Client loans", PlanId));
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var resp = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/ask"), new { agent = "Client loans", prompt = "add savings" });

        Assert.Equal(HttpStatusCode.OK, resp.StatusCode);
        Assert.Equal(MigrationSamples.ServerPath(nameof(AiAssistantHandler.AiAgentPlannerAgentAsk)), planner.LastPath);
        var sent = JsonNode.Parse(planner.LastBody)!;
        Assert.Equal(PlanId, (string?)sent["PlanId"]);
        Assert.Equal("Client loans", (string?)sent["Agent"]);
        Assert.Equal("add savings", (string?)sent["Prompt"]);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Two_agents_run_at_once_a_second_turn_on_one_is_409_and_stop_ends_only_that_agent()
    {
        var planner = new GatedPlannerHandler(MigrationSamples.Sse(MigrationSamples.Done(PlanId + "/agent/Product guide", PlanId)));
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var loans = host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/start"), new { agent = "Client loans", scenario = ClientLoans });
        var guide = host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/ask"), new { agent = "Product guide", prompt = "more" });
        await planner.WaitForArrivalsAsync(2);

        var again = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/ask"), new { agent = "client loans", prompt = "more" });
        Assert.Equal(HttpStatusCode.Conflict, again.StatusCode);

        var stop = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/stop"), new { agent = "Agent", name = "Client loans" });
        Assert.Equal(HttpStatusCode.NoContent, stop.StatusCode);
        Assert.Equal("The turn was stopped.", (string?)Assert.Single(await ReadFramesAsync(await loans))["message"]);

        planner.Release.SetResult();
        Assert.Equal(["done"], (await ReadFramesAsync(await guide)).Select(f => (string?)f["type"]));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Plan_get_answers_the_apis_plan_in_camel_case()
    {
        const string plan =
            """{"Plan":{"Id":"ai-agent-planner/22222222-2222-2222-2222-222222222222/plan","Slug":"fineract","Entries":{"Client loans":{"Scenario":{"Title":"Client loans","Description":"A client asks about their own loans.","UsedBy":"Clients signed in to our banking app","ExampleQuestions":["Which loans do I have?"],"Collections":["Loans"],"ActsAs":"Clients","DataReach":"A client sees only their own loans."},"Config":{"Identifier":null,"Name":"Client loans","ConnectionStringName":null,"SystemPrompt":"You help one client.","SampleObject":"{\"reply\":\"\"}","OutputSchema":null,"Queries":[{"Name":"loansOfClient","Description":"The loans of the client.","Query":"from Loans where Client = $clientId limit 10","ParametersSampleObject":"{}","ParametersSchema":null,"Options":null}],"Actions":[],"SubAgents":[],"Parameters":[{"SendToModel":false,"Name":"clientId","Description":"The client.","Policy":0,"Type":0}],"ChatTrimming":{"Tokens":{"SummarizationTaskBeginningPrompt":null,"SummarizationTaskEndPrompt":null,"ResultPrefix":null,"MaxTokensBeforeSummarization":null,"MaxTokensAfterSummarization":null},"History":null},"MaxModelIterationsPerCall":null,"Disabled":false},"Errors":{"loanTransactionsOfClient":{"Tool":"loanTransactionsOfClient","Error":"1:96 Expected end of query but got: order","Query":{"Name":"loanTransactionsOfClient","Description":null,"Query":"from LoanTransactions order","ParametersSampleObject":null,"ParametersSchema":null,"Options":null}}},"ConversationId":"ai-agent-planner/22222222-2222-2222-2222-222222222222/agent/Client loans/7","Version":9}}},"Proposal":{"Scenarios":[{"Title":"Client loans","Description":null,"UsedBy":"Clients","ExampleQuestions":[],"Collections":["Loans"],"ActsAs":null,"DataReach":"Own loans."}]}}""";
        var planner = new StubPlannerHandler(HttpStatusCode.OK, plan);
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var resp = await host.Client.GetAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/plan"));

        Assert.Equal(HttpStatusCode.OK, resp.StatusCode);
        var answer = JsonNode.Parse(await resp.Content.ReadAsStringAsync())!;
        Assert.Equal(PlanId + "/plan", (string?)answer["plan"]!["id"]);
        var entry = answer["plan"]!["entries"]!["Client loans"]!;
        Assert.Null(entry["status"]);
        Assert.Equal(9, (int)entry["version"]!);
        Assert.Equal("Clients", (string?)entry["scenario"]!["actsAs"]);
        Assert.Equal("from Loans where Client = $clientId limit 10", (string?)entry["config"]!["queries"]![0]!["query"]);
        Assert.False((bool)entry["config"]!["parameters"]![0]!["sendToModel"]!);
        Assert.Equal("from LoanTransactions order", (string?)entry["errors"]!["loanTransactionsOfClient"]!["query"]!["query"]);
        Assert.Equal("Client loans", (string?)answer["proposal"]!["scenarios"]![0]!["title"]);

        Assert.Equal(MigrationSamples.ServerPath(nameof(AiAssistantHandler.AiAgentPlannerPlanGet)), planner.LastPath);
        Assert.Equal(PlanId, (string?)JsonNode.Parse(planner.LastBody)!["PlanId"]);
    }

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData(HttpStatusCode.OK, """{"Issues":[]}""")]
    [InlineData(HttpStatusCode.UnprocessableEntity, """{"Issues":[{"Message":"RavenDB refused the query of loansOfClient.","Path":"changes[0].config"}]}""")]
    public async Task Plan_save_posts_the_changes_and_answers_the_apis_outcome_with_its_status(HttpStatusCode status, string outcome)
    {
        var planner = new StubPlannerHandler(status, outcome);
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var resp = await SaveAsync(host, app.Slug);

        Assert.Equal(status, resp.StatusCode);
        var issues = JsonNode.Parse(await resp.Content.ReadAsStringAsync())!["issues"]!.AsArray();
        Assert.Equal(status == HttpStatusCode.OK ? 0 : 1, issues.Count);
        if (status != HttpStatusCode.OK)
            Assert.Equal("changes[0].config", (string?)issues[0]!["path"]);

        Assert.Equal(MigrationSamples.ServerPath(nameof(AiAssistantHandler.AiAgentPlannerPlanSave)), planner.LastPath);
        var sent = JsonNode.Parse(planner.LastBody)!;
        Assert.Equal(PlanId, (string?)sent["PlanId"]);
        Assert.Equal("Edit", (string?)sent["Changes"]![0]!["Kind"]);
        Assert.Equal("Client loans", (string?)sent["Changes"]![0]!["Agent"]);
        Assert.Equal("You help one client.", (string?)sent["Changes"]![0]!["Config"]!["SystemPrompt"]);
        Assert.Equal("Delete", (string?)sent["Changes"]![1]!["Kind"]);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Plan_save_is_409_while_a_turn_runs_and_relayed_once_it_is_done()
    {
        var planner = new GatedPlannerHandler("""{"Issues":[]}""");
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var turn = host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/ask"), new { agent = "Product guide", prompt = "more" });
        await planner.WaitForArrivalsAsync(1);

        var during = await SaveAsync(host, app.Slug);

        planner.Release.SetResult();
        await ReadFramesAsync(await turn);
        var after = await SaveAsync(host, app.Slug);

        Assert.Equal(HttpStatusCode.Conflict, during.StatusCode);
        Assert.Equal(HttpStatusCode.OK, after.StatusCode);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Apply_is_409_while_a_turn_runs_and_saves_once_it_is_done()
    {
        var planner = new GatedPlannerHandler("""{"Plan":{"Id":"plan","Slug":"shop","Entries":{}}}""");
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var turn = host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/ask"), new { agent = "Product guide", prompt = "more" });
        await planner.WaitForArrivalsAsync(1);

        var during = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/apply"), new { });

        planner.Release.SetResult();
        await ReadFramesAsync(await turn);
        var after = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/apply"), new { });

        Assert.Equal(HttpStatusCode.Conflict, during.StatusCode);
        Assert.Equal(HttpStatusCode.OK, after.StatusCode);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Apply_saves_the_built_agents_into_the_app_and_remembers_their_versions()
    {
        await using var host = await NewPlannerHostAsync(PlanOf(
            Entry("Client loans", "You help one client.", version: 9, action: "notify"),
            Entry("Not built", "", version: 1)));
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var resp = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/apply"), new
        {
            connectionStringName = host.ConnectionStringName,
            actionBindings = new Dictionary<string, object> { ["Client loans"] = new { notify = new { url = "https://example.com/hook" } } }
        });

        Assert.Equal(HttpStatusCode.OK, resp.StatusCode);
        var agents = JsonNode.Parse(await resp.Content.ReadAsStringAsync())!["agents"]!.AsArray();
        Assert.Equal(["Client loans", "Not built"], agents.Select(agent => (string?)agent!["agent"]));
        Assert.Equal("Saved", (string?)agents[0]!["status"]);
        Assert.Equal("Skipped", (string?)agents[1]!["status"]);

        var saved = Assert.Single(await SavedAgentsAsync(app));
        Assert.Equal((string?)agents[0]!["agentId"], saved.Identifier);
        Assert.Equal("You help one client.", saved.SystemPrompt);
        Assert.Equal(host.ConnectionStringName, saved.ConnectionStringName);
        Assert.Equal("https://example.com/hook", (await app.GetAgentAsync(saved.Identifier)).ActionBindings["notify"].Url);

        var state = await host.Client.GetFromJsonAsync<JsonNode>(QuillRoutes.AiAgentPlanner(app.Slug));
        var applied = state!["appliedVersions"]!.AsObject();
        Assert.Equal(9, (int)applied["Client loans"]!);
        Assert.Single(applied);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_second_apply_saves_the_plans_own_agents_again_and_refuses_a_name_another_agent_of_the_app_has()
    {
        await using var host = await NewPlannerHostAsync(PlanOf(
            Entry("Client loans", "You help one client.", version: 9),
            Entry("Product guide", "From the plan.", version: 3)));
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);
        await app.ProvisionAgentAsync(new AiAgentConfiguration { Name = "Product guide", SystemPrompt = "Made by hand.", ConnectionStringName = host.ConnectionStringName });

        var first = await ApplyAsync(host, app.Slug);
        var second = await ApplyAsync(host, app.Slug);

        Assert.Equal(["Saved", "Failed"], first.Select(agent => (string?)agent!["status"]));
        Assert.Equal("the app already has an agent named 'Product guide'", (string?)first[1]!["error"]);
        Assert.Equal(["Saved", "Failed"], second.Select(agent => (string?)agent!["status"]));

        var saved = await SavedAgentsAsync(app);
        Assert.Equal(2, saved.Count);
        Assert.Equal("Made by hand.", saved.Single(agent => agent.Name == "Product guide").SystemPrompt);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task The_context_of_the_next_proposal_carries_the_agents_of_the_app_with_the_description_each_was_saved_from()
    {
        var planner = PlanOf(Entry("Client loans", "You help one client.", version: 9, description: "A client asks about their own loans."));
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);
        await ApplyAsync(host, app.Slug);
        await app.ProvisionAgentAsync(new AiAgentConfiguration { Name = "Old bot", SystemPrompt = "Made by hand.", ConnectionStringName = host.ConnectionStringName });

        await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/proposal/start"), new { });

        var agents = JsonNode.Parse(SentContextJson(planner.LastBody))!["ExistingAgents"]!.AsObject();
        Assert.Equal(2, agents.Count);
        Assert.Equal("A client asks about their own loans.", (string?)agents["Client loans"]);
        Assert.Equal("", (string?)agents["Old bot"]);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_deleted_agent_loses_the_description_it_was_saved_with()
    {
        await using var host = await NewPlannerHostAsync(PlanOf(Entry("Client loans", "From the plan.", version: 9, description: "A client asks about their own loans.")));
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var saved = Assert.Single(await ApplyAsync(host, app.Slug));
        var descriptions = (await AppLookup.LoadAppAsync(host.Config, app.Slug, CancellationToken.None))!.AiAgentDescriptions!;
        await app.DeleteAgentAsync((string)saved!["agentId"]!);

        Assert.Equal("A client asks about their own loans.", descriptions["Client loans"]);
        Assert.Empty((await AppLookup.LoadAppAsync(host.Config, app.Slug, CancellationToken.None))!.AiAgentDescriptions!);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_deleted_agent_is_no_longer_one_the_plan_saved()
    {
        await using var host = await NewPlannerHostAsync(PlanOf(Entry("Client loans", "From the plan.", version: 9)));
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var saved = Assert.Single(await ApplyAsync(host, app.Slug));
        await app.DeleteAgentAsync((string)saved!["agentId"]!);
        await app.ProvisionAgentAsync(new AiAgentConfiguration { Name = "Client loans", SystemPrompt = "Made by hand.", ConnectionStringName = host.ConnectionStringName });

        var agent = Assert.Single(await ApplyAsync(host, app.Slug));

        Assert.Equal("Failed", (string?)agent!["status"]);
        Assert.Equal("the app already has an agent named 'Client loans'", (string?)agent["error"]);
        Assert.Equal("Made by hand.", Assert.Single(await SavedAgentsAsync(app)).SystemPrompt);
        Assert.Empty((await AppLookup.LoadAppAsync(host.Config, app.Slug, CancellationToken.None))!.AiAgentAppliedVersions!);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task An_agent_the_plan_saved_is_checked_by_the_name_it_is_registered_under()
    {
        await using var host = await NewPlannerHostAsync(PlanOf(Entry("Client loans", "From the plan.", version: 10, configName: "Product guide")));
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);
        await SetSavedVersionsAsync(host, app.Slug);
        await app.ProvisionAgentAsync(new AiAgentConfiguration { Name = "Product guide", SystemPrompt = "Made by hand.", ConnectionStringName = host.ConnectionStringName });

        var agent = Assert.Single(await ApplyAsync(host, app.Slug));

        Assert.Equal("Failed", (string?)agent!["status"]);
        Assert.Equal("the app already has an agent named 'Product guide'", (string?)agent["error"]);
        Assert.Equal("Made by hand.", Assert.Single(await SavedAgentsAsync(app)).SystemPrompt);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task An_agent_that_is_refused_is_failed_with_the_message_and_the_others_are_saved()
    {
        await using var host = await NewPlannerHostAsync(PlanOf(
            Entry("Client loans", "You help one client.", version: 9),
            Entry("Product guide", "From the plan.", version: 3, connectionString: "by-hand")));
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var agents = await ApplyAsync(host, app.Slug);

        Assert.Equal(["Saved", "Failed"], agents.Select(agent => (string?)agent!["status"]));
        Assert.Contains("connection string 'by-hand' not found", (string?)agents[1]!["error"]);
        Assert.Equal("Client loans", Assert.Single(await SavedAgentsAsync(app)).Name);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Collections_lists_each_enabled_collection_with_its_count_and_load_flag()
    {
        var app = await NewAppAsync(cdc: CdcWithDefaultSchemaAndDisabledTable());

        var before = Assert.Single((await Host.Client.GetFromJsonAsync<JsonArray>(QuillRoutes.AiAgentPlanner(app.Slug, "/collections")))!)!;
        Assert.Equal("Orders", (string?)before["name"]);
        Assert.Equal(0, (long)before["documents"]!);
        Assert.False((bool)before["initialLoadCompleted"]!);

        await SeedOrdersAsync(app, documents: 3);

        var after = Assert.Single((await Host.Client.GetFromJsonAsync<JsonArray>(QuillRoutes.AiAgentPlanner(app.Slug, "/collections")))!)!;
        Assert.Equal(3, (long)after["documents"]!);
        Assert.True((bool)after["initialLoadCompleted"]!);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task The_state_says_whether_the_app_has_a_plan()
    {
        var app = await NewAppAsync();

        Assert.False((bool)(await Host.Client.GetFromJsonAsync<JsonNode>(QuillRoutes.AiAgentPlanner(app.Slug)))!["hasPlan"]!);

        await SetPlanIdsAsync(Host, app.Slug, PlanId);

        Assert.True((bool)(await Host.Client.GetFromJsonAsync<JsonNode>(QuillRoutes.AiAgentPlanner(app.Slug)))!["hasPlan"]!);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Calls_for_an_unknown_app_are_404()
    {
        var refused = new[]
        {
            await Host.Client.GetAsync(QuillRoutes.AiAgentPlanner("no-such-app")),
            await Host.Client.GetAsync(QuillRoutes.AiAgentPlanner("no-such-app", "/collections")),
            await Host.Client.GetAsync(QuillRoutes.AiAgentPlanner("no-such-app", "/plan")),
            await Host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner("no-such-app", "/proposal/start"), new { }),
            await Host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner("no-such-app", "/proposal/ask"), new { prompt = "others" }),
            await Host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner("no-such-app", "/apply"), new { })
        };

        Assert.All(refused, resp => Assert.Equal(HttpStatusCode.NotFound, resp.StatusCode));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Calls_before_the_proposal_are_400()
    {
        var app = await NewAppAsync();

        var refused = new[]
        {
            await Host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/proposal/ask"), new { prompt = "others" }),
            await Host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/start"), new { agent = "Client loans", scenario = ClientLoans }),
            await Host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/ask"), new { agent = "Client loans", prompt = "more" }),
            await Host.Client.GetAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/plan")),
            await SaveAsync(Host, app.Slug),
            await Host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/apply"), new { })
        };

        Assert.All(refused, resp => Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode));
        Assert.Contains("no plan yet", await refused[0].Content.ReadAsStringAsync());
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_call_missing_its_agent_name_prompt_or_changes_is_400_and_does_not_reach_the_planner()
    {
        var planner = StubPlannerHandler.Replying(MigrationSamples.Done(PlanId + "/proposal", PlanId));
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var refused = new[]
        {
            await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/proposal/ask"), new { prompt = " " }),
            await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/start"), new { agent = " ", scenario = ClientLoans }),
            await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/ask"), new { agent = " ", prompt = "more" }),
            await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/ask"), new { agent = "Client loans", prompt = " " }),
            await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/stop"), new { agent = "Agent" }),
            await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/plan/save"), new { changes = Array.Empty<object>() })
        };

        Assert.All(refused, resp => Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode));
        Assert.Null(planner.LastPath);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_turn_without_consent_is_401_and_does_not_reach_the_planner()
    {
        var planner = StubPlannerHandler.Replying(MigrationSamples.Done(PlanId + "/proposal", PlanId));
        await using var host = await NewPlannerHostAsync(planner, AiHelperStatus.ConsentRequired);
        var app = await NewAppAsync(host);

        var resp = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/proposal/start"), new { });

        Assert.Equal(HttpStatusCode.Unauthorized, resp.StatusCode);
        Assert.Null(planner.LastPath);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_second_proposal_turn_is_409_while_one_runs_and_the_cdc_planner_of_the_app_is_not_blocked()
    {
        var planner = new GatedPlannerHandler(MigrationSamples.Sse(MigrationSamples.Done(PlanId + "/proposal", PlanId)));
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var running = host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/proposal/ask"), new { prompt = "others" });
        await planner.WaitForArrivalsAsync(1);

        var again = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/proposal/ask"), new { prompt = "more" });
        Assert.Equal(HttpStatusCode.Conflict, again.StatusCode);

        var cdcTurns = host.Services.GetRequiredKeyedService<MigrationTurns>(MigrationService.TurnsKey);
        using (var cdcTurn = cdcTurns.TryBeginTurn(app.Slug, MigrationTurns.GetKey(PlannerAgent.Proposal, null)))
            Assert.Null(cdcTurn.Refusal);
        using (var cdcSave = cdcTurns.TryBeginSave(app.Slug))
            Assert.Null(cdcSave.Refusal);

        planner.Release.SetResult();
        Assert.Equal(["done"], (await ReadFramesAsync(await running)).Select(f => (string?)f["type"]));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Stop_ends_the_running_proposal_turn()
    {
        var planner = new GatedPlannerHandler(MigrationSamples.Sse(MigrationSamples.Done(PlanId + "/proposal", PlanId)));
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);

        var running = host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/proposal/start"), new { });
        await planner.WaitForArrivalsAsync(1);

        var stop = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/stop"), new { agent = "Proposal" });

        Assert.Equal(HttpStatusCode.NoContent, stop.StatusCode);
        var frame = Assert.Single(await ReadFramesAsync(await running));
        Assert.Equal("error", (string?)frame["type"]);
        Assert.Equal("The turn was stopped.", (string?)frame["message"]);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Discard_clears_the_plan_id_and_leaves_the_cdc_plan()
    {
        var app = await NewAppAsync();
        await SetPlanIdsAsync(Host, app.Slug, PlanId);
        await SetSavedVersionsAsync(Host, app.Slug);

        var discard = await Host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/plan/discard"), new { });

        Assert.Equal(HttpStatusCode.NoContent, discard.StatusCode);
        Assert.Null(await LoadPlanIdAsync(Host, app.Slug));
        Assert.Null((await AppLookup.LoadAppAsync(Host.Config, app.Slug, CancellationToken.None))!.AiAgentAppliedVersions);
        Assert.Equal(CdcPlanId, (await MigrationSamples.LoadStateAsync(Host.Config, app.Slug))!.PlanId);

        var ask = await Host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/proposal/ask"), new { prompt = "others" });
        Assert.Equal(HttpStatusCode.BadRequest, ask.StatusCode);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Discard_stops_every_running_turn_of_the_app_and_clears_the_plan_id()
    {
        var planner = new GatedPlannerHandler(MigrationSamples.Sse(MigrationSamples.Done(PlanId + "/proposal", PlanId)));
        await using var host = await NewPlannerHostAsync(planner);
        var app = await NewAppAsync(host);
        await SetPlanIdsAsync(host, app.Slug, PlanId);

        var proposal = host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/proposal/ask"), new { prompt = "others" });
        var loans = host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/ask"), new { agent = "Client loans", prompt = "more" });
        var guide = host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/agent/ask"), new { agent = "Product guide", prompt = "more" });
        await planner.WaitForArrivalsAsync(3);

        var discard = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(app.Slug, "/plan/discard"), new { });

        Assert.Equal(HttpStatusCode.NoContent, discard.StatusCode);
        Assert.Equal("The turn was stopped.", (string?)Assert.Single(await ReadFramesAsync(await proposal))["message"]);
        Assert.Equal("The turn was stopped.", (string?)Assert.Single(await ReadFramesAsync(await loans))["message"]);
        Assert.Equal("The turn was stopped.", (string?)Assert.Single(await ReadFramesAsync(await guide))["message"]);
        Assert.Null(await LoadPlanIdAsync(host, app.Slug));
    }

    private Task<QuillHost> NewPlannerHostAsync(HttpMessageHandler planner, AiHelperStatus consent = AiHelperStatus.Success) =>
        NewHostAsync(configureServices: services =>
        {
            services.AddHttpClient<AiAgentPlannerService>().ConfigurePrimaryHttpMessageHandler(() => planner);
            services.RemoveAll<IAiHelperClient>();
            services.AddSingleton<IAiHelperClient>(new FakeConsentClient(consent));
        });

    private static Task<HttpResponseMessage> SaveAsync(QuillHost host, string slug) =>
        host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(slug, "/plan/save"), new
        {
            changes = new object[]
            {
                new { kind = "Edit", agent = "Client loans", config = new { name = "Client loans", systemPrompt = "You help one client." } },
                new { kind = "Delete", agent = "Old guide" }
            }
        });

    private static async Task<JsonArray> ApplyAsync(QuillHost host, string slug)
    {
        var resp = await host.Client.PostAsJsonAsync(QuillRoutes.AiAgentPlanner(slug, "/apply"), new { connectionStringName = host.ConnectionStringName });
        return JsonNode.Parse(await resp.Content.ReadAsStringAsync())!["agents"]!.AsArray();
    }

    private static async Task<List<AiAgentConfiguration>> SavedAgentsAsync(QuillApp app) =>
        (await app.Store.Maintenance.ForDatabase(app.Slug).SendAsync(new GetAiAgentsOperation())).AiAgents;

    private static StubPlannerHandler PlanOf(params KeyValuePair<string, object>[] entries) =>
        new(HttpStatusCode.OK, JsonSerializer.Serialize(new
        {
            Plan = new { Id = PlanId + "/plan", Slug = "shop", Entries = new Dictionary<string, object>(entries) }
        }));

    private static KeyValuePair<string, object> Entry(
        string name, string instructions, int version, string? connectionString = null, string? action = null, string? configName = null,
        string? description = null) =>
        new(name, new
        {
            Scenario = new { Title = name, Description = description, ExampleQuestions = Array.Empty<string>(), Collections = Array.Empty<string>() },
            Config = new
            {
                Name = configName ?? name,
                SystemPrompt = instructions,
                ConnectionStringName = connectionString,
                Actions = action is null ? [] : new object[] { new { Name = action, Description = "Tells the team.", ParametersSampleObject = "{}" } }
            },
            Errors = new Dictionary<string, object>(),
            Version = version
        });

    private static CdcSinkConfiguration CdcWithDefaultSchemaAndDisabledTable()
    {
        var cdc = AiHelperSamples.BuildCdcConfig();
        cdc.Tables[0].SourceTableSchema = null;
        cdc.Tables.Add(new CdcSinkTableConfig
        {
            CollectionName = "AuditLog",
            SourceTableSchema = "public",
            SourceTableName = "audit_log",
            PrimaryKeyColumns = ["id"],
            Columns = [new CdcColumnMapping { Column = "id", Name = "Id" }],
            Disabled = true
        });
        return cdc;
    }

    private static async Task SetPlanIdsAsync(QuillHost host, string slug, string? aiAgentPlanId)
    {
        using var session = host.Config.OpenAsyncSession();
        (await session.LoadAsync<WizardState>(WizardState.DocumentIdFor(slug))).PlanId = CdcPlanId;
        (await session.LoadAsync<App>(AppLookup.DocumentIdFor(slug))).AiAgentPlanId = aiAgentPlanId;
        await session.SaveChangesAsync();
    }

    private static async Task SetSavedVersionsAsync(QuillHost host, string slug)
    {
        using var session = host.Config.OpenAsyncSession();
        session.Advanced.Patch<App, Dictionary<string, int>?>(AppLookup.DocumentIdFor(slug), saved => saved.AiAgentAppliedVersions, new() { ["Client loans"] = 9 });
        await session.SaveChangesAsync();
    }

    private static async Task<string?> LoadPlanIdAsync(QuillHost host, string slug) =>
        (await AppLookup.LoadAppAsync(host.Config, slug, CancellationToken.None))!.AiAgentPlanId;

    private static async Task SeedOrdersAsync(QuillApp app, int documents)
    {
        var cdcTask = (await AppLookup.LoadAppAsync(app.Host.Config, app.Slug, CancellationToken.None))!.CdcTaskName;

        using var session = app.Store.OpenAsyncSession();
        for (var i = 1; i <= documents; i++)
        {
            var order = new { Number = i };
            await session.StoreAsync(order, $"Orders/{i}");
            session.Advanced.GetMetadataFor(order)[Constants.Documents.Metadata.Collection] = "Orders";
        }

        var loaded = new CdcSinkTaskState { ConfigurationName = cdcTask };
        loaded.Tables["public.orders"] = new CdcSinkTableLoadState { InitialLoadCompleted = true };
        await session.StoreAsync(loaded, CdcSinkTaskState.GetDocumentId(cdcTask));

        await session.SaveChangesAsync();
    }

    private static string SentContextJson(string startRequestBody)
    {
        var compressed = Convert.FromBase64String((string)JsonNode.Parse(startRequestBody)!["ContextGzip"]!);

        using var gzip = new GZipStream(new MemoryStream(compressed), CompressionMode.Decompress);
        using var reader = new StreamReader(gzip, Encoding.UTF8);
        return reader.ReadToEnd();
    }

    private static async Task<List<JsonNode>> ReadFramesAsync(HttpResponseMessage resp)
    {
        var body = await resp.Content.ReadAsStringAsync();

        return body
            .Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Select(line => JsonNode.Parse(line)!)
            .ToList();
    }
}
