import { delay, http, HttpResponse } from "msw";
import type {
    AiAgentConfiguration,
    AiAgentParameter,
    AiAgentPlanDocument,
    AiAgentPlanEntry,
    AiAgentPlanGetResponse,
    AiAgentPlanIssue,
    AiAgentPlannerAppliedAgent,
    AiAgentPlannerCollection,
    AiAgentPlannerFrame,
    AiAgentToolQuery,
    ProposedScenario,
} from "@/api/generated/server-api";
import { sampleAgents } from "@/mocks/agents-mocks";
import { apiHttp } from "@/mocks/api-http";

/**
 * An in-memory AI Agent planner, so a story can run the whole flow: the turns change the plan that GET plan
 * reads, Stop ends a running turn, and Save agents saves what the plan holds. Stories reset it before they run.
 */
export type AgentPlannerMockOptions = {
    collections?: AiAgentPlannerCollection[];
    scenarios?: ProposedScenario[] | null;
    entries?: Record<string, AiAgentPlanEntry>;
    /** Save agents fails these agents, as when RavenDB refuses them. */
    failingAgents?: string[];
    frameDelayMs?: number;
    /** Keeps every turn at work after its frames, until it is stopped. */
    isEndless?: boolean;
};

type MockState = Required<Omit<AgentPlannerMockOptions, "scenarios">> & {
    scenarios: ProposedScenario[] | null;
    hasPlan: boolean;
    appliedVersions: Record<string, number>;
    stopped: Set<string>;
};

type TurnStep = () => AiAgentPlannerFrame | null;

/** The agents the default agents mock lists for the app; the planner knows them and refuses to build one again. */
const APP_AGENT_NAMES = sampleAgents.map((agent) => agent.name);

const PROPOSAL_TURN = "Proposal";
const PLAN_ID = "AiAgentPlans/demo";
const CONVERSATION_ID = "conversations/demo";

export const sampleAgentPlannerCollections: AiAgentPlannerCollection[] = [
    { name: "Categories", documents: 8, initialLoadCompleted: true },
    { name: "Customers", documents: 91, initialLoadCompleted: true },
    { name: "Employees", documents: 9, initialLoadCompleted: true },
    { name: "Orders", documents: 830, initialLoadCompleted: true },
    { name: "Products", documents: 77, initialLoadCompleted: true },
    { name: "Suppliers", documents: 29, initialLoadCompleted: true },
];

export const sampleAgentScenarios: ProposedScenario[] = [
    {
        title: "Order status and history",
        description: "Answers a customer's questions about their own orders.",
        usedBy: "Customers of the shop",
        exampleQuestions: ["Where is my order?", "What did I order last month?"],
        collections: ["Orders", "Products", "Customers"],
        actsAs: "Customers",
        dataReach:
            "A customer sees only their own orders and the product catalog. Never show cost prices or other customers.",
    },
    {
        title: "Product questions",
        description: "Helps visitors find products in the catalog.",
        usedBy: "Visitors of the shop",
        exampleQuestions: [
            "Do you have running shoes in size 42?",
            "Which products are on sale?",
            "What is the difference between these two jackets?",
            "Which colors does this backpack come in?",
        ],
        collections: ["Products", "Categories"],
        actsAs: null,
        dataReach: "The product catalog: names, categories, prices and stock. Never show cost prices or suppliers.",
    },
    {
        title: "My sales this week",
        description: "Gives a sales employee the numbers of their own week.",
        usedBy: "Sales employees",
        exampleQuestions: ["How much did I sell this week?"],
        collections: ["Orders", "Employees"],
        actsAs: "Employees",
        dataReach:
            "An employee sees only the orders they handled. Never show other employees' sales or customers' contact details.",
    },
];

const EXTRA_SCENARIO: ProposedScenario = {
    title: "Supplier questions",
    description: "Answers a supplier's questions about the products they deliver.",
    usedBy: "Suppliers of the shop",
    exampleQuestions: ["Which of my products are low on stock?"],
    collections: ["Products", "Suppliers"],
    actsAs: "Suppliers",
    dataReach: "A supplier sees only their own products and their stock. Never show prices to customers.",
};

const state: MockState = createState();

/** A reset stops every turn that started before it, as discarding the plan does on the server. */
let planGeneration = 0;

function createState(options: AgentPlannerMockOptions = {}): MockState {
    const entries = options.entries ?? {};

    return {
        collections: options.collections ?? sampleAgentPlannerCollections,
        scenarios: options.scenarios ?? null,
        entries,
        failingAgents: options.failingAgents ?? [],
        frameDelayMs: options.frameDelayMs ?? 250,
        isEndless: options.isEndless ?? false,
        hasPlan: options.scenarios != null || Object.keys(entries).length > 0,
        appliedVersions: {},
        stopped: new Set(),
    };
}

/** Starts the planner over, as an app it has never seen or as the options describe. */
export function resetAgentPlannerMock(options?: AgentPlannerMockOptions) {
    planGeneration += 1;
    Object.assign(state, createState(options));
}

/** The plan as GET plan answers it. */
export function getAgentPlannerMockPlan(): AiAgentPlanGetResponse {
    return {
        plan: toPlanDocument(),
        proposal: state.scenarios ? { scenarios: state.scenarios } : null,
    };
}

export const aiAgentPlannerMocks = {
    state: () =>
        apiHttp.get("/api/apps/{slug}/ai-agent-planner", ({ response }) =>
            response(200).json({ hasPlan: state.hasPlan, appliedVersions: state.appliedVersions }),
        ),
    collections: () =>
        apiHttp.get("/api/apps/{slug}/ai-agent-planner/collections", ({ response }) =>
            response(200).json(state.collections),
        ),
    planGet: () =>
        apiHttp.get("/api/apps/{slug}/ai-agent-planner/plan", ({ response }) => {
            if (!state.hasPlan) {
                return response(400).json({ error: "No plan yet. Start a proposal first.", errors: null, code: null });
            }

            return response(200).json(getAgentPlannerMockPlan());
        }),
    planSave: () =>
        apiHttp.post("/api/apps/{slug}/ai-agent-planner/plan/save", async ({ request, response }) => {
            const { changes } = await request.json();
            const issues = changes.flatMap((change, index) => findQueryIssues(change.config, index));

            if (issues.length > 0) {
                return response(422).json({ issues });
            }

            for (const change of changes) {
                const entry = state.entries[change.agent];

                if (change.kind === "Delete") {
                    delete state.entries[change.agent];
                } else if (entry && change.config) {
                    state.entries[change.agent] = {
                        ...entry,
                        config: change.config,
                        version: (entry.version ?? 1) + 1,
                    };
                }
            }

            return response(200).json({ issues: [] });
        }),
    planDiscard: () =>
        apiHttp.post("/api/apps/{slug}/ai-agent-planner/plan/discard", ({ response }) => {
            resetAgentPlannerMock({
                collections: state.collections,
                failingAgents: state.failingAgents,
                frameDelayMs: state.frameDelayMs,
                isEndless: state.isEndless,
            });

            return response(204).empty();
        }),
    stop: () =>
        apiHttp.post("/api/apps/{slug}/ai-agent-planner/stop", async ({ request, response }) => {
            const { agent, name } = await request.json();
            state.stopped.add(agent === "Agent" ? toAgentTurn(name ?? "") : PROPOSAL_TURN);

            return response(204).empty();
        }),
    apply: () =>
        apiHttp.post("/api/apps/{slug}/ai-agent-planner/apply", ({ response }) =>
            response(200).json({
                agents: Object.entries(state.entries).map(([name, entry]) => applyAgent(name, entry)),
            }),
        ),
    proposalStart: () =>
        http.post("/api/apps/:slug/ai-agent-planner/proposal/start", () =>
            streamTurn(PROPOSAL_TURN, [
                () => ({
                    type: "note",
                    text: `The app already has these agents: ${APP_AGENT_NAMES.join(", ")}. Proposing scenarios that differ from them.`,
                }),
                () => ({
                    type: "note",
                    text: "Customers and Employees own the orders; the catalog belongs to nobody.",
                }),
                () => {
                    state.hasPlan = true;
                    state.scenarios = sampleAgentScenarios;

                    return { type: "scenarios", proposal: { scenarios: state.scenarios } };
                },
                () => ({
                    type: "reply",
                    reply: `I read the shape of your ${state.collections.length} collections and suggest 3 scenarios. The ones for your customers come first.`,
                }),
            ]),
        ),
    proposalAsk: () =>
        http.post("/api/apps/:slug/ai-agent-planner/proposal/ask", () =>
            streamTurn(PROPOSAL_TURN, [
                () => {
                    state.scenarios = [...(state.scenarios ?? []), EXTRA_SCENARIO];

                    return { type: "scenarios", proposal: { scenarios: state.scenarios } };
                },
                () => ({ type: "reply", reply: `Here is a scenario for your suppliers: ${EXTRA_SCENARIO.title}.` }),
            ]),
        ),
    agentStart: () =>
        http.post("/api/apps/:slug/ai-agent-planner/agent/start", async ({ request }) => {
            const { agent, scenario } = (await request.json()) as { agent: string; scenario: ProposedScenario };
            const appAgent = APP_AGENT_NAMES.find((name) => name.toLowerCase() === agent.toLowerCase());

            if (appAgent && !(appAgent in state.appliedVersions)) {
                return HttpResponse.json(
                    { error: `the app already has an agent named '${appAgent}'`, errors: null, code: null },
                    { status: 400 },
                );
            }

            return streamTurn(toAgentTurn(agent), buildAgentSteps(agent, scenario));
        }),
    agentAsk: () =>
        http.post("/api/apps/:slug/ai-agent-planner/agent/ask", async ({ request }) => {
            const { agent, prompt } = (await request.json()) as { agent: string; prompt: string };

            return streamTurn(toAgentTurn(agent), askAgentSteps(agent, prompt));
        }),
};

export const defaultAiAgentPlannerMocks = [
    aiAgentPlannerMocks.state(),
    aiAgentPlannerMocks.collections(),
    aiAgentPlannerMocks.planGet(),
    aiAgentPlannerMocks.planSave(),
    aiAgentPlannerMocks.planDiscard(),
    aiAgentPlannerMocks.stop(),
    aiAgentPlannerMocks.apply(),
    aiAgentPlannerMocks.proposalStart(),
    aiAgentPlannerMocks.proposalAsk(),
    aiAgentPlannerMocks.agentStart(),
    aiAgentPlannerMocks.agentAsk(),
];

/** A plan with the first suggested scenario built, as after its build finished. */
export function builtAgentPlanEntries(): Record<string, AiAgentPlanEntry> {
    const [orders] = sampleAgentScenarios;
    const name = orders.title ?? "";

    return {
        [name]: {
            scenario: orders,
            config: createAgentConfig(name, orders, [
                query("GetMyOrders", "Lists the customer's orders.", `from "Orders" where Company == $customerId`),
                query("ListProducts", "Lists products of the catalog.", `from "Products" select Name, PricePerUnit`),
            ]),
            errors: {},
            version: 3,
        },
    };
}

/** The first suggested scenario built with more than one parameter the model cannot set, such as a tenant and a region. */
export function multiScopeAgentPlanEntries(): Record<string, AiAgentPlanEntry> {
    const [orders] = sampleAgentScenarios;
    const name = orders.title ?? "";
    const config = createAgentConfig(name, orders, [
        query("GetMyProfile", "Reads the customer's profile.", `from "Customers" where id() == $customerId`),
        query(
            "GetMyOrders",
            "Lists the customer's orders in their tenant.",
            `from "Orders" where Company == $customerId and Tenant == $tenantId`,
        ),
        query(
            "TrackShipment",
            "Tracks the customer's shipments from the nearest warehouse.",
            `from "Shipments" where Company == $customerId and Tenant == $tenantId and Region == $regionId and Warehouse == $warehouseId`,
        ),
        query("ListProducts", "Lists products of the catalog.", `from "Products" select Name, PricePerUnit`),
    ]);

    return {
        [name]: {
            scenario: orders,
            config: {
                ...config,
                parameters: [
                    ...(config.parameters ?? []),
                    scopeParameter("tenantId", "The tenant of the shop the conversation is for."),
                    scopeParameter("regionId", "The region the customer orders from."),
                    scopeParameter("warehouseId", "The warehouse that serves the customer's region."),
                ],
            },
            errors: {},
            version: 3,
        },
    };
}

function streamTurn(turn: string, steps: TurnStep[]) {
    state.stopped.delete(turn);
    const generation = planGeneration;

    const encoder = new TextEncoder();
    const send = (controller: ReadableStreamDefaultController<Uint8Array>, frame: AiAgentPlannerFrame) =>
        controller.enqueue(encoder.encode(`${JSON.stringify(frame)}\n`));
    const isStopped = () => state.stopped.has(turn) || generation !== planGeneration;
    const stream = new ReadableStream<Uint8Array>({
        async start(controller) {
            for (const step of steps) {
                await delay(state.frameDelayMs);

                if (isStopped()) {
                    break;
                }

                const frame = step();

                if (frame) {
                    send(controller, frame);
                }
            }

            while (state.isEndless && !isStopped()) {
                await delay(state.frameDelayMs);
            }

            send(
                controller,
                isStopped()
                    ? { type: "error", message: "The turn was stopped.", planId: state.hasPlan ? PLAN_ID : null }
                    : { type: "done", conversationId: CONVERSATION_ID, planId: PLAN_ID },
            );
            controller.close();
        },
    });

    return new HttpResponse(stream, { headers: { "Content-Type": "application/x-ndjson" } });
}

/** The catalog agent's first build ends with a tool RavenDB refuses; asking to fix it gets it accepted. */
function buildAgentSteps(name: string, scenario: ProposedScenario): TurnStep[] {
    const tools = getPlannedTools(scenario);
    const refusedTool = scenario.actsAs ? null : REFUSED_CATALOG_TOOL;

    return [
        () => ({ type: "note", text: "Writing the instructions from your answers." }),
        () => registerAgent(name, scenario, []),
        ...tools.flatMap((tool, index): TurnStep[] => [
            ...(index === 0
                ? [
                      (): AiAgentPlannerFrame => ({
                          type: "transientToolError",
                          agent: name,
                          tool: tool.name ?? "",
                          error: "RQL: Unknown field 'Price'.",
                      }),
                  ]
                : []),
            () => registerAgent(name, scenario, tools.slice(0, index + 1)),
        ]),
        ...(refusedTool
            ? [
                  (): AiAgentPlannerFrame => {
                      const tool = refusedTool.name ?? "";
                      state.entries[name].errors = { [tool]: { tool, error: REFUSED_TOOL_ERROR, query: refusedTool } };

                      return {
                          type: "rejectedTool",
                          agent: name,
                          tool,
                          error: REFUSED_TOOL_ERROR,
                          query: refusedTool,
                      };
                  },
              ]
            : []),
        () => ({
            type: "reply",
            reply: refusedTool
                ? `I built ${name} with ${describeToolCount(tools.length)}. RavenDB refused ${refusedTool.name}; ask me to fix it.`
                : `I built ${name} with ${describeToolCount(tools.length)}. Every tool is limited to the ${scenario.actsAs} the conversation is for.`,
        }),
    ];
}

function askAgentSteps(name: string, prompt: string): TurnStep[] {
    const entry = state.entries[name];

    if (!entry) {
        return [() => ({ type: "error", message: `The plan has no agent named ${name}.`, code: "UnknownAgent" })];
    }

    const scenario = entry.scenario ?? null;
    const current = entry.config?.queries ?? [];

    if (/fix/i.test(prompt) && Object.keys(entry.errors ?? {}).length > 0) {
        return [
            () => ({ type: "note", text: "Rewriting the refused tool with the fields Products has." }),
            () => {
                state.entries[name].errors = {};

                return registerAgent(name, scenario, [...current, FIXED_CATALOG_TOOL]);
            },
            () => ({ type: "reply", reply: `${FIXED_CATALOG_TOOL.name} is registered now.` }),
        ];
    }

    if (/continue/i.test(prompt)) {
        const planned = scenario ? getPlannedTools(scenario) : [];
        const missing = planned.filter((tool) => !current.some((existing) => existing.name === tool.name));

        return [
            ...missing.map(
                (_, index): TurnStep =>
                    () =>
                        registerAgent(name, scenario, [...current, ...missing.slice(0, index + 1)]),
            ),
            () => ({ type: "reply", reply: `The build of ${name} is complete.` }),
        ];
    }

    const extra = query(
        `ExtraTool${current.length + 1}`,
        `Answers: ${prompt}`,
        scenario?.actsAs ? `from "Orders" where Company == $${toScopeParameter(scenario.actsAs)}` : `from "Products"`,
    );

    return [
        () => registerAgent(name, scenario, [...current, extra]),
        () => ({ type: "reply", reply: `I added ${extra.name} for that.` }),
    ];
}

function registerAgent(
    name: string,
    scenario: ProposedScenario | null,
    tools: AiAgentToolQuery[],
): AiAgentPlannerFrame {
    const entry = state.entries[name];
    const version = (entry?.version ?? 0) + 1;
    const config = createAgentConfig(name, scenario, tools);

    state.hasPlan = true;
    state.entries[name] = { scenario, config, errors: entry?.errors ?? {}, version };

    return { type: "agent", agent: name, version, config };
}

function getPlannedTools(scenario: ProposedScenario): AiAgentToolQuery[] {
    switch (scenario.actsAs) {
        case "Customers":
            return [
                query("GetMyOrders", "Lists the customer's orders.", `from "Orders" where Company == $customerId`),
                query("ListProducts", "Lists products of the catalog.", `from "Products" select Name, PricePerUnit`),
            ];
        case "Employees":
            return [
                query(
                    "GetMyOrdersThisWeek",
                    "Lists the orders the employee handled this week.",
                    `from "Orders" where Employee == $employeeId and OrderedAt >= $weekStart`,
                ),
            ];
        case null:
        case undefined:
            return [
                query("ListProducts", "Lists products of the catalog.", `from "Products" select Name, PricePerUnit`),
            ];
        default:
            return [
                query(
                    `GetMy${scenario.actsAs}`,
                    `Loads the ${scenario.actsAs} document.`,
                    `from "${scenario.actsAs}" where id() == $${toScopeParameter(scenario.actsAs)}`,
                ),
            ];
    }
}

const REFUSED_TOOL_ERROR = "RQL: Unknown field 'Discount' in collection 'Products'.";

const REFUSED_CATALOG_TOOL = query(
    "ListProductsOnSale",
    "Lists the products on sale.",
    `from "Products" where Discount > 0`,
);

const FIXED_CATALOG_TOOL = query(
    "ListProductsOnSale",
    "Lists the products on sale.",
    `from "Products" where Discontinued == false order by PricePerUnit`,
);

function createAgentConfig(
    name: string,
    scenario: ProposedScenario | null,
    tools: AiAgentToolQuery[],
): AiAgentConfiguration {
    const scopeParameterName = scenario?.actsAs ? toScopeParameter(scenario.actsAs) : null;

    return {
        identifier: name.toLowerCase().replace(/[^a-z0-9]+/g, "-"),
        name,
        connectionStringName: null,
        systemPrompt: `You are the ${name} agent of the shop. ${scenario?.dataReach ?? ""}`.trim(),
        sampleObject: '{"reply":""}',
        outputSchema: null,
        queries: tools,
        actions: [],
        subAgents: [],
        parameters: scopeParameterName
            ? [
                  scopeParameter(
                      scopeParameterName,
                      `The id of the ${scenario?.actsAs} document the conversation is for.`,
                  ),
              ]
            : [],
        disabled: false,
    };
}

function scopeParameter(name: string, description: string): AiAgentParameter {
    return { name, description, sendToModel: false, policy: "ForbidModelGeneration", type: "String" };
}

function query(name: string, description: string, rql: string): AiAgentToolQuery {
    return {
        name,
        description,
        query: rql,
        parametersSampleObject: "{}",
        parametersSchema: null,
        strict: false,
        options: { allowModelQueries: null, addToInitialContext: null },
    };
}

function toScopeParameter(actsAs: string): string {
    const singular = actsAs.endsWith("s") ? actsAs.slice(0, -1) : actsAs;

    return `${singular.charAt(0).toLowerCase()}${singular.slice(1)}Id`;
}

function describeToolCount(count: number): string {
    return count === 1 ? "1 query tool" : `${count} query tools`;
}

function toAgentTurn(name: string): string {
    return `Agent:${name}`;
}

function toPlanDocument(): AiAgentPlanDocument {
    return { id: PLAN_ID, slug: "demo", entries: state.entries };
}

/** RavenDB refuses a query that does not start with "from", the way a broken query is refused at Save plan. */
function findQueryIssues(config: AiAgentConfiguration | null | undefined, changeIndex: number): AiAgentPlanIssue[] {
    return (config?.queries ?? []).flatMap((tool, queryIndex) =>
        /^\s*from\b/i.test(tool.query ?? "")
            ? []
            : [
                  {
                      message: `${tool.name}: RQL: Expected FROM clause.`,
                      path: `changes[${changeIndex}].config.queries[${queryIndex}].query`,
                  },
              ],
    );
}

function applyAgent(name: string, entry: AiAgentPlanEntry): AiAgentPlannerAppliedAgent {
    const isBuilt = Boolean(entry.config?.systemPrompt) || (entry.config?.queries?.length ?? 0) > 0;

    if (!isBuilt) {
        return { agent: name, status: "Skipped", agentId: null, error: "Nothing was built.", errors: null };
    }

    if (state.failingAgents.includes(name)) {
        return {
            agent: name,
            status: "Failed",
            agentId: null,
            error: "Another agent of this app already has this name.",
            errors: null,
        };
    }

    state.appliedVersions[name] = entry.version ?? 1;

    return {
        agent: name,
        status: "Saved",
        agentId: `agents/${entry.config?.identifier ?? name}`,
        error: null,
        errors: null,
    };
}
