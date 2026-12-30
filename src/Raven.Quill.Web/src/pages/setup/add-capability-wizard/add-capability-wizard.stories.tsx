import type { Meta, StoryObj } from "@storybook/react-vite";
import { expect, fireEvent, screen, userEvent, waitFor, within } from "storybook/test";
import { useState } from "react";
import { zodResolver } from "@hookform/resolvers/zod";
import { http, HttpResponse } from "msw";
import { FormProvider, useForm } from "react-hook-form";
import { useParams } from "react-router";
import { useQuery } from "@tanstack/react-query";
import { api } from "@/api/api";
import type { AiAgentConfiguration, AiAgentPlanEntry, SetupTryRequest } from "@/api/generated/server-api";
import { FormWizard } from "@/components/form/wizard/form-wizard";
import { preventEnterKeySubmission } from "@/lib/form-utils";
import {
    builtAgentPlanEntries,
    multiScopeAgentPlanEntries,
    getAgentPlannerMockPlan,
    resetAgentPlannerMock,
    sampleAgentPlannerCollections,
    sampleAgentScenarios,
    type AgentPlannerMockOptions,
} from "@/mocks/ai-agent-planner-mocks";
import { appsMocks, sampleAgentConfiguration } from "@/mocks/apps-mocks";
import { consentHandlers, defaultApiMocks, mockHandlers } from "@/mocks/default-mocks";
import { channelsMocks } from "@/mocks/channels-mocks";
import { AddCapabilityWizard } from "./add-capability-wizard";
import { suggestionToAgentConfiguration } from "./agent-config-form";
import { getCapabilityFlow, useCapabilitySteps } from "./capability-wizard-flow";
import { useCapabilityWizardStore, type AgentMode, type CreatedAgent } from "./capability-wizard-store";
import { createAgentSchema, type AgentFormData, type AgentStepId } from "./capability-wizard-validation";
import { SCENARIO_QUESTION_TITLES } from "./steps/plan/session/scenario-answers";

const meta = {
    title: "Setup/Add Capability Wizard",
    component: AddCapabilityWizard,
    parameters: {
        page: { bare: true },
        // "Add agent" links here with ?capability=agent, which skips the capability step.
        router: {
            initialPath: "/apps/demo/capability/add?capability=agent",
            path: "/apps/:slug/capability/add",
        },
    },
} satisfies Meta<typeof AddCapabilityWizard>;

export default meta;

type Story = StoryObj<typeof meta>;

const ORDERS_SCENARIO = sampleAgentScenarios[0].title ?? "";
const PRODUCTS_SCENARIO = sampleAgentScenarios[1].title ?? "";

const DATA_RULE_QUESTION = SCENARIO_QUESTION_TITLES.dataReach;

const FAST_PLANNER = { frameDelayMs: 40 };

// The wizard continues the plan the app has, so a story that starts in the middle of a plan gives it to the mock.
function seedPlan(options: AgentPlannerMockOptions) {
    resetAgentPlannerMock(options);
}

function findChangeButton(canvas: ReturnType<typeof within>, question: string) {
    return canvas.findByRole("button", { name: "Change", description: question });
}

async function acceptRuleAndBuild(canvas: ReturnType<typeof within>) {
    await userEvent.click(await canvas.findByRole("button", { name: "Accept" }));
    await userEvent.click(canvas.getByRole("button", { name: "Build" }));
}

// The full wizard through the real entry component (form creation, store reset, and the
// provision mutation wired up). Starts on the connection step because of ?capability=agent.
export const Default: Story = {};

// Valid values for every step, so any step renders with realistic data and Next/Back keep
// working against the default MSW mocks.
const SEED: AgentFormData = {
    capability: { type: "agent" },
    connection: { connectionStringName: "openai-chat" },
    review: suggestionToAgentConfiguration(sampleAgentConfiguration),
};

const CREATED_AGENTS: CreatedAgent[] = [
    { agentId: "agents/sales", name: "Sales assistant" },
    { agentId: "agents/order-status-and-history", name: ORDERS_SCENARIO },
];

// Renders the real wizard jumped to a single step.
function CapabilityWizardAtStep({
    initialStep,
    agentMode = "planner",
    createdAgents = [],
}: {
    initialStep: AgentStepId;
    agentMode?: AgentMode;
    /** The channels step is entered directly, without the save that runs first, so its agents are seeded. */
    createdAgents?: CreatedAgent[];
}) {
    useState(() => useCapabilityWizardStore.setState({ agentMode, createdAgents }));

    const form = useForm<AgentFormData>({
        mode: "onChange",
        defaultValues: SEED,
        resolver: zodResolver(createAgentSchema()),
    });

    return (
        <FormProvider {...form}>
            <form className="h-full" onSubmit={(event) => event.preventDefault()} onKeyDown={preventEnterKeySubmission}>
                <CapabilityWizardStepBody initialStep={initialStep} />
            </form>
        </FormProvider>
    );
}

// useCapabilitySteps reads the form via context, so it must run inside the provider above.
function CapabilityWizardStepBody({ initialStep }: { initialStep: AgentStepId }) {
    const { slug = "" } = useParams();
    const steps = useCapabilitySteps();
    const agentMode = useCapabilityWizardStore((state) => state.agentMode);
    const createdAgents = useCapabilityWizardStore((state) => state.createdAgents);

    // Mirror the real component: the optional channels step reads "Skip for now" until a channel
    // is connected. Lets the Channels / ChannelsEmpty stories show each label.
    const channelsQuery = useQuery({
        ...api.queries.channels.list(slug),
        enabled: createdAgents.length > 0,
    });
    const hasChannels = (channelsQuery.data ?? []).some((channel) =>
        createdAgents.some((agent) => agent.agentId === channel.agentId),
    );

    return (
        <FormWizard
            steps={steps}
            flow={getCapabilityFlow(agentMode)}
            initialStep={initialStep}
            cancel={() => {}}
            isSaved={createdAgents.length > 0}
            completion={{ type: "action", label: hasChannels ? "Finish" : "Skip for now", onComplete: () => {} }}
        />
    );
}

export const ChooseCapability: Story = {
    render: () => <CapabilityWizardAtStep initialStep="capability" />,
};

export const ConnectProvider: Story = {
    render: () => <CapabilityWizardAtStep initialStep="connection" />,
};

// No connection strings yet: the step hides the selector and shows only the "Add" button.
export const ConnectProviderEmpty: Story = {
    render: () => <CapabilityWizardAtStep initialStep="connection" />,
    parameters: {
        msw: mockHandlers({ apps: [appsMocks.aiConnectionStringsList([])] }),
    },
};

// The planner has not run for this app yet.
export const PlanStart: Story = {
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
};

// The wizard continues the plan the app has, with its agents and suggestions, instead of starting the planner again.
export const PlanContinues: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ scenarios: sampleAgentScenarios, entries: builtAgentPlanEntries() }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);

        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });
        expect(canvas.getByRole("article", { name: PRODUCTS_SCENARIO })).toBeInTheDocument();
        expect(within(card).getByText("GetMyOrders, ListProducts")).toBeInTheDocument();
        expect(canvas.queryByRole("button", { name: "Start the AI Agent planner" })).not.toBeInTheDocument();
    },
};

// The terms are not accepted yet, so starting the planner asks for them first.
export const PlanConsentRequired: Story = {
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    parameters: { msw: mockHandlers(consentHandlers("ConsentRequired")) },
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);

        const start = await canvas.findByRole("button", { name: "Start the AI Agent planner" });
        expect(start).toBeDisabled();
        expect(canvas.getByRole("button", { name: "configure an agent manually" })).toBeEnabled();
    },
};

// The planner proposed its scenarios; none is built yet.
export const PlanProposed: Story = {
    beforeEach: () => seedPlan({ scenarios: sampleAgentScenarios }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
};

// One agent is built and two suggestions are left.
export const PlanWithAgent: Story = {
    beforeEach: () => seedPlan({ scenarios: sampleAgentScenarios, entries: builtAgentPlanEntries() }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: PRODUCTS_SCENARIO });

        for (const question of sampleAgentScenarios[1].exampleQuestions) {
            expect(within(card).getByText(question)).toBeVisible();
        }

        const agentCard = canvas.getByRole("article", { name: ORDERS_SCENARIO });
        expect(within(agentCard).getByText("GetMyOrders, ListProducts")).toBeVisible();
    },
};

// A suggested scenario opened: its answers are filled in, and Build waits until its data access rule is accepted.
export const PlanScenario: Story = {
    beforeEach: () =>
        seedPlan({
            ...FAST_PLANNER,
            scenarios: [
                {
                    ...sampleAgentScenarios[0],
                    dataReach: "A customer sees only their own `Orders`. Never show cost prices or other customers.",
                },
            ],
        }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));

        const rule = await canvas.findByRole("listitem", { name: DATA_RULE_QUESTION });
        expect(within(rule).getByRole("button", { name: "Accept" })).toBeInTheDocument();
        expect(within(rule).getByText("Orders", { selector: "code" })).toBeInTheDocument();
        expect(canvas.getByRole("button", { name: "Build" })).toHaveAttribute("aria-disabled", "true");
        expect(canvas.getByRole("button", { name: "Build" })).toHaveAccessibleDescription(
            "Accept the data access rule to build.",
        );
    },
};

// Accept turns Build on. The rule needs it again once its text or the person the agent acts as changes, and not when
// another answer does.
export const AcceptDataRule: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ ...FAST_PLANNER, scenarios: sampleAgentScenarios }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });
        const build = () => canvas.getByRole("button", { name: "Build" });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));
        await userEvent.click(await canvas.findByRole("button", { name: "Accept" }));
        const acceptedMark = await canvas.findByRole("img", { name: "Accepted" });
        const { width, height } = acceptedMark.getBoundingClientRect();
        expect(width).toBe(height);
        expect(height).toBe((await findChangeButton(canvas, DATA_RULE_QUESTION)).getBoundingClientRect().height);
        expect(canvas.getByRole("listitem", { name: DATA_RULE_QUESTION })).toHaveFocus();
        expect(build()).not.toHaveAttribute("aria-disabled");

        // Build moves under the pointer once the rule is accepted, so it gets the second click of a double click.
        fireEvent.click(build(), { detail: 2 });

        await userEvent.click(await findChangeButton(canvas, "Who uses the agent?"));
        await userEvent.type(canvas.getByRole("textbox", { name: "Who uses the agent?" }), " and its partners");
        await userEvent.click(canvas.getByRole("button", { name: "Save" }));
        await waitFor(() => expect(canvas.queryByRole("listitem", { current: "step" })).not.toBeInTheDocument());
        expect(canvas.getByRole("img", { name: "Accepted" })).toBeInTheDocument();

        await userEvent.click(await findChangeButton(canvas, "As whom does it act?"));
        await userEvent.click(canvas.getByRole("radio", { name: /^No particular person/ }));
        await userEvent.click(build());
        expect(await canvas.findByRole("button", { name: "Accept" })).toBeInTheDocument();
        expect(canvas.getByRole("listitem", { name: DATA_RULE_QUESTION })).toHaveFocus();
        expect(build()).toHaveAttribute("aria-disabled", "true");

        await userEvent.click(await findChangeButton(canvas, DATA_RULE_QUESTION));
        const rule = canvas.getByRole("textbox", { name: DATA_RULE_QUESTION });
        await userEvent.clear(rule);
        await userEvent.click(canvas.getByRole("button", { name: "Accept" }));
        expect(await canvas.findByText("Answer the question first.")).toBeInTheDocument();
        await userEvent.type(rule, "Everyone sees the product catalog.");
        await userEvent.click(canvas.getByRole("button", { name: "Accept" }));
        expect(await canvas.findByRole("img", { name: "Accepted" })).toBeInTheDocument();
        expect(build()).not.toHaveAttribute("aria-disabled");

        await userEvent.click(canvas.getByRole("button", { name: "Plan" }));
        await userEvent.click(
            within(await canvas.findByRole("article", { name: ORDERS_SCENARIO })).getByRole("button", {
                name: /open/i,
            }),
        );
        expect(await canvas.findByText("Everyone sees the product catalog.")).toBeInTheDocument();
        expect(canvas.getByRole("img", { name: "Accepted" })).toBeInTheDocument();
    },
};

// A rule changed after it was accepted stays as typed when another question opens, and waits for Accept again.
export const ChangedRuleWaitsAgain: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ ...FAST_PLANNER, scenarios: sampleAgentScenarios }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));
        await userEvent.click(await canvas.findByRole("button", { name: "Accept" }));
        await userEvent.click(await findChangeButton(canvas, DATA_RULE_QUESTION));
        await userEvent.type(canvas.getByRole("textbox", { name: DATA_RULE_QUESTION }), " Never show addresses.");
        await userEvent.click(await findChangeButton(canvas, "Agent name"));

        expect(await canvas.findByRole("button", { name: "Accept" })).toBeInTheDocument();
        expect(canvas.getByText(/Never show addresses\.$/)).toBeInTheDocument();
        expect(canvas.getByRole("button", { name: "Build" })).toHaveAttribute("aria-disabled", "true");
    },
};

// Save goes back to the answer it saved, while the rule still waits. Next goes on to the rule.
export const SaveReturnsToAnswer: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ ...FAST_PLANNER, scenarios: sampleAgentScenarios }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));
        await userEvent.click(await findChangeButton(canvas, "Agent name"));
        await userEvent.click(canvas.getByRole("button", { name: "Save" }));
        expect(await findChangeButton(canvas, "Agent name")).toHaveFocus();

        await userEvent.click(await findChangeButton(canvas, "As whom does it act?"));
        await userEvent.click(canvas.getByRole("button", { name: "Next" }));
        expect(await findChangeButton(canvas, "As whom does it act?")).toBeInTheDocument();
        expect(canvas.getByRole("listitem", { name: DATA_RULE_QUESTION })).toHaveFocus();
    },
};

// The rule of the operator's own agent stays as typed when they leave the page, and accepted when the build stops.
export const OwnScenarioKeepsRule: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ scenarios: sampleAgentScenarios }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const goToNext = () => userEvent.click(canvas.getByRole("button", { name: "Next" }));

        await userEvent.click(await canvas.findByRole("button", { name: "Describe your own agent" }));
        await userEvent.type(await canvas.findByRole("textbox", { name: "Agent name" }), "Recipes");
        await goToNext();
        await userEvent.type(await canvas.findByRole("textbox", { name: "Agent description" }), "Suggests recipes");
        await goToNext();
        await userEvent.type(await canvas.findByRole("textbox", { name: "Who uses the agent?" }), "Everyone");
        await goToNext();
        await userEvent.click(await canvas.findByRole("radio", { name: /^No particular person/ }));
        await goToNext();
        await userEvent.type(await canvas.findByRole("textbox", { name: DATA_RULE_QUESTION }), "Only the catalog.");
        await userEvent.click(await findChangeButton(canvas, "Agent name"));

        await userEvent.click(canvas.getByRole("button", { name: "Plan" }));
        await userEvent.click(await canvas.findByRole("button", { name: "Describe your own agent" }));
        expect(await canvas.findByText("Only the catalog.")).toBeInTheDocument();

        await acceptRuleAndBuild(canvas);
        await userEvent.click(await canvas.findByRole("button", { name: /^Stop/ }));
        await userEvent.click(await canvas.findByRole("button", { name: "Change the answers" }));
        expect(await canvas.findByRole("img", { name: "Accepted" })).toBeInTheDocument();
        expect(canvas.getByText("Only the catalog.")).toBeInTheDocument();
    },
};

// Accept keeps the rule only: an answer still being changed is not confirmed by it.
export const AcceptLeavesOpenAnswer: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ ...FAST_PLANNER, scenarios: sampleAgentScenarios }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));
        await userEvent.click(await findChangeButton(canvas, "Agent name"));
        await userEvent.type(canvas.getByRole("textbox", { name: "Agent name" }), " half typed");
        await userEvent.click(canvas.getByRole("button", { name: "Accept" }));
        expect(await canvas.findByRole("img", { name: "Accepted" })).toBeInTheDocument();
        await userEvent.click(canvas.getByRole("button", { name: "Plan" }));

        expect(await canvas.findByRole("article", { name: ORDERS_SCENARIO })).toBeInTheDocument();
        expect(canvas.queryByRole("article", { name: /half typed/ })).not.toBeInTheDocument();
    },
};

// Data is still loading into a collection, so the planner's counts are incomplete.
export const PlanDataLoading: Story = {
    beforeEach: () =>
        seedPlan({
            scenarios: sampleAgentScenarios,
            collections: sampleAgentPlannerCollections.map((collection) =>
                collection.name === "Orders" ? { ...collection, initialLoadCompleted: false } : collection,
            ),
        }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
};

// The built agent opened: its answers, its form, and which of its tools use the id of the person it acts as.
export const PlanAgent: Story = {
    beforeEach: () => seedPlan({ scenarios: sampleAgentScenarios, entries: builtAgentPlanEntries() }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));

        await canvas.findByRole("heading", { name: ORDERS_SCENARIO, level: 2 });
        expect(canvas.getByText("Uses $customerId")).toBeInTheDocument();
        expect(canvas.getByText("Unscoped")).toBeInTheDocument();
        expect(canvas.getByRole("button", { name: "Back to plan" })).toBeInTheDocument();
    },
};

// A built agent whose tools use several parameters the model cannot set: a badge names up to two and counts the rest.
export const PlanAgentWithSeveralScopeParameters: Story = {
    beforeEach: () => seedPlan({ scenarios: sampleAgentScenarios, entries: multiScopeAgentPlanEntries() }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));

        await canvas.findByRole("heading", { name: ORDERS_SCENARIO, level: 2 });
        expect(canvas.getByText("Uses $customerId")).toBeInTheDocument();
        expect(canvas.getByText("Uses $customerId, $tenantId")).toBeInTheDocument();
        expect(canvas.getByText("Uses $customerId +3")).toBeInTheDocument();
        expect(canvas.getByText("Unscoped")).toBeInTheDocument();
    },
};

let testedConfiguration: AiAgentConfiguration | undefined;

// A built agent can be tested from its card and from its page, and the test runs it with its unsaved edits.
export const TestPlannedAgent: Story = {
    tags: ["test-only"],
    beforeEach: () => {
        testedConfiguration = undefined;
        seedPlan({ ...FAST_PLANNER, scenarios: sampleAgentScenarios, entries: builtAgentPlanEntries() });
    },
    parameters: {
        msw: mockHandlers({
            apps: [
                http.post("/api/apps/:slug/setup/try", async ({ request }) => {
                    testedConfiguration = ((await request.json()) as SetupTryRequest).configuration;
                }),
                ...defaultApiMocks.apps,
            ],
        }),
    },
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: "Test agent" }));
        await screen.findByRole("dialog", { name: "Test agent" });
        await userEvent.keyboard("{Escape}");
        await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));
        await userEvent.type(await canvas.findByRole("textbox", { name: "System prompt" }), " Be brief.");
        await userEvent.click(canvas.getByRole("button", { name: "Test agent" }));

        const sheet = within(await screen.findByRole("dialog", { name: "Test agent" }));
        await userEvent.type(sheet.getByRole("textbox", { name: "Value" }), "companies/1");
        await userEvent.type(sheet.getByPlaceholderText("Ask the agent anything"), "Where is my order?");
        await userEvent.click(sheet.getByRole("button", { name: "Send" }));

        await waitFor(() => expect(testedConfiguration).toBeDefined());
        expect(testedConfiguration).toMatchObject({ name: ORDERS_SCENARIO, connectionStringName: "openai-chat" });
        expect(testedConfiguration?.systemPrompt).toContain("Be brief.");
    },
};

// An agent whose build ended with errors cannot be tested until they are fixed.
export const TestNotOfferedWithErrors: Story = {
    tags: ["test-only"],
    beforeEach: () =>
        seedPlan({
            scenarios: sampleAgentScenarios,
            entries: mapEntries(builtAgentPlanEntries(), (entry) => ({
                ...entry,
                errors: { ListProducts: { tool: "ListProducts", error: "The query does not compile." } },
            })),
        }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        expect(within(card).queryByRole("button", { name: "Test agent" })).not.toBeInTheDocument();
    },
};

function mapEntries(
    entries: Record<string, AiAgentPlanEntry>,
    update: (entry: AiAgentPlanEntry) => AiAgentPlanEntry,
): Record<string, AiAgentPlanEntry> {
    return Object.fromEntries(Object.entries(entries).map(([name, entry]) => [name, update(entry)]));
}

// A suggested scenario that came without one of its answers: Build opens that question instead of doing nothing.
export const BuildOpensMissingAnswer: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ scenarios: [{ ...sampleAgentScenarios[0], usedBy: null }] }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));
        await acceptRuleAndBuild(canvas);

        expect(await canvas.findByText("Answer the question first.")).toBeInTheDocument();
        expect(canvas.getByRole("button", { name: "Build" })).toHaveAccessibleDescription(
            "Answer the questions first.",
        );
    },
};

// The server refuses to build an agent under the name of an agent the app already has. The answers go back to their
// form with the reason on the name, and the scenario stays a suggestion of the plan, under the name it was given.
// A build the AI service could not start shows why on the name, and the same name can be built again.
export const BuildRetriesAfterServiceError: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ ...FAST_PLANNER, scenarios: sampleAgentScenarios }),
    parameters: {
        msw: mockHandlers({
            aiAgentPlanner: [
                http.post(
                    "/api/apps/:slug/ai-agent-planner/agent/start",
                    () =>
                        HttpResponse.json(
                            { error: "The AI service could not be reached.", errors: null, code: null },
                            { status: 502 },
                        ),
                    { once: true },
                ),
                ...defaultApiMocks.aiAgentPlanner,
            ],
        }),
    },
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));
        await acceptRuleAndBuild(canvas);

        await canvas.findByRole("textbox", { name: "Agent name" }, { timeout: 5000 });
        expect(canvas.getByText("The AI service could not be reached.")).toBeInTheDocument();

        await userEvent.click(canvas.getByRole("button", { name: "Build" }));
        await waitFor(() => expect(canvas.queryByRole("textbox", { name: "Agent name" })).not.toBeInTheDocument(), {
            timeout: 5000,
        });
    },
};

export const BuildRefusesNameOfAppAgent: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ ...FAST_PLANNER, scenarios: sampleAgentScenarios }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));
        const [changeName] = await canvas.findAllByRole("button", { name: "Change" });
        await userEvent.click(changeName);
        const name = canvas.getByRole("textbox", { name: "Agent name" });
        await userEvent.clear(name);
        await userEvent.type(name, "sales assistant");
        await userEvent.click(canvas.getByRole("button", { name: "Next" }));
        await acceptRuleAndBuild(canvas);

        const refusedName = await canvas.findByRole("textbox", { name: "Agent name" }, { timeout: 5000 });
        expect(refusedName).toHaveValue("sales assistant");
        await userEvent.click(
            within(canvas.getByRole("listitem", { current: "step" })).getByRole("button", { name: "Save" }),
        );
        expect(canvas.getByRole("textbox", { name: "Agent name" })).toBeInTheDocument();

        await userEvent.click(canvas.getByRole("button", { name: "Build" }));
        await userEvent.type(refusedName, " ");
        expect(canvas.getByRole("textbox", { name: "Agent name" })).toHaveValue("sales assistant ");
        expect(canvas.getByText("the app already has an agent named 'Sales assistant'")).toBeInTheDocument();
        await userEvent.clear(refusedName);
        await userEvent.type(refusedName, "sales assistant");
        expect(canvas.getByText("the app already has an agent named 'Sales assistant'")).toBeInTheDocument();
        expect(canvas.getByRole("heading", { name: "sales assistant", level: 2 })).toBeInTheDocument();
        await userEvent.click(await findChangeButton(canvas, "Who uses the agent?"));
        expect(canvas.getByRole("textbox", { name: "Agent name" })).toHaveValue("sales assistant");

        await userEvent.click(canvas.getByRole("button", { name: "Plan" }));
        const suggestions = await canvas.findByRole("region", { name: "Suggestions" });
        expect(within(suggestions).getByRole("article", { name: "sales assistant" })).toBeInTheDocument();
        expect(canvas.queryByRole("region", { name: "Agents" })).not.toBeInTheDocument();
    },
};

// Changing another answer puts the open answer back. An answer is checked while it is typed, Save closes an answer
// changed on its own so the agent can be built at once, Next goes on to the following question, and the plan shows the
// name the scenario was given.
export const ChangeScenarioAnswers: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ ...FAST_PLANNER, scenarios: sampleAgentScenarios }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));
        await canvas.findByRole("heading", { name: ORDERS_SCENARIO, level: 2 });
        await userEvent.click(canvas.getByRole("button", { name: "Accept" }));
        await userEvent.click(await findChangeButton(canvas, "Who uses the agent?"));
        const usedBy = canvas.getByRole("textbox", { name: "Who uses the agent?" });
        await userEvent.clear(usedBy);
        await userEvent.type(usedBy, "Everyone");
        await userEvent.click(await findChangeButton(canvas, "Agent name"));

        expect(canvas.queryByRole("textbox", { name: "Who uses the agent?" })).not.toBeInTheDocument();
        expect(canvas.getByText("Customers of the shop")).toBeInTheDocument();

        const name = canvas.getByRole("textbox", { name: "Agent name" });
        expect(name).toHaveValue(ORDERS_SCENARIO);
        await userEvent.clear(name);
        expect(await canvas.findByText("Give the agent a name.")).toBeInTheDocument();
        await userEvent.click(canvas.getByRole("button", { name: "Build" }));
        await userEvent.type(name, "Order tracker");
        expect(canvas.queryByText("Give the agent a name.")).not.toBeInTheDocument();
        expect(canvas.getAllByRole("button", { name: "Change" })).toHaveLength(4);
        await userEvent.click(
            within(canvas.getByRole("listitem", { current: "step" })).getByRole("button", { name: "Save" }),
        );

        expect(canvas.queryByRole("listitem", { current: "step" })).not.toBeInTheDocument();
        expect(await findChangeButton(canvas, "Agent name")).toHaveFocus();
        expect(canvas.getByRole("heading", { name: "Order tracker", level: 2 })).toBeInTheDocument();
        expect(canvas.getByText(/The Order tracker chat starts when you build this agent/)).toBeInTheDocument();
        expect(canvas.getByRole("button", { name: "Build" })).toBeInTheDocument();

        await userEvent.click(await findChangeButton(canvas, "Agent description"));
        await userEvent.click(
            within(canvas.getByRole("listitem", { current: "step" })).getByRole("button", { name: "Next" }),
        );
        expect(await canvas.findByRole("textbox", { name: "Who uses the agent?" })).toBeInTheDocument();

        await userEvent.click(canvas.getByRole("button", { name: "Plan" }));
        expect(await canvas.findByRole("article", { name: "Order tracker" })).toBeInTheDocument();
        expect(canvas.getByRole("button", { name: "Start with Order tracker" })).toBeInTheDocument();
    },
};

// Next on an answer opened again goes on to the following question, and Save goes back to the question that waits for
// an answer.
export const OwnScenarioSaveReturnsToOpenQuestion: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ ...FAST_PLANNER, scenarios: sampleAgentScenarios }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);

        await userEvent.click(await canvas.findByRole("button", { name: "Describe your own agent" }));
        await userEvent.type(await canvas.findByRole("textbox", { name: "Agent name" }), "Recipes");
        await userEvent.click(canvas.getByRole("button", { name: "Next" }));
        await userEvent.type(canvas.getByRole("textbox", { name: "Agent description" }), "Answers with tofu recipes");
        await userEvent.click(canvas.getByRole("button", { name: "Next" }));
        await canvas.findByRole("textbox", { name: "Who uses the agent?" });

        await userEvent.click(await findChangeButton(canvas, "Agent name"));
        await userEvent.click(
            within(canvas.getByRole("listitem", { current: "step" })).getByRole("button", { name: "Next" }),
        );
        expect(await canvas.findByRole("textbox", { name: "Agent description" })).toBeInTheDocument();

        await userEvent.click(await findChangeButton(canvas, "Agent name"));
        await userEvent.click(
            within(canvas.getByRole("listitem", { current: "step" })).getByRole("button", { name: "Save" }),
        );
        expect(await canvas.findByRole("textbox", { name: "Who uses the agent?" })).toBeInTheDocument();
    },
};

// The app has a plan but it cannot be read, as when the AI service is down: the agent can still be made by hand.
export const PlanOpenFails: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ scenarios: sampleAgentScenarios }),
    parameters: {
        msw: mockHandlers({
            aiAgentPlanner: [
                http.get("/api/apps/:slug/ai-agent-planner/plan", () =>
                    HttpResponse.json(
                        { error: "The AI service is not available.", errors: null, code: null },
                        { status: 503 },
                    ),
                ),
                ...defaultApiMocks.aiAgentPlanner,
            ],
        }),
    },
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);

        await canvas.findByText("Could not open the planner");
        expect(canvas.getByText("The AI service is not available.")).toBeInTheDocument();

        await userEvent.click(canvas.getByRole("button", { name: "Configure an agent manually" }));
        await canvas.findByRole("heading", { name: "Configure your agent", level: 1 });
    },
};

// Start, open the first scenario, build it, then save it to the app and land on its channels.
export const PlannerFlow: Story = {
    tags: ["test-only"],
    beforeEach: () => resetAgentPlannerMock(FAST_PLANNER),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);

        await userEvent.click(await canvas.findByRole("button", { name: "Start the AI Agent planner" }));
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO }, { timeout: 5000 });
        await waitFor(() => expect(canvas.getByText("The proposal is ready")).toBeInTheDocument());

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));
        await acceptRuleAndBuild(canvas);

        await canvas.findByRole("heading", { name: ORDERS_SCENARIO, level: 2 });
        await waitFor(() => expect(canvas.getByText("Built")).toBeInTheDocument(), { timeout: 5000 });

        await userEvent.click(canvas.getByRole("button", { name: "Back to plan" }));
        await userEvent.click(canvas.getByRole("button", { name: "Save agents" }));

        const dialog = await screen.findByRole("alertdialog", { name: "Save 1 agent to your app?" });
        expect(within(dialog).getByText(/query tools?$/)).toBeInTheDocument();
        await userEvent.click(within(dialog).getByRole("button", { name: "Save 1 agent" }));

        await canvas.findByRole("heading", { name: "1 agent saved" }, { timeout: 5000 });
        expect(canvas.getByText(`Channels for “${ORDERS_SCENARIO}”`)).toBeInTheDocument();
    },
};

// The catalog agent's build ends with a refused tool; Fix it gets the tool accepted.
export const FixRefusedTool: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ ...FAST_PLANNER, scenarios: sampleAgentScenarios }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: PRODUCTS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));
        await acceptRuleAndBuild(canvas);

        await waitFor(() => expect(canvas.getByText("1 error")).toBeInTheDocument(), { timeout: 5000 });
        expect(
            canvas.getByText(/ListProductsOnSale: the agent creator could not get this tool accepted/),
        ).toBeInTheDocument();

        const [fixIt] = await canvas.findAllByRole("button", { name: "Fix it" }, { timeout: 5000 });
        await waitFor(() => expect(fixIt).toBeEnabled(), { timeout: 5000 });
        await userEvent.click(fixIt);

        await waitFor(() => expect(canvas.queryByText("1 error")).not.toBeInTheDocument(), { timeout: 5000 });
        expect(canvas.queryByText(/could not get this tool accepted/)).not.toBeInTheDocument();
    },
};

// A system prompt edit waits in the unsaved bar until Save plan; meanwhile no conversation can start.
export const EditAgent: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ ...FAST_PLANNER, scenarios: sampleAgentScenarios, entries: builtAgentPlanEntries() }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));
        const prompt = await canvas.findByRole("textbox", { name: "System prompt" });
        await userEvent.type(prompt, " Be brief.");

        await canvas.findByText("You have 1 unsaved change");
        expect(canvas.getByRole("button", { name: "Save agents" })).toBeDisabled();
        expect(canvas.getByRole("button", { name: "Ask about it" })).toBeDisabled();

        await userEvent.click(canvas.getByRole("button", { name: "Save plan" }));

        await waitFor(() => expect(canvas.queryByText("You have 1 unsaved change")).not.toBeInTheDocument());
        expect(canvas.getByRole<HTMLTextAreaElement>("textbox", { name: "System prompt" }).value).toContain(
            "Be brief.",
        );
    },
};

// The planner never suggests these settings, but the operator can set them and Save plan keeps them.
export const EditAgentSettings: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ ...FAST_PLANNER, scenarios: sampleAgentScenarios, entries: builtAgentPlanEntries() }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));
        await userEvent.type(await canvas.findByLabelText("Max model iterations per prompt"), "4");
        await userEvent.click(canvas.getByRole("switch", { name: /^Enable history/ }));

        await canvas.findByText("You have 1 unsaved change");
        await userEvent.click(canvas.getByRole("button", { name: "Save plan" }));

        await waitFor(() => expect(canvas.queryByText("You have 1 unsaved change")).not.toBeInTheDocument());
        const configs = Object.values(getAgentPlannerMockPlan().plan.entries ?? {}).map((entry) => entry.config);
        expect(configs).toContainEqual(
            expect.objectContaining({
                maxModelIterationsPerCall: 4,
                chatTrimming: expect.objectContaining({ history: { historyExpirationInSec: null } }),
            }),
        );
    },
};

// Save plan shows the error of a field the operator turned on but has not filled in yet.
export const SavePlanShowsErrorsOfFieldsNotEdited: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ ...FAST_PLANNER, scenarios: sampleAgentScenarios, entries: builtAgentPlanEntries() }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));
        await userEvent.click(await canvas.findByRole("switch", { name: /^Enable history/ }));
        await userEvent.click(canvas.getByRole("switch", { name: /^Set history expiration/ }));
        await canvas.findByLabelText("History expiration");
        expect(canvas.queryByText("Enter how long to keep the history")).not.toBeInTheDocument();

        await userEvent.click(canvas.getByRole("button", { name: "Save plan" }));

        expect(await canvas.findAllByText("Enter how long to keep the history")).toHaveLength(2);
        expect(canvas.getByText("You have 1 unsaved change")).toBeInTheDocument();
    },
};

// Save plan mounts the form again to show every error, and a closed card with an error opens.
export const SavePlanOpensCardWithError: Story = {
    tags: ["test-only"],
    beforeEach: () => seedPlan({ ...FAST_PLANNER, scenarios: sampleAgentScenarios, entries: builtAgentPlanEntries() }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const card = await canvas.findByRole("article", { name: ORDERS_SCENARIO });

        await userEvent.click(within(card).getByRole("button", { name: /open/i }));
        const tools = (await canvas.findByText("Query tools")).closest<HTMLElement>("div.rounded-lg");
        if (!tools) {
            throw new Error("The query tools section is not shown.");
        }
        await userEvent.click(within(tools).getAllByRole("button", { name: "Edit" })[0]);
        await userEvent.clear(canvas.getByRole("textbox", { name: "Tool name" }));
        await userEvent.click(canvas.getByRole("button", { name: "Collapse" }));
        expect(canvas.queryByRole("textbox", { name: "Tool name" })).not.toBeInTheDocument();

        await userEvent.click(canvas.getByRole("button", { name: "Save plan" }));

        expect(await canvas.findByRole("textbox", { name: "Tool name" })).toBeInTheDocument();
        expect(canvas.getAllByText("Tool name is required").length).toBeGreaterThan(0);
    },
};

function seedPlanWithRefusedAgent() {
    seedPlan({
        ...FAST_PLANNER,
        scenarios: sampleAgentScenarios,
        entries: {
            ...builtAgentPlanEntries(),
            "Sales assistant": {
                scenario: null,
                config: sampleAgentConfiguration,
                errors: {},
                version: 1,
            },
        },
        failingAgents: ["Sales assistant"],
    });
}

async function saveTwoAgentsWithOneRefused(canvasElement: HTMLElement) {
    const canvas = within(canvasElement);
    const saveAgents = await canvas.findByRole("button", { name: "Save agents" });

    await waitFor(() => expect(saveAgents).toBeEnabled());
    await userEvent.click(saveAgents);
    const dialog = await screen.findByRole("alertdialog", { name: "Save 2 agents to your app?" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Save 2 agents" }));

    await canvas.findByText("Sales assistant was not saved", undefined, { timeout: 5000 });
}

// One of the two agents is refused at Save agents, so the step stays open and marks it.
export const SaveAgentsRefused: Story = {
    beforeEach: seedPlanWithRefusedAgent,
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: ({ canvasElement }) => saveTwoAgentsWithOneRefused(canvasElement),
};

// Once the refused agent is removed from the plan, Save agents saves the other one and moves on to its channels.
export const SaveAgentsPartly: Story = {
    tags: ["test-only"],
    beforeEach: seedPlanWithRefusedAgent,
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);

        await saveTwoAgentsWithOneRefused(canvasElement);
        const card = await canvas.findByRole("article", { name: "Sales assistant" });
        expect(
            within(card).getByText("Not saved: Another agent of this app already has this name."),
        ).toBeInTheDocument();

        await userEvent.click(canvas.getByRole("button", { name: "Open Sales assistant" }));
        await canvas.findByText("This agent was not saved");
        expect(canvas.getByRole("button", { name: "Fix it" })).toBeEnabled();

        await userEvent.click(canvas.getByRole("button", { name: "Back to plan" }));
        const cardAgain = await canvas.findByRole("article", { name: "Sales assistant" });
        await userEvent.click(within(cardAgain).getByRole("button", { name: "Remove" }));
        await userEvent.click(await canvas.findByRole("button", { name: "Save plan" }));
        await waitFor(() => expect(canvas.getByRole("button", { name: "Save agents" })).toBeEnabled());
        await userEvent.click(canvas.getByRole("button", { name: "Save agents" }));
        const retry = await screen.findByRole("alertdialog", { name: "Save 1 agent to your app?" });
        await userEvent.click(within(retry).getByRole("button", { name: "Save 1 agent" }));

        await canvas.findByRole("heading", { name: "1 agent saved" }, { timeout: 5000 });
    },
};

// The confirmation labels each tool, warns about the unscoped ones and names the tools that were refused.
export const SaveAgentsConfirm: Story = {
    beforeEach: () =>
        seedPlan({
            ...FAST_PLANNER,
            scenarios: sampleAgentScenarios,
            entries: {
                ...builtAgentPlanEntries(),
                [PRODUCTS_SCENARIO]: {
                    scenario: sampleAgentScenarios[1],
                    config: {
                        ...sampleAgentConfiguration,
                        name: PRODUCTS_SCENARIO,
                        queries: [
                            {
                                name: "FindProducts",
                                description: "Finds products of the catalog.",
                                query: `from "Products" select Name, PricePerUnit`,
                            },
                            {
                                name: "ListCategories",
                                description: "Lists the categories of the catalog.",
                                query: `from "Categories"`,
                            },
                        ],
                    },
                    errors: {
                        ListProductsInStock: { tool: "ListProductsInStock", error: "The query does not compile." },
                    },
                    version: 1,
                },
            },
        }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const saveAgents = await canvas.findByRole("button", { name: "Save agents" });

        await waitFor(() => expect(saveAgents).toBeEnabled());
        await userEvent.click(saveAgents);
        const dialog = await screen.findByRole("alertdialog", { name: "Save 2 agents to your app?" });
        expect(
            within(dialog).getByText(/ListProducts returns the same data to every user of the agent/),
        ).toBeInTheDocument();
        expect(within(dialog).getByText(/Not saved: ListProductsInStock/)).toBeInTheDocument();

        expect(within(dialog).queryByText("GetMyOrders")).not.toBeInTheDocument();

        const [ordersToolCount] = within(dialog).getAllByText("2 query tools");
        await userEvent.hover(ordersToolCount);
        const ordersTools = await screen.findByRole("list", { name: `Tools of ${ORDERS_SCENARIO}` });
        expect(within(ordersTools).getByText("GetMyOrders")).toBeInTheDocument();
        expect(within(ordersTools).getByText("Uses $customerId")).toBeInTheDocument();
        expect(within(ordersTools).getByText("Unscoped")).toBeInTheDocument();
        expect(within(ordersTools).queryByText(/from "Orders"/)).not.toBeInTheDocument();
    },
};

const LONG_AGENT_NAME = "Order history, returns and refunds assistant for business customers in the EMEA region";

// Names from the plan can be long, or one long word, and the confirmation still reads well.
export const SaveAgentsLongNames: Story = {
    beforeEach: () =>
        seedPlan({
            ...FAST_PLANNER,
            scenarios: sampleAgentScenarios,
            entries: {
                [LONG_AGENT_NAME]: {
                    scenario: {
                        ...sampleAgentScenarios[0],
                        title: LONG_AGENT_NAME,
                        usedBy: "Purchasing managers of business customers who signed in with a company account",
                        actsAs: "BusinessCustomerPurchasingManagers",
                    },
                    config: {
                        ...sampleAgentConfiguration,
                        name: LONG_AGENT_NAME,
                        queries: [
                            {
                                name: "GetMyOrders",
                                description: "Lists the orders of the customer.",
                                query: `from "BusinessCustomerOrderHistoryArchiveForTheEmeaRegion" where Company == $customerId include Lines[].Product`,
                            },
                            {
                                name: "ListRefunds",
                                description: "Lists the refunds of the customer.",
                                query: `from "Refunds" where Company == $customerId`,
                            },
                        ],
                    },
                    errors: {},
                    version: 1,
                },
            },
        }),
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const saveAgents = await canvas.findByRole("button", { name: "Save agents" });

        await waitFor(() => expect(saveAgents).toBeEnabled());
        await userEvent.click(saveAgents);
        await screen.findByRole("alertdialog", { name: "Save 1 agent to your app?" });
    },
};

// "configure an agent manually" opens the form for one agent; its Back returns to the planner, not the connection.
export const ManualAgent: Story = {
    tags: ["test-only"],
    render: () => <CapabilityWizardAtStep initialStep="plan" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);

        await userEvent.click(await canvas.findByRole("button", { name: "configure an agent manually" }));
        await canvas.findByRole("heading", { name: "Configure your agent", level: 1 });
        expect(canvas.getByRole("textbox", { name: "Identifier" })).toBeInTheDocument();

        await userEvent.click(canvas.getByRole("button", { name: "Back to the planner" }));
        await canvas.findByRole("heading", { name: "Plan your AI agents", level: 1 });
        await canvas.findByRole("button", { name: "Start the AI Agent planner" });
    },
};

export const ReviewAgent: Story = {
    render: () => <CapabilityWizardAtStep initialStep="review" agentMode="manual" />,
};

export const Channels: Story = {
    render: () => <CapabilityWizardAtStep initialStep="channels" createdAgents={CREATED_AGENTS} />,
};

export const ChannelsEmpty: Story = {
    render: () => <CapabilityWizardAtStep initialStep="channels" createdAgents={CREATED_AGENTS.slice(0, 1)} />,
    parameters: { msw: mockHandlers({ channels: [channelsMocks.list([])] }) },
};
