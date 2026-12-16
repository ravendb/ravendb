import { toast } from "sonner";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type {
    AiAgentConfiguration,
    AiAgentPlanGetResponse,
    AiAgentPlannerFrame,
    AiAgentPlannerState,
} from "@/api/generated/server-api";
import { suggestionToAgentConfiguration } from "@/pages/setup/add-capability-wizard/agent-config-form";
import {
    applyPlan,
    askPlanner,
    loadAgentPlanner,
    retryTurn,
    savePlan,
    startOver,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-session";
import { useAgentPlannerStore } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";
import type { AgentPlanEntry } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";
import { composeAnswersPrompt } from "@/pages/setup/planner/session/planner-prompts";
import { createReplyTurn, type PlannerAnswersTurn } from "@/pages/setup/planner/session/planner-turns";

const aiAgentPlanner = vi.hoisted(() => ({
    state: vi.fn(),
    planGet: vi.fn(),
    planSave: vi.fn(),
    planDiscard: vi.fn(),
    stop: vi.fn(),
    apply: vi.fn(),
}));

const agentPlanner = vi.hoisted(() => ({
    proposalAsk: vi.fn(),
    agentAsk: vi.fn(),
}));

vi.mock("@/api/api", () => ({ api: { services: { aiAgentPlanner, agentPlanner } } }));

vi.mock("sonner", () => ({ toast: { success: vi.fn(), warning: vi.fn(), error: vi.fn() } }));

const HAS_PLAN: AiAgentPlannerState = { hasPlan: true, appliedVersions: {} };

function planProposing(title: string): AiAgentPlanGetResponse {
    return {
        plan: { id: "plan/1", slug: "shop", entries: {} },
        proposal: { scenarios: [{ title, exampleQuestions: [], collections: [] }] },
    };
}

function deferred<Value>() {
    let resolve: (value: Value) => void = () => {};
    const promise = new Promise<Value>((onResolve) => {
        resolve = onResolve;
    });

    return { promise, resolve };
}

function builtAgent(name: string, config: AiAgentConfiguration = {}): AgentPlanEntry {
    return {
        name,
        scenario: null,
        config: { name, systemPrompt: "Answer questions about orders.", ...config },
        errors: [],
        version: 1,
    };
}

function planWith(entry: AgentPlanEntry): AiAgentPlanGetResponse {
    return {
        plan: { id: "plan/1", slug: "shop", entries: { [entry.name]: entry } },
        proposal: null,
    };
}

async function* streamUntil(end: Promise<void>): AsyncGenerator<AiAgentPlannerFrame> {
    await end;
    yield* [];
}

const shownScenarios = () => useAgentPlannerStore.getState().scenarios?.map((scenario) => scenario.title);

beforeEach(() => {
    vi.resetAllMocks();
    useAgentPlannerStore.getState().reset();
});

describe("loadAgentPlanner", () => {
    it("restores the plan the planner already has", async () => {
        aiAgentPlanner.state.mockResolvedValue(HAS_PLAN);
        aiAgentPlanner.planGet.mockResolvedValue(planProposing("Order status"));

        await loadAgentPlanner("shop");

        expect(shownScenarios()).toEqual(["Order status"]);
    });

    it("drops a load the operator left, once a newer load restored the session", async () => {
        const leftState = deferred<AiAgentPlannerState>();
        aiAgentPlanner.state.mockReturnValueOnce(leftState.promise).mockResolvedValueOnce(HAS_PLAN);
        aiAgentPlanner.planGet
            .mockResolvedValueOnce(planProposing("Order status"))
            .mockResolvedValueOnce(planProposing("Left behind"));

        const leftLoad = loadAgentPlanner("shop");
        useAgentPlannerStore.getState().reset();
        await loadAgentPlanner("shop");
        leftState.resolve(HAS_PLAN);
        await leftLoad;

        expect(shownScenarios()).toEqual(["Order status"]);
    });

    it("drops a load the operator left, when nothing opened the planner again", async () => {
        const leftState = deferred<AiAgentPlannerState>();
        aiAgentPlanner.state.mockReturnValueOnce(leftState.promise);
        aiAgentPlanner.planGet.mockResolvedValueOnce(planProposing("Left behind"));

        const leftLoad = loadAgentPlanner("shop");
        useAgentPlannerStore.getState().reset();
        leftState.resolve(HAS_PLAN);
        await leftLoad;

        expect(useAgentPlannerStore.getState().slug).toBeNull();
        expect(shownScenarios()).toBeUndefined();
    });
});

describe("retryTurn", () => {
    it("sends the answers again when the turn that carried them failed", async () => {
        const question = { question: "Who uses the agent?", options: [], recommended: null };
        const answersTurn: PlannerAnswersTurn = {
            kind: "answers",
            id: "answers-1",
            answers: [{ question: question.question, answer: "Customers" }],
        };
        useAgentPlannerStore.setState({
            slug: "shop",
            proposalChat: {
                turns: [
                    { ...createReplyTurn(true), status: "done", questions: [question] },
                    answersTurn,
                    { ...createReplyTurn(false), status: "failed", error: "The AI service is busy." },
                ],
                abortController: null,
                draft: "",
            },
        });
        agentPlanner.proposalAsk.mockReturnValue(streamUntil(Promise.resolve()));

        await retryTurn(null);

        expect(agentPlanner.proposalAsk).toHaveBeenCalledWith(
            "shop",
            { prompt: composeAnswersPrompt(answersTurn) },
            expect.any(AbortSignal),
        );
    });
});

describe("startOver", () => {
    it("drops a plan read that a stopped turn started before the plan was discarded", async () => {
        const streamEnd = deferred<void>();
        const planRead = deferred<AiAgentPlanGetResponse>();
        const discard = deferred<void>();
        useAgentPlannerStore.setState({ slug: "shop", hasPlan: true, entries: { Orders: builtAgent("Orders") } });
        agentPlanner.proposalAsk.mockReturnValue(streamUntil(streamEnd.promise));
        aiAgentPlanner.stop.mockResolvedValue(undefined);
        aiAgentPlanner.planDiscard.mockReturnValue(discard.promise);
        aiAgentPlanner.planGet.mockReturnValue(planRead.promise);

        const turn = askPlanner(null, "Propose one more scenario.");
        const startingOver = startOver();
        streamEnd.resolve();
        await vi.waitFor(() => expect(aiAgentPlanner.planGet).toHaveBeenCalled());
        discard.resolve();
        await startingOver;
        planRead.resolve(planWith(builtAgent("Orders")));
        await turn;

        expect(useAgentPlannerStore.getState().hasPlan).toBe(false);
        expect(useAgentPlannerStore.getState().entries).toEqual({});
    });
});

describe("savePlan", () => {
    it("says the plan could not be read again when the read after the save fails", async () => {
        const entry = builtAgent("Orders");
        const edit = suggestionToAgentConfiguration(entry.config, {});
        useAgentPlannerStore.setState({
            slug: "shop",
            hasPlan: true,
            entries: { Orders: entry },
            edits: { Orders: { ...edit, systemPrompt: "Answer questions about orders and invoices." } },
        });
        aiAgentPlanner.planSave.mockResolvedValue({ issues: [] });
        aiAgentPlanner.planGet.mockRejectedValue(new Error("The AI service is busy."));
        vi.spyOn(console, "error").mockImplementation(() => {});

        await savePlan();

        expect(toast.warning).toHaveBeenCalled();
        expect(toast.success).not.toHaveBeenCalled();
    });
});

describe("applyPlan", () => {
    it("keeps the saved versions when they cannot be read after the save", async () => {
        useAgentPlannerStore.setState({
            slug: "shop",
            hasPlan: true,
            entries: { Orders: builtAgent("Orders") },
            appliedVersions: { Orders: 1 },
        });
        aiAgentPlanner.apply.mockResolvedValue({ agents: [] });
        aiAgentPlanner.state.mockRejectedValue(new Error("The server is not reachable."));

        await applyPlan("OpenAI");

        expect(useAgentPlannerStore.getState().appliedVersions).toEqual({ Orders: 1 });
    });
});
