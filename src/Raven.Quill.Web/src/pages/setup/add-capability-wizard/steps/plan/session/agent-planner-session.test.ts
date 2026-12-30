import { toast } from "sonner";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { AiAgentConfiguration, AiAgentPlanGetResponse, AiAgentPlannerFrame } from "@/api/generated/server-api";
import { suggestionToAgentConfiguration } from "@/pages/setup/add-capability-wizard/agent-config-form";
import {
    askPlanner,
    openAgentPlanner,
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
}));

const agentPlanner = vi.hoisted(() => ({
    proposalAsk: vi.fn(),
    agentAsk: vi.fn(),
}));

vi.mock("@/api/api", () => ({ api: { services: { aiAgentPlanner, agentPlanner } } }));

vi.mock("sonner", () => ({ toast: { success: vi.fn(), warning: vi.fn(), error: vi.fn() } }));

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
        plan: { id: "plan/1", slug: "shop", entries: { [entry.name]: { ...entry, errors: {} } } },
        proposal: null,
    };
}

async function* streamUntil(end: Promise<void>): AsyncGenerator<AiAgentPlannerFrame> {
    await end;
    yield* [];
}

beforeEach(() => {
    vi.resetAllMocks();
    useAgentPlannerStore.getState().reset();
});

describe("openAgentPlanner", () => {
    it("continues the plan the app has", async () => {
        aiAgentPlanner.state.mockResolvedValue({ hasPlan: true, appliedVersions: null });
        aiAgentPlanner.planGet.mockResolvedValue(planWith(builtAgent("Orders")));

        await openAgentPlanner("shop");

        expect(aiAgentPlanner.planDiscard).not.toHaveBeenCalled();
        expect(useAgentPlannerStore.getState()).toMatchObject({ slug: "shop", hasPlan: true });
        expect(Object.keys(useAgentPlannerStore.getState().entries)).toEqual(["Orders"]);
    });

    it("does not read a plan the app does not have", async () => {
        aiAgentPlanner.state.mockResolvedValue({ hasPlan: false, appliedVersions: null });

        await openAgentPlanner("shop");

        expect(aiAgentPlanner.planGet).not.toHaveBeenCalled();
        expect(useAgentPlannerStore.getState()).toMatchObject({ slug: "shop", hasPlan: false });
        expect(useAgentPlannerStore.getState().entries).toEqual({});
    });

    it("keeps the plan this run of the wizard already has", async () => {
        useAgentPlannerStore.setState({ slug: "shop", hasPlan: true, entries: { Orders: builtAgent("Orders") } });

        await openAgentPlanner("shop");

        expect(aiAgentPlanner.state).not.toHaveBeenCalled();
        expect(Object.keys(useAgentPlannerStore.getState().entries)).toEqual(["Orders"]);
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
    it("leaves stopping the turns to the discard of the plan", async () => {
        useAgentPlannerStore.setState({ slug: "shop", hasPlan: true, entries: { Orders: builtAgent("Orders") } });
        aiAgentPlanner.planDiscard.mockResolvedValue(undefined);

        await startOver();

        expect(aiAgentPlanner.planDiscard).toHaveBeenCalledWith("shop");
        expect(aiAgentPlanner.stop).not.toHaveBeenCalled();
        expect(useAgentPlannerStore.getState()).toMatchObject({ slug: "shop", hasPlan: false });
        expect(useAgentPlannerStore.getState().entries).toEqual({});
    });

    it("drops a plan read that a stopped turn started before the plan was discarded", async () => {
        const streamEnd = deferred<void>();
        const planRead = deferred<AiAgentPlanGetResponse>();
        const discard = deferred<void>();
        useAgentPlannerStore.setState({ slug: "shop", hasPlan: true, entries: { Orders: builtAgent("Orders") } });
        agentPlanner.proposalAsk.mockReturnValue(streamUntil(streamEnd.promise));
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
