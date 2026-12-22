import { toast } from "sonner";
import { api } from "@/api/api";
import type {
    AiAgentConfiguration,
    AiAgentPlanChange,
    AiAgentPlanIssue,
    AiAgentPlannerApplyResponse,
    AiAgentPlannerFrame,
    AiAgentPlanSaveOutcome,
    ProposedScenario,
    WebhookBinding,
} from "@/api/generated/server-api";
import { isApiError, type ApiError } from "@/api/http-client";
import { toError } from "@/components/form/wizard/wizard-step-error";
import {
    buildActionBindings,
    buildAgentConfigurationPayload,
} from "@/pages/setup/add-capability-wizard/agent-config-form";
import {
    editAgentConfigurationSchema,
    type AgentConfigurationFormData,
} from "@/pages/setup/add-capability-wizard/capability-wizard-validation";
import {
    describeNotSaved,
    selectBuiltAgents,
    selectHasUnsavedEdits,
    selectHasSession,
    selectIsAnyChatWorking,
    selectIsChatWorking,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import { selectAgentChat } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-frames";
import { useAgentPlannerStore } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";
import type {
    AgentApplyFailure,
    AgentChatId,
    AgentPromptTurn,
    ScenarioAnswers,
    ScenarioRefusal,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";
import {
    DATA_RULE_STEP,
    toDataRule,
    toProposedScenario,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/scenario-answers";
import { composeAnswersPrompt, composeContinuePrompt } from "@/pages/setup/planner/session/planner-prompts";
import {
    createTurnId,
    getChatPhase,
    getLatestReply,
    receiveFrames,
    toTurnEnding,
    type PlannerAnswer,
    type PlannerAnswersTurn,
} from "@/pages/setup/planner/session/planner-turns";

type FrameStream = (slug: string, signal: AbortSignal) => AsyncGenerator<AiAgentPlannerFrame>;

/** Where a save issue names no change of its own, it is about the plan as a whole. */
export const WHOLE_PLAN_ISSUES = "";

export const FIX_PROMPT = "Fix the tools you could not get accepted.";

export const CONTINUE_BUILD_PROMPT = "Continue the build.";

const getStore = () => useAgentPlannerStore.getState();

/** Only the newest plan read may land: an older answer would roll back what a later frame moved on. */
let latestPlanRead = 0;

async function readPlan() {
    const slug = getStore().slug;

    if (!slug) {
        return;
    }

    const readNumber = ++latestPlanRead;
    const response = await api.services.aiAgentPlanner.planGet(slug);

    if (readNumber === latestPlanRead && getStore().slug === slug) {
        getStore().receivePlan(response);
    }
}

/** A failed re-read leaves the plan as the frames left it. Resolves to whether the read went through. */
function syncPlan() {
    return readPlan().then(
        () => true,
        (error) => {
            console.error("Could not read the plan again:", error);
            return false;
        },
    );
}

/** The wizard continues the plan the app has. Only the Add agent button discards it, before it opens the wizard. */
export async function openAgentPlanner(slug: string) {
    getStore().openSession(slug);

    if (selectHasSession(getStore())) {
        return true;
    }

    const { hasPlan } = await api.services.aiAgentPlanner.state(slug);

    if (hasPlan) {
        await readPlan();
    }

    return true;
}

const isCurrentTurn = (chatId: AgentChatId, controller: AbortController) =>
    selectAgentChat(getStore(), chatId).abortController === controller;

/** Resolves to the API error that refused the turn, if any. */
async function runTurn(
    chatId: AgentChatId,
    { userTurn, isOpening }: { userTurn: AgentPromptTurn | PlannerAnswersTurn | null; isOpening: boolean },
    stream: FrameStream,
): Promise<ApiError | null> {
    const slug = getStore().slug;

    if (!slug) {
        return null;
    }

    const controller = new AbortController();
    getStore().beginTurn({ chatId, userTurn, controller, isOpening });

    const streamError = await receiveFrames(
        () => stream(slug, controller.signal),
        () => isCurrentTurn(chatId, controller),
        (frame) => getStore().receiveFrame(chatId, frame),
    );

    if (!isCurrentTurn(chatId, controller)) {
        return null;
    }

    getStore().endTurn(chatId, toTurnEnding(streamError, controller.signal.aborted));

    // No frame carries an agent's errors, and a turn can also remove an agent: the plan is where they are.
    if (getStore().hasPlan) {
        await syncPlan();
    }

    return isApiError(streamError) ? streamError : null;
}

/** A save and the turns exclude each other for the whole app; each agent runs one turn at a time. */
export function canStartTurn(chatId: AgentChatId): boolean {
    const store = getStore();

    return (
        !store.isSaving &&
        !store.isApplying &&
        !store.isStartingOver &&
        !selectHasUnsavedEdits(store) &&
        !selectIsChatWorking(store, chatId)
    );
}

export async function startProposal() {
    if (!canStartTurn(null)) {
        return;
    }

    await runTurn(null, { userTurn: null, isOpening: true }, (slug, signal) =>
        api.services.agentPlanner.proposalStart(slug, {}, signal),
    );
}

function sendPrompt(chatId: AgentChatId, text: string) {
    const turn: AgentPromptTurn = { kind: "prompt", id: createTurnId(), text };

    return runTurn(chatId, { userTurn: turn, isOpening: false }, (slug, signal) =>
        chatId === null
            ? api.services.agentPlanner.proposalAsk(slug, { prompt: text }, signal)
            : api.services.agentPlanner.agentAsk(slug, { agent: chatId, prompt: text }, signal),
    );
}

export async function askPlanner(chatId: AgentChatId, text: string) {
    if (!canStartTurn(chatId)) {
        return;
    }

    await sendPrompt(chatId, text);
}

/** The agent's name is its key in the plan; it opens in its own view, where it builds in its own chat. */
export async function startAgent(answers: ScenarioAnswers, suggested: ProposedScenario | null) {
    const name = answers.name.trim();

    if (!canStartTurn(name)) {
        return;
    }

    const scenario = toProposedScenario(answers, suggested);
    const store = getStore();
    store.addPendingScenario(name, scenario);
    store.showView({ type: "agent", name });
    store.setChatOpen(true);

    const refusal = await runTurn(name, { userTurn: null, isOpening: true }, (slug, signal) =>
        api.services.agentPlanner.agentStart(slug, { agent: name, scenario }, signal),
    );

    if (refusal) {
        returnRefusedAnswers(name, answers, suggested, {
            reason: refusal.message,
            isNameTaken: isNameTakenRefusal(refusal),
        });
    }
}

/**
 * Of the refusals agent/start answers with 400, the planner view can only meet the name another agent of the app has.
 * A busy plan, a missing consent and an unreachable AI service answer with other codes and can be tried again.
 */
const isNameTakenRefusal = (refusal: ApiError) => refusal.status === 400;

/** A refused start never added the agent to the plan, so its answers go back to their form with the reason. */
function returnRefusedAnswers(
    name: string,
    answers: ScenarioAnswers,
    suggested: ProposedScenario | null,
    refusal: ScenarioRefusal,
) {
    const store = getStore();
    const key = suggested?.title ?? null;
    const isAgentShown = store.view.type === "agent" && store.view.name === name;

    store.dropRefusedAgent(name);
    store.saveScenarioDraft(key, {
        answers,
        confirmedCount: DATA_RULE_STEP,
        acceptedRule: toDataRule(answers),
        refusal,
    });

    if (isAgentShown) {
        store.showView({ type: "scenario", key });
    }
}

function sendAnswers(chatId: AgentChatId, answers: PlannerAnswer[]) {
    const turn: PlannerAnswersTurn = { kind: "answers", id: createTurnId(), answers };
    const prompt = composeAnswersPrompt(turn);

    return runTurn(chatId, { userTurn: turn, isOpening: false }, (slug, signal) =>
        chatId === null
            ? api.services.agentPlanner.proposalAsk(slug, { prompt }, signal)
            : api.services.agentPlanner.agentAsk(slug, { agent: chatId, prompt }, signal),
    );
}

export async function answerQuestions(chatId: AgentChatId, answers: PlannerAnswer[]) {
    if (!canStartTurn(chatId) || getChatPhase(selectAgentChat(getStore(), chatId)) !== "awaitingAnswers") {
        return;
    }

    await sendAnswers(chatId, answers);
}

/** Runs the failed turn again: what the operator sent, or the start that failed. */
export async function retryTurn(chatId: AgentChatId) {
    if (!canStartTurn(chatId)) {
        return;
    }

    const store = getStore();
    const chat = selectAgentChat(store, chatId);
    const latestReply = getLatestReply(chat.turns);
    const userTurn = latestReply?.isOpening ? undefined : chat.turns.findLast((turn) => turn.kind !== "planner");

    if (userTurn?.kind === "answers") {
        await sendAnswers(chatId, userTurn.answers);
        return;
    }

    if (userTurn?.kind === "prompt") {
        await sendPrompt(chatId, userTurn.text);
        return;
    }

    if (chatId === null) {
        await (store.hasPlan ? sendPrompt(null, composeContinuePrompt()) : startProposal());
        return;
    }

    const pending = store.pendingScenarios[chatId];

    if (chatId in store.entries || !pending) {
        await sendPrompt(chatId, composeContinuePrompt());
        return;
    }

    await runTurn(chatId, { userTurn: null, isOpening: true }, (slug, signal) =>
        api.services.agentPlanner.agentStart(slug, { agent: chatId, scenario: pending }, signal),
    );
}

export async function sendDraft(chatId: AgentChatId) {
    const store = getStore();
    const text = selectAgentChat(store, chatId).draft.trim();

    if (!text || !canStartTurn(chatId)) {
        return;
    }

    store.setDraft(chatId, "");
    await sendPrompt(chatId, text);
}

/** The server ends the turn, and its stream then ends with the stopped error frame. */
export async function stopTurn(chatId: AgentChatId) {
    const slug = getStore().slug;

    if (!slug) {
        return;
    }

    try {
        await api.services.aiAgentPlanner.stop(
            slug,
            chatId === null ? { agent: "Proposal" } : { agent: "Agent", name: chatId },
        );
    } catch (error) {
        toast.error(toError(error).message || "Could not stop the planner.");
    }
}

/** The server stops every turn of the app's planner and forgets the plan. Agents already saved to the app stay there. */
export async function startOver() {
    const store = getStore();
    const slug = store.slug;

    if (!slug || store.isSaving || store.isApplying || store.isStartingOver) {
        return;
    }

    store.setStartingOver(true);

    try {
        await api.services.aiAgentPlanner.planDiscard(slug);

        const current = getStore();
        const controllers = [current.proposalChat, ...Object.values(current.agentChats)].map(
            (chat) => chat.abortController,
        );
        // A stopped stream can end only now, and the plan read it starts must not bring the discarded plan back.
        latestPlanRead += 1;
        current.clearPlan();
        controllers.forEach((controller) => controller?.abort());
    } catch (error) {
        toast.error(toError(error).message || "Could not start over.");
    } finally {
        getStore().setStartingOver(false);
    }
}

/** An edit carries the whole configuration; what the form does not show stays as the plan has it. */
export function toPlanConfig(base: AiAgentConfiguration, review: AgentConfigurationFormData): AiAgentConfiguration {
    const payload = buildAgentConfigurationPayload({
        connection: { connectionStringName: base.connectionStringName ?? "" },
        review,
    });

    return {
        ...base,
        ...payload,
        name: base.name ?? payload.name,
        identifier: base.identifier,
        connectionStringName: base.connectionStringName,
        sampleObject: base.sampleObject ?? payload.sampleObject,
        outputSchema: base.outputSchema ?? payload.outputSchema,
        subAgents: base.subAgents ?? [],
        disabled: base.disabled ?? false,
    };
}

/** Resolves to the agent whose form has errors, if any; nothing is sent then. */
export async function savePlan(): Promise<string | null> {
    const store = getStore();
    const slug = store.slug;

    if (!slug || store.isSaving || store.isApplying || store.isStartingOver || selectIsAnyChatWorking(store)) {
        return null;
    }

    // An agent that a turn removed meanwhile has no form left to fix, so its edit is not sent.
    const edits = Object.entries(store.edits).filter(
        ([agent]) => !store.removals.includes(agent) && agent in store.entries,
    );
    const invalidAgent = edits.find(([, values]) => !editAgentConfigurationSchema.safeParse(values).success);

    if (invalidAgent) {
        return invalidAgent[0];
    }

    const changes: AiAgentPlanChange[] = [
        ...store.removals
            .filter((agent) => agent in store.entries)
            .map((agent): AiAgentPlanChange => ({ kind: "Delete", agent })),
        ...edits.map(
            ([agent, values]): AiAgentPlanChange => ({
                kind: "Edit",
                agent,
                config: toPlanConfig(store.entries[agent].config, values),
            }),
        ),
    ];
    const actionBindings = Object.fromEntries(
        edits.map(([agent, review]): [string, Record<string, WebhookBinding>] => [
            agent,
            buildActionBindings({ review }),
        ]),
    );

    if (changes.length === 0) {
        store.discardEdits();
        return null;
    }

    store.setSaving(true);

    try {
        await api.services.aiAgentPlanner.planSave(slug, { changes });
        // The edits stay until the saved plan is read, so the views never fall back to the plan from before.
        const isPlanRead = await syncPlan();
        getStore().receiveSave({ isSaved: true, issues: {}, actionBindings });

        if (isPlanRead) {
            toast.success("Saved to the plan.");
        } else {
            toast.warning("Saved to the plan, but the plan could not be read again. Reload the page to see it.");
        }
    } catch (error) {
        if (isApiError<AiAgentPlanSaveOutcome>(error) && error.status === 422 && error.details?.issues) {
            getStore().receiveSave({
                isSaved: false,
                issues: groupSaveIssues(error.details.issues, changes),
                actionBindings: {},
            });
        } else {
            toast.error(toError(error).message || "Could not save the plan.");
        }
    } finally {
        getStore().setSaving(false);
    }

    return null;
}

/** An issue's path names the change it is about, such as `changes[0].config`. */
export function groupSaveIssues(
    issues: AiAgentPlanIssue[],
    changes: AiAgentPlanChange[],
): Record<string, AiAgentPlanIssue[]> {
    const grouped: Record<string, AiAgentPlanIssue[]> = {};

    for (const issue of issues) {
        const index = /^changes\[(\d+)\]/.exec(issue.path ?? "")?.[1];
        const agent = index === undefined ? WHOLE_PLAN_ISSUES : (changes[Number(index)]?.agent ?? WHOLE_PLAN_ISSUES);

        grouped[agent] = [...(grouped[agent] ?? []), issue];
    }

    return grouped;
}

/** Saves every built agent of the plan to the app, with the webhooks of the actions added by hand. */
export async function applyPlan(connectionStringName: string): Promise<AiAgentPlannerApplyResponse> {
    const store = getStore();
    const slug = store.slug;

    if (!slug) {
        throw new Error("The planner has no app to save the agents to.");
    }

    const builtAgents = selectBuiltAgents(store);
    const actionBindings = Object.fromEntries(
        builtAgents
            .filter((entry) => (entry.config.actions ?? []).length > 0)
            .map((entry) => [entry.name, store.actionBindings[entry.name] ?? {}]),
    );

    store.setApplying(true);

    try {
        const response = await api.services.aiAgentPlanner.apply(slug, { connectionStringName, actionBindings });
        const entries = getStore().entries;
        const failures = response.agents
            .filter((agent) => agent.status === "Failed")
            .map((agent): [string, AgentApplyFailure] => [
                agent.agent,
                { reason: describeNotSaved(agent), version: entries[agent.agent]?.version ?? 0 },
            ]);

        getStore().setApplyFailures(Object.fromEntries(failures));

        return response;
    } finally {
        getStore().setApplying(false);
    }
}
