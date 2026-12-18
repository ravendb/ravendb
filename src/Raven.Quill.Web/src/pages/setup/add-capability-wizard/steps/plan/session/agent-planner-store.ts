import { create } from "zustand";
import type {
    AiAgentPlanGetResponse,
    AiAgentPlanIssue,
    AiAgentPlannerFrame,
    ProposedScenario,
    WebhookBinding,
} from "@/api/generated/server-api";
import type { AgentConfigurationFormData } from "@/pages/setup/add-capability-wizard/capability-wizard-validation";
import {
    applyAgentPlannerFrame,
    applyStoredAgentPlan,
    EMPTY_AGENT_CHAT,
    endAgentPlannerTurn,
    omitKey,
    updateAgentChat,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-frames";
import type {
    AgentApplyFailure,
    AgentChatId,
    AgentPlannerState,
    AgentPlannerView,
    AgentPromptTurn,
    ScenarioDraft,
    ScenarioKey,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";
import {
    createReplyTurn,
    type PlannerAnswersTurn,
    type PlannerTurnEnding,
} from "@/pages/setup/planner/session/planner-turns";

export const PLAN_VIEW: AgentPlannerView = { type: "plan" };

type AgentPlannerActions = {
    openSession: (slug: string) => void;
    beginTurn: (turn: {
        chatId: AgentChatId;
        userTurn: AgentPromptTurn | PlannerAnswersTurn | null;
        controller: AbortController;
        isOpening: boolean;
    }) => void;
    receiveFrame: (chatId: AgentChatId, frame: AiAgentPlannerFrame) => void;
    endTurn: (chatId: AgentChatId, ending: PlannerTurnEnding) => void;
    receivePlan: (response: AiAgentPlanGetResponse) => void;
    setDraft: (chatId: AgentChatId, draft: string) => void;
    addPendingScenario: (agent: string, scenario: ProposedScenario) => void;
    dropPendingScenario: (agent: string) => void;
    /** The server refused to start its build, so the agent never joined the plan. */
    dropRefusedAgent: (agent: string) => void;
    saveScenarioDraft: (key: ScenarioKey, draft: ScenarioDraft) => void;
    stageEdit: (agent: string, values: AgentConfigurationFormData | null) => void;
    toggleRemoval: (agent: string) => void;
    discardEdits: () => void;
    requestValidation: () => void;
    setSaving: (isSaving: boolean) => void;
    receiveSave: (outcome: {
        isSaved: boolean;
        issues: Record<string, AiAgentPlanIssue[]>;
        actionBindings: Record<string, Record<string, WebhookBinding>>;
    }) => void;
    setApplying: (isApplying: boolean) => void;
    setApplyFailures: (applyFailures: Record<string, AgentApplyFailure>) => void;
    setStartingOver: (isStartingOver: boolean) => void;
    showView: (view: AgentPlannerView) => void;
    setChatOpen: (isOpen: boolean) => void;
    /** Leaves the planner as it is before its first turn; a running stream must be stopped first. */
    clearPlan: () => void;
    reset: () => void;
};

export const initialAgentPlannerState: AgentPlannerState = {
    slug: null,
    hasPlan: false,
    scenarios: null,
    entries: {},
    retrying: {},
    pendingScenarios: {},
    proposalChat: EMPTY_AGENT_CHAT,
    agentChats: {},
    drafts: {},
    edits: {},
    removals: [],
    discardCount: 0,
    validationRequestCount: 0,
    actionBindings: {},
    saveIssues: {},
    applyFailures: {},
    isSaving: false,
    isApplying: false,
    isStartingOver: false,
    view: PLAN_VIEW,
    isChatOpen: true,
};

export function toDraftKey(key: ScenarioKey): string {
    return key ?? "";
}

/** A suggested scenario goes by the name the operator confirmed for it. */
export function selectScenarioName(state: AgentPlannerState, key: string): string {
    return state.drafts[toDraftKey(key)]?.answers.name.trim() || key;
}

export const useAgentPlannerStore = create<AgentPlannerState & AgentPlannerActions>((set, get) => ({
    ...initialAgentPlannerState,

    openSession: (slug) => {
        if (get().slug !== slug) {
            abortStreams(get());
            set({ ...initialAgentPlannerState, slug });
        }
    },

    beginTurn: ({ chatId, userTurn, controller, isOpening }) =>
        set((state) =>
            updateAgentChat(state, chatId, (chat) => ({
                ...chat,
                turns: [...chat.turns, ...(userTurn ? [userTurn] : []), createReplyTurn(isOpening)],
                abortController: controller,
            })),
        ),

    receiveFrame: (chatId, frame) => set((state) => applyAgentPlannerFrame(state, chatId, frame)),

    endTurn: (chatId, ending) => set((state) => endAgentPlannerTurn(state, chatId, ending)),

    receivePlan: (response) => set((state) => applyStoredAgentPlan(state, response)),

    setDraft: (chatId, draft) => set((state) => updateAgentChat(state, chatId, (chat) => ({ ...chat, draft }))),

    addPendingScenario: (agent, scenario) =>
        set((state) => ({ pendingScenarios: { ...state.pendingScenarios, [agent]: scenario } })),

    dropPendingScenario: (agent) => set((state) => ({ pendingScenarios: omitKey(state.pendingScenarios, agent) })),

    dropRefusedAgent: (agent) =>
        set((state) => ({
            pendingScenarios: omitKey(state.pendingScenarios, agent),
            agentChats: omitKey(state.agentChats, agent),
        })),

    saveScenarioDraft: (key, draft) => set((state) => ({ drafts: { ...state.drafts, [toDraftKey(key)]: draft } })),

    // A save issue points at a field by its index, which any edit can shift, so the agent's issues are dropped.
    stageEdit: (agent, values) =>
        set((state) => ({
            edits: values ? { ...state.edits, [agent]: values } : omitKey(state.edits, agent),
            saveIssues: omitKey(state.saveIssues, agent),
        })),

    toggleRemoval: (agent) =>
        set((state) => ({
            removals: state.removals.includes(agent)
                ? state.removals.filter((name) => name !== agent)
                : [...state.removals, agent],
        })),

    discardEdits: () =>
        set((state) => ({ edits: {}, removals: [], saveIssues: {}, discardCount: state.discardCount + 1 })),

    requestValidation: () => set((state) => ({ validationRequestCount: state.validationRequestCount + 1 })),

    setSaving: (isSaving) => set({ isSaving }),

    receiveSave: ({ isSaved, issues, actionBindings }) =>
        set((state) =>
            isSaved
                ? {
                      edits: {},
                      removals: [],
                      saveIssues: {},
                      discardCount: state.discardCount + 1,
                      actionBindings: { ...state.actionBindings, ...actionBindings },
                  }
                : { saveIssues: issues },
        ),

    setApplying: (isApplying) => set({ isApplying }),

    setApplyFailures: (applyFailures) => set({ applyFailures }),

    setStartingOver: (isStartingOver) => set({ isStartingOver }),

    showView: (view) => set({ view }),

    setChatOpen: (isChatOpen) => set({ isChatOpen }),

    clearPlan: () => set((state) => ({ ...initialAgentPlannerState, slug: state.slug })),

    reset: () => {
        abortStreams(get());
        set(initialAgentPlannerState);
    },
}));

/** Leaving disconnects the streams only; the turns go on on the server until they end or the plan is discarded. */
function abortStreams(state: AgentPlannerState) {
    state.proposalChat.abortController?.abort();
    Object.values(state.agentChats).forEach((chat) => chat.abortController?.abort());
}
