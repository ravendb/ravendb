import { createContext, useContext, type RefObject } from "react";
import { joinList } from "@/lib/format";
import {
    selectAgentsWithoutWebhooks,
    selectBuiltAgents,
    selectHasUnsavedEdits,
    selectIsChatWorking,
    selectWorkingChats,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import { useAgentPlannerStore } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";
import type { AgentChatId } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";

type AgentPlannerWorkspaceValue = {
    composerRef: RefObject<HTMLTextAreaElement | null>;
    /** The wizard is finishing the step; nothing in the planner may start a turn or change the plan meanwhile. */
    isBusy: boolean;
};

export const AgentPlannerWorkspaceContext = createContext<AgentPlannerWorkspaceValue | null>(null);

export function useAgentPlannerWorkspace(): AgentPlannerWorkspaceValue {
    const workspace = useContext(AgentPlannerWorkspaceContext);

    if (workspace === null) {
        throw new Error("useAgentPlannerWorkspace must be used inside AgentPlannerWorkspace");
    }

    return workspace;
}

/** A save and the turns exclude each other, and unsaved edits would go stale under a new turn. */
function useIsPlanLocked(): boolean {
    const isSaving = useAgentPlannerStore((state) => state.isSaving);
    const isApplying = useAgentPlannerStore((state) => state.isApplying);
    const isStartingOver = useAgentPlannerStore((state) => state.isStartingOver);
    const { isBusy } = useAgentPlannerWorkspace();

    return isSaving || isApplying || isStartingOver || isBusy;
}

export function useCanSendMessage(chatId: AgentChatId): boolean {
    const isLocked = useIsPlanLocked();
    const hasUnsavedEdits = useAgentPlannerStore(selectHasUnsavedEdits);
    const isWorking = useAgentPlannerStore((state) => selectIsChatWorking(state, chatId));

    return !isLocked && !hasUnsavedEdits && !isWorking;
}

/** An agent's own turn keeps its form and its removal off; the others' turns only hold back the save. */
export function useCanEditAgent(name: string): boolean {
    const isLocked = useIsPlanLocked();
    const isWorking = useAgentPlannerStore((state) => selectIsChatWorking(state, name));

    return !isLocked && !isWorking;
}

/** Why the agents cannot be saved to the app yet; null when they can. */
export function getSaveAgentsBlockReason(state: Parameters<typeof selectWorkingChats>[0]): string | null {
    if (state.isStartingOver) {
        return "Wait for the planner to start over.";
    }

    const workingChats = selectWorkingChats(state);

    if (workingChats.includes(null)) {
        return "Wait for the planner to finish.";
    }

    if (workingChats.length > 0) {
        return "Wait for the agent creator to finish.";
    }

    if (selectHasUnsavedEdits(state)) {
        return "Save or discard your changes first.";
    }

    if (state.isSaving) {
        return "Wait for the plan to save.";
    }

    if (selectBuiltAgents(state).length === 0) {
        return "Build an agent first.";
    }

    const agentsWithoutWebhooks = selectAgentsWithoutWebhooks(state);

    if (agentsWithoutWebhooks.length > 0) {
        return `Enter the webhook URLs of the actions of ${joinList(agentsWithoutWebhooks)}, then save the plan.`;
    }

    return null;
}

/** Why Build cannot start an agent now; empty when it can. */
export function useBuildBlockReason(): string {
    const { isBusy } = useAgentPlannerWorkspace();
    const hasUnsavedEdits = useAgentPlannerStore(selectHasUnsavedEdits);
    const isSaving = useAgentPlannerStore((state) => state.isSaving);
    const isApplying = useAgentPlannerStore((state) => state.isApplying);
    const isStartingOver = useAgentPlannerStore((state) => state.isStartingOver);

    if (hasUnsavedEdits) {
        return "Save or discard your changes first.";
    }

    if (isSaving) {
        return "Wait for the plan to save.";
    }

    if (isStartingOver) {
        return "Wait for the planner to start over.";
    }

    return isApplying || isBusy ? "Wait for the agents to be saved to the app." : "";
}
