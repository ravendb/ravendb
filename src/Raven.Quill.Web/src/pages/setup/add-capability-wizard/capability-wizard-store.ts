import { create } from "zustand";
import type { AiAgentPlannerAppliedAgent } from "@/api/generated/server-api";

export type CreatedAgent = {
    agentId: string;
    name: string;
};

/** The planner may build many agents; an agent configured by hand is one. */
export type AgentMode = "planner" | "manual";

export type CapabilityWizardState = {
    agentMode: AgentMode;
    setAgentMode: (mode: AgentMode) => void;
    /** The agents this wizard run saved to the app, which the channels step connects. */
    createdAgents: CreatedAgent[];
    /** What Save agents did with each agent of the plan, failures included. Empty for an agent configured by hand. */
    applyResults: AiAgentPlannerAppliedAgent[];
    setSavedAgents: (createdAgents: CreatedAgent[], applyResults: AiAgentPlannerAppliedAgent[]) => void;
    hasEditedIdentifier: boolean;
    setHasEditedIdentifier: (hasEdited: boolean) => void;
    reset: () => void;
};

const initialState: Pick<
    CapabilityWizardState,
    "agentMode" | "createdAgents" | "applyResults" | "hasEditedIdentifier"
> = {
    agentMode: "planner",
    createdAgents: [],
    applyResults: [],
    hasEditedIdentifier: false,
};

export const useCapabilityWizardStore = create<CapabilityWizardState>((set) => ({
    ...initialState,
    setAgentMode: (agentMode) => set({ agentMode }),
    setSavedAgents: (createdAgents, applyResults) => set({ createdAgents, applyResults }),
    setHasEditedIdentifier: (hasEditedIdentifier) => set({ hasEditedIdentifier }),
    reset: () => set(initialState),
}));
