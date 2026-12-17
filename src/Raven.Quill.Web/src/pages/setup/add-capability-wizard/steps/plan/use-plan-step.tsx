import { useFormContext } from "react-hook-form";
import { useQueryClient } from "@tanstack/react-query";
import { useParams } from "react-router";
import { toast } from "sonner";
import { useShallow } from "zustand/react/shallow";
import type { WizardBack, WizardConfirmNext } from "@/components/form/wizard/form-wizard";
import { WizardHandledError } from "@/components/form/wizard/wizard-step-error";
import { invalidateAgentQueries } from "@/lib/query-invalidation";
import { formatCount, joinList } from "@/lib/format";
import type { AgentFormData } from "@/pages/setup/add-capability-wizard/capability-wizard-validation";
import { useCapabilityWizardStore } from "@/pages/setup/add-capability-wizard/capability-wizard-store";
import { getSaveAgentsBlockReason } from "@/pages/setup/add-capability-wizard/steps/plan/agent-planner-context";
import { SaveAgentsSummary } from "@/pages/setup/add-capability-wizard/steps/plan/save-agents-summary";
import {
    describeNotSaved,
    isAgentBuilt,
    selectHasSession,
    selectRegisteredEntries,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import { applyPlan } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-session";
import {
    PLAN_VIEW,
    useAgentPlannerStore,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";

type PlanStepOptions = {
    beforeNext: () => Promise<void>;
    confirmNext: WizardConfirmNext;
    isNextDisabled: boolean;
    nextNote: string | null;
    nextLabel: string;
    back: WizardBack | undefined;
};

export function usePlanStep(): PlanStepOptions {
    const { slug = "" } = useParams();
    const queryClient = useQueryClient();
    const { getValues } = useFormContext<AgentFormData>();
    const hasSession = useAgentPlannerStore(selectHasSession);
    const entries = useAgentPlannerStore(useShallow(selectRegisteredEntries));
    const blockReason = useAgentPlannerStore((state) =>
        selectHasSession(state) ? getSaveAgentsBlockReason(state) : null,
    );
    const isPlanView = useAgentPlannerStore((state) => state.view.type === "plan");
    const showView = useAgentPlannerStore((state) => state.showView);
    const setSavedAgents = useCapabilityWizardStore((store) => store.setSavedAgents);
    const agents = entries.filter(isAgentBuilt);
    const skipped = entries.filter((entry) => !isAgentBuilt(entry));
    const agentCount = formatCount(agents.length, "agent");

    const showNotSaved = (failed: string[], saved: string[]) => {
        const { view } = useAgentPlannerStore.getState();

        if (view.type !== "agent" || !failed.includes(view.name)) {
            showView(PLAN_VIEW);
        }

        toast.error(
            failed.length === 1 ? `Agent "${failed[0]}" was not saved` : `${failed.length} agents were not saved`,
            { description: saved.length > 0 ? `Saved: ${joinList(saved)}.` : undefined },
        );
    };

    const beforeNext = async () => {
        const response = await applyPlan(getValues("connection.connectionStringName"));
        const saved = response.agents.filter((agent) => agent.status === "Saved" && agent.agentId);
        const failed = response.agents.filter((agent) => agent.status === "Failed");

        void invalidateAgentQueries(queryClient, slug);

        if (failed.length > 0) {
            showNotSaved(
                failed.map((agent) => agent.agent),
                saved.map((agent) => agent.agent),
            );
            // The planner shows each failure on its agent, where the operator fixes it and saves again.
            throw new WizardHandledError(failed);
        }

        if (saved.length === 0) {
            const reasons = response.agents.map((agent) => `${agent.agent}: ${describeNotSaved(agent)}`);
            throw new Error(`No agent was saved. ${joinList(reasons)}`);
        }

        setSavedAgents(
            saved.map((agent) => ({ agentId: agent.agentId ?? "", name: agent.agent })),
            response.agents,
        );
        toast.success(saved.length === 1 ? `Agent "${saved[0].agent}" saved` : `${saved.length} agents saved`);
    };

    return {
        beforeNext,
        confirmNext: {
            isRequired: true,
            variant: "primary",
            size: "lg",
            title: `Save ${agentCount} to your app?`,
            description:
                agents.length === 1
                    ? "People who use your app can chat with this agent. It reads the data listed under it and can show that data in its answers."
                    : "People who use your app can chat with these agents. Each one reads the data listed under it and can show that data in its answers.",
            content: <SaveAgentsSummary agents={agents} skipped={skipped} />,
            confirmLabel: `Save ${agentCount}`,
        },
        isNextDisabled: !hasSession || blockReason !== null,
        nextNote: blockReason,
        nextLabel: "Save agents",
        back: isPlanView ? undefined : { label: "Back to plan", onClick: () => showView(PLAN_VIEW) },
    };
}
