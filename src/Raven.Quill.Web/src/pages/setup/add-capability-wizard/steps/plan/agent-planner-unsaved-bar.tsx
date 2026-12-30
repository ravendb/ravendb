import { toast } from "sonner";
import { useAgentPlannerWorkspace } from "@/pages/setup/add-capability-wizard/steps/plan/agent-planner-context";
import {
    selectIsAnyChatWorking,
    selectUnsavedCount,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import {
    savePlan,
    WHOLE_PLAN_ISSUES,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-session";
import { useAgentPlannerStore } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";
import { PlannerUnsavedBar } from "@/pages/setup/planner/planner-unsaved-bar";
import { PlannerProblems } from "@/pages/setup/planner/planner-problems";

/** Stays at the top while the page scrolls, so Save plan and Discard stay in reach. */
export function AgentPlannerUnsavedBar() {
    const { isBusy } = useAgentPlannerWorkspace();
    const unsavedCount = useAgentPlannerStore(selectUnsavedCount);
    const isWorking = useAgentPlannerStore(selectIsAnyChatWorking);
    const isSaving = useAgentPlannerStore((state) => state.isSaving);
    const planIssues = useAgentPlannerStore((state) => state.saveIssues[WHOLE_PLAN_ISSUES]);
    const discardEdits = useAgentPlannerStore((state) => state.discardEdits);
    const showView = useAgentPlannerStore((state) => state.showView);
    const requestValidation = useAgentPlannerStore((state) => state.requestValidation);

    if (unsavedCount === 0) {
        return null;
    }

    const save = async () => {
        const invalidAgent = await savePlan();

        if (invalidAgent) {
            showView({ type: "agent", name: invalidAgent });
            requestValidation();
            toast.error(`Fix the ${invalidAgent} agent before saving.`);
        }
    };

    return (
        <div className="sticky top-0 z-10 -mx-1 bg-background px-1 py-1">
            <PlannerUnsavedBar
                unsavedCount={unsavedCount}
                note={
                    isWorking
                        ? "Save once the conversations are done; the planner is working on the plan."
                        : "Nothing reaches the plan until you save."
                }
                isSaving={isSaving}
                isSaveDisabled={isWorking || isBusy}
                onDiscard={discardEdits}
                onSave={() => void save()}
            >
                {planIssues && <PlannerProblems problems={planIssues.map((issue) => issue.message)} />}
            </PlannerUnsavedBar>
        </div>
    );
}
