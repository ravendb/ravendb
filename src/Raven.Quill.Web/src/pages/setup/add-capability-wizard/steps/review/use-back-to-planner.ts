import type { WizardBack } from "@/components/form/wizard/form-wizard";
import { useCapabilityWizardStore } from "@/pages/setup/add-capability-wizard/capability-wizard-store";
import type { AgentStepId } from "@/pages/setup/add-capability-wizard/capability-wizard-validation";

/** The manual form is opened from the planner, which is not a step of the manual flow, so Back returns there. */
export function useBackToPlanner(): WizardBack<AgentStepId> {
    const setAgentMode = useCapabilityWizardStore((state) => state.setAgentMode);

    return {
        label: "Back to the planner",
        onClick: ({ goToStep }) => {
            setAgentMode("planner");
            goToStep("plan");
        },
    };
}
