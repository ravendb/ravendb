import type { WizardHeaderComponentProps } from "@/components/form/wizard/form-wizard";
import { Button } from "@/components/shadcn/ui/button";
import { useCapabilityWizardStore } from "@/pages/setup/add-capability-wizard/capability-wizard-store";
import { AgentConfigurationTab } from "@/pages/setup/add-capability-wizard/steps/review/agent-configuration-tab";

export function ReviewAgentStep() {
    return <AgentConfigurationTab />;
}

export function BackToPlannerAction({ isBusy, goToStep }: WizardHeaderComponentProps) {
    const setAgentMode = useCapabilityWizardStore((state) => state.setAgentMode);

    return (
        <Button
            variant="outline"
            size="sm"
            disabled={isBusy}
            onClick={() => {
                setAgentMode("planner");
                goToStep("plan");
            }}
        >
            Back to the planner
        </Button>
    );
}
