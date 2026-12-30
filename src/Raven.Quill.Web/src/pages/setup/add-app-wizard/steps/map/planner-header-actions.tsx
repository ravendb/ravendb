import type { WizardHeaderComponentProps } from "@/components/form/wizard/form-wizard";
import { useSetupWizardStore } from "@/pages/setup/add-app-wizard/app-wizard-store";
import { selectHasSession, selectIsAnyChatWorking } from "@/pages/setup/add-app-wizard/steps/map/session/planner-state";
import { PlannerHeaderButtons } from "@/pages/setup/planner/planner-header-buttons";

export function PlannerHeaderActions({ isBusy }: WizardHeaderComponentProps) {
    const hasSession = useSetupWizardStore(selectHasSession);
    const isWorking = useSetupWizardStore(selectIsAnyChatWorking);
    const isSaving = useSetupWizardStore((state) => state.plannerIsSaving);
    const isChatOpen = useSetupWizardStore((state) => state.plannerIsChatOpen);
    const setPlannerChatOpen = useSetupWizardStore((state) => state.setPlannerChatOpen);
    const startPlannerOver = useSetupWizardStore((state) => state.startPlannerOver);

    if (!hasSession) {
        return null;
    }

    return (
        <PlannerHeaderButtons
            isChatOpen={isChatOpen}
            isWorking={isWorking}
            canStartOver={!isWorking && !isSaving && !isBusy}
            startOverDescription="This clears every conversation, the plan and your edits, including the built collections. The tables you selected stay as they are. This cannot be undone."
            onOpenChat={() => setPlannerChatOpen(true)}
            onStartOver={startPlannerOver}
        />
    );
}
