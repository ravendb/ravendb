import { toast } from "sonner";
import { Button } from "@/components/shadcn/ui/button";
import { useSetupWizardStore } from "@/pages/setup/add-app-wizard/app-wizard-store";
import { tablesSchema } from "@/pages/setup/add-app-wizard/app-wizard-validation";
import { mapDtoTableToForm } from "@/pages/setup/add-app-wizard/steps/map-tables/map-tables-dto";
import { PlanWarning } from "@/pages/setup/add-app-wizard/steps/map/plan/plan-collection-parts";
import { usePlannerWorkspace } from "@/pages/setup/add-app-wizard/steps/map/planner-workspace-context";
import { WHOLE_PLAN_ISSUES } from "@/pages/setup/add-app-wizard/steps/map/session/planner-edits";
import {
    selectIsAnyChatWorking,
    selectUnsavedCount,
} from "@/pages/setup/add-app-wizard/steps/map/session/planner-state";
import { usePlannerActions } from "@/pages/setup/add-app-wizard/steps/map/use-planner-actions";
import { PlannerEditsDisabledNote, PlannerUnsavedBar } from "@/pages/setup/planner/planner-unsaved-bar";
import { PlannerProblems } from "@/pages/setup/planner/planner-problems";

export function PlannerUnsavedChanges() {
    const { isBusy } = usePlannerWorkspace();
    const { session, openCollection } = usePlannerActions();
    const unsavedCount = useSetupWizardStore(selectUnsavedCount);
    const isWorking = useSetupWizardStore(selectIsAnyChatWorking);
    const isSaving = useSetupWizardStore((state) => state.plannerIsSaving);
    const planIssues = useSetupWizardStore((state) => state.plannerSaveIssues[WHOLE_PLAN_ISSUES]);
    const warnings = useSetupWizardStore((state) => state.plannerSaveWarnings);
    const discardPlannerEdits = useSetupWizardStore((state) => state.discardPlannerEdits);
    const dismissPlannerSaveWarnings = useSetupWizardStore((state) => state.dismissPlannerSaveWarnings);

    // The editor checks a mapping's structure as it is typed; a collection left with errors is opened
    // again instead of being sent for the server to refuse.
    const save = () => {
        const edits = useSetupWizardStore.getState().plannerEdits;
        const invalid = Object.entries(edits).find(
            ([, edit]) => edit.config && !tablesSchema.safeParse([mapDtoTableToForm(edit.config)]).success,
        );

        if (invalid) {
            const [collection, edit] = invalid;

            openCollection(edit.area, collection);
            toast.error(`Fix the mapping of ${collection} before saving.`);
            return;
        }

        void session.save();
    };

    if (unsavedCount === 0) {
        return warnings.length > 0 ? (
            <PlanWarning>
                <div className="flex flex-col gap-1">
                    {warnings.map((warning, index) => (
                        <span key={index}>{warning}</span>
                    ))}
                    <Button variant="link" className="h-auto self-start p-0" onClick={dismissPlannerSaveWarnings}>
                        Dismiss
                    </Button>
                </div>
            </PlanWarning>
        ) : null;
    }

    return (
        <PlannerUnsavedBar
            unsavedCount={unsavedCount}
            note={
                isWorking
                    ? "Save once the conversation is done; the planner is working on the plan."
                    : "Nothing reaches the plan until you save."
            }
            isSaving={isSaving}
            isSaveDisabled={isWorking || isBusy}
            onDiscard={discardPlannerEdits}
            onSave={save}
        >
            {planIssues && <PlannerProblems problems={planIssues.map((issue) => issue.message)} />}
        </PlannerUnsavedBar>
    );
}

export function EditsDisabledNote() {
    const isWorking = useSetupWizardStore(selectIsAnyChatWorking);

    return isWorking ? <PlannerEditsDisabledNote /> : null;
}
