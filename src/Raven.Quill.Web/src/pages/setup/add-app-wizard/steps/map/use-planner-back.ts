import type { WizardBack } from "@/components/form/wizard/form-wizard";
import { useSetupWizardStore } from "@/pages/setup/add-app-wizard/app-wizard-store";
import { PLAN_VIEW } from "@/pages/setup/add-app-wizard/steps/map/session/planner-state";
import { selectPlan } from "@/pages/setup/add-app-wizard/steps/map/session/use-plan";

/** On an area or a collection, Back returns to the plan instead of leaving the step. */
export function usePlannerBack(): WizardBack | undefined {
    const isViewingArea = useSetupWizardStore((state) =>
        selectPlan(state).areas.some((area) => area.name === state.plannerView.area),
    );
    const showPlannerView = useSetupWizardStore((state) => state.showPlannerView);

    if (!isViewingArea) {
        return undefined;
    }

    return { label: "Back to plan", onClick: () => showPlannerView(PLAN_VIEW) };
}
