import { useRef } from "react";
import { useSetupWizardStore } from "@/pages/setup/add-app-wizard/app-wizard-store";
import { AreaView } from "@/pages/setup/add-app-wizard/steps/map/area/area-view";
import { PlannerChat } from "@/pages/setup/add-app-wizard/steps/map/chat/planner-chat";
import { CollectionPage } from "@/pages/setup/add-app-wizard/steps/map/collection/collection-page";
import { PlanView } from "@/pages/setup/add-app-wizard/steps/map/plan/plan-view";
import { PlannerWorkspaceContext } from "@/pages/setup/add-app-wizard/steps/map/planner-workspace-context";
import { isMapped, type Plan } from "@/pages/setup/add-app-wizard/steps/map/session/planner-plan";
import { usePlan } from "@/pages/setup/add-app-wizard/steps/map/session/use-plan";
import { PlannerWorkspaceLayout } from "@/pages/setup/planner/planner-workspace-layout";

export function PlannerWorkspace({ isBusy, onChangeSelection }: { isBusy: boolean; onChangeSelection: () => void }) {
    const plan = usePlan();
    const isChatOpen = useSetupWizardStore((state) => state.plannerIsChatOpen);
    const composerRef = useRef<HTMLTextAreaElement>(null);

    return (
        <PlannerWorkspaceContext.Provider value={{ composerRef, isBusy, changeSelection: onChangeSelection }}>
            <PlannerWorkspaceLayout
                isChatOpen={isChatOpen}
                main={<PlannerMainView plan={plan} />}
                chat={<PlannerChat plan={plan} />}
            />
        </PlannerWorkspaceContext.Provider>
    );
}

/** A viewed area or collection that left the plan falls back to its parent. */
function PlannerMainView({ plan }: { plan: Plan }) {
    const view = useSetupWizardStore((state) => state.plannerView);
    const area = plan.areas.find((candidate) => candidate.name === view.area);
    const collection = area?.collections.find((candidate) => candidate.name === view.collection);

    return (
        <div className="h-full min-h-0 flex-1 overflow-y-auto">
            {collection && isMapped(collection) ? (
                <CollectionPage key={collection.name} collection={collection} />
            ) : area ? (
                <AreaView key={area.name} plan={plan} area={area} />
            ) : (
                <PlanView plan={plan} />
            )}
        </div>
    );
}
