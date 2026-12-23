import { ArrowRight } from "lucide-react";
import { Button } from "@/components/shadcn/ui/button";
import { formatCount, joinList } from "@/lib/format";
import { useSetupWizardStore } from "@/pages/setup/add-app-wizard/app-wizard-store";
import { PlannerBuildButton } from "@/pages/setup/planner/planner-build-button";
import { countBuilt, type Plan, type PlanArea } from "@/pages/setup/add-app-wizard/steps/map/session/planner-plan";
import { useBuildBlockReason, usePlannerActions } from "@/pages/setup/add-app-wizard/steps/map/use-planner-actions";
import { PlannerStatusLine } from "@/pages/setup/planner/planner-status-line";
import { getChatPhase, getPendingQuestions } from "@/pages/setup/planner/session/planner-turns";

export function PlanStatusLine({ plan }: { plan: Plan }) {
    const actions = usePlannerActions();
    const buildBlockReason = useBuildBlockReason();
    const proposalChat = useSetupWizardStore((state) => state.plannerProposalChat);
    const hasProposal = useSetupWizardStore((state) => state.plannerProposal !== null);
    const tableCount = useSetupWizardStore((state) => state.plannerSelectedTables?.length ?? 0);
    const catalogName = useSetupWizardStore((state) => state.discoverResult?.catalogName);
    const setPlannerChatOpen = useSetupWizardStore((state) => state.setPlannerChatOpen);

    const phase = getChatPhase(proposalChat);
    const collections = plan.collections.filter((collection) => collection.state !== "removed");
    const builtCount = countBuilt(collections);
    const built = `${builtCount} of ${collections.length} built`;
    const areasToBuild = plan.areas.filter((area) => area.pendingCollections.length > 0 && !area.isBuilding);
    const buildingAreas = plan.areas.filter((area) => area.isBuilding);
    const failed = collections.filter((collection) => collection.state === "failed");
    const buildFirst = (area: PlanArea | undefined, isPrimary: boolean) =>
        area && (
            <PlannerBuildButton
                label={`Build ${area.name}`}
                blockReason={buildBlockReason}
                isPrimary={isPrimary}
                onBuild={() => actions.buildAndOpenArea(area)}
            />
        );

    if (phase === "working") {
        return hasProposal ? (
            <PlannerStatusLine tone="working" title="Updating the plan" text="The planner is working on the plan." />
        ) : (
            <PlannerStatusLine
                tone="working"
                title={`Reading ${formatCount(tableCount, "table")}${catalogName ? ` from ${catalogName}` : ""}`}
                text="The planner reads names, columns, types and keys, never your data. Collections show up here as it suggests them."
            />
        );
    }

    if (!hasProposal) {
        return (
            <PlannerStatusLine tone="idle" title="The planner stopped" text="It stopped before it proposed a plan." />
        );
    }

    if (phase === "awaitingAnswers") {
        const questionCount = getPendingQuestions(proposalChat).length;

        return (
            <PlannerStatusLine
                tone="ask"
                title={
                    questionCount === 1 ? "The planner has a question" : `The planner has ${questionCount} questions`
                }
                text="Answer them in the chat. The questions settle the conventions before any area starts."
                action={
                    <Button size="sm" onClick={() => setPlannerChatOpen(true)}>
                        Answer in the chat
                        <ArrowRight data-icon="inline-end" />
                    </Button>
                }
            />
        );
    }

    if (buildingAreas.length > 0) {
        return (
            <PlannerStatusLine
                tone="working"
                title={`Building ${describeAreas(buildingAreas)}`}
                text="Open the area to watch it build. Areas build one at a time, so the others wait until it is done."
            />
        );
    }

    if (failed.length > 0) {
        const failedArea = failed[0].area;

        return (
            <PlannerStatusLine
                tone="problem"
                title={`${built}, ${joinList(failed.map((collection) => collection.name))} failed`}
                text={`Fix it in its area, or carry on without it${areasToBuild.length > 0 ? " and build the next area" : ""}. Only built collections go to the app.`}
                action={
                    <>
                        <Button variant="outline" size="sm" onClick={() => actions.openArea(failedArea)}>
                            Open {failedArea}
                            <ArrowRight data-icon="inline-end" />
                        </Button>
                        {buildFirst(areasToBuild[0], false)}
                    </>
                }
            />
        );
    }

    if (builtCount === 0) {
        return (
            <PlannerStatusLine
                tone="next"
                title="The plan is ready"
                text="Build an area to map its collections. Each area builds in its own chat, one area at a time."
                action={buildFirst(areasToBuild[0], true)}
            />
        );
    }

    if (areasToBuild.length > 0) {
        const verb = areasToBuild.length === 1 ? "is" : "are";
        const pronoun = areasToBuild.length === 1 ? "it" : "them";

        return (
            <PlannerStatusLine
                tone="next"
                title={built}
                text={`${describeAreas(areasToBuild)} ${verb} not built yet. Build ${pronoun}, or create the app without ${pronoun}.`}
                action={buildFirst(areasToBuild[0], false)}
            />
        );
    }

    return (
        <PlannerStatusLine
            tone="done"
            title="Ready to create the app"
            text={`${formatCount(builtCount, "collection")} ${builtCount === 1 ? "goes" : "go"} to the app.`}
        />
    );
}

function describeAreas(areas: PlanArea[]): string {
    return areas.length <= 2 ? joinList(areas.map((area) => area.name)) : formatCount(areas.length, "area");
}
