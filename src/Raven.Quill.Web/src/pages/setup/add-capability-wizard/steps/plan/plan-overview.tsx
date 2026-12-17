import { useQuery } from "@tanstack/react-query";
import { TriangleAlert } from "lucide-react";
import { useParams } from "react-router";
import { useShallow } from "zustand/react/shallow";
import { api } from "@/api/api";
import { Alert, AlertDescription } from "@/components/shadcn/ui/alert";
import { Spinner } from "@/components/shadcn/ui/spinner";
import { Heading, Text } from "@/components/typography";
import { AgentPlannerUnsavedBar } from "@/pages/setup/add-capability-wizard/steps/plan/agent-planner-unsaved-bar";
import {
    AgentCard,
    OwnScenarioCard,
    ScenarioCard,
    ScenarioSkeletons,
} from "@/pages/setup/add-capability-wizard/steps/plan/plan-cards";
import { PlanSection } from "@/pages/setup/add-capability-wizard/steps/plan/plan-section";
import { PlanStatus } from "@/pages/setup/add-capability-wizard/steps/plan/plan-status";
import {
    selectOpenScenarios,
    selectRegisteredEntries,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import { useAgentPlannerStore } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";
import { isChatWorking } from "@/pages/setup/planner/session/planner-turns";

export function PlanOverview() {
    const agents = useAgentPlannerStore(useShallow(selectRegisteredEntries));
    const scenarios = useAgentPlannerStore(useShallow(selectOpenScenarios));
    const isProposing = useAgentPlannerStore((state) => isChatWorking(state.proposalChat));
    const hasProposedScenarios = useAgentPlannerStore((state) => state.scenarios !== null);

    return (
        <div className="mx-auto flex w-full max-w-280 flex-col gap-4 px-4 py-5 2xl:px-7">
            <Heading as="h2" variant="section">
                Scenarios
            </Heading>
            <PlanStatus />
            <DataLoadingNotice />
            <AgentPlannerUnsavedBar />

            {agents.length > 0 && (
                <PlanSection title="Agents" count={agents.length}>
                    {agents.map((entry) => (
                        <AgentCard key={entry.name} entry={entry} />
                    ))}
                </PlanSection>
            )}

            {(isProposing || scenarios.length > 0) && (
                <PlanSection
                    title="Suggestions"
                    count={scenarios.length}
                    status={
                        isProposing && (
                            <Text as="span" variant="caption" role="status" className="flex items-center gap-1.5">
                                <Spinner className="size-3.5 text-primary-strong" aria-hidden="true" />
                                Proposing scenarios…
                            </Text>
                        )
                    }
                >
                    {scenarios.map((scenario, index) => (
                        <ScenarioCard key={scenario.title ?? `untitled-${index}`} scenario={scenario} />
                    ))}
                    {isProposing && !hasProposedScenarios && <ScenarioSkeletons />}
                </PlanSection>
            )}

            <OwnScenarioCard />
        </div>
    );
}

function DataLoadingNotice() {
    const { slug = "" } = useParams();
    const collectionsQuery = useQuery(api.queries.aiAgentPlanner.collections(slug));
    const isLoadingData = collectionsQuery.data?.some((collection) => !collection.initialLoadCompleted) ?? false;

    if (!isLoadingData) {
        return null;
    }

    return (
        <Alert variant="warning" role="note">
            <TriangleAlert aria-hidden="true" />
            <AlertDescription>The counts are incomplete: data is still loading into some collections.</AlertDescription>
        </Alert>
    );
}
