import { useRef } from "react";
import { useQuery } from "@tanstack/react-query";
import { useParams } from "react-router";
import type { WizardBodyComponentProps, WizardHeaderComponentProps } from "@/components/form/wizard/form-wizard";
import { Button } from "@/components/shadcn/ui/button";
import { Heading, Text } from "@/components/typography";
import { toError } from "@/components/form/wizard/wizard-step-error";
import { useCapabilityWizardStore } from "@/pages/setup/add-capability-wizard/capability-wizard-store";
import type { AgentStepId } from "@/pages/setup/add-capability-wizard/capability-wizard-validation";
import { AgentPlannerWorkspaceContext } from "@/pages/setup/add-capability-wizard/steps/plan/agent-planner-context";
import { AgentPlannerStart } from "@/pages/setup/add-capability-wizard/steps/plan/agent-planner-start";
import { AgentView } from "@/pages/setup/add-capability-wizard/steps/plan/agent-view";
import { AgentPlannerChat } from "@/pages/setup/add-capability-wizard/steps/plan/chat/agent-planner-chat";
import { PlanOverview } from "@/pages/setup/add-capability-wizard/steps/plan/plan-overview";
import { ScenarioView } from "@/pages/setup/add-capability-wizard/steps/plan/scenario-view";
import {
    selectHasSession,
    selectIsAnyChatWorking,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import {
    openAgentPlanner,
    startOver,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-session";
import { useAgentPlannerStore } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";
import { PlannerHeaderButtons } from "@/pages/setup/planner/planner-header-buttons";
import { PlannerWorkspaceLayout } from "@/pages/setup/planner/planner-workspace-layout";

export function PlanStep({ isBusy, goToStep }: WizardBodyComponentProps<AgentStepId>) {
    const { slug = "" } = useParams();
    const hasSession = useAgentPlannerStore(selectHasSession);
    const setAgentMode = useCapabilityWizardStore((state) => state.setAgentMode);
    const sessionQuery = useQuery({
        queryKey: ["aiAgentPlanner", "session", slug],
        queryFn: () => openAgentPlanner(slug),
        staleTime: Infinity,
        gcTime: 0,
        retry: false,
    });

    const configureManually = () => {
        setAgentMode("manual");
        goToStep("review");
    };

    if (sessionQuery.isPending) {
        return (
            <Text variant="muted" role="status">
                Loading the planner...
            </Text>
        );
    }

    if (sessionQuery.isError) {
        return (
            <div className="flex max-w-md flex-col items-start gap-3">
                <Heading variant="label">Could not open the planner</Heading>
                <Text variant="muted">{toError(sessionQuery.error).message}</Text>
                <div className="flex flex-wrap gap-2">
                    <Button variant="outline" size="sm" onClick={() => void sessionQuery.refetch()}>
                        Retry
                    </Button>
                    <Button variant="ghost" size="sm" disabled={isBusy} onClick={configureManually}>
                        Configure an agent manually
                    </Button>
                </div>
            </div>
        );
    }

    if (hasSession) {
        return <AgentPlannerWorkspace isBusy={isBusy} />;
    }

    return <AgentPlannerStart isBusy={isBusy} onManual={configureManually} />;
}

function AgentPlannerWorkspace({ isBusy }: { isBusy: boolean }) {
    const isChatOpen = useAgentPlannerStore((state) => state.isChatOpen);
    const composerRef = useRef<HTMLTextAreaElement>(null);

    return (
        <AgentPlannerWorkspaceContext.Provider value={{ composerRef, isBusy }}>
            <PlannerWorkspaceLayout isChatOpen={isChatOpen} main={<MainView />} chat={<AgentPlannerChat />} />
        </AgentPlannerWorkspaceContext.Provider>
    );
}

function MainView() {
    const view = useAgentPlannerStore((state) => state.view);

    return (
        <div className="h-full min-h-0 flex-1 overflow-y-auto">
            {view.type === "scenario" && <ScenarioView key={view.key ?? ""} scenarioKey={view.key} />}
            {view.type === "agent" && <AgentView key={view.name} name={view.name} />}
            {view.type === "plan" && <PlanOverview />}
        </div>
    );
}

export function PlanHeaderActions({ isBusy }: WizardHeaderComponentProps) {
    const hasSession = useAgentPlannerStore(selectHasSession);
    const isWorking = useAgentPlannerStore(selectIsAnyChatWorking);
    const isSaving = useAgentPlannerStore((state) => state.isSaving || state.isApplying || state.isStartingOver);
    const isChatOpen = useAgentPlannerStore((state) => state.isChatOpen);
    const setChatOpen = useAgentPlannerStore((state) => state.setChatOpen);

    if (!hasSession) {
        return null;
    }

    return (
        <PlannerHeaderButtons
            isChatOpen={isChatOpen}
            isWorking={isWorking}
            canStartOver={!isSaving && !isBusy}
            startOverDescription="This clears every conversation, the plan and your edits. Agents already saved to the app stay. This cannot be undone."
            onOpenChat={() => setChatOpen(true)}
            onStartOver={() => void startOver()}
        />
    );
}
