import { ArrowRight, RotateCcw } from "lucide-react";
import { useShallow } from "zustand/react/shallow";
import { Button } from "@/components/shadcn/ui/button";
import { formatCount } from "@/lib/format";
import {
    isAgentBuilt,
    selectApplyFailedAgents,
    selectOpenScenarios,
    selectRegisteredEntries,
    selectWorkingChats,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import { startProposal } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-session";
import {
    toDraftKey,
    useAgentPlannerStore,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";
import { toAnsweredScenario } from "@/pages/setup/add-capability-wizard/steps/plan/session/scenario-answers";
import { PlannerStatusLine } from "@/pages/setup/planner/planner-status-line";
import { getChatPhase, getLatestReply, getPendingQuestions } from "@/pages/setup/planner/session/planner-turns";

export function PlanStatus() {
    const openScenarios = useAgentPlannerStore(useShallow(selectOpenScenarios));
    const agents = useAgentPlannerStore(useShallow(selectRegisteredEntries));
    const workingAgents = useAgentPlannerStore(
        useShallow((state) => selectWorkingChats(state).filter((chatId) => chatId !== null)),
    );
    const failedAgents = useAgentPlannerStore(useShallow(selectApplyFailedAgents));
    const proposalChat = useAgentPlannerStore((state) => state.proposalChat);
    const hasProposedScenarios = useAgentPlannerStore((state) => state.scenarios !== null);
    const hasPlan = useAgentPlannerStore((state) => state.hasPlan);
    const showView = useAgentPlannerStore((state) => state.showView);
    const setChatOpen = useAgentPlannerStore((state) => state.setChatOpen);
    const nextScenario = openScenarios.at(0);
    const nextScenarioDraft = useAgentPlannerStore((state) =>
        nextScenario?.title ? state.drafts[toDraftKey(nextScenario.title)] : undefined,
    );
    const proposalPhase = getChatPhase(proposalChat);
    const proposalReply = getLatestReply(proposalChat.turns);
    const openScenario = (labelStart: string, isPrimary: boolean) =>
        nextScenario && (
            <Button
                variant={isPrimary ? "default" : "outline"}
                size="sm"
                onClick={() => showView({ type: "scenario", key: nextScenario.title ?? "" })}
            >
                {labelStart}
                {toAnsweredScenario(nextScenario, nextScenarioDraft).title}
                <ArrowRight data-icon="inline-end" />
            </Button>
        );

    if (proposalPhase === "working" && !hasProposedScenarios) {
        return null;
    }

    if (workingAgents.length > 0) {
        return (
            <PlannerStatusLine
                tone="working"
                title={`Building ${workingAgents[0]}`}
                text="It builds in its own chat. You can open another scenario meanwhile."
            />
        );
    }

    if (proposalPhase === "working") {
        return (
            <PlannerStatusLine
                tone="working"
                title="Updating the proposal"
                text="The planner is working on the scenarios."
            />
        );
    }

    if (proposalPhase === "awaitingAnswers") {
        const questionCount = getPendingQuestions(proposalChat).length;

        return (
            <PlannerStatusLine
                tone="ask"
                title={
                    questionCount === 1 ? "The planner has a question" : `The planner has ${questionCount} questions`
                }
                text="Answer them in the chat."
                action={
                    <Button size="sm" onClick={() => setChatOpen(true)}>
                        Answer in the chat
                        <ArrowRight data-icon="inline-end" />
                    </Button>
                }
            />
        );
    }

    if (failedAgents.length > 0) {
        const [firstFailed] = failedAgents;

        return (
            <PlannerStatusLine
                tone="problem"
                title={
                    failedAgents.length === 1
                        ? `${firstFailed} was not saved`
                        : `${failedAgents.length} agents were not saved`
                }
                text={`Open ${failedAgents.length === 1 ? "it" : "each one"} to see why. Fix it yourself or ask the agent creator, then save the agents again.`}
                action={
                    failedAgents.length === 1 && (
                        <Button
                            variant="outline"
                            size="sm"
                            onClick={() => showView({ type: "agent", name: firstFailed })}
                        >
                            Open {firstFailed}
                            <ArrowRight data-icon="inline-end" />
                        </Button>
                    )
                }
            />
        );
    }

    if (agents.length > 0) {
        const builtCount = agents.filter(isAgentBuilt).length;
        const stoppedCount = agents.length - builtCount;

        return (
            <PlannerStatusLine
                tone="done"
                title={describeAgentCounts(builtCount, stoppedCount)}
                text={describeNextMove(builtCount > 0, nextScenario !== undefined)}
                action={openScenario("Open ", false)}
            />
        );
    }

    if (!hasPlan) {
        return (
            <PlannerStatusLine
                tone="idle"
                title="The proposal stopped"
                text="It stopped before it proposed any scenario. Start it again to get a proposal."
                action={
                    <Button variant="outline" size="sm" onClick={() => void startProposal()}>
                        <RotateCcw data-icon="inline-start" />
                        Start again
                    </Button>
                }
            />
        );
    }

    if (proposalReply?.status === "stopped" || proposalReply?.status === "failed") {
        return (
            <PlannerStatusLine
                tone="idle"
                title="The proposal stopped"
                text={
                    openScenarios.length > 0
                        ? "Open a scenario to answer its questions and build an agent, or start over for a full proposal."
                        : "Start over to run the proposal again, or describe an agent in your own words."
                }
            />
        );
    }

    if (!nextScenario) {
        return (
            <PlannerStatusLine
                tone="idle"
                title="The proposal has no scenarios"
                text="Start over to run the proposal again, or describe an agent in your own words."
            />
        );
    }

    return (
        <PlannerStatusLine
            tone="next"
            title="The proposal is ready"
            text="Each scenario comes with its answers filled in. Check them, then build its agent in its own chat."
            action={openScenario("Start with ", true)}
        />
    );
}

function describeAgentCounts(builtCount: number, stoppedCount: number): string {
    if (builtCount === 0) {
        return `${formatCount(stoppedCount, "agent")} stopped`;
    }

    const built = `${formatCount(builtCount, "agent")} built`;

    return stoppedCount > 0 ? `${built}, ${stoppedCount} stopped` : built;
}

function describeNextMove(hasBuiltAgents: boolean, hasNextScenario: boolean): string {
    if (!hasBuiltAgents) {
        return `Open a stopped agent to continue its build, or ${hasNextScenario ? "build another scenario." : "describe your own agent."}`;
    }

    return hasNextScenario
        ? "Build another scenario, or save the agents."
        : "Save the agents, or describe your own agent.";
}
