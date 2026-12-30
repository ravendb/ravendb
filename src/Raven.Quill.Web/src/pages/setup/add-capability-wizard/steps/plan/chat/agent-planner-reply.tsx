import { useState, type ReactNode } from "react";
import { useQuery } from "@tanstack/react-query";
import { RotateCcw } from "lucide-react";
import { useParams } from "react-router";
import { Streamdown } from "streamdown";
import { api } from "@/api/api";
import { Button } from "@/components/shadcn/ui/button";
import { Text } from "@/components/typography";
import { formatCount } from "@/lib/format";
import { useCanSendMessage } from "@/pages/setup/add-capability-wizard/steps/plan/agent-planner-context";
import {
    describeAgentRow,
    getAgentActivityRows,
    getBuildHeadline,
    getLateErrors,
    getLatestAgentNote,
    getProposedCount,
    type AgentActivityRow,
} from "@/pages/setup/add-capability-wizard/steps/plan/chat/agent-activity";
import { retryTurn } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-session";
import type {
    AgentChatId,
    AgentReplyTurn,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";
import {
    ActivityGroup,
    ActivityRowLayout,
    DoneIcon,
    FailedIcon,
    PendingIcon,
    PlannerWorkingActivity,
    WarningIcon,
    WorkingIcon,
} from "@/pages/setup/planner/chat/planner-activity-parts";
import { PlannerMessage } from "@/pages/setup/planner/chat/planner-message";
import { PlannerTurnError } from "@/pages/setup/planner/chat/planner-turn-error";

export function AgentPlannerReply({
    chatId,
    turn,
    isLatest,
}: {
    chatId: AgentChatId;
    turn: AgentReplyTurn;
    isLatest: boolean;
}) {
    return (
        <PlannerMessage>
            {chatId === null && turn.isOpening && <ProposalProgress turn={turn} />}
            {chatId !== null && turn.isOpening && (
                <Text>I am building the agent from your answers. Nothing is saved until you save.</Text>
            )}
            {chatId !== null && <BuildActivity turn={turn} isLatest={isLatest} />}
            {chatId === null && !turn.isOpening && turn.status === "working" && <WorkingRow turn={turn} />}
            {turn.reply && (
                <Text as="div">
                    <Streamdown>{turn.reply}</Streamdown>
                </Text>
            )}
            {turn.gaps.map((gap, index) => (
                <Text key={index} role="note" className="border-l-2 border-warning py-0.5 pl-3">
                    <strong>Gap.</strong> {gap}
                </Text>
            ))}
            {getLateErrors(turn.activity).map((message, index) => (
                <ActivityRowLayout key={index} icon={<WarningIcon />}>
                    The connection dropped after the planner finished: {message}
                </ActivityRowLayout>
            ))}
            {turn.error && <PlannerTurnError error={turn.error} />}
            {turn.status === "failed" && isLatest && <RetryButton chatId={chatId} />}
            {turn.status === "stopped" && <Text variant="muted">Stopped before finishing.</Text>}
        </PlannerMessage>
    );
}

/** The proposal sends no steps, only notes and then the scenarios, so the progress shows just those two. */
function ProposalProgress({ turn }: { turn: AgentReplyTurn }) {
    const { slug = "" } = useParams();
    const collectionsQuery = useQuery(api.queries.aiAgentPlanner.collections(slug));
    const collections = collectionsQuery.data
        ? formatCount(collectionsQuery.data.length, "collection")
        : "the collections";
    const proposedCount = getProposedCount(turn.activity);
    const hasProposed = proposedCount !== null;

    if (turn.status !== "working") {
        return hasProposed ? (
            <ActivityRowLayout icon={<DoneIcon />}>Proposed {formatCount(proposedCount, "scenario")}</ActivityRowLayout>
        ) : null;
    }

    return (
        <PlannerWorkingActivity title="Proposing scenarios" detail={`${hasProposed ? 2 : 1} of 2`}>
            <ProgressRow
                icon={hasProposed ? <DoneIcon /> : <WorkingIcon />}
                detail={hasProposed ? null : getLatestAgentNote(turn.activity)}
            >
                {hasProposed ? `Read the shape of ${collections}` : `Reading the shape of ${collections}…`}
            </ProgressRow>
            <ProgressRow icon={hasProposed ? <DoneIcon /> : <PendingIcon />}>
                {hasProposed ? `Proposed ${formatCount(proposedCount, "scenario")}` : "Propose scenarios"}
            </ProgressRow>
        </PlannerWorkingActivity>
    );
}

function ProgressRow({
    icon,
    detail = null,
    children,
}: {
    icon: ReactNode;
    detail?: string | null;
    children: ReactNode;
}) {
    return (
        <ActivityRowLayout icon={icon} detail={detail}>
            {children}
        </ActivityRowLayout>
    );
}

function BuildActivity({ turn, isLatest }: { turn: AgentReplyTurn; isLatest: boolean }) {
    const [isOpenByOperator, setIsOpenByOperator] = useState<boolean | null>(null);
    const rows = getAgentActivityRows(turn.activity);
    const headline = getBuildHeadline(turn);

    if (turn.status === "working") {
        return (
            <PlannerWorkingActivity title={headline.title}>
                {rows.map((row, index) => (
                    <BuildRow key={index} row={row} />
                ))}
                <ActivityRowLayout icon={<WorkingIcon />} detail={getLatestAgentNote(turn.activity)}>
                    Working…
                </ActivityRowLayout>
            </PlannerWorkingActivity>
        );
    }

    if (rows.length === 0) {
        return null;
    }

    return (
        <ActivityGroup
            icon={headline.isDestructive ? <FailedIcon /> : <DoneIcon />}
            title={headline.title}
            isDetailDestructive={headline.isDestructive}
            isOpen={isOpenByOperator ?? (isLatest && headline.isDestructive)}
            onOpenChange={setIsOpenByOperator}
        >
            {rows.map((row, index) => (
                <BuildRow key={index} row={row} />
            ))}
        </ActivityGroup>
    );
}

function BuildRow({ row }: { row: AgentActivityRow }) {
    switch (row.type) {
        case "retrying":
            return (
                <ActivityRowLayout icon={<WarningIcon />} detail={row.error}>
                    {describeAgentRow(row)}
                </ActivityRowLayout>
            );
        case "rejected":
            return (
                <ActivityRowLayout icon={<FailedIcon />} detail={row.error}>
                    {describeAgentRow(row)}
                </ActivityRowLayout>
            );
        default:
            return <ActivityRowLayout icon={<DoneIcon />}>{describeAgentRow(row)}</ActivityRowLayout>;
    }
}

function WorkingRow({ turn }: { turn: AgentReplyTurn }) {
    return (
        <ActivityRowLayout icon={<WorkingIcon />} detail={getLatestAgentNote(turn.activity)}>
            Working…
        </ActivityRowLayout>
    );
}

function RetryButton({ chatId }: { chatId: AgentChatId }) {
    const canSendMessage = useCanSendMessage(chatId);

    return (
        <Button
            variant="outline"
            size="sm"
            className="self-start"
            disabled={!canSendMessage}
            onClick={() => void retryTurn(chatId)}
        >
            <RotateCcw data-icon="inline-start" />
            Retry
        </Button>
    );
}
