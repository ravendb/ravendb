import "./BackupDecisionLogStatusCards.scss";
import { ReactNode } from "react";
import classNames from "classnames";
import Card from "react-bootstrap/Card";
import { Icon } from "components/common/Icon";
import PopoverWithHoverWrapper from "components/common/PopoverWithHoverWrapper";
import pluralizeHelpers from "common/helpers/text/pluralizeHelpers";
import { BackupDecisionLogSummary, BackupDecisionOutcome } from "../backupDecisionLogTypes";
import { formatDecisionTime, formatDecisionTimeInFull, getDetailLabel } from "../backupDecisionLogUtils";

interface BackupDecisionLogStatusCardsProps {
    summary: BackupDecisionLogSummary;
    runnerStartTime: string;
}

type FormatTime = (time: string) => string;

type Caption = string | ((formatTime: FormatTime) => string);

interface StatusCardProps {
    title: ReactNode;
    value: ReactNode;
    caption: Caption;
    tooltip?: ReactNode;
    isDanger?: boolean;
}

function DecisionTime({ time }: { time: string }) {
    return <span title={formatDecisionTimeInFull(time)}>{formatDecisionTime(time)}</span>;
}

function StatusCardCaption({ caption }: { caption: Caption }) {
    const shortText = typeof caption === "string" ? caption : caption(formatDecisionTime);
    const fullText = typeof caption === "string" ? caption : caption(formatDecisionTimeInFull);

    return (
        <div className="backup-decision-log-status-card-caption text-muted small" title={fullText}>
            {shortText}
        </div>
    );
}

const getTaskLabel = (taskName: string, database: string) => `task '${taskName}' (${database})`;

function StatusCard({ title, value, caption, tooltip, isDanger }: StatusCardProps) {
    return (
        <Card
            className={classNames({ "bg-faded-danger": isDanger })}
            style={isDanger ? { border: "1px solid var(--text-faded-danger)" } : undefined}
        >
            <Card.Body className="p-3">
                <div className="hstack gap-1 text-muted mb-1">
                    {title}
                    {tooltip && (
                        <PopoverWithHoverWrapper message={tooltip} placement="top">
                            <Icon icon="info" color="muted" margin="m-0" />
                        </PopoverWithHoverWrapper>
                    )}
                </div>
                <div className={classNames("h3 fw-bold mb-2", { "text-danger": isDanger })}>{value}</div>
                <StatusCardCaption caption={caption} />
            </Card.Body>
        </Card>
    );
}

function getHeldBackCaption({ HeldBack, ServerBlock }: BackupDecisionLogSummary): Caption {
    if (ServerBlock) {
        const caption = `Server-wide: ${getDetailLabel(ServerBlock.Detail)}`;
        return ServerBlock.Until
            ? (formatTime) => `${caption} - next check after ${formatTime(ServerBlock.Until)}`
            : caption;
    }
    if (HeldBack.Longest) {
        const { TaskName, Database, Reason, Detail } = HeldBack.Longest;
        return `Held back longest: ${getTaskLabel(TaskName, Database)} - ${Reason ?? getDetailLabel(Detail)}`;
    }
    return "Nothing held back";
}

const getOutcomeCaption = (latest: BackupDecisionOutcome | undefined, emptyText: string): Caption =>
    latest
        ? (formatTime) => `Latest: ${getTaskLabel(latest.TaskName, latest.Database)} - ${formatTime(latest.Time)}`
        : emptyText;

export default function BackupDecisionLogStatusCards({ summary, runnerStartTime }: BackupDecisionLogStatusCardsProps) {
    const { Running, WaitingForSchedule, HeldBack, Failed, Completed } = summary;
    const getSinceTitle = (outcome: string) => (
        <span>
            {outcome} - since <DecisionTime time={runnerStartTime} />
        </span>
    );

    return (
        <div className="backup-decision-log-status-cards mb-2">
            <StatusCard
                title="Running now"
                value={`${Running.DatabasesBackingUp.toLocaleString()}/${Running.Max.toLocaleString()}`}
                caption={
                    Running.WaitingForSlot > 0
                        ? `${pluralizeHelpers.pluralize(Running.WaitingForSlot, "backup", "backups")} waiting for others to finish`
                        : `Up to ${pluralizeHelpers.pluralize(Running.Max, "database", "databases")} can back up at once`
                }
                tooltip={
                    <>
                        The <strong>first</strong> number shows how many databases are backing up on this node. Each
                        database counts once, even if several of its backups are running. The <strong>second</strong>{" "}
                        number is the maximum allowed at once.
                    </>
                }
            />
            <StatusCard
                title="Waiting for schedule"
                value={WaitingForSchedule.Count.toLocaleString()}
                caption={
                    WaitingForSchedule.NextBackupTaskName && WaitingForSchedule.NextBackupUtc
                        ? (formatTime) =>
                              `Next: ${getTaskLabel(WaitingForSchedule.NextBackupTaskName, WaitingForSchedule.NextBackupDatabase)} - ${formatTime(WaitingForSchedule.NextBackupUtc)}`
                        : "No backups waiting for their scheduled time"
                }
                tooltip={<>Enabled backup tasks on this node that are waiting for their scheduled time.</>}
            />
            <StatusCard
                title="Held back"
                value={HeldBack.Count.toLocaleString()}
                caption={getHeldBackCaption(summary)}
                tooltip={
                    <>
                        The count shows how many backup tasks are currently held back, for example because all of a
                        task&apos;s backup destinations are disabled. If a problem such as low memory prevents scheduled
                        backups from starting on this node, the card shows a <strong>Server-wide</strong> message. That
                        message can appear even when the task count is 0.
                    </>
                }
            />
            <StatusCard
                title={getSinceTitle("Failed")}
                value={Failed.Count.toLocaleString()}
                caption={getOutcomeCaption(Failed.Latest, "No failed backups")}
                tooltip={
                    <>
                        Backups from periodic tasks on this node that failed to start or failed while running. The count
                        resets when the server restarts.
                    </>
                }
                isDanger={Failed.Count > 0}
            />
            <StatusCard
                title={getSinceTitle("Completed")}
                value={Completed.Count.toLocaleString()}
                caption={getOutcomeCaption(Completed.Latest, "None yet")}
                tooltip={
                    <>
                        Backups from periodic tasks that finished successfully on this node. The count resets when the
                        server restarts.
                    </>
                }
            />
        </div>
    );
}
