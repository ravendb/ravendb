import "./BackupDecisionLogStatusCards.scss";
import { ReactNode } from "react";
import classNames from "classnames";
import Card from "react-bootstrap/Card";
import { Icon } from "components/common/Icon";
import PopoverWithHoverWrapper from "components/common/PopoverWithHoverWrapper";
import pluralizeHelpers from "common/helpers/text/pluralizeHelpers";
import { BackupDecisionLogSummary, BackupDecisionOutcome } from "../backupDecisionLogTypes";
import { formatDecisionTime, getDetailLabel } from "../backupDecisionLogUtils";

interface BackupDecisionLogStatusCardsProps {
    summary: BackupDecisionLogSummary;
    runnerStartTime: string;
}

interface StatusCardProps {
    title: string;
    value: ReactNode;
    caption: ReactNode;
    tooltip?: ReactNode;
    isDanger?: boolean;
}

function TruncatedName({ name }: { name: string }) {
    return (
        <span className="d-inline-block text-truncate align-bottom" style={{ maxWidth: "120px" }} title={name}>
            {name}
        </span>
    );
}

function TaskLabel({ taskName, database }: { taskName: string; database: string }) {
    return (
        <>
            task{" "}
            <span className="text-nowrap">
                &apos;
                <TruncatedName name={taskName} />
                &apos;
            </span>{" "}
            (<TruncatedName name={database} />)
        </>
    );
}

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
                <div className="text-muted small">{caption}</div>
            </Card.Body>
        </Card>
    );
}

function getHeldBackCaption({ HeldBack, ServerBlock }: BackupDecisionLogSummary): ReactNode {
    if (ServerBlock) {
        const caption = `Server-wide: ${getDetailLabel(ServerBlock.Detail)}`;
        return ServerBlock.Until ? `${caption} - next check after ${formatDecisionTime(ServerBlock.Until)}` : caption;
    }
    if (HeldBack.Longest) {
        const { TaskName, Database, Reason, Detail } = HeldBack.Longest;
        return (
            <>
                Held back longest: <TaskLabel taskName={TaskName} database={Database} /> -{" "}
                {Reason ?? getDetailLabel(Detail)}
            </>
        );
    }
    return "Nothing held back";
}

const getOutcomeCaption = (latest: BackupDecisionOutcome | undefined, emptyText: string) =>
    latest ? (
        <>
            Latest: <TaskLabel taskName={latest.TaskName} database={latest.Database} /> -{" "}
            {formatDecisionTime(latest.Time)}
        </>
    ) : (
        emptyText
    );

export default function BackupDecisionLogStatusCards({ summary, runnerStartTime }: BackupDecisionLogStatusCardsProps) {
    const { Running, WaitingForSchedule, HeldBack, Failed, Completed } = summary;
    const since = ` - since ${formatDecisionTime(runnerStartTime)}`;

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
                    WaitingForSchedule.NextBackupTaskName && WaitingForSchedule.NextBackupUtc ? (
                        <>
                            Next:{" "}
                            <TaskLabel
                                taskName={WaitingForSchedule.NextBackupTaskName}
                                database={WaitingForSchedule.NextBackupDatabase}
                            />{" "}
                            - {formatDecisionTime(WaitingForSchedule.NextBackupUtc)}
                        </>
                    ) : (
                        "No backups waiting for their scheduled time"
                    )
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
                title={`Failed${since}`}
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
                title={`Completed${since}`}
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
