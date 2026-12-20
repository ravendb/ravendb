import { ReactNode } from "react";
import { useAsync } from "react-async-hook";
import Badge from "react-bootstrap/Badge";
import Button from "react-bootstrap/Button";
import Collapse from "react-bootstrap/Collapse";
import genUtils from "common/generalUtils";
import Code from "components/common/Code";
import { EmptySet } from "components/common/EmptySet";
import { Icon } from "components/common/Icon";
import { LoadError } from "components/common/LoadError";
import { LoadingView } from "components/common/LoadingView";
import Modal from "components/common/Modal";
import { SmugglerResultTable } from "components/common/SmugglerResultTable";
import useBoolean from "components/hooks/useBoolean";
import { useServices } from "components/hooks/useServices";
import { BackupStatusBadge } from "./BackupStatusBadge";
import { BackupUploadsTable } from "./BackupUploadsTable";
import {
    BackupRunLocation,
    BackupRunReference,
    formatDate,
    formatDuration,
    getRunReference,
    getRunType,
    getStatus,
    getTriggerLabel,
    isSkipSeries,
} from "./backupHistoryUtils";
import "./BackupRunDetailsModal.scss";

interface BackupRunDetailsModalProps {
    run: BackupRunReference;
    isServerWide: boolean;
    onClose: () => void;
}

export function BackupRunDetailsModal({ run, isServerWide, onClose }: BackupRunDetailsModalProps) {
    return (
        <BackupRunModal taskName={run.taskName} onClose={onClose}>
            <BackupRunDetails run={run} isServerWide={isServerWide} onClose={onClose} />
        </BackupRunModal>
    );
}

interface BackupRunAtLocationModalProps {
    location: BackupRunLocation;
    isServerWide: boolean;
    onClose: () => void;
}

export function BackupRunAtLocationModal({ location, isServerWide, onClose }: BackupRunAtLocationModalProps) {
    const { tasksService } = useServices();
    const { databaseName, taskId, shardNumber, nodeTag, taskName, createdAt } = location;

    const asyncLookup = useAsync(async () => {
        const from = new Date(createdAt);
        const history = await tasksService.getBackupHistory({
            databaseNames: [databaseName],
            taskId,
            shardNumber,
            nodeTags: [nodeTag],
            from,
            to: new Date(from.getTime() + 1),
            groupBy: "None",
            pageSize: 1,
            countTotal: false,
        });

        return {
            run: history.Runs[0] ?? null,
            unreachableNode: history.UnreachableNodes.find((node) => node.NodeTag === nodeTag) ?? null,
        };
    }, [databaseName, taskId, shardNumber, nodeTag, createdAt]);

    const run = asyncLookup.result?.run;
    const unreachableNode = asyncLookup.result?.unreachableNode;

    return (
        <BackupRunModal taskName={taskName} onClose={onClose}>
            {run ? (
                <BackupRunDetails run={getRunReference(run)} isServerWide={isServerWide} onClose={onClose} />
            ) : (
                <>
                    <Modal.Body>
                        {asyncLookup.loading && <LoadingView />}
                        {asyncLookup.status === "error" && <LoadError refresh={asyncLookup.execute} />}
                        {asyncLookup.status === "success" &&
                            (unreachableNode ? (
                                <LoadError
                                    error={`The history of node ${nodeTag} could not be loaded: ${unreachableNode.Error}`}
                                    refresh={asyncLookup.execute}
                                />
                            ) : (
                                <EmptySet>This backup is no longer in the history</EmptySet>
                            ))}
                    </Modal.Body>
                    <BackupRunModalFooter onClose={onClose} />
                </>
            )}
        </BackupRunModal>
    );
}

function BackupRunModal({
    taskName,
    onClose,
    children,
}: {
    taskName: string;
    onClose: () => void;
    children: ReactNode;
}) {
    return (
        <Modal show onHide={onClose} size="lg" className="modal-border bulge-primary">
            <Modal.Header onCloseClick={onClose} className="pb-0">
                <h3 className="backup-run-title mb-0">
                    <Icon icon="backup" color="primary" />
                    {taskName}
                </h3>
            </Modal.Header>
            {children}
        </Modal>
    );
}

function BackupRunModalFooter({ onClose, children }: { onClose: () => void; children?: ReactNode }) {
    return (
        <Modal.Footer>
            <Button variant="link" className="link-muted" onClick={onClose}>
                Close
            </Button>
            {children}
        </Modal.Footer>
    );
}

function BackupRunDetails({ run, isServerWide, onClose }: BackupRunDetailsModalProps) {
    const { tasksService } = useServices();
    const { databaseName, taskId, shardNumber, entry } = run;
    const status = getStatus(entry);
    const isSkipped = status === "Skipped";
    const { value: isLogVisible, toggle: toggleIsLogVisible } = useBoolean(status === "Failed");

    const asyncResult = useAsync(
        () =>
            tasksService.getBackupResult(databaseName, {
                taskId,
                createdAt: entry.CreatedAt,
                nodeTag: entry.NodeTag,
                shardNumber,
            }),
        [databaseName, taskId, shardNumber, entry.CreatedAt, entry.NodeTag]
    );

    const result = asyncResult.status === "success" ? asyncResult.result : null;
    const hasLog = result != null && !isSkipped;

    return (
        <>
            <Modal.Body className="vstack gap-3">
                <BackupRunSummary run={run} isServerWide={isServerWide} />
                {entry.Error && (
                    <div>
                        <div className="small-label mb-1">Error</div>
                        <Code code={entry.Error} language="plaintext" className="backup-run-code" wrappable />
                    </div>
                )}
                {asyncResult.loading && <LoadingView />}
                {asyncResult.status === "error" && <LoadError refresh={asyncResult.execute} />}
                {asyncResult.status === "success" && !result && (
                    <EmptySet compact>No details were saved for this backup</EmptySet>
                )}
                {result && isSkipped && <SkipReason messages={result.Messages} />}
                {hasLog && (
                    <>
                        <SmugglerResultTable progress={result} className="mb-0" />
                        <BackupUploadsTable result={result} />
                        <Collapse in={isLogVisible}>
                            <div>
                                <Badge pill bg="info" className="mb-1">
                                    All dates are in UTC
                                </Badge>
                                {result.Messages?.length ? (
                                    <Code
                                        code={result.Messages.join("\n")}
                                        language="plaintext"
                                        className="backup-run-code"
                                        wrappable
                                    />
                                ) : (
                                    <EmptySet compact>No log was saved for this backup</EmptySet>
                                )}
                            </div>
                        </Collapse>
                    </>
                )}
            </Modal.Body>
            <BackupRunModalFooter onClose={onClose}>
                {hasLog && (
                    <Button variant="secondary" aria-expanded={isLogVisible} onClick={toggleIsLogVisible}>
                        <Icon icon="logs" />
                        {isLogVisible ? "Hide log" : "Show log"}
                    </Button>
                )}
            </BackupRunModalFooter>
        </>
    );
}

const LOG_MESSAGE_PREFIX = /^\[[^\]]*\]\s*/;

function SkipReason({ messages }: { messages: string[] | null }) {
    if (!messages?.length) {
        return <EmptySet compact>No reason was saved for this skipped backup</EmptySet>;
    }

    return (
        <div>
            <div className="small-label mb-1">Reason</div>
            {messages.map((message, index) => (
                <p key={index} className="mb-0">
                    {message.replace(LOG_MESSAGE_PREFIX, "")}
                </p>
            ))}
        </div>
    );
}

function BackupRunSummary({ run, isServerWide }: Omit<BackupRunDetailsModalProps, "onClose">) {
    const { entry } = run;

    return (
        <dl className="backup-run-summary">
            {isServerWide && (
                <>
                    <dt>Database</dt>
                    <dd>{run.databaseName}</dd>
                </>
            )}
            <dt>Node</dt>
            <dd>{entry.NodeTag}</dd>
            {run.shardNumber != null && (
                <>
                    <dt>Shard</dt>
                    <dd>#{run.shardNumber}</dd>
                </>
            )}
            <dt>Backup type</dt>
            <dd>{getRunType(entry)}</dd>
            <dt>Trigger</dt>
            <dd>{entry.Trigger ? getTriggerLabel(entry.Trigger) : "Unknown"}</dd>
            {isSkipSeries(entry) ? (
                <>
                    <dt>Skipped</dt>
                    <dd>{entry.SkippedCount.toLocaleString()} times</dd>
                    <dt>First skip</dt>
                    <dd>{formatDate(entry)}</dd>
                    <dt>Last skip</dt>
                    <dd>{genUtils.formatUtcDateAsLocal(entry.LastSkippedAt)}</dd>
                </>
            ) : (
                <>
                    <dt>Date</dt>
                    <dd>{formatDate(entry)}</dd>
                </>
            )}
            <dt>Duration</dt>
            <dd>{formatDuration(entry)}</dd>
            <dt>Status</dt>
            <dd>
                <BackupStatusBadge entry={entry} />
            </dd>
        </dl>
    );
}
