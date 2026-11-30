import { useAsync } from "react-async-hook";
import Button from "react-bootstrap/Button";
import ReactBootstrapModal from "react-bootstrap/Modal";
import { EmptySet } from "components/common/EmptySet";
import { LoadError } from "components/common/LoadError";
import { LoadingView } from "components/common/LoadingView";
import { Modal, ModalHeader } from "components/common/Modal";
import { useServices } from "components/hooks/useServices";
import { BackupRunDetails } from "./BackupRunDetails";
import { BackupStatusBadge } from "./BackupStatusBadge";
import {
    BackupRunLocation,
    BackupRunReference,
    formatDate,
    formatDuration,
    getRunReference,
    getRunType,
    getTriggerLabel,
} from "./backupHistoryUtils";

interface BackupRunDetailsModalProps {
    location: BackupRunLocation;
    isServerWide: boolean;
    onClose: () => void;
}

export function BackupRunDetailsModal({ location, isServerWide, onClose }: BackupRunDetailsModalProps) {
    const { tasksService } = useServices();
    const { databaseName, taskId, shardNumber, nodeTag, taskName, createdAt } = location;

    const asyncRun = useAsync(async () => {
        const from = new Date(createdAt);
        const history = await tasksService.getBackupHistory({
            databaseNames: [databaseName],
            taskId,
            shardNumber,
            nodeTag,
            from,
            to: new Date(from.getTime() + 1),
            groupBy: "None",
            pageSize: 1,
        });

        return history.Runs[0] ?? null;
    }, [databaseName, taskId, shardNumber, nodeTag, createdAt]);

    const run = asyncRun.result;

    return (
        <Modal show onHide={onClose} size="lg">
            <ModalHeader onCloseClick={onClose}>
                <h3 className="mb-0">{taskName}</h3>
            </ModalHeader>
            <ReactBootstrapModal.Body>
                {asyncRun.loading && <LoadingView />}
                {asyncRun.status === "error" && <LoadError refresh={asyncRun.execute} />}
                {asyncRun.status === "success" &&
                    (run ? (
                        <BackupRunSummary run={getRunReference(run)} isServerWide={isServerWide} />
                    ) : (
                        <EmptySet>This backup is no longer in the history</EmptySet>
                    ))}
            </ReactBootstrapModal.Body>
            <ReactBootstrapModal.Footer>
                <Button variant="secondary" onClick={onClose}>
                    Close
                </Button>
            </ReactBootstrapModal.Footer>
        </Modal>
    );
}

function BackupRunSummary({ run, isServerWide }: { run: BackupRunReference; isServerWide: boolean }) {
    const { entry } = run;

    return (
        <>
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
                <dt>Date</dt>
                <dd>{formatDate(entry)}</dd>
                <dt>Duration</dt>
                <dd>{formatDuration(entry)}</dd>
                <dt>Status</dt>
                <dd>
                    <BackupStatusBadge entry={entry} />
                </dd>
            </dl>
            <BackupRunDetails run={run} />
        </>
    );
}
