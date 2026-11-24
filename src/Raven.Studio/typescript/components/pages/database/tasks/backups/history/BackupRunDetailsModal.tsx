import Button from "react-bootstrap/Button";
import ReactBootstrapModal from "react-bootstrap/Modal";
import { Modal, ModalHeader } from "components/common/Modal";
import { BackupRunDetails } from "./BackupRunDetails";
import { BackupStatusBadge } from "./BackupStatusBadge";
import {
    BackupRunReference,
    formatDate,
    formatDuration,
    getBackupTypeLabel,
    getTriggerLabel,
} from "./backupHistoryUtils";

interface BackupRunDetailsModalProps {
    run: BackupRunReference;
    onClose: () => void;
}

export function BackupRunDetailsModal({ run, onClose }: BackupRunDetailsModalProps) {
    const { entry, taskName } = run;

    return (
        <Modal show onHide={onClose} size="lg">
            <ModalHeader onCloseClick={onClose}>
                <h3 className="mb-0">{taskName}</h3>
            </ModalHeader>
            <ReactBootstrapModal.Body>
                <dl className="backup-run-summary">
                    <dt>Node</dt>
                    <dd>{entry.NodeTag}</dd>
                    <dt>Backup type</dt>
                    <dd>{getBackupTypeLabel(entry)}</dd>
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
            </ReactBootstrapModal.Body>
            <ReactBootstrapModal.Footer>
                <Button variant="secondary" onClick={onClose}>
                    Close
                </Button>
            </ReactBootstrapModal.Footer>
        </Modal>
    );
}
