import React, { UIEvent, useEffect, useRef } from "react";
import "./ImportResultModal.scss";
import Alert from "react-bootstrap/Alert";
import Badge from "react-bootstrap/Badge";
import Button from "react-bootstrap/Button";
import Collapse from "react-bootstrap/Collapse";
import Spinner from "react-bootstrap/Spinner";
import Modal from "components/common/Modal";
import Code from "components/common/Code";
import { Icon } from "components/common/Icon";
import { SmugglerResultTable } from "components/common/SmugglerResultTable";
import useBoolean from "components/hooks/useBoolean";
import genUtils from "common/generalUtils";
import moment from "moment";

type SmugglerResult = Raven.Client.Documents.Smuggler.SmugglerResult;
type OperationStatus = Raven.Client.Documents.Operations.OperationStatus;
type OperationExceptionResult = Raven.Client.Documents.Operations.OperationExceptionResult;

export type ImportProgress = Raven.Client.Documents.Smuggler.SmugglerProgressBase &
    Pick<SmugglerResult, "Messages"> &
    Partial<Pick<Raven.Client.Documents.Smuggler.ShardedSmugglerProgress, "ShardNumber">>;

interface ImportResultModalProps {
    progress: ImportProgress | null;
    error?: OperationExceptionResult | null;
    status: OperationStatus;
    startTime: Date;
    endTime: Date | null;
    onClose: () => void;
}

export default function ImportResultModal({
    progress,
    error,
    status,
    startTime,
    endTime,
    onClose,
}: ImportResultModalProps) {
    const duration = genUtils.formatAsTimeSpan(moment(endTime ?? undefined).diff(moment(startTime)));

    const { value: isDetailsVisible, setTrue: showDetails, toggle: toggleDetails } = useBoolean(false);
    const { value: isLogPinnedToBottom, setValue: setIsLogPinnedToBottom } = useBoolean(true);
    const logRef = useRef<HTMLDivElement>(null);
    const messages = [...(progress?.Messages ?? []), ...[error?.Message, error?.Error].filter(Boolean)];

    useEffect(() => {
        if (status === "Faulted") {
            showDetails();
        }
    }, [status, showDetails]);

    useEffect(() => {
        if (isLogPinnedToBottom) {
            scrollToBottom(logRef.current);
        }
    }, [messages.length, isLogPinnedToBottom]);

    const handleLogScroll = (e: UIEvent<HTMLDivElement>) => {
        const { scrollHeight, scrollTop, clientHeight } = e.currentTarget;
        setIsLogPinnedToBottom(scrollHeight - scrollTop - clientHeight < 8);
    };

    return (
        <Modal size="lg" show onHide={onClose} className="modal-border bulge-primary">
            <Modal.Header closeButton onCloseClick={onClose} className="pb-0">
                <h3 className="mb-0">
                    <Icon icon="import-database" color="primary" /> Database import
                </h3>
            </Modal.Header>
            <Modal.Body>
                <div className="import-result-row">
                    <span className="text-muted">Date</span>
                    <span>{moment(startTime).format("YYYY MMMM Do, h:mm A")}</span>
                </div>
                <div className="import-result-row">
                    <span className="text-muted">Duration</span>
                    <span>{duration}</span>
                </div>
                <div className="import-result-row">
                    <span className="text-muted">Status</span>
                    <OperationStatusBadge status={status} />
                </div>
                {status === "InProgress" && progress?.ShardNumber != null && (
                    <Alert variant="info" className="mt-3 mb-0">
                        <Icon icon="info" />
                        Report contains progress for shard #{progress.ShardNumber} only. Full report will be available
                        when operation is done for all shards.
                    </Alert>
                )}
                {progress && (
                    <SmugglerResultTable
                        progress={progress}
                        isInProgress={status === "InProgress"}
                        className="mt-3 mb-0"
                    />
                )}
                <Collapse in={isDetailsVisible} onEntered={() => scrollToBottom(logRef.current)}>
                    <div>
                        <Badge bg="info" className="mt-3">
                            All dates are in UTC
                        </Badge>
                        <div ref={logRef} role="log" className="import-result-log mt-2" onScroll={handleLogScroll}>
                            <Code code={messages.join("\n")} language="plaintext" whiteSpace="pre-wrap" />
                        </div>
                    </div>
                </Collapse>
            </Modal.Body>
            <Modal.Footer>
                <Button onClick={onClose} variant="link" className="link-muted">
                    Close
                </Button>
                <Button variant="secondary" onClick={toggleDetails}>
                    <Icon icon="preview" /> {isDetailsVisible ? "Hide details" : "Show details"}
                </Button>
            </Modal.Footer>
        </Modal>
    );
}

function OperationStatusBadge({ status }: { status: OperationStatus }) {
    switch (status) {
        case "Completed":
            return (
                <Badge bg="success">
                    <Icon icon="check" /> Completed
                </Badge>
            );
        case "Faulted":
            return (
                <Badge bg="danger">
                    <Icon icon="cancel" /> Failed
                </Badge>
            );
        case "Canceled":
            return <Badge bg="warning">Canceled</Badge>;
        case "InProgress":
            return (
                <Badge bg="info" className="d-inline-flex align-items-center">
                    <Spinner className="me-1" style={{ width: "0.85em", height: "0.85em", borderWidth: "0.15em" }} /> In
                    progress
                </Badge>
            );
        default:
            return null;
    }
}

function scrollToBottom(element: HTMLElement | null) {
    if (element) {
        element.scrollTop = element.scrollHeight;
    }
}
