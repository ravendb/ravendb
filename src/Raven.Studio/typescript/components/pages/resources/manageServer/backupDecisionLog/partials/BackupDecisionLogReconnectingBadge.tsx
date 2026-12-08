import Badge from "react-bootstrap/Badge";
import Spinner from "react-bootstrap/Spinner";
import PopoverWithHoverWrapper from "components/common/PopoverWithHoverWrapper";
import { formatDecisionTime } from "../backupDecisionLogUtils";

interface BackupDecisionLogReconnectingBadgeProps {
    disconnectedAt: Date;
}

export default function BackupDecisionLogReconnectingBadge({
    disconnectedAt,
}: BackupDecisionLogReconnectingBadgeProps) {
    return (
        <PopoverWithHoverWrapper
            message={`Cards and decisions show data from ${formatDecisionTime(disconnectedAt)}.`}
            wrapperClassName="d-flex"
        >
            <Badge bg="faded-warning" pill className="fs-5 ms-2 hstack gap-1 fadein-style">
                <Spinner size="xs" />
                Trying to connect...
            </Badge>
        </PopoverWithHoverWrapper>
    );
}
