import Badge from "react-bootstrap/Badge";
import { Icon } from "components/common/Icon";
import { getStatus, getStatusInfo } from "./backupHistoryUtils";
import "./BackupStatusBadge.scss";
import BackupHistoryEntry = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryEntry;

export function BackupStatusBadge({ entry }: { entry: BackupHistoryEntry }) {
    const { label, color, icon } = getStatusInfo(getStatus(entry));

    return (
        <Badge pill bg={color} className="backup-status-badge">
            <Icon icon={icon} />
            {label}
        </Badge>
    );
}
