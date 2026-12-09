import Badge from "react-bootstrap/Badge";
import { Icon } from "components/common/Icon";
import { getStatus, getStatusInfo, isSkipSeries } from "./backupHistoryUtils";
import "./BackupStatusBadge.scss";
import BackupHistoryEntry = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryEntry;

export function BackupStatusBadge({ entry }: { entry: BackupHistoryEntry }) {
    const { label, color, icon } = getStatusInfo(getStatus(entry));
    const skippedCount = isSkipSeries(entry) ? entry.SkippedCount.toLocaleString() : null;

    return (
        <Badge
            pill
            bg={color}
            className="backup-status-badge"
            title={skippedCount ? `Skipped ${skippedCount} times in a row` : undefined}
        >
            <Icon icon={icon} />
            {label}
            {skippedCount && ` ×${skippedCount}`}
        </Badge>
    );
}
