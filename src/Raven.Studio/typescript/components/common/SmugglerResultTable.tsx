import { JSX } from "react";
import classNames from "classnames";
import Spinner from "react-bootstrap/Spinner";
import { Icon } from "components/common/Icon";
import { ResultTable } from "components/common/ResultTable";
import { ThemeColor } from "components/models/common";

type SmugglerProgressBase = Raven.Client.Documents.Smuggler.SmugglerProgressBase;
type Counts = Raven.Client.Documents.Smuggler.SmugglerProgressBase.Counts;
type BackupResult = Raven.Client.Documents.Operations.Backups.BackupResult;

export type SmugglerResultCounts = SmugglerProgressBase & Partial<Pick<BackupResult, "SnapshotBackup">>;

interface SmugglerResultRow {
    name: string;
    isNested: boolean;
    counts: Counts | null;
    parent?: Counts | null;
}

interface RowStatus {
    label: string;
    icon: JSX.Element;
    color?: ThemeColor;
}

interface SmugglerResultTableProps {
    progress: SmugglerResultCounts;
    isInProgress?: boolean;
    className?: string;
}

export function SmugglerResultTable({ progress, isInProgress = false, className }: SmugglerResultTableProps) {
    const rows = getRows(progress);

    if (rows.length === 0) {
        return null;
    }

    return (
        <ResultTable className={className}>
            <thead>
                <tr>
                    <th></th>
                    <th>Status</th>
                    <th>Read</th>
                    <th>Skipped</th>
                    <th>Errors</th>
                </tr>
            </thead>
            <tbody>
                {rows.map((row, index) => (
                    <SmugglerResultTableRow key={`${row.name}-${index}`} row={row} isInProgress={isInProgress} />
                ))}
            </tbody>
        </ResultTable>
    );
}

function SmugglerResultTableRow({ row, isInProgress }: { row: SmugglerResultRow; isInProgress: boolean }) {
    const rowStatus = getRowStatus(row, isInProgress);

    return (
        <tr className={classNames({ "result-table-nested": row.isNested })}>
            <td className={classNames("result-table-name", { "ps-4": row.isNested })}>
                {row.isNested && <Icon icon="arrow-corner-down-right" color="secondary" margin="me-1" />}
                {row.name}
            </td>
            <td>
                <span className={rowStatus.color && `text-${rowStatus.color}`}>
                    {rowStatus.icon} {rowStatus.label}
                </span>
            </td>
            <td>{row.counts.ReadCount.toLocaleString()}</td>
            <td>{getSkippedCount(row.counts)}</td>
            <td className={row.counts.ErroredCount > 0 ? "text-danger" : undefined}>
                {row.counts.ErroredCount > 0 ? row.counts.ErroredCount.toLocaleString() : "-"}
            </td>
        </tr>
    );
}

function getRows(progress: SmugglerResultCounts): SmugglerResultRow[] {
    const rows: SmugglerResultRow[] = [
        { name: "Backed up files", isNested: false, counts: progress.SnapshotBackup },
        { name: "Database Record", isNested: false, counts: progress.DatabaseRecord },
        { name: "Documents", isNested: false, counts: progress.Documents },
        { name: "Attachments", isNested: true, counts: progress.Documents?.Attachments, parent: progress.Documents },
        { name: "Counters", isNested: true, counts: progress.Counters },
        { name: "Time Series", isNested: true, counts: progress.TimeSeries },
        { name: "Tombstones", isNested: true, counts: progress.Tombstones },
        { name: "Revisions", isNested: false, counts: progress.RevisionDocuments },
        {
            name: "Attachments",
            isNested: true,
            counts: progress.RevisionDocuments?.Attachments,
            parent: progress.RevisionDocuments,
        },
        { name: "Conflicts", isNested: false, counts: progress.Conflicts },
        { name: "Indexes", isNested: false, counts: progress.Indexes },
        { name: "Identities", isNested: false, counts: progress.Identities },
        { name: "Compare Exchange", isNested: false, counts: progress.CompareExchange },
        { name: "Compare Exchange Tombstones", isNested: true, counts: progress.CompareExchangeTombstones },
        { name: "Subscriptions", isNested: false, counts: progress.Subscriptions },
        { name: "Time Series Deleted Ranges", isNested: false, counts: progress.TimeSeriesDeletedRanges },
    ];

    return rows.filter((row) => row.counts != null);
}

function getRowStatus({ counts, parent }: SmugglerResultRow, isInProgress: boolean): RowStatus {
    if (counts.Skipped) {
        return { label: "Skipped", icon: <Icon icon="skip" color="warning" />, color: "warning" };
    }
    if (counts.Processed) {
        return counts.ErroredCount > 0
            ? { label: "Processed with errors", icon: <Icon icon="warning" color="warning" />, color: "warning" }
            : { label: "Processed", icon: <Icon icon="check" color="success" />, color: "success" };
    }
    if (isInProgress) {
        const isStarted = !!(counts.StartTime ?? parent?.StartTime);
        return isStarted
            ? { label: "Processing", icon: <Spinner size="sm" className="me-2" /> }
            : { label: "Pending", icon: <Icon icon="waiting" /> };
    }
    return { label: "Not processed", icon: <Icon icon="cancel" color="danger" />, color: "danger" };
}

function getSkippedCount(counts: Counts): string {
    return "SkippedCount" in counts && typeof counts.SkippedCount === "number"
        ? counts.SkippedCount.toLocaleString()
        : "-";
}
