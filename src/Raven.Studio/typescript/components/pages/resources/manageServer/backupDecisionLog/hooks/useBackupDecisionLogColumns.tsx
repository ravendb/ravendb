import { CellContext, ColumnDef } from "@tanstack/react-table";
import { virtualTableUtils } from "components/common/virtualTable/utils/virtualTableUtils";
import { BackupDecisionLogEntry } from "../backupDecisionLogTypes";
import { DatabaseCell, EventCell, ReasonCell, TaskCell, TimeCell } from "../partials/BackupDecisionLogCells";

type EntryCellContext = CellContext<BackupDecisionLogEntry, unknown>;

const renderTimeCell = ({ row }: EntryCellContext) => <TimeCell entry={row.original} />;
const renderEventCell = ({ row }: EntryCellContext) => <EventCell entry={row.original} />;
const renderDatabaseCell = ({ row }: EntryCellContext) => <DatabaseCell entry={row.original} />;
const renderTaskCell = ({ row }: EntryCellContext) => <TaskCell entry={row.original} />;
const renderReasonCell = ({ row }: EntryCellContext) => <ReasonCell entry={row.original} />;

const TIME_COLUMN_MIN_WIDTH_IN_PX = 320;

export function useBackupDecisionLogColumns(availableWidth: number): ColumnDef<BackupDecisionLogEntry>[] {
    const getSize = virtualTableUtils.getCellSizeProvider(virtualTableUtils.getTableBodyWidth(availableWidth));

    const columns: ColumnDef<BackupDecisionLogEntry>[] = [
        {
            id: "time",
            header: "Time",
            size: Math.max(getSize(20), TIME_COLUMN_MIN_WIDTH_IN_PX),
            accessorFn: (row) => new Date(row.LastTime),
            sortingFn: "datetime",
            enableSorting: true,
            cell: renderTimeCell,
        },
        {
            id: "event",
            header: "Event",
            meta: { relativeWidth: 20 },
            cell: renderEventCell,
        },
        {
            id: "database",
            header: "Database",
            meta: { relativeWidth: 14 },
            cell: renderDatabaseCell,
        },
        {
            id: "task",
            header: "Task",
            meta: { relativeWidth: 14 },
            cell: renderTaskCell,
        },
        {
            id: "reason",
            header: "Reason",
            meta: { relativeWidth: 28 },
            cell: renderReasonCell,
        },
    ];

    return virtualTableUtils.fitColumnsToWidth(columns, availableWidth);
}
