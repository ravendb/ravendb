import { RefObject, useMemo } from "react";
import { ColumnDef, getCoreRowModel, useReactTable } from "@tanstack/react-table";
import SizeGetter from "components/common/SizeGetter";
import VirtualTable from "components/common/virtualTable/VirtualTable";
import { virtualTableUtils } from "components/common/virtualTable/utils/virtualTableUtils";
import { BackupDetailsButton, BackupNodeTag, BackupTaskLabel } from "./BackupHistoryCells";
import { BackupStatusBadge } from "./BackupStatusBadge";
import {
    BackupRunReference,
    COLUMN_LABELS,
    formatDate,
    formatDuration,
    getRunReference,
    getRunType,
    getTriggerLabel,
} from "./backupHistoryUtils";
import BackupHistoryRun = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryRun;

const SHOW_COLUMN_WIDTH_IN_PX = 48;

interface BackupRunsTableProps {
    runs: BackupHistoryRun[];
    isServerWide: boolean;
    tableContainerRef: RefObject<HTMLDivElement>;
}

export function BackupRunsTable(props: BackupRunsTableProps) {
    return (
        <SizeGetter
            isHeighRequired
            className="backup-history-runs-table"
            style={{ height: virtualTableUtils.getHeightInPx(props.runs.length, Infinity) }}
            render={(size) => <SizedBackupRunsTable {...props} {...size} />}
        />
    );
}

interface SizedBackupRunsTableProps extends BackupRunsTableProps {
    width: number;
    height: number;
}

function SizedBackupRunsTable({ runs, isServerWide, tableContainerRef, width, height }: SizedBackupRunsTableProps) {
    const data = useMemo(() => runs.map(getRunReference), [runs]);
    const columns = useMemo(
        () => virtualTableUtils.fitColumnsToWidth(getColumns(isServerWide), width),
        [isServerWide, width]
    );

    const table = useReactTable({
        data,
        columns,
        defaultColumn: { enableSorting: false, enableColumnFilter: false },
        getRowId,
        getCoreRowModel: getCoreRowModel(),
    });

    return <VirtualTable table={table} heightInPx={height} tableContainerRef={tableContainerRef} isEmpty={false} />;
}

function getRowId({ databaseName, taskId, shardNumber, entry }: BackupRunReference) {
    return `${databaseName}/${taskId}/${shardNumber}/${entry.NodeTag}/${entry.CreatedAt}`;
}

function getColumns(isServerWide: boolean): ColumnDef<BackupRunReference>[] {
    const databaseColumn: ColumnDef<BackupRunReference> = {
        id: "Database",
        header: COLUMN_LABELS.database,
        accessorFn: (run) => run.databaseName,
        cell: ({ row }) => <span title={row.original.databaseName}>{row.original.databaseName}</span>,
        meta: { relativeWidth: 10 },
    };

    return [
        {
            id: "Show",
            header: "",
            cell: ({ row }) => <BackupDetailsButton run={row.original} isServerWide={isServerWide} isIconOnly />,
            size: SHOW_COLUMN_WIDTH_IN_PX,
            enableResizing: false,
        },
        {
            id: "TaskName",
            header: COLUMN_LABELS.taskName,
            accessorFn: (run) => run.taskName,
            cell: ({ row }) => <BackupTaskLabel run={row.original} />,
            minSize: 120,
            meta: { relativeWidth: 13 },
        },
        ...(isServerWide ? [databaseColumn] : []),
        {
            id: "Node",
            header: COLUMN_LABELS.node,
            accessorFn: (run) => run.entry.NodeTag,
            cell: ({ row }) => <BackupNodeTag nodeTag={row.original.entry.NodeTag} />,
            size: 64,
        },
        {
            id: "BackupType",
            header: COLUMN_LABELS.type,
            accessorFn: (run) => getRunType(run.entry),
            minSize: 104,
            meta: { relativeWidth: 10 },
        },
        {
            id: "Trigger",
            header: COLUMN_LABELS.trigger,
            accessorFn: (run) => run.entry.Trigger && getTriggerLabel(run.entry.Trigger),
            minSize: 90,
            meta: { relativeWidth: 9 },
        },
        {
            id: "Date",
            header: COLUMN_LABELS.date,
            accessorFn: (run) => formatDate(run.entry),
            size: 216,
        },
        {
            id: "Duration",
            header: COLUMN_LABELS.duration,
            accessorFn: (run) => formatDuration(run.entry),
            minSize: 120,
            meta: { relativeWidth: 12 },
        },
        {
            id: "Status",
            header: COLUMN_LABELS.status,
            accessorFn: (run) => run.entry.Status,
            cell: ({ row }) => <BackupStatusBadge entry={row.original.entry} />,
            size: 120,
        },
    ];
}
