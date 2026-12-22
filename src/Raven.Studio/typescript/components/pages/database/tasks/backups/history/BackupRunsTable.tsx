import { useMemo, useRef, useState } from "react";
import { ColumnDef, getCoreRowModel, useReactTable } from "@tanstack/react-table";
import { BackupHistoryFilterQuery } from "commands/database/tasks/getBackupHistoryCommand";
import { useLazyRows } from "components/common/virtualTable/hooks/useLazyRows";
import LazyVirtualTable from "components/common/virtualTable/LazyVirtualTable";
import { lazyTableOptions } from "components/common/virtualTable/utils/lazyTableUtils";
import { virtualTableUtils } from "components/common/virtualTable/utils/virtualTableUtils";
import { useResizeObserver } from "components/hooks/useResizeObserver";
import { useServices } from "components/hooks/useServices";
import { BackupDetailsButton, BackupNodeTag, BackupTaskLabel } from "./BackupHistoryCells";
import { BackupStatusBadge } from "./BackupStatusBadge";
import { UnreachableNodeAlerts } from "./UnreachableNodeAlerts";
import {
    BackupHistorySort,
    BackupRunReference,
    COLUMN_LABELS,
    formatDate,
    formatDuration,
    getRunReference,
    getRunType,
    getTriggerLabel,
    TrackLoading,
} from "./backupHistoryUtils";
import BackupActivityUnreachableNode = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupActivityUnreachableNode;

const SHOW_COLUMN_WIDTH_IN_PX = 48;

interface BackupRunsTableProps {
    serverQuery: BackupHistoryFilterQuery;
    isServerWide: boolean;
    sort: BackupHistorySort;
    refreshKey: number;
    trackLoading: TrackLoading;
    emptyText: string;
    reportedUnreachableNodeTags: string[];
}

interface BackupRunsResult extends pagedResult<BackupRunReference> {
    unreachableNodes: BackupActivityUnreachableNode[];
}

export function BackupRunsTable({
    serverQuery,
    isServerWide,
    sort,
    refreshKey,
    trackLoading,
    emptyText,
    reportedUnreachableNodeTags,
}: BackupRunsTableProps) {
    const { tasksService } = useServices();
    const containerRef = useRef<HTMLDivElement>(null);
    const { width } = useResizeObserver({ ref: containerRef });
    const [unreachableNodes, setUnreachableNodes] = useState<BackupActivityUnreachableNode[]>([]);

    const lazyRows = useLazyRows<BackupRunReference, BackupRunsResult>({
        fetchMode: "continuationToken",
        fetchData: async (skip, take) => {
            const history = await trackLoading(
                tasksService.getBackupHistory({
                    ...serverQuery,
                    groupBy: "None",
                    sortBy: sort.sortBy,
                    descending: sort.isDescending,
                    start: skip,
                    pageSize: take + 1,
                })
            );

            return {
                items: history.Runs.map(getRunReference),
                totalResultCount: history.TotalResults,
                continuationToken: history.Runs.length > take ? String(skip + take) : undefined,
                unreachableNodes: history.UnreachableNodes,
            };
        },
        onResult: (result) => setUnreachableNodes(result.unreachableNodes),
        onReset: () => setUnreachableNodes([]),
        reloadDependencies: [serverQuery, sort, refreshKey],
    });

    const columns = useMemo(
        () => virtualTableUtils.fitColumnsToWidth(getColumns(isServerWide), width ?? 0),
        [isServerWide, width]
    );

    const table = useReactTable({
        ...lazyTableOptions,
        data: lazyRows.data,
        columns,
        getRowId,
        getCoreRowModel: getCoreRowModel(),
    });

    return (
        <div ref={containerRef} className="backup-history-runs-table">
            <UnreachableNodeAlerts
                nodes={unreachableNodes}
                reportedNodeTags={reportedUnreachableNodeTags}
                className="mb-2"
            />
            <LazyVirtualTable
                table={table}
                lazyRows={lazyRows}
                isPaginated
                itemsName="backups"
                emptyMessage={emptyText}
            />
        </div>
    );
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
