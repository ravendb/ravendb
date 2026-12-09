import { Fragment, ReactNode, RefObject, useRef, useState } from "react";
import { useAsync } from "react-async-hook";
import classNames from "classnames";
import Button from "react-bootstrap/Button";
import Collapse from "react-bootstrap/Collapse";
import pluralizeHelpers from "common/helpers/text/pluralizeHelpers";
import { BackupHistoryFilterQuery } from "commands/database/tasks/getBackupHistoryCommand";
import { EmptySet } from "components/common/EmptySet";
import { Icon } from "components/common/Icon";
import { LoadError } from "components/common/LoadError";
import { LoadingView } from "components/common/LoadingView";
import { PaginationBar, PaginationBarState } from "components/common/PaginationBar";
import { RichPanel } from "components/common/RichPanel";
import { virtualTableUtils } from "components/common/virtualTable/utils/virtualTableUtils";
import useBoolean from "components/hooks/useBoolean";
import { useResettableState } from "components/hooks/useResettableState";
import { useServices } from "components/hooks/useServices";
import { BackupDetailsButton, BackupNodeTag, BackupTaskLabel } from "./BackupHistoryCells";
import { BackupRunsTable } from "./BackupRunsTable";
import { BackupStatusBadge } from "./BackupStatusBadge";
import { UnreachableNodeAlerts } from "./UnreachableNodeAlerts";
import {
    BackupHistorySort,
    BackupRunReference,
    COLUMN_LABELS,
    formatDate,
    formatDuration,
    getGroupRunReference,
    getRunReference,
    getRunType,
    getStatusInfo,
    getTaskLabel,
    getTaskName,
    getTriggerLabel,
    isBackupRunStatus,
} from "./backupHistoryUtils";
import BackupGroup = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupGroup;
import BackupHistoryRun = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryRun;
import BackupHistoryGroupBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryGroupBy;

const FALLBACK_PAGE_SIZE = 50;
const GROUPS_PAGE_SIZE = 25;
const PAGE_SIZE_OPTIONS = [25, 50, 100];
const MIN_LIST_HEIGHT_IN_PX = 320;
const PAGINATION_BAR_HEIGHT_IN_PX = 59;
const INCREMENTALS_PAGE_SIZE = 10;
const NOT_COUNTED_TOTAL = -1;

interface BackupHistoryTableProps {
    serverQuery: BackupHistoryFilterQuery;
    isServerWide: boolean;
    sort: BackupHistorySort;
    groupBy: BackupHistoryGroupBy;
    refreshKey: number;
    emptyText: string;
    reportedUnreachableNodeTags: string[];
    availableHeightInPx: number;
}

export function BackupHistoryTable({
    serverQuery,
    isServerWide,
    sort,
    groupBy,
    refreshKey,
    emptyText,
    reportedUnreachableNodeTags,
    availableHeightInPx,
}: BackupHistoryTableProps) {
    const { tasksService } = useServices();
    const defaultPageSize = getDefaultPageSize(groupBy, availableHeightInPx);
    const [selectedPageSize, setSelectedPageSize] = useState<number>(null);
    const pageSize = selectedPageSize ?? defaultPageSize;
    const rowsRef = useRef<HTMLDivElement>(null);

    const queryKeys = [serverQuery, sort, groupBy];
    const [firstItemIndex, setFirstItemIndex] = useResettableState(0, queryKeys);
    const page = Math.floor(firstItemIndex / pageSize) + 1;
    const [countedTotal, setCountedTotal] = useResettableState<number>(null, queryKeys);

    const asyncHistory = useAsync(
        async () => {
            const history = await tasksService.getBackupHistory({
                ...serverQuery,
                groupBy,
                sortBy: sort.sortBy,
                descending: sort.isDescending,
                start: (page - 1) * pageSize,
                pageSize,
                countTotal: page === 1 || countedTotal == null,
            });
            const totalCount = history.TotalResults === NOT_COUNTED_TOTAL ? countedTotal : history.TotalResults;

            return { history, groupBy, page, pageSize, totalCount };
        },
        [serverQuery, groupBy, sort, page, pageSize, refreshKey],
        {
            setLoading: (state) => ({ ...state, loading: true }),
            onSuccess: ({ totalCount }, { isCurrent }) => {
                if (isCurrent()) {
                    setCountedTotal(totalCount);
                }
            },
        }
    );

    if (asyncHistory.status === "error") {
        return <LoadError refresh={asyncHistory.execute} />;
    }

    const loaded = asyncHistory.result;
    if (!loaded) {
        return <LoadingView />;
    }

    const { history, totalCount } = loaded;

    const scrollRowsToTop = () => {
        if (rowsRef.current) {
            rowsRef.current.scrollTop = 0;
        }
    };

    const pagination: PaginationBarState = {
        ...getPageRange(loaded.page, loaded.pageSize, totalCount),
        onPageChange: (nextPage) => {
            setFirstItemIndex((nextPage - 1) * loaded.pageSize);
            scrollRowsToTop();
        },
        pageSizeSelector: {
            pageSize,
            options: [...new Set([pageSize, defaultPageSize, ...PAGE_SIZE_OPTIONS])].sort((a, b) => a - b),
            onChange: (nextPageSize) => {
                setFirstItemIndex((loaded.page - 1) * loaded.pageSize);
                setSelectedPageSize(nextPageSize);
                scrollRowsToTop();
            },
        },
    };

    return (
        <div
            className={classNames("backup-history-table", {
                "backup-history-table-server-wide": isServerWide,
                "is-reloading": asyncHistory.loading,
            })}
            style={{ minHeight: MIN_LIST_HEIGHT_IN_PX }}
            aria-busy={asyncHistory.loading}
        >
            <UnreachableNodeAlerts
                nodes={history.UnreachableNodes}
                reportedNodeTags={reportedUnreachableNodeTags}
                className="mb-2"
            />
            {loaded.groupBy === "None" ? (
                <BackupRunsList
                    runs={history.Runs}
                    isEmpty={totalCount === 0}
                    isServerWide={isServerWide}
                    emptyText={emptyText}
                    tableContainerRef={rowsRef}
                />
            ) : (
                <div ref={rowsRef} className="backup-history-table-rows">
                    <div className="backup-history-table-header-container">
                        <div className="backup-history-row backup-history-table-header">
                            <div>{COLUMN_LABELS.taskName}</div>
                            {isServerWide && <div>{COLUMN_LABELS.database}</div>}
                            <div>{COLUMN_LABELS.node}</div>
                            <div>{COLUMN_LABELS.type}</div>
                            <div>{COLUMN_LABELS.trigger}</div>
                            <div>{COLUMN_LABELS.date}</div>
                            <div>{COLUMN_LABELS.duration}</div>
                            <div>{COLUMN_LABELS.status}</div>
                        </div>
                    </div>
                    {totalCount === 0 && <EmptySet>{emptyText}</EmptySet>}
                    {history.Groups.map((group) => (
                        <BackupGroupPanel
                            key={getGroupKey(group)}
                            group={group}
                            serverQuery={serverQuery}
                            isServerWide={isServerWide}
                            reportedUnreachableNodeTags={reportedUnreachableNodeTags}
                        />
                    ))}
                </div>
            )}
            {totalCount > 0 && <PaginationBar pagination={pagination} />}
        </div>
    );
}

interface BackupRunsListProps {
    runs: BackupHistoryRun[];
    isEmpty: boolean;
    isServerWide: boolean;
    emptyText: string;
    tableContainerRef: RefObject<HTMLDivElement>;
}

function BackupRunsList({ runs, isEmpty, isServerWide, emptyText, tableContainerRef }: BackupRunsListProps) {
    if (isEmpty) {
        return <EmptySet>{emptyText}</EmptySet>;
    }

    return <BackupRunsTable runs={runs} isServerWide={isServerWide} tableContainerRef={tableContainerRef} />;
}

interface BackupGroupPanelProps {
    group: BackupGroup;
    serverQuery: BackupHistoryFilterQuery;
    isServerWide: boolean;
    reportedUnreachableNodeTags: string[];
}

function BackupGroupPanel({ group, serverQuery, isServerWide, reportedUnreachableNodeTags }: BackupGroupPanelProps) {
    const { value: isExpanded, toggle: toggleIsExpanded } = useBoolean(false);
    const hasIncrementals = group.IncrementalBackupsCount > 0;

    const expandLabel = isExpanded ? "Hide the incremental backups" : "Show the incremental backups";

    const expandButton = hasIncrementals && (
        <Button
            variant="link"
            className="backup-history-expand p-0"
            title={expandLabel}
            aria-label={expandLabel}
            aria-expanded={isExpanded}
            onClick={toggleIsExpanded}
        >
            <Icon icon={isExpanded ? "chevron-down" : "chevron-right"} margin="m-0" />
        </Button>
    );

    return (
        <RichPanel>
            <BackupEntryRow
                run={getGroupRunReference(group, group.FullBackup)}
                isServerWide={isServerWide}
                isEntryInHistory={group.FullBackupInHistory}
                expandButton={expandButton}
            />
            {hasIncrementals && (
                <div className="backup-history-group-footer">
                    <Collapse in={!isExpanded}>
                        <div>
                            <div className="backup-history-group-summary">
                                <IncrementalsSummary group={group} />
                            </div>
                        </div>
                    </Collapse>
                    <Collapse in={isExpanded} mountOnEnter unmountOnExit>
                        <div>
                            <IncrementalBackupRows
                                group={group}
                                serverQuery={serverQuery}
                                isServerWide={isServerWide}
                                reportedUnreachableNodeTags={reportedUnreachableNodeTags}
                            />
                        </div>
                    </Collapse>
                </div>
            )}
        </RichPanel>
    );
}

function IncrementalBackupRows({
    group,
    serverQuery,
    isServerWide,
    reportedUnreachableNodeTags,
}: BackupGroupPanelProps) {
    const { tasksService } = useServices();
    const groupKey = getGroupKey(group);

    const [page, setPage] = useResettableState(1, [serverQuery, groupKey]);

    const asyncRuns = useAsync(
        () =>
            tasksService.getBackupHistory({
                ...serverQuery,
                databaseNames: [group.DatabaseName],
                runTypes: ["Incremental"],
                groupBy: "None",
                taskId: group.TaskId,
                shardNumber: group.ShardNumber,
                fullBackupCreatedAt: group.FullBackup.CreatedAt,
                sortBy: "Date",
                descending: false,
                start: (page - 1) * INCREMENTALS_PAGE_SIZE,
                pageSize: INCREMENTALS_PAGE_SIZE,
            }),
        [serverQuery, groupKey, page],
        { setLoading: (state) => ({ ...state, loading: true }) }
    );

    if (asyncRuns.status === "error") {
        return <LoadError refresh={asyncRuns.execute} />;
    }

    const history = asyncRuns.result;
    if (!history) {
        return <LoadingView />;
    }

    if (history.TotalResults === 0) {
        return <EmptySet compact>No incremental backups match the filters</EmptySet>;
    }

    const pagination: PaginationBarState = {
        ...getPageRange(page, INCREMENTALS_PAGE_SIZE, history.TotalResults),
        onPageChange: setPage,
    };

    return (
        <div
            role="group"
            aria-label={`Incremental backups of ${getTaskLabel(getTaskName(group), isServerWide ? group.DatabaseName : null)}`}
            aria-busy={asyncRuns.loading}
            className={classNames({ "is-reloading": asyncRuns.loading })}
        >
            <UnreachableNodeAlerts
                nodes={history.UnreachableNodes}
                reportedNodeTags={reportedUnreachableNodeTags}
                className="p-2"
            />
            {history.Runs.map((run) => (
                <BackupEntryRow
                    key={`${run.NodeTag}/${run.CreatedAt}`}
                    run={getRunReference(run)}
                    isServerWide={isServerWide}
                    isNested
                />
            ))}
            {pagination.totalPages > 1 && (
                <PaginationBar pagination={pagination} className="backup-history-nested-pagination" />
            )}
        </div>
    );
}

function getGroupKey(group: BackupGroup) {
    return `${group.DatabaseName}/${group.TaskId}/${group.ShardNumber}/${group.FullBackup.CreatedAt}`;
}

function getDefaultPageSize(groupBy: BackupHistoryGroupBy, availableHeightInPx: number) {
    if (groupBy !== "None") {
        return GROUPS_PAGE_SIZE;
    }

    if (!availableHeightInPx) {
        return FALLBACK_PAGE_SIZE;
    }

    const rowsHeightInPx = Math.max(MIN_LIST_HEIGHT_IN_PX, availableHeightInPx) - PAGINATION_BAR_HEIGHT_IN_PX;

    return Math.max(1, virtualTableUtils.getRowsCountFittingHeight(rowsHeightInPx));
}

function getPageRange(page: number, pageSize: number, totalCount: number) {
    const pageStart = (page - 1) * pageSize;

    return {
        page,
        totalPages: Math.ceil(totalCount / pageSize),
        firstItemNumber: totalCount > 0 ? pageStart + 1 : 0,
        lastItemNumber: Math.min(pageStart + pageSize, totalCount),
        totalCount,
    };
}

interface BackupEntryRowProps {
    run: BackupRunReference;
    isServerWide: boolean;
    isEntryInHistory?: boolean;
    isNested?: boolean;
    expandButton?: ReactNode;
}

function BackupEntryRow({ run, isServerWide, isEntryInHistory = true, isNested, expandButton }: BackupEntryRowProps) {
    const { entry } = run;

    return (
        <div className={classNames("backup-history-row", { "backup-history-row-nested": isNested })}>
            <div className="backup-history-task-name">
                {expandButton}
                {isNested && <Icon icon="arrow-corner-down-right" className="text-muted" />}
                <BackupTaskLabel run={run} />
            </div>
            {isServerWide && (
                <div className="text-truncate" title={run.databaseName}>
                    {run.databaseName}
                </div>
            )}
            <div>
                <BackupNodeTag nodeTag={entry.NodeTag} />
            </div>
            <div>{getRunType(entry)}</div>
            <div>{entry.Trigger && getTriggerLabel(entry.Trigger)}</div>
            <div>
                {formatDate(entry)}
                {!isEntryInHistory && (
                    <Icon
                        icon="info"
                        className="text-muted ms-1"
                        title="This full backup is no longer in the history"
                    />
                )}
            </div>
            <div>{isEntryInHistory && formatDuration(entry)}</div>
            <div>{isEntryInHistory && <BackupStatusBadge entry={entry} />}</div>
            <div className="text-end">
                {isEntryInHistory && <BackupDetailsButton run={run} isServerWide={isServerWide} />}
            </div>
        </div>
    );
}

function IncrementalsSummary({ group }: { group: BackupGroup }) {
    const statusCounts = Object.entries(group.IncrementalBackupsByStatus).filter(([, count]) => count > 0);
    const failedClassName =
        group.IncrementalBackupsByStatus.Failed === group.IncrementalBackupsCount ? "text-danger" : "text-warning";

    return (
        <>
            {pluralizeHelpers.pluralize(group.IncrementalBackupsCount, "incremental backup", "incremental backups")}
            {statusCounts.length > 0 && (
                <>
                    {" ("}
                    {statusCounts.map(([status, count], index) => (
                        <Fragment key={status}>
                            {index > 0 && ", "}
                            <span className={classNames({ [failedClassName]: status === "Failed" })}>
                                {count.toLocaleString()} {getStatusLabel(status)}
                            </span>
                        </Fragment>
                    ))}
                    )
                </>
            )}
        </>
    );
}

function getStatusLabel(status: string) {
    return isBackupRunStatus(status) ? getStatusInfo(status).label.toLowerCase() : status;
}
