import { Fragment, ReactNode, useRef, useState } from "react";
import { useAsync } from "react-async-hook";
import classNames from "classnames";
import { upperFirst } from "lodash";
import Button from "react-bootstrap/Button";
import Collapse from "react-bootstrap/Collapse";
import appUrl from "common/appUrl";
import pluralizeHelpers from "common/helpers/text/pluralizeHelpers";
import { BackupHistoryFilterQuery } from "commands/database/tasks/getBackupHistoryCommand";
import { EmptySet } from "components/common/EmptySet";
import { Icon } from "components/common/Icon";
import { LoadError } from "components/common/LoadError";
import { LoadingView } from "components/common/LoadingView";
import { PaginationBar, PaginationBarState } from "components/common/PaginationBar";
import { RichPanel } from "components/common/RichPanel";
import { accessManagerSelectors } from "components/common/shell/accessManagerSliceSelectors";
import useBoolean from "components/hooks/useBoolean";
import { useResettableState } from "components/hooks/useResettableState";
import { useServices } from "components/hooks/useServices";
import { useAppSelector } from "components/store";
import { BackupRunDetails } from "./BackupRunDetails";
import { BackupStatusBadge } from "./BackupStatusBadge";
import { UnreachableNodeAlerts } from "./UnreachableNodeAlerts";
import {
    BackupHistorySort,
    BackupRunReference,
    formatDate,
    formatDuration,
    getGroupRunReference,
    getRunReference,
    getRunType,
    getStatusInfo,
    getTaskLabel,
    getTaskName,
    getTaskNotes,
    getTriggerLabel,
    isBackupRunStatus,
} from "./backupHistoryUtils";
import BackupGroup = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupGroup;
import BackupHistoryGroupBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryGroupBy;

const DEFAULT_PAGE_SIZE = 50;
const PAGE_SIZE_OPTIONS = [25, 50, 100];
const INCREMENTALS_PAGE_SIZE = 10;

interface BackupHistoryTableProps {
    serverQuery: BackupHistoryFilterQuery;
    isServerWide: boolean;
    sort: BackupHistorySort;
    groupBy: BackupHistoryGroupBy;
    refreshKey: number;
    emptyText: string;
    reportedUnreachableNodeTags: string[];
}

export function BackupHistoryTable({
    serverQuery,
    isServerWide,
    sort,
    groupBy,
    refreshKey,
    emptyText,
    reportedUnreachableNodeTags,
}: BackupHistoryTableProps) {
    const { tasksService } = useServices();
    const [pageSize, setPageSize] = useState(DEFAULT_PAGE_SIZE);
    const rowsRef = useRef<HTMLDivElement>(null);

    const [page, setPage] = useResettableState(1, [serverQuery, sort, groupBy, pageSize]);

    const asyncHistory = useAsync(
        () =>
            tasksService.getBackupHistory({
                ...serverQuery,
                groupBy,
                sortBy: sort.sortBy,
                descending: sort.isDescending,
                start: (page - 1) * pageSize,
                pageSize,
            }),
        [serverQuery, groupBy, sort, page, pageSize, refreshKey],
        { setLoading: (state) => ({ ...state, loading: true }) }
    );

    if (asyncHistory.status === "error") {
        return <LoadError refresh={asyncHistory.execute} />;
    }

    const history = asyncHistory.result;
    if (!history) {
        return <LoadingView />;
    }

    const totalCount = history.TotalResults;

    const scrollRowsToTop = () => {
        if (rowsRef.current) {
            rowsRef.current.scrollTop = 0;
        }
    };

    const pagination: PaginationBarState = {
        ...getPageRange(page, pageSize, totalCount),
        onPageChange: (nextPage) => {
            setPage(nextPage);
            scrollRowsToTop();
        },
        pageSizeSelector: {
            pageSize,
            options: PAGE_SIZE_OPTIONS,
            onChange: (nextPageSize) => {
                setPageSize(nextPageSize);
                scrollRowsToTop();
            },
        },
    };

    return (
        <div
            className={classNames("backup-history-table", {
                "backup-history-table-server-wide": isServerWide,
                "backup-history-reloading": asyncHistory.loading,
            })}
            aria-busy={asyncHistory.loading}
        >
            <UnreachableNodeAlerts
                nodes={history.UnreachableNodes}
                reportedNodeTags={reportedUnreachableNodeTags}
                className="mb-2"
            />
            <div className="backup-history-row backup-history-table-header">
                {isServerWide && <div>Database</div>}
                <div>Task name</div>
                <div>Node</div>
                <div>Backup type</div>
                <div>Trigger</div>
                <div>Date</div>
                <div>Duration</div>
                <div>Status</div>
            </div>
            <div ref={rowsRef} className="backup-history-table-rows">
                {totalCount === 0 && <EmptySet>{emptyText}</EmptySet>}
                {groupBy === "None"
                    ? history.Runs.map((run) => (
                          <RichPanel
                              key={`${run.DatabaseName}/${run.TaskId}/${run.ShardNumber}/${run.NodeTag}/${run.CreatedAt}`}
                          >
                              <BackupEntryRow run={getRunReference(run)} isServerWide={isServerWide} />
                          </RichPanel>
                      ))
                    : history.Groups.map((group) => (
                          <BackupGroupPanel
                              key={`${group.DatabaseName}/${group.TaskId}/${group.ShardNumber}/${group.FullBackup.CreatedAt}`}
                              group={group}
                              serverQuery={serverQuery}
                              isServerWide={isServerWide}
                              reportedUnreachableNodeTags={reportedUnreachableNodeTags}
                          />
                      ))}
            </div>
            {totalCount > 0 && <PaginationBar pagination={pagination} />}
        </div>
    );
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

    const [page, setPage] = useResettableState(1, [serverQuery, group]);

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
        [serverQuery, group, page],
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
            className={classNames({ "backup-history-reloading": asyncRuns.loading })}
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

function useTaskEditUrl(run: BackupRunReference): string | null {
    const hasDatabaseAdminAccess = useAppSelector(accessManagerSelectors.getHasDatabaseAdminAccess)(run.databaseName);
    const isClusterAdminOrClusterNode = useAppSelector(accessManagerSelectors.isClusterAdminOrClusterNode);

    if (run.taskId <= 0 || run.isTaskDeleted) {
        return null;
    }

    if (run.serverWideTaskName != null) {
        return isClusterAdminOrClusterNode ? appUrl.forEditServerWideBackup(run.serverWideTaskName) : null;
    }

    return hasDatabaseAdminAccess
        ? appUrl.forEditPeriodicBackupTask(run.databaseName, "Backups", false, run.taskId)
        : null;
}

function BackupEntryRow({ run, isServerWide, isEntryInHistory = true, isNested, expandButton }: BackupEntryRowProps) {
    const editUrl = useTaskEditUrl(run);
    const { value: isDetailsOpen, toggle: toggleIsDetailsOpen } = useBoolean(false);
    const { entry, taskName } = run;
    const taskNotes = getTaskNotes(run.shardNumber, run.isTaskDeleted);

    return (
        <>
            <div className={classNames("backup-history-row", { "backup-history-row-nested": isNested })}>
                {isServerWide && (
                    <div className="text-truncate" title={run.databaseName}>
                        {run.databaseName}
                    </div>
                )}
                <div className="backup-history-task-name">
                    {expandButton}
                    {isNested && <Icon icon="arrow-corner-down-right" className="text-muted" />}
                    <div className="backup-history-task-label">
                        {editUrl ? (
                            <a href={editUrl} className="text-truncate" title={taskName}>
                                {taskName}
                            </a>
                        ) : (
                            <span className="text-truncate" title={taskName}>
                                {taskName}
                            </span>
                        )}
                        {taskNotes.length > 0 && (
                            <small className="text-muted text-truncate">{upperFirst(taskNotes.join(", "))}</small>
                        )}
                    </div>
                </div>
                <div>
                    {entry.NodeTag && (
                        <>
                            <Icon icon="node" color="node" />
                            {entry.NodeTag}
                        </>
                    )}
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
                    {isEntryInHistory && (
                        <Button
                            variant="secondary"
                            size="sm"
                            className="text-nowrap"
                            aria-expanded={isDetailsOpen}
                            onClick={toggleIsDetailsOpen}
                        >
                            <Icon icon="preview" />
                            {isDetailsOpen ? "Hide details" : "Show details"}
                        </Button>
                    )}
                </div>
            </div>
            {isDetailsOpen && (
                <div className="backup-history-details">
                    <BackupRunDetails run={run} />
                </div>
            )}
        </>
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
