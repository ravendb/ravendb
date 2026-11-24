import { Fragment, ReactNode, useMemo, useRef, useState } from "react";
import { useAsync } from "react-async-hook";
import classNames from "classnames";
import Button from "react-bootstrap/Button";
import Collapse from "react-bootstrap/Collapse";
import appUrl from "common/appUrl";
import pluralizeHelpers from "common/helpers/text/pluralizeHelpers";
import { BackupHistoryQuery } from "commands/database/tasks/getBackupHistoryCommand";
import { EmptySet } from "components/common/EmptySet";
import { Icon } from "components/common/Icon";
import { LoadError } from "components/common/LoadError";
import { LoadingView } from "components/common/LoadingView";
import { PaginationBar, PaginationBarState } from "components/common/PaginationBar";
import { RichPanel } from "components/common/RichPanel";
import { accessManagerSelectors } from "components/common/shell/accessManagerSliceSelectors";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import useBoolean from "components/hooks/useBoolean";
import { useServices } from "components/hooks/useServices";
import { useAppSelector } from "components/store";
import { BackupRunDetails } from "./BackupRunDetails";
import { BackupStatusBadge } from "./BackupStatusBadge";
import {
    BackupHistoryFilters,
    BackupHistorySort,
    BackupRunReference,
    formatDate,
    formatDuration,
    getBackupTypeLabel,
    getRunReference,
    getStatusInfo,
    getTaskName,
    getTriggerLabel,
    isBackupRunStatus,
    matchesLocalFilters,
} from "./backupHistoryUtils";
import BackupGroup = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupGroup;
import BackupHistoryGroupBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryGroupBy;

const DEFAULT_PAGE_SIZE = 50;
const PAGE_SIZE_OPTIONS = [25, 50, 100];

interface BackupHistoryTableProps {
    serverQuery: BackupHistoryQuery;
    filters: BackupHistoryFilters;
    sort: BackupHistorySort;
    groupBy: BackupHistoryGroupBy;
    timespanInDays: number;
}

export function BackupHistoryTable({ serverQuery, filters, sort, groupBy, timespanInDays }: BackupHistoryTableProps) {
    const databaseName = useAppSelector(databaseSelectors.activeDatabaseName);
    const { tasksService } = useServices();
    const [pageSize, setPageSize] = useState(DEFAULT_PAGE_SIZE);
    const rowsRef = useRef<HTMLDivElement>(null);

    const pageResetKey = useMemo(() => ({}), [serverQuery, sort, groupBy, pageSize]);
    const [pageState, setPageState] = useState({ page: 1, resetKey: pageResetKey });
    const page = pageState.resetKey === pageResetKey ? pageState.page : 1;

    const asyncHistory = useAsync(
        () =>
            tasksService.getBackupHistory(databaseName, {
                ...serverQuery,
                groupBy,
                includeIncrementals: false,
                sortBy: sort.sortBy,
                descending: sort.isDescending,
                start: (page - 1) * pageSize,
                pageSize,
            }),
        [databaseName, serverQuery, groupBy, sort, page, pageSize],
        { setLoading: (state) => ({ ...state, loading: true }) }
    );

    if (asyncHistory.status === "error") {
        return <LoadError refresh={asyncHistory.execute} />;
    }

    const history = asyncHistory.result;
    if (!history) {
        return <LoadingView />;
    }

    const runs = history.Runs.filter((run) => matchesLocalFilters(run, filters));
    const groups = history.Groups.filter(
        (group) => !group.FullBackupInHistory || matchesLocalFilters(group.FullBackup, filters)
    );
    const hasRows = groupBy === "None" ? runs.length > 0 : groups.length > 0;

    const scrollRowsToTop = () => {
        if (rowsRef.current) {
            rowsRef.current.scrollTop = 0;
        }
    };

    const pagination: PaginationBarState = {
        page,
        totalPages: Math.ceil(history.TotalResults / pageSize),
        firstItemNumber: history.TotalResults > 0 ? (page - 1) * pageSize + 1 : 0,
        lastItemNumber: Math.min(page * pageSize, history.TotalResults),
        totalCount: history.TotalResults,
        onPageChange: (nextPage) => {
            setPageState({ page: nextPage, resetKey: pageResetKey });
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
        <div className="backup-history-table">
            <div className="backup-history-row backup-history-table-header">
                <div>Task name</div>
                <div>Node</div>
                <div>Backup type</div>
                <div>Trigger</div>
                <div>Date</div>
                <div>Duration</div>
                <div>Status</div>
            </div>
            <div ref={rowsRef} className="backup-history-table-rows">
                {!hasRows && <EmptySet>No backups found in the last {timespanInDays} days</EmptySet>}
                {groupBy === "None"
                    ? runs.map((run) => (
                          <RichPanel key={`${run.TaskId}/${run.ShardNumber}/${run.NodeTag}/${run.CreatedAt}`}>
                              <BackupEntryRow run={getRunReference(run)} />
                          </RichPanel>
                      ))
                    : groups.map((group) => (
                          <BackupGroupPanel
                              key={`${group.TaskId}/${group.ShardNumber}/${group.FullBackup.CreatedAt}`}
                              group={group}
                              serverQuery={serverQuery}
                              filters={filters}
                          />
                      ))}
            </div>
            {history.TotalResults > 0 && <PaginationBar pagination={pagination} />}
        </div>
    );
}

interface BackupGroupPanelProps {
    group: BackupGroup;
    serverQuery: BackupHistoryQuery;
    filters: BackupHistoryFilters;
}

function BackupGroupPanel({ group, serverQuery, filters }: BackupGroupPanelProps) {
    const { value: isExpanded, toggle: toggleIsExpanded } = useBoolean(false);
    const hasIncrementals = group.IncrementalBackupsCount > 0;

    const fullBackup: BackupRunReference = {
        taskId: group.TaskId,
        shardNumber: group.ShardNumber,
        taskName: getTaskName(group),
        entry: group.FullBackup,
    };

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
            <BackupEntryRow run={fullBackup} isEntryInHistory={group.FullBackupInHistory} expandButton={expandButton} />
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
                            <IncrementalBackupRows group={group} serverQuery={serverQuery} filters={filters} />
                        </div>
                    </Collapse>
                </div>
            )}
        </RichPanel>
    );
}

function IncrementalBackupRows({ group, serverQuery, filters }: BackupGroupPanelProps) {
    const databaseName = useAppSelector(databaseSelectors.activeDatabaseName);
    const { tasksService } = useServices();

    const asyncGroup = useAsync(
        () =>
            tasksService.getBackupHistory(databaseName, {
                ...serverQuery,
                groupBy: "FullBackup",
                includeIncrementals: true,
                taskId: group.TaskId,
                shardNumber: group.ShardNumber,
                fullBackupCreatedAt: group.FullBackup.CreatedAt,
                pageSize: 1,
            }),
        [databaseName, serverQuery, group]
    );

    if (asyncGroup.status === "error") {
        return <LoadError refresh={asyncGroup.execute} />;
    }

    if (asyncGroup.loading) {
        return <LoadingView />;
    }

    const incrementals = (asyncGroup.result?.Groups[0]?.IncrementalBackups ?? []).filter((entry) =>
        matchesLocalFilters(entry, filters)
    );

    if (incrementals.length === 0) {
        return <EmptySet compact>No incremental backups match the filters</EmptySet>;
    }

    return incrementals.map((entry) => (
        <BackupEntryRow
            key={`${entry.NodeTag}/${entry.CreatedAt}`}
            run={{ taskId: group.TaskId, shardNumber: group.ShardNumber, taskName: getTaskName(group), entry }}
            isNested
        />
    ));
}

interface BackupEntryRowProps {
    run: BackupRunReference;
    isEntryInHistory?: boolean;
    isNested?: boolean;
    expandButton?: ReactNode;
}

function BackupEntryRow({ run, isEntryInHistory = true, isNested, expandButton }: BackupEntryRowProps) {
    const databaseName = useAppSelector(databaseSelectors.activeDatabaseName);
    const hasDatabaseAdminAccess = useAppSelector(accessManagerSelectors.getHasDatabaseAdminAccess)();
    const { value: isDetailsOpen, toggle: toggleIsDetailsOpen } = useBoolean(false);
    const { entry, taskId, taskName } = run;

    return (
        <>
            <div className={classNames("backup-history-row", { "backup-history-row-nested": isNested })}>
                <div className="backup-history-task-name">
                    {expandButton}
                    {isNested && <Icon icon="arrow-corner-down-right" className="text-muted" />}
                    {hasDatabaseAdminAccess && taskId > 0 ? (
                        <a
                            href={appUrl.forEditPeriodicBackupTask(databaseName, "Backups", false, taskId)}
                            className="text-truncate"
                            title={taskName}
                        >
                            {taskName}
                        </a>
                    ) : (
                        <span className="text-truncate" title={taskName}>
                            {taskName}
                        </span>
                    )}
                </div>
                <div>
                    {entry.NodeTag && (
                        <>
                            <Icon icon="node" color="node" />
                            {entry.NodeTag}
                        </>
                    )}
                </div>
                <div>{getBackupTypeLabel(entry)}</div>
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
