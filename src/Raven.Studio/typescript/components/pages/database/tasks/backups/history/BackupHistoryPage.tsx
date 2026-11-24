import "./BackupHistoryPage.scss";
import { ChangeEvent, useMemo, useState } from "react";
import { useAsync } from "react-async-hook";
import Button from "react-bootstrap/Button";
import Form from "react-bootstrap/Form";
import appUrl from "common/appUrl";
import { BackupHistoryQuery } from "commands/database/tasks/getBackupHistoryCommand";
import { AboutViewHeading } from "components/common/AboutView";
import { FilterChips, FilterMenu } from "components/common/filterMenu/FilterMenu";
import { Icon } from "components/common/Icon";
import { LoadError } from "components/common/LoadError";
import { LoadingView } from "components/common/LoadingView";
import RichAlert from "components/common/RichAlert";
import { SortDropdown, SortDropdownRadioList } from "components/common/SortDropdown";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import useDebouncedInput from "components/hooks/useDebouncedInput";
import { useServices } from "components/hooks/useServices";
import { useAppSelector } from "components/store";
import { BackupHistoryTable } from "./BackupHistoryTable";
import { BackupHistoryTimeline } from "./BackupHistoryTimeline";
import {
    BackupHistorySort,
    DEFAULT_SORT,
    getServerTriggers,
    getTimespanStart,
    GROUP_BY_OPTIONS,
    matchesLocalFilters,
    SORT_BY_OPTIONS,
    SORT_DIRECTION_OPTIONS,
} from "./backupHistoryUtils";
import { useBackupHistoryFilters } from "./useBackupHistoryFilters";
import BackupHistoryGroupBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryGroupBy;

const MAX_TIMELINE_RUNS = 10_000;

export default function BackupHistoryPage() {
    const databaseName = useAppSelector(databaseSelectors.activeDatabaseName);
    const { tasksService } = useServices();
    const [now, setNow] = useState(() => new Date());
    const refreshNow = () => setNow(new Date());

    const { filters, timespanInDays, setTaskName, filterCategories } = useBackupHistoryFilters(refreshNow);
    const taskNameInput = useDebouncedInput({ value: filters.taskName, onDebouncedUpdate: setTaskName });

    const [sort, setSort] = useState<BackupHistorySort>(DEFAULT_SORT);
    const [groupBy, setGroupBy] = useState<BackupHistoryGroupBy>("FullBackup");

    const serverQuery = useMemo<BackupHistoryQuery>(
        () => ({
            from: getTimespanStart(now, timespanInDays),
            taskName: filters.taskName,
            triggers: getServerTriggers(filters.triggers),
            backupTypes: filters.backupTypes,
        }),
        [now, timespanInDays, filters.taskName, filters.triggers, filters.backupTypes]
    );

    const asyncTimelineHistory = useAsync(
        () =>
            tasksService.getBackupHistory(databaseName, {
                ...serverQuery,
                groupBy: "None",
                pageSize: MAX_TIMELINE_RUNS,
            }),
        [databaseName, serverQuery],
        { setLoading: (state) => ({ ...state, loading: true }) }
    );

    const timelineHistory = asyncTimelineHistory.result;
    const timelineRuns = useMemo(
        () => timelineHistory?.Runs.filter((run) => matchesLocalFilters(run, filters)) ?? [],
        [timelineHistory, filters]
    );

    const sortByLabel = SORT_BY_OPTIONS.find((x) => x.value === sort.sortBy).label;
    const groupByLabel = GROUP_BY_OPTIONS.find((x) => x.value === groupBy).label;

    return (
        <div className="content-padding vstack backup-history-page">
            <AboutViewHeading
                title="Backup History"
                icon="backup-history"
                backUrl={appUrl.forBackups(databaseName)}
                marginBottom={3}
            />
            <div className="d-flex align-items-end justify-content-between gap-2 flex-wrap">
                <div className="backup-history-search">
                    <label htmlFor="backupHistoryTaskName" className="small-label ms-1 mb-1">
                        Search by name
                    </label>
                    <div className="clearable-input">
                        <Form.Control
                            id="backupHistoryTaskName"
                            type="text"
                            placeholder="e.g. Daily backup"
                            value={taskNameInput.localValue}
                            onChange={(e: ChangeEvent<HTMLInputElement>) => taskNameInput.handleChange(e.target.value)}
                            className="filtering-input"
                        />
                        {taskNameInput.localValue && (
                            <div className="clear-button">
                                <Button
                                    variant="secondary"
                                    size="sm"
                                    title="Clear the search"
                                    onClick={() => taskNameInput.handleChange("")}
                                >
                                    <Icon icon="clear" margin="m-0" />
                                </Button>
                            </div>
                        )}
                    </div>
                </div>
                <div className="d-flex align-items-center gap-2 flex-wrap">
                    <SortDropdown
                        label={
                            <>
                                <span className="text-muted me-1">Group by:</span>
                                {groupByLabel}
                            </>
                        }
                    >
                        <SortDropdownRadioList<BackupHistoryGroupBy>
                            label="Group by"
                            radioOptions={GROUP_BY_OPTIONS}
                            selected={groupBy}
                            setSelected={setGroupBy}
                        />
                    </SortDropdown>
                    <SortDropdown
                        label={
                            <>
                                <span className="text-muted me-1">Sort by:</span>
                                {sortByLabel}
                                <Icon icon={sort.isDescending ? "arrow-thin-bottom" : "arrow-thin-top"} margin="ms-1" />
                            </>
                        }
                    >
                        <SortDropdownRadioList
                            label="Sort by"
                            radioOptions={SORT_BY_OPTIONS}
                            selected={sort.sortBy}
                            setSelected={(sortBy) => setSort({ ...sort, sortBy })}
                        />
                        <SortDropdownRadioList<boolean>
                            label="Sort direction"
                            radioOptions={SORT_DIRECTION_OPTIONS}
                            selected={sort.isDescending}
                            setSelected={(isDescending) => setSort({ ...sort, isDescending })}
                        />
                    </SortDropdown>
                    <FilterMenu categories={filterCategories} title="Filter backups" />
                </div>
            </div>
            <FilterChips categories={filterCategories} className="mt-2" />

            <div className="vstack flex-grow-1 gap-3 mt-3">
                {timelineHistory?.UnreachableNodes.map((node) => (
                    <RichAlert key={node.NodeTag} variant="warning">
                        The history of node {node.NodeTag} could not be loaded: {node.Error}
                    </RichAlert>
                ))}
                {timelineHistory?.TotalResults > timelineHistory?.Runs.length && (
                    <RichAlert variant="info">
                        The timeline shows the first {timelineHistory.Runs.length.toLocaleString()} of{" "}
                        {timelineHistory.TotalResults.toLocaleString()} backups. Use the filters to see the rest.
                    </RichAlert>
                )}

                {asyncTimelineHistory.status === "error" && <LoadError refresh={asyncTimelineHistory.execute} />}
                {timelineHistory == null && asyncTimelineHistory.loading && <LoadingView />}
                {timelineHistory && (
                    <BackupHistoryTimeline
                        runs={timelineRuns}
                        now={now}
                        timespanInDays={timespanInDays}
                        onBackToNow={refreshNow}
                    />
                )}
                <BackupHistoryTable
                    serverQuery={serverQuery}
                    filters={filters}
                    sort={sort}
                    groupBy={groupBy}
                    timespanInDays={timespanInDays}
                />
            </div>
        </div>
    );
}
