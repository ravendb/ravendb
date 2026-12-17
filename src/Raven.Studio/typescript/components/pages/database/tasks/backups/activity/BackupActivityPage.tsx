import "./BackupActivityPage.scss";
import { ChangeEvent, useState } from "react";
import classNames from "classnames";
import Button from "react-bootstrap/Button";
import Form from "react-bootstrap/Form";
import appUrl from "common/appUrl";
import serverTime from "common/helpers/database/serverTime";
import { AboutViewHeading } from "components/common/AboutView";
import ButtonWithSpinner from "components/common/ButtonWithSpinner";
import { EmptySet } from "components/common/EmptySet";
import { FilterChips, FilterMenu } from "components/common/filterMenu/FilterMenu";
import { Icon } from "components/common/Icon";
import RichAlert from "components/common/RichAlert";
import { SortDropdown, SortDropdownRadioList } from "components/common/SortDropdown";
import { MultiRadioToggle } from "components/common/toggles/MultiRadioToggle";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import useDebouncedInput from "components/hooks/useDebouncedInput";
import { useAppSelector } from "components/store";
import { InputItem } from "components/models/common";
import { BackupHistoryTable } from "components/pages/database/tasks/backups/history/BackupHistoryTable";
import { BackupHistoryTimeline } from "components/pages/database/tasks/backups/history/BackupHistoryTimeline";
import { UnreachableNodeAlerts } from "components/pages/database/tasks/backups/history/UnreachableNodeAlerts";
import {
    BackupHistorySort,
    DEFAULT_SORT,
    getFilterCounts,
    getRangeTexts,
    getSortByOptions,
    GROUP_BY_OPTIONS,
    SORT_DIRECTION_OPTIONS,
    TrackLoading,
} from "components/pages/database/tasks/backups/history/backupHistoryUtils";
import { useBackupHistoryFilters } from "components/pages/database/tasks/backups/history/useBackupHistoryFilters";
import { useBackupHistoryTimeline } from "components/pages/database/tasks/backups/history/useBackupHistoryTimeline";
import { BackupActivityInfoHub } from "components/pages/database/tasks/backups/activity/BackupActivityInfoHub";
import BackupHistoryGroupBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryGroupBy;

type BackupActivityViewMode = "timeline" | "list";

const VIEW_MODE_ITEMS: InputItem<BackupActivityViewMode>[] = [
    { value: "timeline", label: "Timeline", icon: <Icon icon="timeseries" />, badgeColor: "secondary" },
    { value: "list", label: "List", icon: <Icon icon="list" />, badgeColor: "secondary" },
];

export default function BackupActivityPage() {
    const databaseName = useAppSelector(databaseSelectors.activeDatabaseName);

    if (databaseName == null) {
        return (
            <div className="content-padding">
                <EmptySet icon="database">The database is not available</EmptySet>
            </div>
        );
    }

    return <BackupActivityView databaseName={databaseName} />;
}

export function ServerWideBackupActivityPage() {
    return <BackupActivityView databaseName={null} />;
}

interface BackupActivityViewProps {
    databaseName: string | null;
}

function BackupActivityView({ databaseName }: BackupActivityViewProps) {
    const isServerWide = databaseName == null;
    const [now, setNow] = useState(() => serverTime.default.getServerNow());
    const refreshNow = () => setNow(serverTime.default.getServerNow());
    const [refreshKey, setRefreshKey] = useState(0);

    const { isLoading, isRefreshing, trackLoading, startRefresh } = useLoadingTracker();

    const [retentionPeriodInDays, setRetentionPeriodInDays] = useState<number>(null);
    const { filters, hasActiveFilters, timespanInDays, setTaskName, getFilterCategories } = useBackupHistoryFilters(
        refreshNow,
        retentionPeriodInDays,
        isServerWide
    );
    const taskNameInput = useDebouncedInput({ value: filters.taskName, onDebouncedUpdate: setTaskName });

    const [sort, setSort] = useState<BackupHistorySort>(DEFAULT_SORT);
    const [groupBy, setGroupBy] = useState<BackupHistoryGroupBy>("FullBackup");
    const [viewMode, setViewMode] = useState<BackupActivityViewMode>("timeline");
    const isListView = viewMode === "list";
    const [isFilterMenuOpen, setIsFilterMenuOpen] = useState(false);
    const [isFilterChipOpen, setIsFilterChipOpen] = useState(false);

    const timelineState = useBackupHistoryTimeline({
        databaseName,
        filters,
        now,
        timespanInDays,
        refreshKey,
        isEnabled: !isListView || isFilterMenuOpen || isFilterChipOpen,
        trackLoading,
        onTimelineLoaded: (loaded) => setRetentionPeriodInDays(loaded.RetentionPeriodInDays),
    });
    const { containerRef, zoom, stepInMs, serverQuery, asyncTimeline } = timelineState;
    const canRefreshLoad = isListView || stepInMs != null;

    const refresh = () => {
        if (canRefreshLoad) {
            startRefresh();
        }
        refreshNow();
        setRefreshKey((key) => key + 1);
    };
    const timeline = asyncTimeline.result?.timeline;
    const filterCategories = getFilterCategories(timeline ? getFilterCounts(timeline.Counts) : null);
    const timelineUnreachableNodes = isListView ? [] : (timeline?.UnreachableNodes ?? []);
    const rangeTexts = getRangeTexts({ range: zoom.range, isZoomed: zoom.isZoomed, timespanInDays, hasActiveFilters });

    const sortByOptions = getSortByOptions(isServerWide);
    const sortByLabel = sortByOptions.find((x) => x.value === sort.sortBy).label;
    const groupByLabel = GROUP_BY_OPTIONS.find((x) => x.value === groupBy).label;

    const changeViewMode = (mode: BackupActivityViewMode) => {
        if (mode === "list") {
            zoom.reset();
        }
        setViewMode(mode);
    };

    return (
        <div className="content-padding pt-0 vstack backup-activity-page">
            <div className="d-flex flex-column flex-shrink-0 pt-4 pb-3">
                <div className="d-flex align-items-center justify-content-between gap-2 mb-3">
                    <AboutViewHeading
                        title="Backup Activity"
                        icon="backup-history"
                        backUrl={isServerWide ? undefined : appUrl.forBackups(databaseName)}
                        marginBottom={0}
                    />
                    <div className="d-flex align-items-center gap-2">
                        {!isServerWide && (
                            <a
                                className="btn btn-link btn-sm"
                                href={appUrl.forServerWideBackupActivity()}
                                title="Go to the Server-Wide Backup Activity view"
                            >
                                <Icon icon="backup-history" />
                                Server-Wide Backup Activity
                            </a>
                        )}
                        <ButtonWithSpinner
                            icon="refresh"
                            className="rounded-pill"
                            isSpinning={isRefreshing}
                            disabled={isLoading}
                            aria-busy={isRefreshing}
                            onClick={refresh}
                            title="Load the latest backups"
                        >
                            Refresh
                        </ButtonWithSpinner>
                        <MultiRadioToggle<BackupActivityViewMode>
                            inputItems={VIEW_MODE_ITEMS}
                            selectedItem={viewMode}
                            setSelectedItem={changeViewMode}
                        />
                        <BackupActivityInfoHub isServerWide={isServerWide} />
                    </div>
                </div>
                <div
                    role="search"
                    aria-label="Backup history filters"
                    className="d-flex align-items-end justify-content-between gap-2 flex-wrap"
                >
                    <div className="backup-history-search">
                        <label htmlFor="backupHistoryTaskName" className="small-label ms-1 mb-1">
                            Search by name
                        </label>
                        <Form.Control
                            id="backupHistoryTaskName"
                            type="search"
                            placeholder="e.g. Daily backup"
                            value={taskNameInput.localValue}
                            onChange={(e: ChangeEvent<HTMLInputElement>) => taskNameInput.handleChange(e.target.value)}
                            className="filtering-input"
                        />
                    </div>
                    <div className="d-flex align-items-center gap-2 flex-wrap">
                        {isListView && (
                            <>
                                <SortDropdown
                                    className="backup-history-sort"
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
                                    className="backup-history-sort"
                                    label={
                                        <>
                                            <span className="text-muted me-1">Sort by:</span>
                                            {sortByLabel}
                                            <Icon
                                                icon={sort.isDescending ? "arrow-thin-bottom" : "arrow-thin-top"}
                                                margin="ms-1"
                                            />
                                        </>
                                    }
                                >
                                    <SortDropdownRadioList
                                        label="Sort by"
                                        radioOptions={sortByOptions}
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
                            </>
                        )}
                        <FilterMenu
                            categories={filterCategories}
                            title="Filter backups"
                            label="Filter"
                            onToggle={setIsFilterMenuOpen}
                        />
                    </div>
                </div>
            </div>

            <div
                ref={containerRef}
                className={classNames("vstack flex-grow-1 gap-3 backup-history-view-container", {
                    "backup-history-view-container-timeline": !isListView,
                })}
            >
                <FilterChips categories={filterCategories} onToggle={setIsFilterChipOpen} />
                <UnreachableNodeAlerts nodes={timelineUnreachableNodes} />
                {isListView && asyncTimeline.status === "error" && (
                    <RichAlert variant="warning">
                        <div className="d-flex align-items-center gap-2">
                            <span className="flex-grow-1">
                                The filter counts and the timespan options could not be loaded
                            </span>
                            <Button variant="secondary" size="sm" onClick={() => asyncTimeline.execute()}>
                                <Icon icon="refresh" />
                                Retry
                            </Button>
                        </div>
                    </RichAlert>
                )}
                {isListView ? (
                    <BackupHistoryTable
                        serverQuery={serverQuery}
                        isServerWide={isServerWide}
                        sort={sort}
                        groupBy={groupBy}
                        refreshKey={refreshKey}
                        trackLoading={trackLoading}
                        emptyText={rangeTexts.emptyText}
                        reportedUnreachableNodeTags={timelineUnreachableNodes.map((node) => node.NodeTag)}
                    />
                ) : (
                    <BackupHistoryTimeline
                        state={timelineState}
                        databaseName={databaseName}
                        rangeTexts={rangeTexts}
                        onBackToNow={refreshNow}
                    />
                )}
            </div>
        </div>
    );
}

function useLoadingTracker() {
    const [state, setState] = useState({ pendingLoadsCount: 0, isRefreshing: false });

    const trackLoading: TrackLoading = (load) => {
        setState((current) => ({ ...current, pendingLoadsCount: current.pendingLoadsCount + 1 }));
        return load.finally(() =>
            setState((current) => {
                const pendingLoadsCount = current.pendingLoadsCount - 1;
                return { pendingLoadsCount, isRefreshing: current.isRefreshing && pendingLoadsCount > 0 };
            })
        );
    };

    return {
        isLoading: state.pendingLoadsCount > 0,
        isRefreshing: state.isRefreshing,
        trackLoading,
        startRefresh: () => setState((current) => ({ ...current, isRefreshing: true })),
    };
}
