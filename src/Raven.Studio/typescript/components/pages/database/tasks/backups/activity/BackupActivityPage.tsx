import "./BackupActivityPage.scss";
import { ChangeEvent, useRef, useState } from "react";
import Form from "react-bootstrap/Form";
import appUrl from "common/appUrl";
import serverTime from "common/helpers/database/serverTime";
import { AboutViewHeading } from "components/common/AboutView";
import ButtonWithSpinner from "components/common/ButtonWithSpinner";
import { EmptySet } from "components/common/EmptySet";
import { FilterChips, FilterMenu } from "components/common/filterMenu/FilterMenu";
import { Icon } from "components/common/Icon";
import { SortDropdown, SortDropdownRadioList } from "components/common/SortDropdown";
import { MultiRadioToggle } from "components/common/toggles/MultiRadioToggle";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import useDebouncedInput from "components/hooks/useDebouncedInput";
import { useDebouncedValue } from "components/hooks/useDebouncedValue";
import { useResizeObserver } from "components/hooks/useResizeObserver";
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
} from "components/pages/database/tasks/backups/history/backupHistoryUtils";
import { useBackupHistoryFilters } from "components/pages/database/tasks/backups/history/useBackupHistoryFilters";
import { useBackupHistoryTimeline } from "components/pages/database/tasks/backups/history/useBackupHistoryTimeline";
import BackupHistoryGroupBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryGroupBy;

type BackupActivityViewMode = "timeline" | "list";

const LIST_HEIGHT_DEBOUNCE_IN_MS = 300;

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
    const pageRef = useRef<HTMLDivElement>(null);
    const { height: visibleHeight } = useResizeObserver({ ref: pageRef });
    const toolbarRef = useRef<HTMLDivElement>(null);
    const { height: toolbarHeight } = useResizeObserver({ ref: toolbarRef, box: "border-box" });
    const listHeight = visibleHeight && toolbarHeight ? visibleHeight - toolbarHeight : undefined;
    const debouncedListHeight = useDebouncedValue(listHeight, LIST_HEIGHT_DEBOUNCE_IN_MS) ?? listHeight;
    const [now, setNow] = useState(() => serverTime.default.getServerNow());
    const refreshNow = () => setNow(serverTime.default.getServerNow());
    const [refreshKey, setRefreshKey] = useState(0);

    const refresh = () => {
        refreshNow();
        setRefreshKey((key) => key + 1);
    };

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

    const timelineState = useBackupHistoryTimeline({
        databaseName,
        filters,
        now,
        timespanInDays,
        refreshKey,
        onTimelineLoaded: (loaded) => setRetentionPeriodInDays(loaded.RetentionPeriodInDays),
    });
    const { containerRef, zoom, serverQuery, asyncTimeline } = timelineState;
    const timeline = asyncTimeline.result?.timeline;
    const filterCategories = getFilterCategories(timeline ? getFilterCounts(timeline.Counts) : null);
    const timelineUnreachableNodes = timeline?.UnreachableNodes ?? [];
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
        <div ref={pageRef} className="content-padding vstack backup-activity-page">
            <div ref={toolbarRef} className="d-flex flex-column flex-shrink-0 pb-3">
                <div className="d-flex align-items-center justify-content-between gap-2 mb-3">
                    <AboutViewHeading
                        title="Backup Activity"
                        icon="backup-history"
                        backUrl={isServerWide ? undefined : appUrl.forBackups(databaseName)}
                        marginBottom={0}
                    />
                    <div className="d-flex align-items-center gap-2">
                        <ButtonWithSpinner
                            variant="link"
                            icon="refresh"
                            isSpinning={asyncTimeline.loading}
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
                        <FilterMenu categories={filterCategories} title="Filter backups" label="Filter" />
                    </div>
                </div>
            </div>

            <div ref={containerRef} className="vstack flex-grow-1 gap-3 backup-history-view-container">
                <FilterChips categories={filterCategories} />
                <UnreachableNodeAlerts nodes={timelineUnreachableNodes} />
                {isListView ? (
                    <BackupHistoryTable
                        serverQuery={serverQuery}
                        isServerWide={isServerWide}
                        sort={sort}
                        groupBy={groupBy}
                        refreshKey={refreshKey}
                        emptyText={rangeTexts.emptyText}
                        reportedUnreachableNodeTags={timelineUnreachableNodes.map((node) => node.NodeTag)}
                        availableHeightInPx={debouncedListHeight}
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
