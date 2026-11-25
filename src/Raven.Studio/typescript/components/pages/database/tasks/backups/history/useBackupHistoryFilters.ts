import { useState } from "react";
import {
    CheckboxListFilterCategory,
    FilterCategory,
    FilterOption,
    SingleChoiceFilterCategory,
} from "components/common/filterMenu/FilterMenu";
import { useAppSelector } from "components/store";
import { clusterSelectors } from "components/common/shell/clusterSlice";
import {
    BackupHistoryFilterCounts,
    BackupHistoryFilters,
    BackupTriggerFilter,
    DEFAULT_TIMESPAN_IN_DAYS,
    getTimespanOptions,
    RUN_TYPE_OPTIONS,
    STATUS_OPTIONS,
    TRIGGER_OPTIONS,
} from "./backupHistoryUtils";
import BackupRunStatus = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunStatus;
import BackupRunType = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunType;

const INITIAL_FILTERS: BackupHistoryFilters = {
    taskName: "",
    runTypes: [],
    triggers: [],
    nodeTags: [],
    statuses: [],
    timespanInDays: null,
};

export function useBackupHistoryFilters(onFilterChange: () => void) {
    const allNodeTags = useAppSelector(clusterSelectors.allNodeTags);
    const [filters, setFilters] = useState(INITIAL_FILTERS);

    const setFilter =
        <K extends keyof BackupHistoryFilters>(key: K) =>
        (value: BackupHistoryFilters[K]) => {
            setFilters((previous) => ({ ...previous, [key]: value }));
            onFilterChange();
        };

    const nodeOptions = allNodeTags.map((nodeTag) => ({ value: nodeTag, label: `Node ${nodeTag}` }));

    const getFilterCategories = (
        counts: BackupHistoryFilterCounts | null,
        retentionPeriodInDays: number | null
    ): FilterCategory[] => [
        {
            key: "runType",
            label: "Backup type",
            icon: "backup",
            type: "checkboxList",
            options: withCounts(RUN_TYPE_OPTIONS, counts?.runTypes),
            selectedValues: filters.runTypes,
            onChange: setFilter("runTypes"),
        } satisfies CheckboxListFilterCategory<BackupRunType>,
        {
            key: "trigger",
            label: "Trigger",
            icon: "play",
            type: "checkboxList",
            options: withCounts(TRIGGER_OPTIONS, counts?.triggers),
            selectedValues: filters.triggers,
            onChange: setFilter("triggers"),
        } satisfies CheckboxListFilterCategory<BackupTriggerFilter>,
        {
            key: "timespan",
            label: "Timespan",
            icon: "clock",
            type: "singleChoice",
            options: getTimespanOptions(retentionPeriodInDays),
            selectedValue: filters.timespanInDays,
            onChange: setFilter("timespanInDays"),
        } satisfies SingleChoiceFilterCategory<number>,
        {
            key: "node",
            label: "Node",
            icon: "node",
            type: "checkboxList",
            options: withCounts(nodeOptions, counts?.nodeTags),
            selectedValues: filters.nodeTags,
            onChange: setFilter("nodeTags"),
        },
        {
            key: "status",
            label: "Status",
            icon: "info",
            type: "checkboxList",
            options: withCounts(STATUS_OPTIONS, counts?.statuses),
            selectedValues: filters.statuses,
            onChange: setFilter("statuses"),
        } satisfies CheckboxListFilterCategory<BackupRunStatus>,
    ];

    const hasActiveFilters =
        filters.taskName !== "" ||
        filters.runTypes.length > 0 ||
        filters.triggers.length > 0 ||
        filters.nodeTags.length > 0 ||
        filters.statuses.length > 0;

    return {
        filters,
        hasActiveFilters,
        timespanInDays: filters.timespanInDays ?? DEFAULT_TIMESPAN_IN_DAYS,
        setTaskName: setFilter("taskName"),
        getFilterCategories,
    };
}

function withCounts<T extends string>(
    options: FilterOption<T>[],
    countsByValue: Record<string, number> | undefined
): FilterOption<T>[] {
    if (!countsByValue) {
        return options;
    }

    return options.map((option) => ({ ...option, count: countsByValue[option.value] ?? 0 }));
}
