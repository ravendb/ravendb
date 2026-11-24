import { useState } from "react";
import {
    CheckboxListFilterCategory,
    FilterCategory,
    SingleChoiceFilterCategory,
} from "components/common/filterMenu/FilterMenu";
import { useAppSelector } from "components/store";
import { clusterSelectors } from "components/common/shell/clusterSlice";
import {
    BACKUP_TYPE_OPTIONS,
    BackupHistoryFilters,
    BackupTriggerFilter,
    DEFAULT_TIMESPAN_IN_DAYS,
    STATUS_OPTIONS,
    TIMESPAN_OPTIONS,
    TRIGGER_OPTIONS,
} from "./backupHistoryUtils";
import BackupRunStatus = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunStatus;
import BackupType = Raven.Client.Documents.Operations.Backups.BackupType;

const INITIAL_FILTERS: BackupHistoryFilters = {
    taskName: "",
    backupTypes: [],
    triggers: [],
    nodeTags: [],
    statuses: [],
    timespanInDays: null,
};

export function useBackupHistoryFilters(onServerFilterChange: () => void) {
    const allNodeTags = useAppSelector(clusterSelectors.allNodeTags);
    const [filters, setFilters] = useState(INITIAL_FILTERS);

    const setFilter =
        <K extends keyof BackupHistoryFilters>(key: K) =>
        (value: BackupHistoryFilters[K]) =>
            setFilters((previous) => ({ ...previous, [key]: value }));

    const setServerFilter =
        <K extends keyof BackupHistoryFilters>(key: K) =>
        (value: BackupHistoryFilters[K]) => {
            setFilter(key)(value);
            onServerFilterChange();
        };

    const filterCategories: FilterCategory[] = [
        {
            key: "backupType",
            label: "Backup type",
            icon: "backup",
            type: "checkboxList",
            options: BACKUP_TYPE_OPTIONS,
            selectedValues: filters.backupTypes,
            onChange: setServerFilter("backupTypes"),
        } satisfies CheckboxListFilterCategory<BackupType>,
        {
            key: "trigger",
            label: "Trigger",
            icon: "play",
            type: "checkboxList",
            options: TRIGGER_OPTIONS,
            selectedValues: filters.triggers,
            onChange: setServerFilter("triggers"),
        } satisfies CheckboxListFilterCategory<BackupTriggerFilter>,
        {
            key: "timespan",
            label: "Timespan",
            icon: "clock",
            type: "singleChoice",
            options: TIMESPAN_OPTIONS,
            selectedValue: filters.timespanInDays,
            onChange: setServerFilter("timespanInDays"),
        } satisfies SingleChoiceFilterCategory<number>,
        {
            key: "node",
            label: "Node",
            icon: "node",
            type: "checkboxList",
            options: allNodeTags.map((nodeTag) => ({ value: nodeTag, label: `Node ${nodeTag}` })),
            selectedValues: filters.nodeTags,
            onChange: setFilter("nodeTags"),
        },
        {
            key: "status",
            label: "Status",
            icon: "info",
            type: "checkboxList",
            options: STATUS_OPTIONS,
            selectedValues: filters.statuses,
            onChange: setFilter("statuses"),
        } satisfies CheckboxListFilterCategory<BackupRunStatus>,
    ];

    return {
        filters,
        timespanInDays: filters.timespanInDays ?? DEFAULT_TIMESPAN_IN_DAYS,
        setTaskName: setServerFilter("taskName"),
        filterCategories,
    };
}
