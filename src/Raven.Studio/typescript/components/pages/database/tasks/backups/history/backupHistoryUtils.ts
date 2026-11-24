import moment from "moment";
import { groupBy } from "lodash";
import genUtils from "common/generalUtils";
import { sortItem } from "components/common/SortDropdown";
import {
    TimelineGroup,
    TimelineItem,
    TimelineItemColor,
    TimelineLegendItem,
} from "components/common/timeline/Timeline";
import IconName from "typings/server/icons";
import BackupHistoryEntry = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryEntry;
import BackupHistoryGroupBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryGroupBy;
import BackupHistoryRun = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryRun;
import BackupHistorySortBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistorySortBy;
import BackupRunStatus = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunStatus;
import BackupTrigger = Raven.Server.Documents.PeriodicBackup.BackupTrigger;
import BackupType = Raven.Client.Documents.Operations.Backups.BackupType;

export type BackupTriggerFilter = "Automatic" | "Manual";

export interface BackupHistoryFilters {
    taskName: string;
    backupTypes: BackupType[];
    triggers: BackupTriggerFilter[];
    nodeTags: string[];
    statuses: BackupRunStatus[];
    timespanInDays: number;
}

export interface BackupHistorySort {
    sortBy: BackupHistorySortBy;
    isDescending: boolean;
}

export interface BackupRunReference {
    taskId: number;
    shardNumber?: number;
    taskName: string;
    entry: BackupHistoryEntry;
}

export interface BackupRunTimelineItem extends TimelineItem {
    run: BackupHistoryRun;
}

export const DEFAULT_TIMESPAN_IN_DAYS = 7;

export const DEFAULT_SORT: BackupHistorySort = { sortBy: "Date", isDescending: true };

export const TIMESPAN_OPTIONS = [
    { value: 7, label: "7 days" },
    { value: 30, label: "30 days" },
];

export const BACKUP_TYPE_OPTIONS: { value: BackupType; label: string }[] = [
    { value: "Backup", label: "Full" },
    { value: "Snapshot", label: "Snapshot" },
];

export const TRIGGER_OPTIONS: { value: BackupTriggerFilter; label: string }[] = [
    { value: "Automatic", label: "Automatic" },
    { value: "Manual", label: "Manual" },
];

export const SORT_BY_OPTIONS: sortItem<BackupHistorySortBy>[] = [
    { value: "TaskName", label: "Task name" },
    { value: "Node", label: "Node" },
    { value: "Date", label: "Date" },
    { value: "Duration", label: "Duration" },
];

export const SORT_DIRECTION_OPTIONS: sortItem<boolean>[] = [
    { value: false, label: "Ascending" },
    { value: true, label: "Descending" },
];

export const GROUP_BY_OPTIONS: sortItem<BackupHistoryGroupBy>[] = [
    { value: "FullBackup", label: "Merge incremental backups" },
    { value: "None", label: "None" },
];

const SERVER_TRIGGERS: Record<BackupTriggerFilter, BackupTrigger[]> = {
    Automatic: ["Scheduled"],
    Manual: ["BackupNow", "OneTime"],
};

const STATUSES: BackupRunStatus[] = ["Completed", "Failed", "Skipped", "Canceled"];

interface StatusInfo {
    label: string;
    color: TimelineItemColor;
    icon: IconName;
    severity: number;
}

const STATUS_INFO: Record<BackupRunStatus, StatusInfo> = {
    Completed: { label: "Completed", color: "success", icon: "check", severity: 0 },
    Skipped: { label: "Skipped", color: "secondary", icon: "skip", severity: 1 },
    Canceled: { label: "Canceled", color: "orange", icon: "cancel", severity: 2 },
    Failed: { label: "Failed", color: "danger", icon: "close", severity: 3 },
};

export const STATUS_OPTIONS = STATUSES.map((status) => ({ value: status, label: STATUS_INFO[status].label }));

export const TIMELINE_LEGEND: TimelineLegendItem[] = [
    ...STATUSES.map((status) => ({ label: STATUS_INFO[status].label, color: STATUS_INFO[status].color })),
    { label: "Snapshot", isHatched: true },
];

export function getStatus(entry: BackupHistoryEntry): BackupRunStatus {
    return entry.Status ?? (entry.Error ? "Failed" : "Completed");
}

export function getStatusInfo(status: BackupRunStatus) {
    return STATUS_INFO[status];
}

export function isBackupRunStatus(value: string): value is BackupRunStatus {
    return STATUSES.some((status) => status === value);
}

export function getServerTriggers(triggers: BackupTriggerFilter[]): BackupTrigger[] {
    return triggers.flatMap((trigger) => SERVER_TRIGGERS[trigger]);
}

export function getTriggerLabel(trigger: BackupTrigger): BackupTriggerFilter {
    return trigger === "Scheduled" ? "Automatic" : "Manual";
}

export function matchesLocalFilters(entry: BackupHistoryEntry, { nodeTags, statuses }: BackupHistoryFilters) {
    return (
        (nodeTags.length === 0 || nodeTags.includes(entry.NodeTag)) &&
        (statuses.length === 0 || statuses.includes(getStatus(entry)))
    );
}

export function getTaskName(entry: Pick<BackupHistoryEntry, "TaskName">) {
    return entry.TaskName || "One-time backup";
}

export function getRunReference(run: BackupHistoryRun): BackupRunReference {
    return { taskId: run.TaskId, shardNumber: run.ShardNumber, taskName: getTaskName(run), entry: run };
}

export function getBackupTypeLabel(entry: BackupHistoryEntry) {
    if (entry.BackupKind === "Incremental") {
        return "Incremental";
    }
    return entry.BackupType === "Snapshot" ? "Snapshot" : "Full";
}

export function getKindLabel(entry: BackupHistoryEntry) {
    const kind = entry.BackupKind === "Full" ? "Full" : "Incremental";
    return `${kind} ${entry.BackupType === "Snapshot" ? "snapshot" : "backup"}`;
}

export function formatDate(entry: BackupHistoryEntry) {
    return genUtils.formatUtcDateAsLocal(entry.CreatedAt);
}

export function formatShortDate(entry: BackupHistoryEntry) {
    return genUtils.formatUtcDateAsLocal(entry.CreatedAt, "MMM D, HH:mm:ss");
}

export function formatDuration(entry: BackupHistoryEntry) {
    return entry.DurationInMs == null ? "Unknown" : genUtils.formatDuration(moment.duration(entry.DurationInMs), true);
}

export function getTimespanStart(now: Date, timespanInDays: number) {
    return moment(now).subtract(timespanInDays, "days").toDate();
}

export function mapToTimelineGroups(runs: BackupHistoryRun[]): TimelineGroup<BackupRunTimelineItem>[] {
    return Object.entries(groupBy(runs, (run) => run.NodeTag))
        .sort(([a], [b]) => a.localeCompare(b))
        .map(([nodeTag, nodeRuns]) => ({
            id: nodeTag,
            title: `Node ${nodeTag}`,
            icon: "node",
            rows: Object.entries(groupBy(nodeRuns, getRowKey))
                .map(([rowKey, rowRuns]) => mapToTimelineRow(rowKey, rowRuns))
                .sort((a, b) => a.title.localeCompare(b.title) || a.id.localeCompare(b.id)),
        }));
}

function getRowKey(run: BackupHistoryRun) {
    return `${run.TaskId}/${run.ShardNumber ?? ""}`;
}

function mapToTimelineRow(rowKey: string, runs: BackupHistoryRun[]) {
    const latestRun = runs.reduce((latest, run) => (run.CreatedAt > latest.CreatedAt ? run : latest));
    const shardInfo = latestRun.ShardNumber != null ? `, shard #${latestRun.ShardNumber}` : "";
    const typeLabel = latestRun.BackupType === "Snapshot" ? "Snapshot" : "Backup";

    return {
        id: rowKey,
        title: getTaskName(latestRun),
        subtitle: typeLabel + shardInfo,
        items: runs.map(mapToTimelineItem).sort((a, b) => getSeverity(a.run) - getSeverity(b.run)),
    };
}

function getSeverity(entry: BackupHistoryEntry) {
    return STATUS_INFO[getStatus(entry)].severity;
}

function mapToTimelineItem(run: BackupHistoryRun): BackupRunTimelineItem {
    const start = new Date(run.CreatedAt);

    return {
        id: `${run.CreatedAt}/${run.BackupKind}`,
        start,
        end: new Date(start.getTime() + (run.DurationInMs ?? 0)),
        color: STATUS_INFO[getStatus(run)].color,
        isHatched: run.BackupType === "Snapshot",
        label: `${getTaskName(run)}, ${getKindLabel(run)}, ${STATUS_INFO[getStatus(run)].label}, ${formatShortDate(run)}`,
        run,
    };
}
