import moment from "moment";
import { groupBy, sum, sumBy } from "lodash";
import genUtils from "common/generalUtils";
import pluralizeHelpers from "common/helpers/text/pluralizeHelpers";
import { FilterOption } from "components/common/filterMenu/FilterMenu";
import { sortItem } from "components/common/SortDropdown";
import {
    TimelineCell,
    TimelineGroup,
    TimelineItemColor,
    TimelineLegendItem,
    TimelineOverlap,
    TimelineRow,
} from "components/common/timeline/Timeline";
import {
    formatTimelineDate,
    formatTimelineRange,
    intersectRanges,
    TimeRange,
} from "components/common/timeline/timelineUtils";
import IconName from "typings/server/icons";
import BackupGroup = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupGroup;
import BackupHistoryCounts = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryCounts;
import BackupHistoryEntry = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryEntry;
import BackupHistoryGroupBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryGroupBy;
import BackupHistoryRun = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryRun;
import BackupHistoryTimeline = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryTimeline;
import BackupTimelineBucket = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupTimelineBucket;
import BackupTimelineOverlap = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupTimelineOverlap;
import BackupTimelineRow = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupTimelineRow;
import BackupHistorySortBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistorySortBy;
import BackupRunStatus = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunStatus;
import BackupRunType = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunType;
import BackupTrigger = Raven.Server.Documents.PeriodicBackup.BackupTrigger;

export type BackupTriggerFilter = "Automatic" | "Manual";

export interface BackupHistoryFilters {
    databaseNames: string[];
    taskName: string;
    runTypes: BackupRunType[];
    triggers: BackupTriggerFilter[];
    nodeTags: string[];
    statuses: BackupRunStatus[];
    timespanInDays: number;
}

type BackupHistoryCheckboxFilter = "runTypes" | "triggers" | "nodeTags" | "statuses";

export type BackupHistoryFilterCounts = Record<BackupHistoryCheckboxFilter, Record<string, number>>;

export interface BackupHistorySort {
    sortBy: BackupHistorySortBy;
    isDescending: boolean;
}

export interface BackupRunReference {
    databaseName: string;
    taskId: number;
    shardNumber?: number;
    taskName: string;
    isTaskDeleted: boolean;
    serverWideTaskName: string | null;
    entry: BackupHistoryEntry;
}

export interface BackupTimelineCell extends TimelineCell {
    bucketRange: TimeRange;
    taskLabel: string;
    row: BackupTimelineRow;
    bucket: BackupTimelineBucket;
    count: number;
}

export interface BackupRunLocation {
    databaseName: string;
    taskId: number;
    shardNumber?: number;
    nodeTag: string;
    taskName: string;
    createdAt: string;
}

const DEFAULT_TIMESPAN_IN_DAYS = 7;

export const DEFAULT_SORT: BackupHistorySort = { sortBy: "Date", isDescending: true };

const TIMESPANS_IN_DAYS = [7, 30];

const RUN_TYPES: BackupRunType[] = ["Full", "Incremental", "Snapshot"];

export const RUN_TYPE_OPTIONS = RUN_TYPES.map((type) => ({ value: type, label: type }));

const TRIGGER_FILTERS: BackupTriggerFilter[] = ["Automatic", "Manual"];

export const TRIGGER_OPTIONS = TRIGGER_FILTERS.map((filter) => ({ value: filter, label: filter }));

const SORT_BY_OPTIONS: sortItem<BackupHistorySortBy>[] = [
    { value: "TaskName", label: "Task name" },
    { value: "Node", label: "Node" },
    { value: "Date", label: "Date" },
    { value: "Duration", label: "Duration" },
];

const SERVER_WIDE_SORT_BY_OPTIONS: sortItem<BackupHistorySortBy>[] = [
    SORT_BY_OPTIONS[0],
    { value: "Database", label: "Database" },
    ...SORT_BY_OPTIONS.slice(1),
];

export function getSortByOptions(isServerWide: boolean) {
    return isServerWide ? SERVER_WIDE_SORT_BY_OPTIONS : SORT_BY_OPTIONS;
}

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
    { label: "Multiple backups", isGrouped: true },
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

export function getTriggerLabel(trigger: BackupTrigger): BackupTriggerFilter {
    return TRIGGER_FILTERS.find((filter) => SERVER_TRIGGERS[filter].includes(trigger));
}

export function getServerTriggers(triggers: BackupTriggerFilter[]): BackupTrigger[] {
    return triggers.flatMap((trigger) => SERVER_TRIGGERS[trigger]);
}

export function getFilterCounts(counts: BackupHistoryCounts): BackupHistoryFilterCounts {
    const triggerCounts = Object.fromEntries(
        TRIGGER_FILTERS.map((filter) => [
            filter,
            sumBy(SERVER_TRIGGERS[filter], (trigger) => counts.ByTrigger[trigger] ?? 0),
        ])
    );

    return {
        runTypes: counts.ByRunType,
        triggers: triggerCounts,
        nodeTags: counts.ByNode,
        statuses: counts.ByStatus,
    };
}

export function getTaskName(entry: Pick<BackupHistoryEntry, "TaskName">) {
    return entry.TaskName || "One-time backup";
}

export function getTaskLabel(taskName: string, databaseName: string | null) {
    return databaseName == null ? taskName : `${databaseName} / ${taskName}`;
}

export function getRunReference(run: BackupHistoryRun): BackupRunReference {
    return {
        databaseName: run.DatabaseName,
        taskId: run.TaskId,
        shardNumber: run.ShardNumber,
        taskName: getTaskName(run),
        isTaskDeleted: run.IsTaskDeleted,
        serverWideTaskName: run.ServerWideTaskName,
        entry: run,
    };
}

export function getGroupRunReference(group: BackupGroup, entry: BackupHistoryEntry): BackupRunReference {
    return {
        databaseName: group.DatabaseName,
        taskId: group.TaskId,
        shardNumber: group.ShardNumber,
        taskName: getTaskName(group),
        isTaskDeleted: group.IsTaskDeleted,
        serverWideTaskName: group.ServerWideTaskName,
        entry,
    };
}

export function getRunType(entry: Pick<BackupHistoryEntry, "BackupKind" | "BackupType">): BackupRunType {
    if (entry.BackupKind === "Incremental") {
        return "Incremental";
    }
    return entry.BackupType === "Snapshot" ? "Snapshot" : "Full";
}

export function formatDate(entry: BackupHistoryEntry) {
    return genUtils.formatUtcDateAsLocal(entry.CreatedAt);
}

export function formatDurationInMs(durationInMs: number | null) {
    return durationInMs == null ? "Unknown" : genUtils.formatDuration(moment.duration(durationInMs), true);
}

export function formatDuration(entry: BackupHistoryEntry) {
    return formatDurationInMs(entry.DurationInMs);
}

export function getTimespanOptions(retentionPeriodInDays: number | null): FilterOption<number>[] {
    const shorterTimespans =
        retentionPeriodInDays == null
            ? TIMESPANS_IN_DAYS
            : TIMESPANS_IN_DAYS.filter((days) => days < retentionPeriodInDays);
    const options = shorterTimespans.map((days) => ({ value: days, label: formatDays(days) }));

    if (retentionPeriodInDays == null) {
        return options;
    }

    return [
        ...options,
        { value: retentionPeriodInDays, label: `${formatDays(retentionPeriodInDays)} (retention period)` },
    ];
}

export function getDefaultTimespanInDays(retentionPeriodInDays: number | null) {
    return retentionPeriodInDays != null && retentionPeriodInDays < DEFAULT_TIMESPAN_IN_DAYS
        ? retentionPeriodInDays
        : DEFAULT_TIMESPAN_IN_DAYS;
}

export function getTimespanStart(now: Date, timespanInDays: number) {
    return moment(now).subtract(timespanInDays, "days").toDate();
}

export function mapToTimelineGroups(
    timeline: BackupHistoryTimeline,
    range: TimeRange,
    stepInMs: number,
    isServerWide: boolean
): TimelineGroup<BackupTimelineCell>[] {
    const getBucketRange = (bucketStart: string) => {
        const start = new Date(bucketStart);
        return intersectRanges({ start, end: new Date(start.getTime() + stepInMs) }, range);
    };

    const overlapsByNode = groupBy(timeline.Overlaps, (overlap) => overlap.NodeTag);

    return Object.entries(groupBy(timeline.Rows, (row) => row.NodeTag))
        .sort(([a], [b]) => a.localeCompare(b))
        .map(([nodeTag, rows]) => ({
            id: nodeTag,
            title: `Node ${nodeTag}`,
            icon: "node",
            iconColor: "node",
            rows: rows
                .map((row) => mapToTimelineRow(row, getBucketRange, range, isServerWide))
                .sort((a, b) => a.title.localeCompare(b.title) || a.id.localeCompare(b.id)),
            overlaps: (overlapsByNode[nodeTag] ?? []).map((overlap) =>
                mapToTimelineOverlap(overlap, getBucketRange, isServerWide)
            ),
        }));
}

export function getRunLocation(row: BackupTimelineRow, bucket: BackupTimelineBucket): BackupRunLocation {
    return {
        databaseName: row.DatabaseName,
        taskId: row.TaskId,
        shardNumber: row.ShardNumber,
        nodeTag: row.NodeTag,
        taskName: getTaskName(row),
        createdAt: bucket.FirstRunAt,
    };
}

export function getTaskNotes(shardNumber: number | undefined, isTaskDeleted: boolean): string[] {
    const notes: string[] = [];
    if (shardNumber != null) {
        notes.push(`shard #${shardNumber}`);
    }
    if (isTaskDeleted) {
        notes.push("deleted task");
    }
    return notes;
}

export function getStatusCounts(byStatus: Record<string, number>) {
    return [...STATUSES]
        .sort((a, b) => STATUS_INFO[b].severity - STATUS_INFO[a].severity)
        .filter((status) => byStatus[status] > 0)
        .map((status) => ({ status, count: byStatus[status] }));
}

export interface RangeTexts {
    title: string;
    emptyText: string;
}

interface GetRangeTextsArgs {
    range: TimeRange;
    isZoomed: boolean;
    timespanInDays: number;
    hasActiveFilters: boolean;
}

export function getRangeTexts({ range, isZoomed, timespanInDays, hasActiveFilters }: GetRangeTextsArgs): RangeTexts {
    const emptyTextStart = hasActiveFilters ? "No backups match the filters in" : "No backups found in";

    if (!isZoomed) {
        const days = formatDays(timespanInDays);
        return { title: `Last ${days}`, emptyText: `${emptyTextStart} the last ${days}` };
    }

    const formattedRange = formatTimelineRange(range);

    return { title: formattedRange, emptyText: `${emptyTextStart} ${formattedRange}` };
}

function formatDays(days: number) {
    return pluralizeHelpers.pluralize(days, "day", "days");
}

type GetBucketRange = (bucketStart: string) => TimeRange;

function mapToTimelineRow(
    row: BackupTimelineRow,
    getBucketRange: GetBucketRange,
    range: TimeRange,
    isServerWide: boolean
): TimelineRow<BackupTimelineCell> {
    const taskName = getTaskName(row);
    const subtitleParts = [
        ...(isServerWide ? [taskName] : []),
        row.BackupType === "Snapshot" ? "Snapshot" : "Backup",
        ...getTaskNotes(row.ShardNumber, row.IsTaskDeleted),
    ];
    const taskLabel = getTaskLabel(taskName, isServerWide ? row.DatabaseName : null);
    const bucketRanges = row.Buckets.map((bucket) => getBucketRange(bucket.Start));

    return {
        id: `${row.DatabaseName}/${row.TaskId}/${row.ShardNumber ?? ""}`,
        title: isServerWide ? row.DatabaseName : taskName,
        subtitle: subtitleParts.join(", "),
        cells: row.Buckets.map((bucket, index) =>
            mapToTimelineCell(row, bucket, bucketRanges[index], bucketRanges[index + 1]?.start ?? range.end, taskLabel)
        ),
    };
}

function mapToTimelineCell(
    row: BackupTimelineRow,
    bucket: BackupTimelineBucket,
    bucketRange: TimeRange,
    nextCellStart: Date,
    taskLabel: string
): BackupTimelineCell {
    const statusCounts = getStatusCounts(bucket.ByStatus);
    const count = sum(statusCounts.map((x) => x.count));
    const worstStatus = statusCounts[0].status;

    return {
        id: bucket.Start,
        start: bucketRange.start,
        end: getCellEnd(bucket, bucketRange, nextCellStart),
        bucketRange,
        color: STATUS_INFO[worstStatus].color,
        isHatched: bucket.SnapshotsCount === count,
        isGrouped: count > 1,
        label: `${taskLabel}, ${getCellSummary(bucketRange, bucket.FirstRunAt, statusCounts, count)}`,
        taskLabel,
        row,
        bucket,
        count,
    };
}

function getCellEnd(bucket: BackupTimelineBucket, bucketRange: TimeRange, nextCellStart: Date) {
    const longestRunEndInMs = moment.utc(bucket.FirstRunAt).valueOf() + (bucket.MaxDurationInMs ?? 0);
    const endInMs = Math.max(bucketRange.end.getTime(), longestRunEndInMs);

    return new Date(Math.min(endInMs, nextCellStart.getTime()));
}

type StatusCounts = ReturnType<typeof getStatusCounts>;

function getCellSummary(range: TimeRange, firstRunAt: string, statusCounts: StatusCounts, count: number) {
    if (count === 1) {
        return `${formatTimelineDate(firstRunAt)}: ${STATUS_INFO[statusCounts[0].status].label}`;
    }

    const statuses = statusCounts.map(
        (x) => `${x.count.toLocaleString()} ${STATUS_INFO[x.status].label.toLowerCase()}`
    );
    return `${formatTimelineRange(range)}: ${count.toLocaleString()} backups, ${statuses.join(", ")}`;
}

function mapToTimelineOverlap(
    overlap: BackupTimelineOverlap,
    getBucketRange: GetBucketRange,
    isServerWide: boolean
): TimelineOverlap {
    return {
        id: overlap.Start,
        ...getBucketRange(overlap.Start),
        durationInMs: overlap.DurationInMs,
        names: overlap.Tasks.map((task) => getTaskLabel(getTaskName(task), isServerWide ? task.DatabaseName : null)),
    };
}
