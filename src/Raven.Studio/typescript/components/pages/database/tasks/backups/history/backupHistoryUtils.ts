import moment from "moment";
import { groupBy, maxBy, minBy, orderBy, partition, sum, sumBy } from "lodash";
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
    TimelineSection,
    TimelineSubgroup,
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
    const mapping: TimelineMapping = {
        range,
        isServerWide,
        getBucketRange: (bucketStart) => {
            const start = new Date(bucketStart);
            return intersectRanges({ start, end: new Date(start.getTime() + stepInMs) }, range);
        },
    };

    const overlapsByNode = groupBy(timeline.Overlaps, (overlap) => overlap.NodeTag);

    return Object.entries(groupBy(timeline.Rows, (row) => row.NodeTag))
        .sort(([a], [b]) => a.localeCompare(b))
        .map(([nodeTag, rows]) => {
            const overlaps = (overlapsByNode[nodeTag] ?? []).map((overlap) => mapToNodeOverlap(overlap, mapping));
            const hasSubgroups = isServerWide || rows.some((row) => row.ShardNumber != null);

            return {
                id: nodeTag,
                title: `Node ${nodeTag}`,
                icon: "node",
                iconColor: "node",
                overlaps: overlaps.map((x) => x.overlap),
                sections: hasSubgroups ? [] : mapToTimelineSections(rows, mapping),
                subgroups: hasSubgroups ? mapToTimelineSubgroups(rows, overlaps, mapping) : [],
            };
        });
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
    timespanTitle: string;
    zoomedRangeTitle: string | null;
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

    const days = formatDays(timespanInDays);
    const timespanTitle = `Last ${days}`;

    if (!isZoomed) {
        return { timespanTitle, zoomedRangeTitle: null, emptyText: `${emptyTextStart} the last ${days}` };
    }

    const zoomedRangeTitle = formatTimelineRange(range);

    return { timespanTitle, zoomedRangeTitle, emptyText: `${emptyTextStart} ${zoomedRangeTitle}` };
}

function formatDays(days: number) {
    return pluralizeHelpers.pluralize(days, "day", "days");
}

interface TimelineMapping {
    range: TimeRange;
    isServerWide: boolean;
    getBucketRange: (bucketStart: string) => TimeRange;
}

interface NodeOverlap {
    databaseNames: ReadonlySet<string>;
    overlap: TimelineOverlap;
}

interface RowBucket {
    row: BackupTimelineRow;
    bucket: BackupTimelineBucket;
    taskLabel: string;
}

const SERVER_WIDE_SECTION_TITLE = "Server-wide";

function mapToTimelineSubgroups(
    rows: BackupTimelineRow[],
    nodeOverlaps: NodeOverlap[],
    mapping: TimelineMapping
): TimelineSubgroup<BackupTimelineCell>[] {
    const rowsBySubgroup = orderBy(
        Object.values(groupBy(rows, (row) => `${row.DatabaseName}/${row.ShardNumber ?? ""}`)),
        [([row]) => row.DatabaseName.toLowerCase(), ([row]) => row.ShardNumber ?? -1]
    );

    return rowsBySubgroup.map((subgroupRows) => {
        const { DatabaseName: databaseName, ShardNumber: shardNumber } = subgroupRows[0];
        const isShard = shardNumber != null;
        const title = isShard && !mapping.isServerWide ? `Shard #${shardNumber}` : databaseName;
        const note = isShard && mapping.isServerWide ? `shard #${shardNumber}` : undefined;
        const databaseOverlaps = isShard
            ? []
            : nodeOverlaps.filter((x) => x.databaseNames.has(databaseName)).map((x) => x.overlap);

        return {
            id: `${databaseName}/${shardNumber ?? ""}`,
            title,
            note,
            icon: mapping.isServerWide ? "database" : "shard",
            overlaps: databaseOverlaps,
            summaryCells: mapToSummaryCells(subgroupRows, [title, note].filter(Boolean).join(", "), mapping),
            sections: mapToTimelineSections(subgroupRows, mapping),
        };
    });
}

function mapToTimelineSections(
    rows: BackupTimelineRow[],
    mapping: TimelineMapping
): TimelineSection<BackupTimelineCell>[] {
    const [serverWideRows, databaseRows] = partition(rows, (row) => row.ServerWideTaskName != null);
    const sections: TimelineSection<BackupTimelineCell>[] = [
        { id: "database", rows: mapToTimelineRows(databaseRows, mapping) },
        { id: "server-wide", title: SERVER_WIDE_SECTION_TITLE, rows: mapToTimelineRows(serverWideRows, mapping) },
    ];

    return sections.filter((section) => section.rows.length > 0);
}

function mapToTimelineRows(rows: BackupTimelineRow[], mapping: TimelineMapping): TimelineRow<BackupTimelineCell>[] {
    return rows
        .map((row) => mapToTimelineRow(row, mapping))
        .sort((a, b) => a.title.localeCompare(b.title) || a.id.localeCompare(b.id));
}

function mapToTimelineRow(row: BackupTimelineRow, mapping: TimelineMapping): TimelineRow<BackupTimelineCell> {
    const taskName = getTaskName(row);
    const details = [
        row.BackupType === "Snapshot" ? "Snapshot" : "Backup",
        ...(row.IsTaskDeleted ? ["deleted task"] : []),
    ];

    return {
        id: `${row.DatabaseName}/${row.TaskId}/${row.ShardNumber ?? ""}`,
        title: row.ServerWideTaskName ?? taskName,
        hint: `${taskName}\n${details.join(", ")}`,
        isMuted: row.IsTaskDeleted,
        cells: mapToTimelineCells(getRowBuckets(row, mapping), mapping),
    };
}

function getRowBuckets(row: BackupTimelineRow, mapping: TimelineMapping): RowBucket[] {
    const taskLabel = getTaskLabel(getTaskName(row), mapping.isServerWide ? row.DatabaseName : null);

    return row.Buckets.map((bucket) => ({ row, bucket, taskLabel }));
}

function mapToSummaryCells(rows: BackupTimelineRow[], title: string, mapping: TimelineMapping): BackupTimelineCell[] {
    const bucketsByStart = groupBy(
        rows.flatMap((row) => getRowBuckets(row, mapping)),
        ({ bucket }) => bucket.Start
    );
    const mergedBuckets = Object.values(bucketsByStart).map((rowBuckets) =>
        rowBuckets.length === 1 ? rowBuckets[0] : mergeBuckets(rowBuckets, title)
    );

    return mapToTimelineCells(
        orderBy(mergedBuckets, ({ bucket }) => bucket.Start),
        mapping
    );
}

function mergeBuckets(rowBuckets: RowBucket[], taskLabel: string): RowBucket {
    const first = minBy(rowBuckets, ({ bucket }) => bucket.FirstRunAt);
    const statuses = new Set(rowBuckets.flatMap(({ bucket }) => Object.keys(bucket.ByStatus)));

    return {
        row: first.row,
        taskLabel,
        bucket: {
            Start: first.bucket.Start,
            FirstRunAt: first.bucket.FirstRunAt,
            SnapshotsCount: sumBy(rowBuckets, ({ bucket }) => bucket.SnapshotsCount),
            MaxDurationInMs: maxBy(rowBuckets, ({ bucket }) => bucket.MaxDurationInMs ?? -1).bucket.MaxDurationInMs,
            ByStatus: Object.fromEntries(
                [...statuses].map((status) => [status, sumBy(rowBuckets, ({ bucket }) => bucket.ByStatus[status] ?? 0)])
            ),
        },
    };
}

function mapToTimelineCells(rowBuckets: RowBucket[], mapping: TimelineMapping): BackupTimelineCell[] {
    const bucketRanges = rowBuckets.map(({ bucket }) => mapping.getBucketRange(bucket.Start));

    return rowBuckets.map((rowBucket, index) =>
        mapToTimelineCell(rowBucket, bucketRanges[index], bucketRanges[index + 1]?.start ?? mapping.range.end)
    );
}

function mapToTimelineCell(
    { row, bucket, taskLabel }: RowBucket,
    bucketRange: TimeRange,
    nextCellStart: Date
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
    const longestRunEndInMs = Date.parse(bucket.FirstRunAt) + (bucket.MaxDurationInMs ?? 0);
    const endInMs = Math.max(bucketRange.end.getTime(), longestRunEndInMs);

    return new Date(Math.min(endInMs, nextCellStart.getTime()));
}

type StatusCounts = ReturnType<typeof getStatusCounts>;

function getCellSummary(range: TimeRange, firstRunAt: string, statusCounts: StatusCounts, count: number) {
    if (count === 1) {
        return `${formatTimelineDate(new Date(firstRunAt))}: ${STATUS_INFO[statusCounts[0].status].label}`;
    }

    const statuses = statusCounts.map(
        (x) => `${x.count.toLocaleString()} ${STATUS_INFO[x.status].label.toLowerCase()}`
    );
    return `${formatTimelineRange(range)}: ${count.toLocaleString()} backups, ${statuses.join(", ")}`;
}

function mapToNodeOverlap(overlap: BackupTimelineOverlap, mapping: TimelineMapping): NodeOverlap {
    return {
        databaseNames: new Set(overlap.Tasks.map((task) => task.DatabaseName)),
        overlap: mapToTimelineOverlap(overlap, mapping),
    };
}

function mapToTimelineOverlap(overlap: BackupTimelineOverlap, mapping: TimelineMapping): TimelineOverlap {
    return {
        id: overlap.Start,
        ...mapping.getBucketRange(overlap.Start),
        durationInMs: overlap.DurationInMs,
        names: overlap.Tasks.map((task) =>
            getTaskLabel(getTaskName(task), mapping.isServerWide ? task.DatabaseName : null)
        ),
    };
}
