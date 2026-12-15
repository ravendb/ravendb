import { countBy, groupBy, maxBy, minBy, orderBy, sumBy, uniqBy } from "lodash";
import { MS_IN } from "common/constants/time";
import { BackupHistoryFilterQuery, BackupHistoryQuery } from "commands/database/tasks/getBackupHistoryCommand";
import { BackupHistoryTimelineQuery } from "commands/database/tasks/getBackupHistoryTimelineCommand";
import { getRunType } from "components/pages/database/tasks/backups/history/backupHistoryUtils";
import BackupGroup = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupGroup;
import BackupHistory = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistory;
import BackupHistoryCounts = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryCounts;
import BackupHistoryRun = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryRun;
import BackupHistoryTimeline = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryTimeline;
import BackupTimelineOverlap = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupTimelineOverlap;
import BackupTimelineOverlapTask = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupTimelineOverlapTask;
import BackupTimelineRow = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupTimelineRow;
import BackupRunStatus = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunStatus;
import BackupType = Raven.Client.Documents.Operations.Backups.BackupType;
import BackupRunType = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunType;
import BackupResult = Raven.Client.Documents.Operations.Backups.BackupResult;
import CloudUploadStatus = Raven.Client.Documents.Operations.Backups.CloudUploadStatus;
import Counts = Raven.Client.Documents.Smuggler.SmugglerProgressBase.Counts;
import CountsWithLastEtag = Raven.Client.Documents.Smuggler.SmugglerProgressBase.CountsWithLastEtag;
import CountsWithSkippedCountAndLastEtag = Raven.Client.Documents.Smuggler.SmugglerProgressBase.CountsWithSkippedCountAndLastEtag;
import DatabaseRecordProgress = Raven.Client.Documents.Smuggler.SmugglerProgressBase.DatabaseRecordProgress;

interface StubTask {
    taskId: number;
    taskName: string;
    backupType: BackupType;
    fullBackupHoursAgo: number;
    fullBackupDurationInMinutes: number;
    incrementalEveryHours: number;
    incrementalOffsetInHours: number;
}

type ValueFilter = "trigger" | "runType" | "node" | "status";

interface BackupResultStubOptions {
    isSnapshot?: boolean;
    isFailed?: boolean;
    hasLongValues?: boolean;
}

interface BackupHistoryRunStubOptions {
    status?: BackupRunStatus;
    runType?: BackupRunType;
    shardNumber?: number;
    skippedCount?: number;
    hasLongValues?: boolean;
}

interface BackupHistoryStubOptions {
    databaseNames?: string[];
    nodeTags?: string[];
    days?: number;
    hasLongValues?: boolean;
    isSharded?: boolean;
    hasBackupsEveryMinute?: boolean;
}

type DailyBackupHistoryStubOptions = Pick<
    BackupHistoryStubOptions,
    "databaseNames" | "nodeTags" | "days" | "isSharded"
>;

interface ManyTasksHistoryStubOptions extends Pick<BackupHistoryStubOptions, "databaseNames" | "nodeTags" | "days"> {
    tasksCount?: number;
}

interface TaskSchedule {
    name: string;
    backupType: BackupType;
    incrementalEveryHours: number;
    isServerWide: boolean;
}

type GetBucketStart = (date: string) => string;

interface TimedRun {
    nodeTag: string;
    task: BackupTimelineOverlapTask;
    start: number;
    end: number;
    isMatching: boolean;
}

interface TimedOverlap {
    start: number;
    end: number;
    tasks: BackupTimelineOverlapTask[];
}

const DEFAULT_RETENTION_PERIOD_IN_DAYS = 30;

const DEFAULT_DATABASE_NAME = "db1";

const ONE_TIME_BACKUPS_TASK_ID = 0;

const ONE_TIME_BACKUPS_TASK_NAME = "One-time backups";

export const LONG_DATABASE_NAME = "orders-archive-of-the-west-europe-region-production-2026";

const DAILY_BACKUP_HOUR = 2;
const DAILY_BACKUP_FAILED_DAY = 4;

const CONNECTION_ERROR = "Unable to connect to the remote server";
const NO_ANSWER_ERROR = "No answer within 15 seconds";

const SKIPPED_INCREMENTAL_BACKUP_MESSAGE =
    "[12:03:00 INFO] Skipping incremental backup because no changes were made from last full backup on 11/26/2026 11:03:00.";

const SERVER_WIDE_BACKUP_NAME = "Nightly backup";

const SERVER_WIDE_TASK_NAME_PREFIX = "Server Wide Backup, ";

const SERVER_WIDE_TASK_NAME = `${SERVER_WIDE_TASK_NAME_PREFIX}${SERVER_WIDE_BACKUP_NAME}`;

const LONG_TASK_NAME = "Daily backup of all orders, customers and invoices to the Azure archive in West Europe";

const TASK_SCHEDULES: TaskSchedule[] = [
    { name: "Hourly backup", backupType: "Backup", incrementalEveryHours: 1, isServerWide: false },
    { name: "Daily backup", backupType: "Backup", incrementalEveryHours: 6, isServerWide: false },
    { name: "Weekly snapshot", backupType: "Snapshot", incrementalEveryHours: 12, isServerWide: false },
    { name: SERVER_WIDE_BACKUP_NAME, backupType: "Backup", incrementalEveryHours: 8, isServerWide: true },
];

const TASK_DESTINATIONS = ["S3", "Azure", "Glacier", "Google Cloud", "FTP", "NAS"];

const TASK_REGIONS = ["West Europe", "East US", "Southeast Asia"];

const LONG_ERROR = [
    "System.AggregateException: One or more errors occurred. (Failed to upload the backup file to S3.) (Failed to upload the backup file to FTP.)",
    " ---> System.InvalidOperationException: Failed to upload the backup file to S3.",
    " ---> System.Net.Http.HttpRequestException: No connection could be made because the target machine actively refused it. (localhost:9000)",
    ...Array.from(
        { length: 30 },
        (_, i) =>
            `   at Raven.Server.Documents.PeriodicBackup.BackupUploader.UploadToS3() in BackupUploader.cs:line ${90 + i}`
    ),
    "   --- End of inner exception stack trace ---",
].join("\r\n");

export class BackupHistoryStubs {
    static history({
        databaseNames = [DEFAULT_DATABASE_NAME],
        nodeTags = ["A", "B", "C"],
        days = 30,
        hasLongValues = false,
        isSharded = false,
        hasBackupsEveryMinute = false,
    }: BackupHistoryStubOptions = {}): BackupHistory {
        const nowInMs = Date.now();

        const runs = databaseNames.flatMap((databaseName, databaseIndex) => [
            ...nodeTags.flatMap((nodeTag, nodeIndex) =>
                getTasks(nodeIndex, databaseIndex, hasLongValues, hasBackupsEveryMinute).flatMap((task) =>
                    getTaskRuns(
                        task,
                        databaseName,
                        nodeTag,
                        nodeIndex,
                        days,
                        nowInMs,
                        isSharded ? nodeIndex : undefined
                    )
                )
            ),
            ...getOtherRuns(databaseName, nodeTags[0], nowInMs, isSharded ? 0 : undefined),
        ]);

        return createHistory(runs);
    }

    static dailyBackupHistory({
        databaseNames = [DEFAULT_DATABASE_NAME],
        nodeTags = ["A", "B", "C"],
        days = 30,
        isSharded = false,
    }: DailyBackupHistoryStubOptions = {}): BackupHistory {
        const now = new Date();

        const runs = databaseNames.flatMap((databaseName, databaseIndex) =>
            isSharded
                ? nodeTags.flatMap((nodeTag, shardNumber) =>
                      getDailyBackupRuns(databaseName, nodeTag, shardNumber, databaseIndex + shardNumber, days, now)
                  )
                : getDailyBackupRuns(
                      databaseName,
                      nodeTags[databaseIndex % nodeTags.length],
                      undefined,
                      databaseIndex,
                      days,
                      now
                  )
        );

        return createHistory(runs);
    }

    static manyTasksHistory({
        databaseNames = [DEFAULT_DATABASE_NAME],
        nodeTags = ["A", "B", "C"],
        days = 30,
        tasksCount = 100,
    }: ManyTasksHistoryStubOptions = {}): BackupHistory {
        const nowInMs = Date.now();

        const runs = Array.from({ length: tasksCount }, (_, taskIndex) => {
            const databaseIndex = taskIndex % databaseNames.length;
            const indexInDatabase = Math.floor(taskIndex / databaseNames.length);
            const schedule = TASK_SCHEDULES[indexInDatabase % TASK_SCHEDULES.length];
            const taskName = getScheduledTaskName(schedule, Math.floor(indexInDatabase / TASK_SCHEDULES.length));
            const nodeIndex = (databaseIndex + Math.floor(indexInDatabase / 2)) % nodeTags.length;
            const task: StubTask = {
                taskId: indexInDatabase + 1,
                taskName: schedule.isServerWide ? `${SERVER_WIDE_TASK_NAME_PREFIX}${taskName}` : taskName,
                backupType: schedule.backupType,
                fullBackupHoursAgo: ((taskIndex * 7) % 24) + 0.5,
                fullBackupDurationInMinutes: 5 + ((taskIndex * 11) % 40),
                incrementalEveryHours: schedule.incrementalEveryHours,
                incrementalOffsetInHours: ((taskIndex * 13) % 60) / 60,
            };

            return getTaskRuns(
                task,
                databaseNames[databaseIndex],
                nodeTags[nodeIndex],
                taskIndex,
                days,
                nowInMs,
                undefined
            ).map((run) => ({ ...run, ServerWideTaskName: schedule.isServerWide ? taskName : null }));
        });

        return createHistory(runs.flat());
    }

    static emptyHistory(): BackupHistory {
        return createHistory([]);
    }

    static historyWithUnreachableNode(): BackupHistory {
        return {
            ...BackupHistoryStubs.history({ nodeTags: ["A", "B"] }),
            UnreachableNodes: [{ NodeTag: "C", Error: NO_ANSWER_ERROR }],
        };
    }

    static historyOfUnreachableNode(nodeTag: string): BackupHistory {
        return {
            ...createHistory([]),
            UnreachableNodes: [{ NodeTag: nodeTag, Error: NO_ANSWER_ERROR }],
        };
    }

    static historyRun({
        status = "Completed",
        runType = "Full",
        shardNumber,
        skippedCount = 1,
        hasLongValues = false,
    }: BackupHistoryRunStubOptions = {}): BackupHistoryRun {
        const createdAt = "2026-11-26T11:03:00.000Z";
        const isSkipped = status === "Skipped";
        const error = hasLongValues
            ? LONG_ERROR
            : "System.InvalidOperationException: Failed to upload the backup file to S3.";

        return {
            DatabaseName: hasLongValues ? LONG_DATABASE_NAME : DEFAULT_DATABASE_NAME,
            TaskId: 1,
            TaskName: hasLongValues ? LONG_TASK_NAME : "Daily backup",
            ShardNumber: shardNumber,
            IsTaskDeleted: false,
            ServerWideTaskName: null,
            NodeTag: "A",
            CreatedAt: createdAt,
            DurationInMs: 13_157,
            BackupType: runType === "Snapshot" ? "Snapshot" : "Backup",
            BackupKind: runType === "Incremental" ? "Incremental" : "Full",
            LastFullBackup: createdAt,
            Trigger: "Scheduled",
            Status: status,
            Error: status === "Failed" ? error : null,
            SkippedCount: isSkipped ? skippedCount : undefined,
            LastSkippedAt: isSkipped
                ? new Date(Date.parse(createdAt) + (skippedCount - 1) * MS_IN.hour).toISOString()
                : undefined,
        };
    }

    static skippedBackupResult(): BackupResult {
        return {
            ...BackupHistoryStubs.backupResult(),
            Messages: [SKIPPED_INCREMENTAL_BACKUP_MESSAGE],
        };
    }

    static backupResult({
        isSnapshot = false,
        isFailed = false,
        hasLongValues = false,
    }: BackupResultStubOptions = {}): BackupResult {
        const getCounts = (readCount: number) => (isFailed ? notProcessedCounts() : processedCounts(readCount));

        return {
            CanMerge: false,
            SnapshotBackup: isSnapshot ? processedCounts(42) : skippedCounts(),
            DatabaseRecord: databaseRecordProgress(),
            Documents: {
                ...withSkippedCount(processedCounts(1_061)),
                Attachments: processedCounts(17),
            },
            Counters: withSkippedCount(processedCounts(77)),
            TimeSeries: withSkippedCount(processedCounts(55_581)),
            Tombstones: withLastEtag(skippedCounts()),
            RevisionDocuments: {
                ...withSkippedCount(getCounts(5_475)),
                Attachments: getCounts(0),
            },
            Conflicts: withLastEtag(getCounts(0)),
            Indexes: getCounts(7),
            Identities: withLastEtag(getCounts(0)),
            CompareExchange: withLastEtag(getCounts(77)),
            CompareExchangeTombstones: skippedCounts(),
            ReplicationHubCertificates: getCounts(0),
            Subscriptions: getCounts(0),
            TimeSeriesDeletedRanges: withSkippedCount(getCounts(0)),
            S3Backup: isFailed ? failedUpload() : completedUpload(48_213_402, 12_480),
            AzureBackup: completedUpload(48_213_402, 9_315),
            GoogleCloudBackup: skippedUpload(),
            GlacierBackup: skippedUpload(),
            FtpBackup: isFailed ? uploadFailedBeforeStart() : skippedUpload(),
            LocalBackup: {
                BackupDirectory: "2026-11-26-12-03-00.ravendb-db1-A-backup",
                FileName: "2026-11-26-12-03-00.ravendb-full-backup",
                TempFolderUsed: false,
                Exception: null,
                FullBackupDurationInMs: 3_210,
            },
            Elapsed: "00:00:13.1570000",
            LegacyLastAttachmentEtag: null,
            LegacyLastDocumentEtag: null,
            Message: null,
            Messages: [
                "[11:49:55 INFO] Started processing DatabaseRecord.",
                "[11:49:55 INFO] Finished processing DatabaseRecord.",
                "[11:49:55 INFO] Started processing Documents.",
                "[11:49:55 INFO] Documents: Read: 1,000. Size: 679.96 KBytes.",
                "[11:49:55 INFO] Finished processing Documents. Read: 1,059. Size: 702.54 KBytes.",
                ...(hasLongValues ? [`[11:49:57 INFO] ${LONG_ERROR.split("\r\n")[2]}`] : []),
                isFailed
                    ? "[11:49:58 INFO] Failed to upload the backup file to S3."
                    : "[11:49:56 INFO] Backup completed.",
            ],
            Progress: null,
            ShouldPersist: false,
        };
    }

    static query(history: BackupHistory, query: BackupHistoryQuery): BackupHistory {
        const runs = history.Runs.filter(
            (run) =>
                isInScope(run, query) &&
                matchesValues(run, query) &&
                (query.fullBackupCreatedAt == null || getFullBackupCreatedAt(run) === query.fullBackupCreatedAt)
        );
        const sortedRuns = orderBy(runs, getSortKey(query), query.descending === false ? "asc" : "desc");
        const start = query.start ?? 0;
        const pageSize = query.pageSize ?? 50;
        const isTotalCounted = shouldCountTotal(query);

        if (query.groupBy === "None") {
            return {
                ...history,
                Runs: sortedRuns.slice(start, start + pageSize),
                TotalResults: isTotalCounted ? sortedRuns.length : -1,
            };
        }

        const fullBackupsByGroupKey = new Map(
            history.Runs.filter((run) => run.BackupKind === "Full").map((run) => [getGroupKey(run), run])
        );
        const groups = Object.values(groupBy(sortedRuns, getGroupKey)).map((groupRuns) =>
            createGroup(groupRuns, fullBackupsByGroupKey.get(getGroupKey(groupRuns[0])))
        );

        return {
            ...history,
            Runs: [],
            Groups: groups.slice(start, start + pageSize),
            TotalResults: isTotalCounted ? groups.length : -1,
        };
    }

    static timeline(
        history: BackupHistory,
        query: BackupHistoryTimelineQuery,
        retentionPeriodInDays = DEFAULT_RETENTION_PERIOD_IN_DAYS
    ): BackupHistoryTimeline {
        const scopedRuns = history.Runs.filter((run) => isInScope(run, query));
        const runs = scopedRuns.filter((run) => matchesValues(run, query));
        const runsByRow = groupBy(runs, getTimelineRowKey);
        const taskRuns = history.Runs.filter(
            (run) => isTaskInScope(run, query) && isSelected(query.nodeTags, run.NodeTag)
        );
        const bucketsStart = query.bucketsStart.getTime();
        const getBucketStart: GetBucketStart = (date) => {
            const index = Math.floor((Date.parse(date) - bucketsStart) / query.bucketSizeInMs);
            return new Date(bucketsStart + index * query.bucketSizeInMs).toISOString();
        };

        return {
            Rows: Object.entries(groupBy(taskRuns, getTimelineRowKey)).map(([rowKey, rowTaskRuns]) =>
                createTimelineRow(rowTaskRuns, runsByRow[rowKey] ?? [], getBucketStart)
            ),
            Overlaps: getTimelineOverlaps(history.Runs, query),
            Counts: getCounts(scopedRuns, query),
            RetentionPeriodInDays: retentionPeriodInDays,
            UnreachableNodes: history.UnreachableNodes,
            NonExistingDatabases: history.NonExistingDatabases,
        };
    }
}

function getTimelineRowKey(run: BackupHistoryRun) {
    return `${run.NodeTag}/${run.DatabaseName}/${run.TaskId}/${run.ShardNumber ?? ""}`;
}

function createTimelineRow(
    taskRuns: BackupHistoryRun[],
    runs: BackupHistoryRun[],
    getBucketStart: GetBucketStart
): BackupTimelineRow {
    const latestRun = maxBy(runs.length > 0 ? runs : taskRuns, (run) => run.CreatedAt);

    return {
        NodeTag: latestRun.NodeTag,
        DatabaseName: latestRun.DatabaseName,
        TaskId: latestRun.TaskId,
        ShardNumber: latestRun.ShardNumber,
        TaskName: latestRun.TaskId === ONE_TIME_BACKUPS_TASK_ID ? ONE_TIME_BACKUPS_TASK_NAME : latestRun.TaskName,
        BackupType: latestRun.BackupType,
        IsTaskDeleted: latestRun.IsTaskDeleted,
        ServerWideTaskName: latestRun.ServerWideTaskName,
        Buckets: orderBy(Object.entries(groupBy(runs, (run) => getBucketStart(run.CreatedAt))), ([start]) => start).map(
            ([start, bucketRuns]) => ({
                Start: start,
                FirstRunAt: minBy(bucketRuns, (run) => run.CreatedAt).CreatedAt,
                SnapshotsCount: bucketRuns.filter((run) => getRunType(run) === "Snapshot").length,
                MaxDurationInMs: maxBy(bucketRuns, (run) => run.DurationInMs)?.DurationInMs,
                ByStatus: countBy(bucketRuns, (run) => run.Status),
            })
        ),
    };
}

function getTimelineOverlaps(runs: BackupHistoryRun[], query: BackupHistoryTimelineQuery): BackupTimelineOverlap[] {
    const timedRuns = runs.filter(isTimedRun).map((run) => getTimedRun(run, query));
    const runsInRange = timedRuns.filter(
        (run) => run.end > query.from.getTime() && run.start <= (query.to?.getTime() ?? Infinity)
    );

    return Object.entries(groupBy(runsInRange, (run) => run.nodeTag)).flatMap(([nodeTag, nodeRuns]) =>
        mergeOverlapsInBuckets(nodeTag, findOverlaps(nodeRuns), query)
    );
}

function isTimedRun(run: BackupHistoryRun) {
    return run.Status !== "Skipped" && !(run.Status === "Failed" && !run.DurationInMs);
}

function getTimedRun(run: BackupHistoryRun, query: BackupHistoryTimelineQuery): TimedRun {
    const start = Date.parse(run.CreatedAt);

    return {
        nodeTag: run.NodeTag,
        task: { DatabaseName: run.DatabaseName, TaskName: run.TaskName },
        start,
        end: start + Math.max(run.DurationInMs ?? 0, 1),
        isMatching: isTaskInScope(run, query) && matchesValues(run, query),
    };
}

function findOverlaps(runs: TimedRun[]): TimedOverlap[] {
    const events = orderBy(
        runs.flatMap((run) => [
            { time: run.start, isStart: true, run },
            { time: run.end, isStart: false, run },
        ]),
        [(event) => event.time, (event) => event.isStart]
    );

    const overlaps: TimedOverlap[] = [];
    const activeTasks = new Map<string, { task: BackupTimelineOverlapTask; runsCount: number }>();
    let activeMatchingRunsCount = 0;
    let openOverlap: TimedOverlap | null = null;

    for (const { time, isStart, run } of events) {
        const change = isStart ? 1 : -1;
        if (run.isMatching) {
            activeMatchingRunsCount += change;
        }

        const taskKey = getOverlapTaskKey(run.task);
        const runsCount = (activeTasks.get(taskKey)?.runsCount ?? 0) + change;
        if (runsCount === 0) {
            activeTasks.delete(taskKey);
        } else {
            activeTasks.set(taskKey, { task: run.task, runsCount });
        }

        if (activeTasks.size >= 2 && activeMatchingRunsCount > 0) {
            openOverlap ??= { start: time, end: time, tasks: [] };
            openOverlap.tasks.push(...[...activeTasks.values()].map((x) => x.task));
        } else if (openOverlap) {
            overlaps.push({ ...openOverlap, end: time });
            openOverlap = null;
        }
    }

    return overlaps;
}

function mergeOverlapsInBuckets(
    nodeTag: string,
    overlaps: TimedOverlap[],
    query: BackupHistoryTimelineQuery
): BackupTimelineOverlap[] {
    const overlapsInBuckets = overlaps.flatMap((overlap) => splitIntoBuckets(overlap, query));

    return Object.entries(groupBy(overlapsInBuckets, (overlap) => overlap.start)).map(([start, bucketOverlaps]) => ({
        NodeTag: nodeTag || null,
        Start: start,
        DurationInMs: sumBy(bucketOverlaps, (overlap) => overlap.durationInMs),
        Tasks: orderBy(
            uniqBy(
                bucketOverlaps.flatMap((overlap) => overlap.tasks),
                getOverlapTaskKey
            ),
            [(task) => task.DatabaseName.toLowerCase(), (task) => task.TaskName.toLowerCase()]
        ),
    }));
}

function splitIntoBuckets<T extends { start: number; end: number }>(item: T, query: BackupHistoryTimelineQuery) {
    const bucketsStart = query.bucketsStart.getTime();
    const bucketSize = query.bucketSizeInMs;
    const start = Math.max(item.start, query.from.getTime());
    const end = Math.min(item.end, query.to?.getTime() ?? Infinity);
    if (start >= end) {
        return [];
    }

    const firstIndex = Math.floor((start - bucketsStart) / bucketSize);
    const lastIndex = Math.floor((end - 1 - bucketsStart) / bucketSize);

    return Array.from({ length: lastIndex - firstIndex + 1 }, (_, i) => {
        const bucketStart = bucketsStart + (firstIndex + i) * bucketSize;

        return {
            ...item,
            start: new Date(bucketStart).toISOString(),
            durationInMs: Math.min(end, bucketStart + bucketSize) - Math.max(start, bucketStart),
        };
    });
}

function getOverlapTaskKey(task: BackupTimelineOverlapTask) {
    return `${task.DatabaseName}/${task.TaskName}`;
}

function createHistory(runs: BackupHistoryRun[]): BackupHistory {
    return {
        Groups: [],
        Runs: runs,
        TotalResults: runs.length,
        UnreachableNodes: [],
        NonExistingDatabases: [],
    };
}

function isInScope(run: BackupHistoryRun, query: BackupHistoryFilterQuery) {
    return (
        isTaskInScope(run, query) &&
        (query.from == null || new Date(run.LastSkippedAt ?? run.CreatedAt) >= query.from) &&
        (query.to == null || new Date(run.CreatedAt) <= query.to)
    );
}

function isTaskInScope(run: BackupHistoryRun, query: BackupHistoryFilterQuery) {
    return (
        isSelected(query.databaseNames, run.DatabaseName) &&
        (!query.taskName || run.TaskName.toLowerCase().includes(query.taskName.toLowerCase())) &&
        (query.taskId == null || run.TaskId === query.taskId) &&
        (query.shardNumber == null || run.ShardNumber === query.shardNumber)
    );
}

function matchesValues(run: BackupHistoryRun, query: BackupHistoryFilterQuery, ignoredFilter?: ValueFilter) {
    return (
        (ignoredFilter === "trigger" || isSelected(query.triggers, run.Trigger)) &&
        (ignoredFilter === "runType" || isSelected(query.runTypes, getRunType(run))) &&
        (ignoredFilter === "node" || isSelected(query.nodeTags, run.NodeTag)) &&
        (ignoredFilter === "status" || isSelected(query.statuses, run.Status))
    );
}

function shouldCountTotal(query: BackupHistoryQuery) {
    const hasFilters =
        !!query.taskName ||
        !!query.triggers?.length ||
        !!query.runTypes?.length ||
        !!query.nodeTags?.length ||
        !!query.statuses?.length;
    const isSortedByFullBackups = ["TaskName", "Node", "Duration"].includes(query.sortBy);
    const isGrouped = query.groupBy !== "None";

    return (
        query.countTotal !== false &&
        (query.fullBackupCreatedAt != null || (isGrouped && !hasFilters && !isSortedByFullBackups))
    );
}

function isSelected<T>(selectedValues: T[] | undefined, value: T) {
    return !selectedValues?.length || selectedValues.includes(value);
}

function getCounts(runs: BackupHistoryRun[], query: BackupHistoryFilterQuery): BackupHistoryCounts {
    const countIgnoring = (filter: ValueFilter, getValue: (run: BackupHistoryRun) => string) =>
        countBy(
            runs.filter((run) => matchesValues(run, query, filter)),
            getValue
        );

    return {
        Total: runs.length,
        ByTrigger: countIgnoring("trigger", (run) => run.Trigger),
        ByRunType: countIgnoring("runType", getRunType),
        ByNode: countIgnoring("node", (run) => run.NodeTag),
        ByStatus: countIgnoring("status", (run) => run.Status),
    };
}

function getSortKey(query: BackupHistoryQuery) {
    switch (query.sortBy) {
        case "Database":
            return (run: BackupHistoryRun) => run.DatabaseName.toLowerCase();
        case "TaskName":
            return (run: BackupHistoryRun) => run.TaskName.toLowerCase();
        case "Node":
            return (run: BackupHistoryRun) => run.NodeTag;
        case "Duration":
            return (run: BackupHistoryRun) => run.DurationInMs;
        default:
            return (run: BackupHistoryRun) => run.CreatedAt;
    }
}

function getFullBackupCreatedAt(run: BackupHistoryRun) {
    return run.BackupKind === "Full" ? run.CreatedAt : run.LastFullBackup;
}

function getGroupKey(run: BackupHistoryRun) {
    return `${run.DatabaseName}/${run.TaskId}/${run.ShardNumber ?? ""}/${getFullBackupCreatedAt(run)}`;
}

function createGroup(runs: BackupHistoryRun[], fullBackup: BackupHistoryRun | undefined): BackupGroup {
    const incrementals = orderBy(
        runs.filter((run) => run.BackupKind === "Incremental"),
        (run) => run.CreatedAt
    );
    const firstRun = fullBackup ?? incrementals[0];

    return {
        DatabaseName: firstRun.DatabaseName,
        TaskId: firstRun.TaskId,
        TaskName: firstRun.TaskName,
        ShardNumber: firstRun.ShardNumber,
        IsTaskDeleted: firstRun.IsTaskDeleted,
        ServerWideTaskName: firstRun.ServerWideTaskName,
        FullBackup: fullBackup ?? {
            CreatedAt: firstRun.LastFullBackup,
            BackupKind: "Full",
            BackupType: firstRun.BackupType,
            LastFullBackup: firstRun.LastFullBackup,
            DurationInMs: null,
            Error: null,
            NodeTag: null,
            TaskName: null,
        },
        FullBackupInHistory: fullBackup != null,
        IncrementalBackupsCount: incrementals.length,
        IncrementalBackupsByStatus: countBy(incrementals, (run) => run.Status),
    };
}

function getTasks(
    nodeIndex: number,
    databaseIndex: number,
    hasLongValues: boolean,
    hasBackupsEveryMinute: boolean
): StubTask[] {
    const fullBackupHoursAgo = 20 - nodeIndex * 5 - databaseIndex * 0.75;

    return [
        {
            taskId: 1,
            taskName: hasLongValues ? LONG_TASK_NAME : "Daily backup",
            backupType: "Backup",
            fullBackupHoursAgo,
            fullBackupDurationInMinutes: 90 + nodeIndex * 30,
            incrementalEveryHours: hasBackupsEveryMinute ? 1 / 60 : 1,
            incrementalOffsetInHours: databaseIndex * 0.05,
        },
        {
            taskId: 2,
            taskName: "Weekly snapshot",
            backupType: "Snapshot",
            fullBackupHoursAgo: fullBackupHoursAgo - 0.5,
            fullBackupDurationInMinutes: 45,
            incrementalEveryHours: 2,
            incrementalOffsetInHours: databaseIndex * 0.05,
        },
    ];
}

function getScheduledTaskName(schedule: TaskSchedule, variant: number) {
    if (variant === 0) {
        return schedule.name;
    }

    const destination = TASK_DESTINATIONS[(variant - 1) % TASK_DESTINATIONS.length];
    const region = TASK_REGIONS[Math.floor((variant - 1) / TASK_DESTINATIONS.length) - 1];

    return region ? `${schedule.name} to ${destination} (${region})` : `${schedule.name} to ${destination}`;
}

function getTaskRuns(
    task: StubTask,
    databaseName: string,
    nodeTag: string,
    nodeIndex: number,
    days: number,
    nowInMs: number,
    shardNumber: number
): BackupHistoryRun[] {
    const fullBackups = Array.from({ length: days }, (_, day) =>
        createRun(task, databaseName, nodeTag, shardNumber, {
            createdAt: getTimeAgo(nowInMs, (task.fullBackupHoursAgo + day * 24) * MS_IN.hour),
            durationInMs: task.fullBackupDurationInMinutes * 60_000,
            isFull: true,
            index: day + nodeIndex,
        })
    );

    const incrementalsCount = Math.floor((days * 24) / task.incrementalEveryHours);
    const incrementals = Array.from({ length: incrementalsCount }, (_, i) => {
        const createdAt = getTimeAgo(
            nowInMs,
            (i * task.incrementalEveryHours + 0.25 + task.taskId * 0.1 + task.incrementalOffsetInHours) * MS_IN.hour
        );
        const lastFullBackup = fullBackups.find((full) => full.CreatedAt <= createdAt);

        return createRun(task, databaseName, nodeTag, shardNumber, {
            createdAt,
            durationInMs: (2 + ((i * 7) % 40)) * 1000,
            isFull: false,
            index: i + nodeIndex * 3,
            lastFullBackup: lastFullBackup?.CreatedAt,
        });
    });

    return [...fullBackups, ...incrementals.filter((run) => run.LastFullBackup)];
}

function getOtherRuns(databaseName: string, nodeTag: string, nowInMs: number, shardNumber: number): BackupHistoryRun[] {
    const serverWideCreatedAt = getTimeAgo(nowInMs, 6 * MS_IN.hour);

    return [
        createOneTimeRun(databaseName, nodeTag, shardNumber, {
            name: "One Time Backup #1",
            backupType: "Backup",
            createdAt: getTimeAgo(nowInMs, 2 * MS_IN.day),
        }),
        createOneTimeRun(databaseName, nodeTag, shardNumber, {
            name: "One Time Backup #2",
            backupType: "Snapshot",
            createdAt: getTimeAgo(nowInMs, 1.5 * MS_IN.minute),
        }),
        {
            DatabaseName: databaseName,
            TaskId: 3,
            TaskName: "Custom local remote",
            ShardNumber: shardNumber,
            IsTaskDeleted: true,
            ServerWideTaskName: null,
            NodeTag: nodeTag,
            CreatedAt: getTimeAgo(nowInMs, 3 * MS_IN.minute),
            DurationInMs: 13_157,
            BackupType: "Backup",
            BackupKind: "Full",
            LastFullBackup: getTimeAgo(nowInMs, 4 * 24 * MS_IN.hour),
            Trigger: "BackupNow",
            Status: "Failed",
            Error: LONG_ERROR,
        },
        {
            DatabaseName: databaseName,
            TaskId: 4,
            TaskName: SERVER_WIDE_TASK_NAME,
            ShardNumber: shardNumber,
            IsTaskDeleted: false,
            ServerWideTaskName: SERVER_WIDE_BACKUP_NAME,
            NodeTag: nodeTag,
            CreatedAt: serverWideCreatedAt,
            DurationInMs: 95_000,
            BackupType: "Backup",
            BackupKind: "Full",
            LastFullBackup: serverWideCreatedAt,
            Trigger: "Scheduled",
            Status: "Completed",
            Error: null,
        },
    ];
}

function createOneTimeRun(
    databaseName: string,
    nodeTag: string,
    shardNumber: number,
    run: { name: string; backupType: BackupType; createdAt: string }
): BackupHistoryRun {
    return {
        DatabaseName: databaseName,
        TaskId: ONE_TIME_BACKUPS_TASK_ID,
        TaskName: run.name,
        ShardNumber: shardNumber,
        IsTaskDeleted: false,
        ServerWideTaskName: null,
        NodeTag: nodeTag,
        CreatedAt: run.createdAt,
        DurationInMs: 390,
        BackupType: run.backupType,
        BackupKind: "Full",
        LastFullBackup: run.createdAt,
        Trigger: "OneTime",
        Status: "Completed",
        Error: null,
    };
}

function createRun(
    task: StubTask,
    databaseName: string,
    nodeTag: string,
    shardNumber: number,
    run: { createdAt: string; durationInMs: number; isFull: boolean; index: number; lastFullBackup?: string }
): BackupHistoryRun {
    const status = getStatus(run.index);
    const { createdAt } = run;

    return {
        DatabaseName: databaseName,
        TaskId: task.taskId,
        TaskName: task.taskName,
        ShardNumber: shardNumber,
        IsTaskDeleted: false,
        ServerWideTaskName: null,
        NodeTag: nodeTag,
        CreatedAt: createdAt,
        DurationInMs: run.durationInMs,
        BackupType: task.backupType,
        BackupKind: run.isFull ? "Full" : "Incremental",
        LastFullBackup: run.isFull ? createdAt : run.lastFullBackup,
        Trigger: run.index % 31 === 0 ? "BackupNow" : "Scheduled",
        Status: status,
        Error: status === "Failed" ? CONNECTION_ERROR : null,
    };
}

function getDailyBackupRuns(
    databaseName: string,
    nodeTag: string,
    shardNumber: number,
    variant: number,
    days: number,
    now: Date
): BackupHistoryRun[] {
    const runs = Array.from({ length: days }, (_, day): BackupHistoryRun => {
        const startedAt = new Date(now);
        startedAt.setDate(now.getDate() - day);
        startedAt.setHours(DAILY_BACKUP_HOUR, 0, (day * 13 + variant * 7) % 60, 0);
        const createdAt = startedAt.toISOString();
        const isFailed = day === DAILY_BACKUP_FAILED_DAY + variant * 9;

        return {
            DatabaseName: databaseName,
            TaskId: 1,
            TaskName: "Daily backup",
            ShardNumber: shardNumber,
            IsTaskDeleted: false,
            ServerWideTaskName: null,
            NodeTag: nodeTag,
            CreatedAt: createdAt,
            DurationInMs: (115 + ((day * 7 + variant * 4) % 11)) * MS_IN.minute,
            BackupType: "Backup",
            BackupKind: "Full",
            LastFullBackup: createdAt,
            Trigger: "Scheduled",
            Status: isFailed ? "Failed" : "Completed",
            Error: isFailed ? CONNECTION_ERROR : null,
        };
    });

    return runs.filter((run) => Date.parse(run.CreatedAt) + run.DurationInMs <= now.getTime());
}

function getTimeAgo(nowInMs: number, agoInMs: number) {
    return new Date(nowInMs - agoInMs).toISOString();
}

function getStatus(index: number): BackupRunStatus {
    if (index % 13 === 5) {
        return "Failed";
    }
    if (index % 17 === 3) {
        return "Skipped";
    }
    if (index % 29 === 7) {
        return "Canceled";
    }
    return "Completed";
}

function processedCounts(readCount: number): Counts {
    return { Processed: true, Skipped: false, ReadCount: readCount, ErroredCount: 0, SizeInBytes: 0 };
}

function skippedCounts(): Counts {
    return { Processed: true, Skipped: true, ReadCount: 0, ErroredCount: 0, SizeInBytes: 0 };
}

function notProcessedCounts(): Counts {
    return { Processed: false, Skipped: false, ReadCount: 0, ErroredCount: 0, SizeInBytes: 0 };
}

function withLastEtag(counts: Counts): CountsWithLastEtag {
    return { ...counts, LastEtag: 0 };
}

function withSkippedCount(counts: Counts): CountsWithSkippedCountAndLastEtag {
    return { ...withLastEtag(counts), SkippedCount: 0 };
}

function completedUpload(sizeInBytes: number, durationInMs: number): CloudUploadStatus {
    return {
        Skipped: false,
        Exception: null,
        FullBackupDurationInMs: durationInMs,
        UploadProgress: {
            UploadState: "Done",
            UploadType: "Regular",
            UploadedInBytes: sizeInBytes,
            TotalInBytes: sizeInBytes,
            BytesPutsPerSec: 0,
            UploadTimeInMs: durationInMs,
        },
    };
}

function failedUpload(): CloudUploadStatus {
    const upload = completedUpload(48_213_402, 6_220);

    return {
        ...upload,
        Exception: "System.InvalidOperationException: Failed to upload the backup file to S3.",
        UploadProgress: { ...upload.UploadProgress, UploadState: "Done", UploadedInBytes: 15_728_640 },
    };
}

function uploadFailedBeforeStart(): CloudUploadStatus {
    const upload = skippedUpload();

    return {
        ...upload,
        Exception: "System.UnauthorizedAccessException: Access to the backup file is denied.",
        UploadProgress: { ...upload.UploadProgress, UploadState: "PendingUpload", TotalInBytes: 0 },
    };
}

function skippedUpload(): CloudUploadStatus {
    return { ...completedUpload(0, 0), Skipped: true, FullBackupDurationInMs: null };
}

function databaseRecordProgress(): DatabaseRecordProgress {
    return {
        ...processedCounts(1),
        AiAgentsUpdated: false,
        AiConnectionStringsUpdated: false,
        AnalyzersUpdated: false,
        CdcSinksUpdated: false,
        ClientConfigurationUpdated: false,
        ConflictSolverConfigUpdated: false,
        DataArchivalConfigurationUpdated: false,
        DocumentsCompressionConfigurationUpdated: false,
        ElasticSearchConnectionStringsUpdated: false,
        ElasticSearchEtlsUpdated: false,
        EmbeddingsGenerationsUpdated: false,
        ExpirationConfigurationUpdated: false,
        ExternalReplicationsUpdated: false,
        GenAiTasksUpdated: false,
        HubPullReplicationsUpdated: false,
        IndexesHistoryUpdated: false,
        LockModeUpdated: false,
        OlapConnectionStringsUpdated: false,
        OlapEtlsUpdated: false,
        PeriodicBackupsUpdated: false,
        PostreSQLConfigurationUpdated: false,
        QueueConnectionStringsUpdated: false,
        QueueEtlsUpdated: false,
        QueueSinksUpdated: false,
        RavenConnectionStringsUpdated: false,
        RavenEtlsUpdated: false,
        RefreshConfigurationUpdated: false,
        RemoteAttachmentsConfigurationUpdated: false,
        RevisionsConfigurationUpdated: false,
        SchemaValidationConfigUpdated: false,
        SinkPullReplicationsUpdated: false,
        SnowflakeConnectionStringsUpdated: false,
        SnowflakeEtlsUpdated: false,
        SortersUpdated: false,
        SqlConnectionStringsUpdated: false,
        SqlEtlsUpdated: false,
        TimeSeriesConfigurationUpdated: false,
        UnusedDatabaseIdsUpdated: false,
    };
}
