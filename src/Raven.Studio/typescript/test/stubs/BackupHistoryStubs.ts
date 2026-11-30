import { countBy, groupBy, maxBy, minBy, orderBy, sumBy, uniqBy } from "lodash";
import { BackupHistoryFilterQuery, BackupHistoryQuery } from "commands/database/tasks/getBackupHistoryCommand";
import { BackupHistoryTimelineQuery } from "commands/database/tasks/getBackupHistoryTimelineCommand";
import { BackupResultLog } from "commands/database/tasks/getBackupResultCommand";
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

interface BackupHistoryStubOptions {
    databaseNames?: string[];
    nodeTags?: string[];
    days?: number;
    hasLongValues?: boolean;
    isSharded?: boolean;
    hasBackupsEveryMinute?: boolean;
}

type GetBucketStart = (date: string) => string;

const DEFAULT_RETENTION_PERIOD_IN_DAYS = 30;

const DEFAULT_DATABASE_NAME = "db1";

const MINUTE_IN_MS = 60_000;
const HOUR_IN_MS = 60 * MINUTE_IN_MS;

const SERVER_WIDE_BACKUP_NAME = "Nightly backup";

const SERVER_WIDE_TASK_NAME = `Server Wide Backup, ${SERVER_WIDE_BACKUP_NAME}`;

const LONG_TASK_NAME = "Daily backup of all orders, customers and invoices to the Azure archive in West Europe";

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

    static emptyHistory(): BackupHistory {
        return createHistory([]);
    }

    static historyWithUnreachableNode(): BackupHistory {
        return {
            ...BackupHistoryStubs.history({ nodeTags: ["A", "B"] }),
            UnreachableNodes: [{ NodeTag: "C", Error: "No answer within 15 seconds" }],
        };
    }

    static backupResult(): BackupResultLog {
        return {
            Messages: [
                "[11:49:55 INFO] Started processing DatabaseRecord.",
                "[11:49:55 INFO] Finished processing DatabaseRecord.",
                "[11:49:55 INFO] Started processing Documents.",
                "[11:49:55 INFO] Documents: Read: 1,000. Size: 679.96 KBytes.",
                "[11:49:55 INFO] Finished processing Documents. Read: 1,059. Size: 702.54 KBytes.",
                "[11:49:56 INFO] Backup completed.",
            ],
        };
    }

    static query(history: BackupHistory, query: BackupHistoryQuery): BackupHistory {
        const runs = history.Runs.filter(
            (run) =>
                isInScope(run, query) &&
                matchesValues(run, query) &&
                (query.nodeTag == null || run.NodeTag === query.nodeTag) &&
                (query.fullBackupCreatedAt == null || getFullBackupCreatedAt(run) === query.fullBackupCreatedAt)
        );
        const sortedRuns = orderBy(runs, getSortKey(query), query.descending === false ? "asc" : "desc");
        const start = query.start ?? 0;
        const pageSize = query.pageSize ?? 50;

        if (query.groupBy === "None") {
            return {
                ...history,
                Runs: sortedRuns.slice(start, start + pageSize),
                TotalResults: sortedRuns.length,
            };
        }

        const groups = Object.values(groupBy(sortedRuns, getGroupKey)).map((groupRuns) =>
            createGroup(groupRuns, history.Runs)
        );

        return {
            ...history,
            Runs: [],
            Groups: groups.slice(start, start + pageSize),
            TotalResults: groups.length,
        };
    }

    static timeline(
        history: BackupHistory,
        query: BackupHistoryTimelineQuery,
        retentionPeriodInDays = DEFAULT_RETENTION_PERIOD_IN_DAYS
    ): BackupHistoryTimeline {
        const scopedRuns = history.Runs.filter((run) => isInScope(run, query));
        const runs = scopedRuns.filter((run) => matchesValues(run, query));
        const bucketsStart = query.bucketsStart.getTime();
        const getBucketStart: GetBucketStart = (date) => {
            const index = Math.floor((Date.parse(date) - bucketsStart) / query.bucketSizeInMs);
            return new Date(bucketsStart + index * query.bucketSizeInMs).toISOString();
        };

        return {
            Rows: Object.values(
                groupBy(runs, (run) => `${run.NodeTag}/${run.DatabaseName}/${run.TaskId}/${run.ShardNumber ?? ""}`)
            ).map((rowRuns) => createTimelineRow(rowRuns, getBucketStart)),
            Overlaps: Object.entries(
                groupBy(
                    runs.filter((run) => run.Status !== "Skipped"),
                    (run) => run.NodeTag
                )
            ).flatMap(([nodeTag, nodeRuns]) => getTimelineOverlaps(nodeTag, nodeRuns, getBucketStart)),
            Counts: getCounts(scopedRuns, query),
            RetentionPeriodInDays: retentionPeriodInDays,
            UnreachableNodes: history.UnreachableNodes,
        };
    }
}

function createTimelineRow(runs: BackupHistoryRun[], getBucketStart: GetBucketStart): BackupTimelineRow {
    const latestRun = maxBy(runs, (run) => run.CreatedAt);

    return {
        NodeTag: latestRun.NodeTag,
        DatabaseName: latestRun.DatabaseName,
        TaskId: latestRun.TaskId,
        ShardNumber: latestRun.ShardNumber,
        TaskName: latestRun.TaskName,
        BackupType: latestRun.BackupType,
        IsTaskDeleted: latestRun.IsTaskDeleted,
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

function getTimelineOverlaps(
    nodeTag: string,
    runs: BackupHistoryRun[],
    getBucketStart: GetBucketStart
): BackupTimelineOverlap[] {
    const ranges = orderBy(
        runs.map((run) => ({
            task: { DatabaseName: run.DatabaseName, TaskName: run.TaskName },
            start: Date.parse(run.CreatedAt),
            end: Date.parse(run.CreatedAt) + Math.max(run.DurationInMs ?? 0, 1),
        })),
        (range) => range.start
    );

    const overlaps: { start: string; durationInMs: number; tasks: BackupTimelineOverlapTask[] }[] = [];
    ranges.forEach((range, index) => {
        for (let otherIndex = index + 1; ranges[otherIndex]?.start < range.end; otherIndex++) {
            const other = ranges[otherIndex];
            if (getOverlapTaskKey(other.task) === getOverlapTaskKey(range.task)) {
                continue;
            }
            overlaps.push({
                start: new Date(other.start).toISOString(),
                durationInMs: Math.min(range.end, other.end) - other.start,
                tasks: [range.task, other.task],
            });
        }
    });

    return Object.entries(groupBy(overlaps, (overlap) => getBucketStart(overlap.start))).map(
        ([start, bucketOverlaps]) => ({
            NodeTag: nodeTag,
            Start: start,
            DurationInMs: sumBy(bucketOverlaps, (overlap) => overlap.durationInMs),
            Tasks: orderBy(
                uniqBy(
                    bucketOverlaps.flatMap((overlap) => overlap.tasks),
                    getOverlapTaskKey
                ),
                [(task) => task.DatabaseName, (task) => task.TaskName]
            ),
        })
    );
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
    };
}

function isInScope(run: BackupHistoryRun, query: BackupHistoryFilterQuery) {
    return (
        isSelected(query.databaseNames, run.DatabaseName) &&
        (query.from == null || new Date(run.CreatedAt) >= query.from) &&
        (query.to == null || new Date(run.CreatedAt) <= query.to) &&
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

function createGroup(runs: BackupHistoryRun[], allRuns: BackupHistoryRun[]): BackupGroup {
    const groupKey = getGroupKey(runs[0]);
    const fullBackup = allRuns.find((run) => run.BackupKind === "Full" && getGroupKey(run) === groupKey);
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
            createdAt: getTimeAgo(nowInMs, (task.fullBackupHoursAgo + day * 24) * HOUR_IN_MS),
            durationInMs: task.fullBackupDurationInMinutes * 60_000,
            isFull: true,
            index: day + nodeIndex,
        })
    );

    const incrementalsCount = Math.floor((days * 24) / task.incrementalEveryHours);
    const incrementals = Array.from({ length: incrementalsCount }, (_, i) => {
        const createdAt = getTimeAgo(
            nowInMs,
            (i * task.incrementalEveryHours + 0.25 + task.taskId * 0.1 + task.incrementalOffsetInHours) * HOUR_IN_MS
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
    const oneTimeCreatedAt = getTimeAgo(nowInMs, 1.5 * MINUTE_IN_MS);
    const serverWideCreatedAt = getTimeAgo(nowInMs, 6 * HOUR_IN_MS);

    return [
        {
            DatabaseName: databaseName,
            TaskId: 0,
            TaskName: "One Time Backup #1",
            ShardNumber: shardNumber,
            IsTaskDeleted: false,
            ServerWideTaskName: null,
            NodeTag: nodeTag,
            CreatedAt: oneTimeCreatedAt,
            DurationInMs: 390,
            BackupType: "Snapshot",
            BackupKind: "Full",
            LastFullBackup: oneTimeCreatedAt,
            Trigger: "OneTime",
            Status: "Completed",
            Error: null,
        },
        {
            DatabaseName: databaseName,
            TaskId: 3,
            TaskName: "Custom local remote",
            ShardNumber: shardNumber,
            IsTaskDeleted: true,
            ServerWideTaskName: null,
            NodeTag: nodeTag,
            CreatedAt: getTimeAgo(nowInMs, 3 * MINUTE_IN_MS),
            DurationInMs: 13_157,
            BackupType: "Backup",
            BackupKind: "Full",
            LastFullBackup: getTimeAgo(nowInMs, 4 * 24 * HOUR_IN_MS),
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
        Error: status === "Failed" ? "Unable to connect to the remote server" : null,
    };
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
