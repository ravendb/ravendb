import moment from "moment";
import { groupBy, orderBy } from "lodash";
import { BackupHistoryQuery } from "commands/database/tasks/getBackupHistoryCommand";
import { BackupResultLog } from "commands/database/tasks/getBackupResultCommand";
import BackupGroup = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupGroup;
import BackupHistory = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistory;
import BackupHistoryRun = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryRun;
import BackupRunStatus = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunStatus;
import BackupType = Raven.Client.Documents.Operations.Backups.BackupType;

interface StubTask {
    taskId: number;
    taskName: string;
    backupType: BackupType;
    fullBackupHoursAgo: number;
    fullBackupDurationInMinutes: number;
    incrementalEveryHours: number;
}

interface BackupHistoryStubOptions {
    nodeTags?: string[];
    days?: number;
    hasLongValues?: boolean;
    isSharded?: boolean;
}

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
        nodeTags = ["A", "B", "C"],
        days = 30,
        hasLongValues = false,
        isSharded = false,
    }: BackupHistoryStubOptions = {}): BackupHistory {
        const now = moment.utc();

        const runs = [
            ...nodeTags.flatMap((nodeTag, nodeIndex) =>
                getTasks(nodeIndex, hasLongValues).flatMap((task) =>
                    getTaskRuns(task, nodeTag, nodeIndex, days, now, isSharded ? nodeIndex : undefined)
                )
            ),
            ...getManualRuns(nodeTags[0], now, isSharded ? 0 : undefined),
        ];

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
        const runs = history.Runs.filter((run) => matchesQuery(run, query));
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

        const groups = Object.values(groupBy(sortedRuns, getGroupKey))
            .map((groupRuns) => createGroup(groupRuns, query.includeIncrementals ?? true))
            .filter(
                (group) => query.fullBackupCreatedAt == null || group.FullBackup.CreatedAt === query.fullBackupCreatedAt
            );

        return {
            ...history,
            Runs: [],
            Groups: groups.slice(start, start + pageSize),
            TotalResults: groups.length,
        };
    }
}

function createHistory(runs: BackupHistoryRun[]): BackupHistory {
    return {
        DatabaseName: "db1",
        Groups: [],
        Runs: runs,
        TotalResults: runs.length,
        Counts: { Total: runs.length, ByTrigger: {}, ByBackupType: {} },
        UnreachableNodes: [],
    };
}

function matchesQuery(run: BackupHistoryRun, query: BackupHistoryQuery) {
    const createdAt = new Date(run.CreatedAt);

    return (
        (query.from == null || createdAt >= query.from) &&
        (!query.taskName || run.TaskName.toLowerCase().includes(query.taskName.toLowerCase())) &&
        (!query.triggers?.length || query.triggers.includes(run.Trigger)) &&
        (!query.backupTypes?.length || query.backupTypes.includes(run.BackupType)) &&
        (query.taskId == null || run.TaskId === query.taskId) &&
        (query.shardNumber == null || run.ShardNumber === query.shardNumber)
    );
}

function getSortKey(query: BackupHistoryQuery) {
    switch (query.sortBy) {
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

function getGroupKey(run: BackupHistoryRun) {
    const fullBackupCreatedAt = run.BackupKind === "Full" ? run.CreatedAt : run.LastFullBackup;
    return `${run.TaskId}/${run.ShardNumber ?? ""}/${fullBackupCreatedAt}`;
}

function createGroup(runs: BackupHistoryRun[], includeIncrementals: boolean): BackupGroup {
    const fullBackup = runs.find((run) => run.BackupKind === "Full");
    const incrementals = orderBy(
        runs.filter((run) => run.BackupKind === "Incremental"),
        (run) => run.CreatedAt
    );
    const firstRun = fullBackup ?? incrementals[0];

    return {
        TaskId: firstRun.TaskId,
        TaskName: firstRun.TaskName,
        ShardNumber: firstRun.ShardNumber,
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
        IncrementalBackupsByStatus: Object.fromEntries(
            Object.entries(groupBy(incrementals, (run) => run.Status)).map(([status, x]) => [status, x.length])
        ),
        IncrementalBackups: includeIncrementals ? incrementals : [],
    };
}

function getTasks(nodeIndex: number, hasLongValues: boolean): StubTask[] {
    const fullBackupHoursAgo = 20 - nodeIndex * 5;

    return [
        {
            taskId: 1,
            taskName: hasLongValues ? LONG_TASK_NAME : "Daily backup",
            backupType: "Backup",
            fullBackupHoursAgo,
            fullBackupDurationInMinutes: 90 + nodeIndex * 30,
            incrementalEveryHours: 1,
        },
        {
            taskId: 2,
            taskName: "Weekly snapshot",
            backupType: "Snapshot",
            fullBackupHoursAgo: fullBackupHoursAgo - 0.5,
            fullBackupDurationInMinutes: 45,
            incrementalEveryHours: 2,
        },
    ];
}

function getTaskRuns(
    task: StubTask,
    nodeTag: string,
    nodeIndex: number,
    days: number,
    now: moment.Moment,
    shardNumber: number
): BackupHistoryRun[] {
    const fullBackups = Array.from({ length: days }, (_, day) =>
        createRun(task, nodeTag, shardNumber, {
            createdAt: now.clone().subtract(task.fullBackupHoursAgo + day * 24, "hours"),
            durationInMs: task.fullBackupDurationInMinutes * 60_000,
            isFull: true,
            index: day + nodeIndex,
        })
    );

    const incrementalsCount = Math.floor((days * 24) / task.incrementalEveryHours);
    const incrementals = Array.from({ length: incrementalsCount }, (_, i) => {
        const createdAt = now.clone().subtract(i * task.incrementalEveryHours + 0.25 + task.taskId * 0.1, "hours");
        const lastFullBackup = fullBackups.find((full) => full.CreatedAt <= createdAt.toISOString());

        return createRun(task, nodeTag, shardNumber, {
            createdAt,
            durationInMs: (2 + ((i * 7) % 40)) * 1000,
            isFull: false,
            index: i + nodeIndex * 3,
            lastFullBackup: lastFullBackup?.CreatedAt,
        });
    });

    return [...fullBackups, ...incrementals.filter((run) => run.LastFullBackup)];
}

function getManualRuns(nodeTag: string, now: moment.Moment, shardNumber: number): BackupHistoryRun[] {
    const oneTimeCreatedAt = now.clone().subtract(90, "seconds").toISOString();

    return [
        {
            TaskId: 0,
            TaskName: "One Time Backup #1",
            ShardNumber: shardNumber,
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
            TaskId: 3,
            TaskName: "Custom local remote",
            ShardNumber: shardNumber,
            NodeTag: nodeTag,
            CreatedAt: now.clone().subtract(3, "minutes").toISOString(),
            DurationInMs: 13_157,
            BackupType: "Backup",
            BackupKind: "Full",
            LastFullBackup: now.clone().subtract(4, "days").toISOString(),
            Trigger: "BackupNow",
            Status: "Failed",
            Error: LONG_ERROR,
        },
    ];
}

function createRun(
    task: StubTask,
    nodeTag: string,
    shardNumber: number,
    run: { createdAt: moment.Moment; durationInMs: number; isFull: boolean; index: number; lastFullBackup?: string }
): BackupHistoryRun {
    const status = getStatus(run.index);
    const createdAt = run.createdAt.toISOString();

    return {
        TaskId: task.taskId,
        TaskName: task.taskName,
        ShardNumber: shardNumber,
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
