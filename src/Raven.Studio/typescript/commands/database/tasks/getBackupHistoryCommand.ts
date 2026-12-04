import commandBase = require("commands/commandBase");
import endpoints = require("endpoints");
import BackupHistory = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistory;
import BackupHistoryGroupBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryGroupBy;
import BackupHistorySortBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistorySortBy;
import BackupRunStatus = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunStatus;
import BackupRunType = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunType;
import BackupTrigger = Raven.Server.Documents.PeriodicBackup.BackupTrigger;

export interface BackupHistoryFilterQuery {
    databaseNames?: string[];
    from?: Date;
    to?: Date;
    taskName?: string;
    triggers?: BackupTrigger[];
    runTypes?: BackupRunType[];
    nodeTags?: string[];
    statuses?: BackupRunStatus[];
    taskId?: number;
    shardNumber?: number;
}

export interface BackupHistoryQuery extends BackupHistoryFilterQuery {
    groupBy?: BackupHistoryGroupBy;
    sortBy?: BackupHistorySortBy;
    descending?: boolean;
    fullBackupCreatedAt?: string;
    start?: number;
    pageSize?: number;
    nodeTag?: string;
    countTotal?: boolean;
}

export function getBackupHistoryRequestBody({ databaseNames }: BackupHistoryFilterQuery) {
    return JSON.stringify({ Databases: databaseNames ?? [] });
}

export function getBackupHistoryFilterArgs({
    from,
    to,
    taskName,
    triggers,
    runTypes,
    nodeTags,
    statuses,
    taskId,
    shardNumber,
}: BackupHistoryFilterQuery) {
    return {
        from: from?.toISOString(),
        to: to?.toISOString(),
        taskName: taskName || undefined,
        trigger: triggers,
        runType: runTypes,
        node: nodeTags,
        status: statuses,
        taskId,
        shardNumber,
    };
}

class getBackupHistoryCommand extends commandBase {
    constructor(private historyQuery: BackupHistoryQuery) {
        super();
    }

    execute(): JQueryPromise<BackupHistory> {
        const { groupBy, sortBy, descending, fullBackupCreatedAt, start, pageSize, nodeTag, countTotal } = this.historyQuery;

        const args = {
            ...getBackupHistoryFilterArgs(this.historyQuery),
            groupBy,
            sortBy,
            descending,
            fullBackupCreatedAt,
            start,
            pageSize,
            nodeTag,
            countTotal: countTotal === false ? false : undefined,
        };

        const url = endpoints.global.backupDatabase.periodicBackupHistory + this.urlEncodeArgs(args);

        return this.post<BackupHistory>(url, getBackupHistoryRequestBody(this.historyQuery), null)
            .then((x) => x.BackupHistory)
            .fail((response: JQueryXHR) =>
                this.reportError("Failed to load the backup history", response.responseText, response.statusText)
            );
    }
}

export default getBackupHistoryCommand;
