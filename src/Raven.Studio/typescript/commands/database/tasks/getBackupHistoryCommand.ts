import commandBase = require("commands/commandBase");
import endpoints = require("endpoints");
import BackupHistory = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistory;
import BackupHistoryGroupBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryGroupBy;
import BackupHistorySortBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistorySortBy;
import BackupRunStatus = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunStatus;
import BackupRunType = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunType;
import BackupTrigger = Raven.Server.Documents.PeriodicBackup.BackupTrigger;

export interface BackupHistoryFilterQuery {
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
    constructor(
        private databaseName: string,
        private historyQuery: BackupHistoryQuery
    ) {
        super();
    }

    execute(): JQueryPromise<BackupHistory> {
        const { groupBy, sortBy, descending, fullBackupCreatedAt, start, pageSize, nodeTag } = this.historyQuery;

        const args = {
            database: this.databaseName,
            ...getBackupHistoryFilterArgs(this.historyQuery),
            groupBy,
            sortBy,
            descending,
            fullBackupCreatedAt,
            start,
            pageSize,
            nodeTag,
        };

        const url = endpoints.global.backupDatabase.periodicBackupHistory + this.urlEncodeArgs(args);

        return this.query<BackupHistory>(url, null, null, (x) => x.BackupHistory).fail((response: JQueryXHR) =>
            this.reportError("Failed to load the backup history", response.responseText, response.statusText)
        );
    }
}

export default getBackupHistoryCommand;
