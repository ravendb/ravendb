import commandBase = require("commands/commandBase");
import endpoints = require("endpoints");
import BackupHistory = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistory;
import BackupHistoryGroupBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryGroupBy;
import BackupHistorySortBy = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistorySortBy;
import BackupTrigger = Raven.Server.Documents.PeriodicBackup.BackupTrigger;
import BackupType = Raven.Client.Documents.Operations.Backups.BackupType;

export interface BackupHistoryQuery {
    from?: Date;
    to?: Date;
    taskName?: string;
    triggers?: BackupTrigger[];
    backupTypes?: BackupType[];
    groupBy?: BackupHistoryGroupBy;
    includeIncrementals?: boolean;
    sortBy?: BackupHistorySortBy;
    descending?: boolean;
    taskId?: number;
    shardNumber?: number;
    fullBackupCreatedAt?: string;
    start?: number;
    pageSize?: number;
}

class getBackupHistoryCommand extends commandBase {
    constructor(
        private databaseName: string,
        private historyQuery: BackupHistoryQuery
    ) {
        super();
    }

    execute(): JQueryPromise<BackupHistory> {
        const {
            from,
            to,
            taskName,
            triggers,
            backupTypes,
            groupBy,
            includeIncrementals,
            sortBy,
            descending,
            taskId,
            shardNumber,
            fullBackupCreatedAt,
            start,
            pageSize,
        } = this.historyQuery;

        const args = {
            database: this.databaseName,
            from: from?.toISOString(),
            to: to?.toISOString(),
            taskName: taskName || undefined,
            trigger: triggers,
            backupType: backupTypes,
            groupBy,
            includeIncrementals,
            sortBy,
            descending,
            taskId,
            shardNumber,
            fullBackupCreatedAt,
            start,
            pageSize,
        };

        const url = endpoints.global.backupDatabase.periodicBackupHistory + this.urlEncodeArgs(args);

        return this.query<BackupHistory>(url, null, null, (x) => x.BackupHistory).fail((response: JQueryXHR) =>
            this.reportError("Failed to load the backup history", response.responseText, response.statusText)
        );
    }
}

export default getBackupHistoryCommand;
