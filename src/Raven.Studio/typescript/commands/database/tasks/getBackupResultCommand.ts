import commandBase = require("commands/commandBase");
import endpoints = require("endpoints");
import BackupResult = Raven.Client.Documents.Operations.Backups.BackupResult;

export interface BackupResultQuery {
    taskId: number;
    createdAt: string;
    nodeTag: string;
    shardNumber?: number;
}

class getBackupResultCommand extends commandBase {
    constructor(
        private databaseName: string,
        private resultQuery: BackupResultQuery
    ) {
        super();
    }

    execute(): JQueryPromise<BackupResult | null> {
        const { taskId, createdAt, nodeTag, shardNumber } = this.resultQuery;

        const args = {
            database: this.databaseName,
            taskId,
            createdAt,
            nodeTag,
            shardNumber,
        };

        const url = endpoints.global.backupDatabase.periodicBackupResult + this.urlEncodeArgs(args);
        const task = $.Deferred<BackupResult | null>();

        this.query<BackupResult>(url, null, null, (x) => x.BackupResult)
            .done((result) => task.resolve(result))
            .fail((response: JQueryXHR) => {
                if (response.status === 404) {
                    task.resolve(null);
                    return;
                }

                this.reportError("Failed to load the backup details", response.responseText, response.statusText);
                task.reject(response);
            });

        return task;
    }
}

export default getBackupResultCommand;
