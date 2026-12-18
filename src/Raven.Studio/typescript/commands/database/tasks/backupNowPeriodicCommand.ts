import commandBase = require("commands/commandBase");
import database = require("models/resources/database");
import endpoints = require("endpoints");

const CONCURRENT_BACKUPS_LIMIT_REACHED_TYPE = "Raven.Client.Exceptions.Database.ConcurrentBackupsLimitReachedException";

class backupNowPeriodicCommand extends commandBase {
    private db: database | string;

    private taskId: number;

    private isFullBackup: boolean;

    private taskName: string;

    private ignoreConcurrencyLimit: boolean;

    constructor(db: database | string, taskId: number, isFullBackup: boolean, taskName: string, ignoreConcurrencyLimit = false) {
        super();
        this.taskName = taskName;
        this.isFullBackup = isFullBackup;
        this.taskId = taskId;
        this.db = db;
        this.ignoreConcurrencyLimit = ignoreConcurrencyLimit;
    }

    static isConcurrentBackupsLimitReached(error: { Type?: string }): boolean {
        return error?.Type === CONCURRENT_BACKUPS_LIMIT_REACHED_TYPE;
    }

    execute(): JQueryPromise<Raven.Client.Documents.Operations.Backups.StartBackupOperationResult> {
        const url = endpoints.databases.ongoingTasks.adminBackupDatabase +
            this.urlEncodeArgs({
                taskId: this.taskId,
                isFullBackup: this.isFullBackup,
                ignoreConcurrencyLimit: this.ignoreConcurrencyLimit
            });

        return this.post(url, null, this.db)
            .fail((response: JQueryXHR) => {
                if (backupNowPeriodicCommand.isConcurrentBackupsLimitReached(response.responseJSON)) {
                    return;
                }

                this.reportError(`Failed to start a backup for task: '${this.taskName}'`,
                    response.responseText,
                    response.statusText);
            });
    }
}

export = backupNowPeriodicCommand; 

