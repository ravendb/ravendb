import commandBase = require("commands/commandBase");
import endpoints = require("endpoints");
import {
    BackupHistoryFilterQuery,
    getBackupHistoryFilterArgs,
    getBackupHistoryRequestBody,
} from "commands/database/tasks/getBackupHistoryCommand";
import BackupHistoryTimeline = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryTimeline;

export interface BackupHistoryTimelineQuery extends BackupHistoryFilterQuery {
    from: Date;
    bucketsStart: Date;
    bucketSizeInMs: number;
}

class getBackupHistoryTimelineCommand extends commandBase {
    constructor(private timelineQuery: BackupHistoryTimelineQuery) {
        super();
    }

    execute(): JQueryPromise<BackupHistoryTimeline> {
        const { bucketsStart, bucketSizeInMs } = this.timelineQuery;

        const args = {
            ...getBackupHistoryFilterArgs(this.timelineQuery),
            bucketsStart: bucketsStart.toISOString(),
            bucketSizeInMs,
        };

        const url = endpoints.global.backupDatabase.periodicBackupHistoryTimeline + this.urlEncodeArgs(args);

        return this.post<BackupHistoryTimeline>(url, getBackupHistoryRequestBody(this.timelineQuery), null)
            .then((x) => x.BackupHistoryTimeline)
            .fail((response: JQueryXHR) =>
                this.reportError("Failed to load the backup timeline", response.responseText, response.statusText)
            );
    }
}

export default getBackupHistoryTimelineCommand;
