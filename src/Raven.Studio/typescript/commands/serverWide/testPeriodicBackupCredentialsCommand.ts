import commandBase = require("commands/commandBase");
import endpoints = require("endpoints");

interface TestPeriodicBackupCredentialsOptions {
    shouldReportFailedTest?: boolean;
}

class testPeriodicBackupCredentialsCommand extends commandBase {
    private readonly type: Raven.Server.Documents.PeriodicBackup.PeriodicBackupConnectionType;
    private readonly connectionConfiguration: Raven.Client.Documents.Operations.Backups.BackupSettings;
    private readonly shouldReportFailedTest: boolean;

    constructor(
        type: Raven.Server.Documents.PeriodicBackup.PeriodicBackupConnectionType,
        connectionConfiguration: Raven.Client.Documents.Operations.Backups.BackupSettings,
        { shouldReportFailedTest = true }: TestPeriodicBackupCredentialsOptions = {}
    ) {
        super();
        this.type = type;
        this.connectionConfiguration = connectionConfiguration;
        this.shouldReportFailedTest = shouldReportFailedTest;
    }
 
    execute(): JQueryPromise<Raven.Server.Web.System.NodeConnectionTestResult> {
        const url = endpoints.global.studioTasks.studioTasksPeriodicBackupTestCredentials +
            this.urlEncodeArgs({
                type: this.type
            });

        return this.post(url, JSON.stringify(this.connectionConfiguration), null, { dataType: undefined })
            .done((result: Raven.Server.Web.System.NodeConnectionTestResult) => {
                if (!result.Success && this.shouldReportFailedTest) {
                    this.reportError(`Failed to test connection`, result.Error);
                }
            })
            .fail(response => this.reportError(`Connection to ${this.type} failed`,
                    response.responseText, response.statusText));
    }
}

export = testPeriodicBackupCredentialsCommand; 

