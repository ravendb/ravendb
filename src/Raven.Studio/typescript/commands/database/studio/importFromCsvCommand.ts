import commandBase = require("commands/commandBase");
import database = require("models/resources/database");
import endpoints = require("endpoints");

class importFromCsvCommand extends commandBase {

    constructor(private db: database | string, private operationId: number, private file: File, private collectionName: string,
                private csvConfig: Raven.Server.Smuggler.Documents.CsvImportOptions,
                private onUploadProgress: (percentComplete: number) => void) {
        super();
    }

    execute(): JQueryPromise<operationIdDto> {
        const urlArgs = {
            operationId: this.operationId,
            collection: this.collectionName || undefined
        };

        const url = endpoints.databases.smuggler.smugglerImportCsv + this.urlEncodeArgs(urlArgs);

        const formData = new FormData();

        formData.append("csvImportOptions", JSON.stringify(this.csvConfig));
        formData.append("file", this.file);

        return this.post(url, formData, this.db, commandBase.getOptionsForUpload(this.onUploadProgress), 0);
    }
}

export = importFromCsvCommand;
