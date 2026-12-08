import commandBase = require("commands/commandBase");
import database = require("models/resources/database");
import endpoints = require("endpoints");
import i18nModule = require("common/i18n/i18n");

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

        // must start true: getOptionsForImport's progress handler early-returns when !isUploading()
        const isUploading = ko.observable<boolean>(true);
        const uploadStatus = ko.observable<number>(0);
        uploadStatus.subscribe((percent) => this.onUploadProgress(percent));

        const t = i18nModule.createTranslator("importData");

        return this.post(url, formData, this.db, commandBase.getOptionsForImport(isUploading, uploadStatus), 0)
            .fail((response: JQueryXHR) => this.reportError(t("csv.uploadFailed"), response.responseText, response.statusText));
    }
}

export = importFromCsvCommand;
