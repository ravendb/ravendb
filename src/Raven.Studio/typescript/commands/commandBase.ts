/// <reference path="../../typings/tsd.d.ts" />

import messagePublisher = require("common/messagePublisher");
import appUrl = require("common/appUrl");
import protractedCommandsDetector = require("common/notifications/protractedCommandsDetector");
import twoFactorHelper = require("common/twoFactorHelper");
import database = require("models/resources/database");

interface FetchData {
    relativeUrl: string;
    db?: string;
    options?: RequestInit;
}

/// Commands encapsulate a read or write operation to the database and support progress notifications and common AJAX related functionality.
class commandBase {

    static ravenClientVersion = '7.2.0.0';

    static ravenStudioVersionHeader = 'Raven-Studio-Version';

    static readonly perNodeRequestTimeoutMs = 30_000;

    protected readonly showProtractedRequestMessage: boolean = true;

    execute(): JQueryPromise<any> | Promise<any> {
        throw new Error("Execute must be overridden.");
    }

    urlEncodeArgs(args: any): string {
        return appUrl.urlEncodeArgs(args);
    }

    getTimeToAlert(longWait: boolean): number {
        return longWait ? 60000 : 9000;
    }

    query<T>(relativeUrl: string, args: any, db?: database | string, resultsSelector?: (results: any, xhr: JQueryXHR) => T, options?: JQueryAjaxSettings, timeToAlert = 9000): JQueryPromise<T> {
        const ajax = this.ajax<any>(relativeUrl, args, "GET", db, options, timeToAlert);
        if (resultsSelector) {
            const task = $.Deferred<any>();
            ajax.done((results, status, xhr) => {
                const transformedResults = resultsSelector(results, xhr);
                task.resolve(transformedResults, status, xhr);
            });
            ajax.fail((request: JQueryXHR, status, error) => {
                task.reject(request, status, error);
            });
            return task;
        } else {
            return ajax;
        }
    }

    protected head<T>(relativeUrl: string, args: any, db?: database, resultsSelector?: (results: any, xhr: JQueryXHR) => T): JQueryPromise<T> {
        const ajax = this.ajax<any>(relativeUrl, args, "HEAD", db);
        if (resultsSelector) {
            const task = $.Deferred<any>();
            ajax.done((results, status, xhr) => {
                const allHeaders = xhr.getAllResponseHeaders();
                if (allHeaders) {
                    const headersObject = {};
                    const headersArray = xhr.getAllResponseHeaders().trim().split(/\r?\n/);
                    for (let n = 0; n < headersArray.length; n++) {
                        const keyValue = headersArray[n].split(": ");
                        if (keyValue.length === 2) {
                            (<any>headersObject)[keyValue[0]] = keyValue[1];
                        }
                    }
                    const transformedResults = resultsSelector(headersObject, xhr);
                    task.resolve(transformedResults);
                }
            });
            ajax.fail((request, status, error) => {
                task.reject(request, status, error);
                });
            return task;
        } else {
            return ajax;
        }
    }

    protected put<T>(relativeUrl: string, args: any, db?: database | string, options?: JQueryAjaxSettings, timeToAlert = 9000): JQueryPromise<T> {
        return this.ajax<T>(relativeUrl, args, "PUT", db, options, timeToAlert);
    }

    protected reset<T>(relativeUrl: string, args: any, db?: database | string, options?: JQueryAjaxSettings): JQueryPromise<T> {
        return this.ajax<T>(relativeUrl, args, "RESET", db, options);
    }

    protected del<T>(relativeUrl: string, args: any, db?: database | string, options?: JQueryAjaxSettings, timeToAlert = 9000): JQueryPromise<T> {
        return this.ajax<T>(relativeUrl, args, "DELETE", db, options, timeToAlert);
    }

    protected post<T>(relativeUrl: string, args: any, db?: database | string, options?: JQueryAjaxSettings, timeToAlert = 9000, baseUrl?: string): JQueryPromise<any> {
        return this.ajax<T>(relativeUrl, args, "POST", db, options, timeToAlert, baseUrl);
    }

    protected patch<T>(relativeUrl: string, args: any, db?: database | string, options?: JQueryAjaxSettings): JQueryPromise<T> {
        return this.ajax<T>(relativeUrl, args, "PATCH", db, options);
    }

    protected ajax<T>(relativeUrl: string, args: any, method: string, db?: database | string, options?: JQueryAjaxSettings, timeToAlert = 9000, baseUrl?: string): JQueryPromise<T> {
        const requestExecution = this.showProtractedRequestMessage
            ? protractedCommandsDetector.instance.requestStarted(5000, timeToAlert)
            : null;

        // ContentType:
        //
        // Can't use application/json in cross-domain requests, otherwise it 
        // issues OPTIONS preflight request first, which doesn't return proper 
        // headers(e.g.Etag header, etc.)
        // 
        // So, for GETs, we issue text/plain requests, which skip the OPTIONS
        // request and goes straight for the GET request.
        const contentType = method === "GET" ?
            "text/plain; charset=utf-8" :
            "application/json; charset=utf-8";

        const url = baseUrl ? baseUrl + appUrl.forDatabaseQuery(db) + relativeUrl : appUrl.forDatabaseQuery(db) + relativeUrl;

        const xhrConfiguration = (xhr: XMLHttpRequest) => {
            xhr.upload.addEventListener("progress", (evt: ProgressEvent) => {
                if (evt.lengthComputable) {
                    const percentComplete = (evt.loaded / evt.total) * 100;
                    if (percentComplete < 100) {
                        requestExecution?.markProgress();
                    }
                }
            }, false);
        };
        
        const defaultOptions: JQueryAjaxSettings = {
            url: url,
            data: args,
            dataType: "json",
            contentType: contentType, 
            type: method,
            headers: <any>undefined,
            xhr: () => {
                const xhr = new XMLHttpRequest();
                xhrConfiguration(xhr);
                return xhr;
            },
            statusCode: {
                428: twoFactorHelper.twoFactorNeeded
            }
        };
        
        if (options) {
            for (const prop in options) {
                if (prop === "xhr") {
                    (defaultOptions as any)["xhr"] = () => {
                        const xhrFactory = (<any>options)["xhr"];
                        const xhr = xhrFactory();
                        xhrConfiguration(xhr);
                        return xhr;
                    }
                } else {
                    (<any>defaultOptions)[prop] = (<any>options)[prop];    
                }
            }
        }

        defaultOptions.headers = defaultOptions.headers || {};
        defaultOptions.headers[commandBase.ravenStudioVersionHeader] = commandBase.ravenClientVersion;

        return $.ajax(defaultOptions)
            .always(() => {
                requestExecution?.markCompleted();
            }) as any;
    }

    protected fetch({ relativeUrl, db, options = {} }: FetchData): Promise<Response> {
        const url = appUrl.forDatabaseQuery(db) + relativeUrl;

        const headers = {
            ...(options.headers || {}),
            [commandBase.ravenStudioVersionHeader]: commandBase.ravenClientVersion
        };

        return fetch(url, {
            ...options,
            headers
        });
    }

    protected extractEtag(xhr: JQueryXHR) {
        let etag = xhr.getResponseHeader("ETag");

        if (!etag) {
            return null;
        }

        if (etag.startsWith('"')) {
            etag = etag.substr(1);
        }

        if (etag.endsWith('"')) {
            etag = etag.substr(0, etag.length - 1);
        }
        return etag;
    }

    reportInfo(title: string, details?: string) {
        messagePublisher.reportInfo(title, details);
    }

    reportError(title: string, details?: string, httpStatusText?: string) {
        messagePublisher.reportError(title, details, httpStatusText);
    }

    reportSuccess(title: string, details?: string) {
        messagePublisher.reportSuccess(title, details);
    }

    reportWarning(title: string, details?: string, httpStatusText?: string) {
        messagePublisher.reportWarning(title, details, httpStatusText);
    }

    static getOptionsForImport(isUploading: KnockoutObservable<boolean>, uploadStatus: KnockoutObservable<number>) : JQueryAjaxSettings {
        const options: JQueryAjaxSettings = {
            processData: false, // Prevents JQuery from automatically transforming the data into a query string. http://api.jquery.com/jQuery.ajax/
            contentType: false,
            cache: false,
            dataType: "",
            xhr: () => {
                const xhr = new XMLHttpRequest();
                xhr.upload.addEventListener("progress", (event: ProgressEvent) => {
                    if (!isUploading() || !event.lengthComputable) {
                        return;
                    }

                    const percentComplete = (event.loaded / event.total) * 100;
                    if (percentComplete === 100) {
                        setTimeout(() => isUploading(false), 700);
                    }

                    uploadStatus(percentComplete);
                }, false);

                return xhr;
            }
        };

        return options;
    }

    static getOptionsForUpload(onUploadProgress: (percentComplete: number) => void): JQueryAjaxSettings {
        // must start true: getOptionsForImport's progress handler early-returns when !isUploading()
        const isUploading = ko.observable<boolean>(true);
        const uploadStatus = ko.observable<number>(0);
        uploadStatus.subscribe(onUploadProgress);

        return commandBase.getOptionsForImport(isUploading, uploadStatus);
    }

    static isLicenseLimitException(response: JQueryXHR): boolean {
        return response.status === 402;
    }
}

export = commandBase;

