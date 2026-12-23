import viewModelBase = require("viewmodels/viewModelBase");
import moment = require("moment");
import fileDownloader = require("common/fileDownloader");
import textColumn = require("widgets/virtualGrid/columns/textColumn");
import eventsCollector = require("common/eventsCollector");
import columnPreviewPlugin = require("widgets/virtualGrid/columnPreviewPlugin");
import trafficWatchWebSocketClient = require("common/trafficWatchWebSocketClient");
import virtualGridController = require("widgets/virtualGrid/virtualGridController");
import generalUtils = require("common/generalUtils");
import awesomeMultiselect = require("common/awesomeMultiselect");
import getCertificatesCommand = require("commands/auth/getCertificatesCommand");
import virtualColumn = require("widgets/virtualGrid/columns/virtualColumn");
import recentQueriesStorage = require("common/storage/savedQueriesStorage");
import queryCriteria = require("models/database/query/queryCriteria");
import databasesManager = require("common/shell/databasesManager");
import accessManager = require("common/shell/accessManager");
import TrafficWatchHttpChange = Raven.Client.Documents.Changes.TrafficWatchHttpChange;
import trafficWatchQueriesDialog = require("viewmodels/manage/trafficWatchQueriesDialog");
import app = require("durandal/app");
import appUrl = require("common/appUrl");
import queryTimingsDialog = require("viewmodels/manage/queryTimingsDialog");

type trafficChangeType =
    Raven.Client.Documents.Changes.TrafficWatchChangeType
    | Raven.Client.ServerWide.Tcp.TcpConnectionHeaderMessage.OperationTypes;

class runQueryFeature implements columnPreviewFeature {

    private queryList: string[] = [];

    install($tooltip: JQuery, valueProvider: () => any, elementProvider: () => any): void {
        $tooltip.on("click", ".run-query", () => {
            const value = valueProvider();
            const item: Raven.Client.Documents.Changes.TrafficWatchChangeBase = elementProvider();

            if (item.TrafficWatchType !== "Http" || (item as TrafficWatchHttpChange).Type !== "MultiGet") {
                runQueryFeature.executeQuery(value, item);
                return;
            }

            const queryList = this.queryList;
            
            if (queryList.length === 1) {
                runQueryFeature.executeQuery(queryList[0], item);
            } else {
                app.showBootstrapDialog(new trafficWatchQueriesDialog(queryList))
                    .done(queryToExecute => {
                        if (queryToExecute) {
                            runQueryFeature.executeQuery(queryToExecute, item);
                        }
                    });
            }
        });
    }

    private static getMultiGetQueriesList(value: any): string[] {
        const queryList: string[] = [];

        const lines = value.split(/\r?\n/);
        
        lines.forEach((line: string) => {
            if (line) {
                const jsonObj = JSON.parse(line);

                const queriesEndpoint = jsonObj.Url?.endsWith("/queries");
                const query = jsonObj.Query?.slice("?query=".length);

                if (queriesEndpoint && query) {
                    queryList.push(query);
                }
            }
        });

        return queryList;
    }

    private static executeQuery(value: any, item: Raven.Client.Documents.Changes.TrafficWatchChangeBase): void {
        const query = queryCriteria.empty();

        query.queryText(value);
        query.name("Traffic watch query");
        query.recentQuery(true);

        const queryDto = query.toStorageDto();

        const db = databasesManager.default.getDatabaseByName(item.DatabaseName);

        recentQueriesStorage.saveAndNavigate(db, queryDto, { newWindow: true });
    }
    
    syntax(column: virtualColumn, escapedValue: any, element: any): string {
        if (column.header !== "Custom Info" || escapedValue === generalUtils.escapeHtml("n/a")) {
            return "";
        }
        
        this.queryList = [];
        let buttonText: string;

        if (element.Type === "MultiGet") {
            this.queryList = runQueryFeature.getMultiGetQueriesList(generalUtils.unescapeHtml(escapedValue));
            buttonText = this.queryList.length > 1 ? "Run Query ..." : (this.queryList.length === 1 ? "Run Query" : "");
        }        
        
        if (element.Type === "Queries" && (element.HttpMethod === "POST" || element.HttpMethod === "GET")) {
            buttonText = "Run Query";
        }
        
        return buttonText ? `<button class="btn btn-default btn-sm run-query"><i class="icon-query"></i><span>${buttonText}</span></button>` : "";
    }
}

class typeData {
    count = ko.observable<number>(0);
    propertyName: trafficChangeType;

    constructor(propertyName: trafficChangeType) {
        this.propertyName = propertyName;
    }
    
    inc() {
        this.count(this.count() + 1);
    }
}

type certificateInfo = {
    name: string;
    clearance: Raven.Client.ServerWide.Operations.Certificates.SecurityClearance;
}

interface statistics {
    min: string;
    avg: string;
    max: string;
    percentile_90: string;
    percentile_99: string;
    percentile_99_9: string;
}

const notAvailableStats: statistics = {
    min: "n/a",
    avg: "n/a",
    percentile_90: "n/a",
    percentile_99: "n/a",
    percentile_99_9: "n/a",
    max: "n/a"
}

class trafficWatch extends viewModelBase {
    
    view = require("views/manage/trafficWatch.html");
    
    static readonly usingHttps = location.protocol === "https:";
    static readonly isSecureServer = accessManager.default.secureServer();
    
    static maxBufferSize = 200000;
    
    static dateTimeFormat = "YYYY-MM-DD HH:mm:ss.SSS";
    
    private liveClient = ko.observable<trafficWatchWebSocketClient>();
    private allData: Raven.Client.Documents.Changes.TrafficWatchChangeBase[] = [];
    
    private filteredData: Raven.Client.Documents.Changes.TrafficWatchChangeBase[] = [];
    private filteredDataHttp: Raven.Client.Documents.Changes.TrafficWatchHttpChange[] = [];
    private filteredDataTcp: Raven.Client.Documents.Changes.TrafficWatchTcpChange[] = [];

    private sourceIps: string[] = [];

    certificatesCache = new Map<string, certificateInfo>();

    private gridController = ko.observable<virtualGridController<Raven.Client.Documents.Changes.TrafficWatchChangeBase>>();
    private columnPreview = new columnPreviewPlugin<Raven.Client.Documents.Changes.TrafficWatchChangeBase>();

    private readonly allTypeDataHttp: Raven.Client.Documents.Changes.TrafficWatchChangeType[] =
        ["BulkDocs", "ClusterCommands", "Counters", "Documents", "Hilo", "Index", "MultiGet", "None", "Notifications", "Operations", "Queries", "Streams", "Subscriptions", "TimeSeries"];
    private readonly allTypeDataTcp: Raven.Client.ServerWide.Tcp.TcpConnectionHeaderMessage.OperationTypes[] =
        ["Cluster", "Drop", "Heartbeats", "None", "Ping", "Replication", "Subscription", "TestConnection"];
    
    private filteredTypeDataHttp = this.allTypeDataHttp.map(x => new typeData(x));
    private selectedTypeNamesHttp = ko.observableArray<string>(this.allTypeDataHttp.splice(0));
    
    private filteredTypeDataTcp = this.allTypeDataTcp.map(x => new typeData(x));
    private selectedTypeNamesTcp = ko.observableArray<string>(this.allTypeDataTcp.splice(0));
    
    onlyErrors = ko.observable<boolean>(false);

    requestSizeMin = ko.observable<number>();
    requestSizeMax = ko.observable<number>();
    responseSizeMin = ko.observable<number>();
    responseSizeMax = ko.observable<number>();

    requestSizeSummary: KnockoutComputed<string>;
    responseSizeSummary: KnockoutComputed<string>;

    adminLogsUrl = appUrl.forAdminLogs() + "?highlightTrafficWatch=true"

    stats = {
        sourceIpsCount: ko.observable<string>(),
        httpRequestCount: ko.observable<string>(),
        tcpOperationCount: ko.observable<string>(),
        requestDuration: ko.observable<statistics>(notAvailableStats),
        responseSize: ko.observable<statistics>(notAvailableStats)
    };
    
    filter = ko.observable<string>();
    isDataFiltered = ko.observable<boolean>(false);
    
    private appendElementsTask: ReturnType<typeof setTimeout>;

    isBufferFull = ko.observable<boolean>();
    tailEnabled = ko.observable<boolean>(true);
    private duringManualScrollEvent = false;

    private typesMultiSelectRefreshThrottle = _.throttle(() => trafficWatch.syncMultiSelect(), 1000);

    isPauseLogs = ko.observable<boolean>(false);
    
    constructor() {
        super();

        this.updateStats();

        this.filter.throttle(500).subscribe(() => this.refresh());
        this.onlyErrors.subscribe(() => this.refresh());
        
        this.selectedTypeNamesHttp.subscribe(() => this.refresh());
        this.selectedTypeNamesTcp.subscribe(() => this.refresh());
        
        this.requestSizeMin.throttle(500).subscribe(() => this.refresh());
        this.requestSizeMax.throttle(500).subscribe(() => this.refresh());
        this.responseSizeMin.throttle(500).subscribe(() => this.refresh());
        this.responseSizeMax.throttle(500).subscribe(() => this.refresh());

        this.requestSizeSummary = ko.pureComputed(() => trafficWatch.formatSizeRangeSummary(this.requestSizeMin(), this.requestSizeMax()));
        this.responseSizeSummary = ko.pureComputed(() => trafficWatch.formatSizeRangeSummary(this.responseSizeMin(), this.responseSizeMax()));
    }
    
    activate(args: any) {
        super.activate(args);
        
        if (args && args.filter) {
            this.filter(args.filter);
        }
        this.updateHelpLink('EVEP6I');

        if (trafficWatch.isSecureServer) {
            return this.loadCertificates();
        }
    }

    private loadCertificates() {
        return new getCertificatesCommand()
            .execute()
            .done(certificatesInfo => {
                if (certificatesInfo.Certificates) {
                    certificatesInfo.Certificates.forEach(cert => {
                        this.certificatesCache.set(cert.Thumbprint, {
                            name: cert.Name,
                            clearance: cert.SecurityClearance
                        });
                    })
                }
                
                if (certificatesInfo.WellKnownAdminCerts) {
                    certificatesInfo.WellKnownAdminCerts.forEach(wellKnownCert => {
                        this.certificatesCache.set(wellKnownCert, {
                            name: "Well known admin certificate",
                            clearance: "ClusterAdmin"
                        });
                    });
                }
            });
    }

    deactivate() {
        super.deactivate();

        if (this.liveClient()) {
            this.liveClient().dispose();
        }
    }
    
    private getOptions(filteredTypeData: typeData[]): (opts: any) => void {
        return (opts: any) => {
            opts.enableHTML = true;
            opts.includeSelectAllOption = true;
            opts.nSelectedText = " Types Selected";
            opts.allSelectedText = "All Types";
            opts.optionLabel = (element: HTMLOptionElement) => {
                const propertyName = $(element).text();
                const typeItem = filteredTypeData.find(x => x.propertyName === propertyName);
                const countClass = typeItem.count() ? "text-warning" : "";
                return `<span class="name">${generalUtils.escape(propertyName)}</span><span class="badge ${countClass}">${typeItem.count().toLocaleString()}</span>`;
            };
    }
    }

    private static syncMultiSelect() {
        awesomeMultiselect.rebuild($("#visibleTypesSelectorHttp"));
        awesomeMultiselect.rebuild($("#visibleTypesSelectorTcp"));
    }

    private refresh(): void {
        this.gridController().reset(false);
    }

    private matchesFilters(item: Raven.Client.Documents.Changes.TrafficWatchChangeBase) {
        if (trafficWatch.isHttpItem(item)) {
            const textFilterLower = this.filter() ? this.filter().trim().toLowerCase() : "";
            const uri = item.RequestUri.toLocaleLowerCase();
            const customInfo = item.CustomInfo;

            const textFilterMatch = textFilterLower ? item.ResponseStatusCode.toString().includes(textFilterLower)  ||
                item.DatabaseName.includes(textFilterLower)                   ||
                item.HttpMethod.toLocaleLowerCase().includes(textFilterLower) ||
                item.ClientIP.includes(textFilterLower)                       ||
                (customInfo && customInfo.toLocaleLowerCase().includes(textFilterLower)) ||
                uri.includes(textFilterLower): true;

            const typeMatch = _.includes(this.selectedTypeNamesHttp(), item.Type);
            const statusMatch = !this.onlyErrors() || item.ResponseStatusCode >= 400;

            const reqMin = trafficWatch.parseNumberFilter(this.requestSizeMin());
            const reqMax = trafficWatch.parseNumberFilter(this.requestSizeMax());
            const resMin = trafficWatch.parseNumberFilter(this.responseSizeMin());
            const resMax = trafficWatch.parseNumberFilter(this.responseSizeMax());

            const requestSizeMatch = (reqMin == null || item.RequestSizeInBytes >= reqMin) &&
                                     (reqMax == null || item.RequestSizeInBytes <= reqMax);
            const responseSizeMatch = (resMin == null || item.ResponseSizeInBytes >= resMin) &&
                                      (resMax == null || item.ResponseSizeInBytes <= resMax);

            return textFilterMatch && typeMatch && statusMatch && requestSizeMatch && responseSizeMatch;
        }
        
        if (trafficWatch.isTcpItem(item)) {
            const textFilterLower = this.filter() ? this.filter().trim().toLowerCase() : "";
            const details = trafficWatch.formatDetails(item).toLocaleLowerCase();
            const customInfo = item.CustomInfo;

            const textFilterMatch = textFilterLower ? details.includes(textFilterLower) || (customInfo && customInfo.toLocaleLowerCase().includes(textFilterLower)) : true;
            const operationMatch = _.includes(this.selectedTypeNamesTcp(), item.Operation);
            const statusMatch = !this.onlyErrors() || item.CustomInfo;

            return textFilterMatch && operationMatch && statusMatch;
        }
        
        return false;
    }
    
    static isHttpItem(item: Raven.Client.Documents.Changes.TrafficWatchChangeBase): item is Raven.Client.Documents.Changes.TrafficWatchHttpChange {
        return item.TrafficWatchType === "Http";
    }

    private static isTcpItem(item: Raven.Client.Documents.Changes.TrafficWatchChangeBase): item is Raven.Client.Documents.Changes.TrafficWatchTcpChange {
        return item.TrafficWatchType === "Tcp";
    }
    
    private static isPostgresItem(item: Raven.Client.Documents.Changes.TrafficWatchChangeBase): item is TrafficWatchPostgresChange {
        return item.TrafficWatchType === "Postgres";
    }

    private static parseNumberFilter(value: any): number | null {
        if (value == null || value === "") {
            return null;
        }
        const num = Number(value);
        return isNaN(num) ? null : num;
    }

    private static formatSizeRangeSummary(minVal: any, maxVal: any): string {
        const min = trafficWatch.parseNumberFilter(minVal);
        const max = trafficWatch.parseNumberFilter(maxVal);
        const minText = min != null ? generalUtils.formatBytesToSize(min) : "0";
        const maxText = max != null ? generalUtils.formatBytesToSize(max) : "\u221E";
        return minText + " - " + maxText;
    }

    private updateStats(): void {
        this.sourceIps = [];
        
        this.filteredData.forEach(x => {
            if (!_.includes(this.sourceIps, x.ClientIP)) {
                this.sourceIps.push(x.ClientIP);
            }
        });
        
        this.filteredDataHttp = this.filteredData.filter(x => trafficWatch.isHttpItem(x))
            .map(x => x as Raven.Client.Documents.Changes.TrafficWatchHttpChange);
        
        this.filteredDataTcp = this.filteredData.filter(x => trafficWatch.isTcpItem(x))
            .map(x => x as Raven.Client.Documents.Changes.TrafficWatchTcpChange);

        this.stats.sourceIpsCount(this.sourceIps.length.toLocaleString());
        this.stats.httpRequestCount(this.filteredDataHttp.length.toLocaleString());
        this.stats.tcpOperationCount(this.filteredDataTcp.length.toLocaleString());

        const filteredDataHttpNoWebSockets = this.filteredTypeDataHttp.length ? this.filteredDataHttp.filter(x => x.ResponseStatusCode !== 101) : [];
            
        this.stats.requestDuration(trafficWatch.computeStats(filteredDataHttpNoWebSockets, x => x.ElapsedMilliseconds, x => generalUtils.formatTimeSpan(x, false)));
        this.stats.responseSize(trafficWatch.computeStats(filteredDataHttpNoWebSockets, x => x.ResponseSizeInBytes, x => generalUtils.formatBytesToSize(x, 1)));
            }
                
    private static computeStats(data: TrafficWatchHttpChange[],
                                accessor: (item: TrafficWatchHttpChange) => number,
                                formatter: (value: number) => string): statistics {
        if (data.length === 0) {
            return notAvailableStats;
                }

        const scalars: number[] = [];
        let min = accessor(data[0]);
        let max = accessor(data[0]);
        let sum = 0;

        for (let i = data.length - 1; i >= 0; i--) {
            const item = data[i];
            const value = accessor(item);

            if (scalars.length === 2048) {
                // compute using max 2048 latest values
                break;
                }

            if (value < min) {
                min = value;
                }

            if (value > max) {
                max = value;
            }

            sum += value;

            scalars.push(value);
            }
    
        scalars.sort((a, b) => a - b);

        return {
            min: formatter(min),
            avg: formatter(sum / scalars.length),
            percentile_90: formatter(scalars[Math.ceil(90 / 100 * scalars.length) - 1]),
            percentile_99: formatter(scalars[Math.ceil(99 / 100 * scalars.length) - 1]),
            percentile_99_9: formatter(scalars[Math.ceil(99.9 / 100 * scalars.length) - 1]),
            max: formatter(max)
            }
        }

    private formatSource(item: Raven.Client.Documents.Changes.TrafficWatchChangeBase, asHtml: boolean): string {
        const thumbprint = item.CertificateThumbprint;
        const cert = thumbprint ? this.certificatesCache.get(thumbprint) : null;
        const displayName = item.CertificateName ?? cert?.name;
        const ssoIdentity = item.SsoUserIdentity;

        if (asHtml) {
            const row = (label: string, value: string) =>
                `<div><div class="data-label">${label}: </div><div class="data-value">${generalUtils.escapeHtml(value)}</div></div>`;

            let html = `<div class="data-container data-container-lg">`;
            html += row("Source", item.ClientIP);
            if (item.ProxyIP) { html += row("Proxy", item.ProxyIP); }
            if (ssoIdentity) { html += row("SSO user", ssoIdentity); }
            if (displayName) { html += row("Certificate", displayName); }
            if (thumbprint) { html += row("Thumbprint", thumbprint); }
            html += `</div>`;
            return html;
        } else {
            const parts = [`Source: ${item.ClientIP}`];
            if (item.ProxyIP) { parts.push(`Proxy = ${item.ProxyIP}`); }
            if (ssoIdentity) { parts.push(`SSO user = ${ssoIdentity}`); }
            if (displayName) { parts.push(`Certificate Name = ${displayName}`); }
            if (thumbprint) { parts.push(`Certificate Thumbprint = ${thumbprint}`); }
            return parts.join(", ");
        }
    }

    private static formatDetails(item: Raven.Client.Documents.Changes.TrafficWatchChangeBase): string {
        if (trafficWatch.isHttpItem(item)) {
            return trafficWatch.stripHostFromUrl(item.RequestUri);
        }
        if (trafficWatch.isTcpItem(item)) {
            return item.Operation + (item.Source ? " from node " + item.Source : "") + (item.OperationVersion ? " (version " + item.OperationVersion + ")" : "");
        }

        return "n/a";
    }

    private static tryParseUrl(url: string) {
        try {
            return new URL(url, location.origin);
        } catch {
            return null;
        }
    }

    private static stripHostFromUrl(url: string) {
        const parsed = this.tryParseUrl(url);
        if (!parsed) {
            return url;
        }

        return parsed.host === location.host
            ? parsed.pathname + parsed.search + parsed.hash
            : url;
    }

    private static extractTagFromUrl(url: string) {
        const parsed = this.tryParseUrl(url);
        return parsed?.searchParams.get("tag") ?? "";
    }

    compositionComplete() {
        super.compositionComplete();

        awesomeMultiselect.build($("#visibleTypesSelectorHttp"), this.getOptions(this.filteredTypeDataHttp));
        awesomeMultiselect.build($("#visibleTypesSelectorTcp"), this.getOptions(this.filteredTypeDataTcp));

        $('.traffic-watch [data-toggle="tooltip"]').tooltip({
            html: true
        });

        const rowHighlightRules = (item: Raven.Client.Documents.Changes.TrafficWatchChangeBase) => {
            if (trafficWatch.isHttpItem(item)) {
                const responseCode = item.ResponseStatusCode.toString();
                if (responseCode.startsWith("4")) {
                    return "bg-warning";
                } else if (responseCode.startsWith("5")) {
                    return "bg-danger";
                }
            }
            
            if (trafficWatch.isTcpItem(item) && item.CustomInfo) {
                return "bg-warning";
            }
           
            return "";
        };
        
        const durationProvider = (item: Raven.Client.Documents.Changes.TrafficWatchChangeBase) => {
            if (trafficWatch.isHttpItem(item)) {
                return item.ElapsedMilliseconds.toLocaleString();
            } else {
                return "n/a";
            }
        }

        const timingsProvider = (item: Raven.Client.Documents.Changes.TrafficWatchChangeBase) => {
            if (trafficWatch.isHttpItem(item)) {
                if (item.QueryTimings) {
                    const id = _.uniqueId();

                    $(".virtual-grid").on("click", `#show-timings-${id}`, () => {
                        app.showBootstrapDialog(new queryTimingsDialog(item.QueryTimings, item.CustomInfo));
                    });
                    
                    return `<button id="show-timings-${id}" class="text-primary margin-right margin-right-xs btn-link text-decoration-none hover-filter" title="Open query timings">
                            <i class="icon-stats"></i>
                        </button>`;
                }

                return "";
            }

            return "n/a";
        }
        
        
        const grid = this.gridController();
        grid.headerVisible(true);
        grid.init(() => this.fetchTraffic(), () =>
            [
                new textColumn<Raven.Client.Documents.Changes.TrafficWatchChangeBase>(grid,
                    x => generalUtils.formatUtcDateAsLocal(x.TimeStamp, trafficWatch.dateTimeFormat),
                    "Timestamp", "11%", {
                    extraClass: rowHighlightRules,
                    sortable: "string"
                }),
                new textColumn<Raven.Client.Documents.Changes.TrafficWatchChangeBase>(grid,
                    x => {
                        const ip = x.SsoUserIdentity
                            ? `${x.ClientIP}${x.ProxyIP ? " ▸ " + x.ProxyIP : ""}`
                            : x.ClientIP;
                        return trafficWatch.isSecureServer
                            ? `<span class="icon-certificate text-info margin-right margin-right-xs"></span>${ip}`
                            : ip;
                    },
                    "Source", "10%", {
                    extraClass: rowHighlightRules,
                    useRawValue: () => true
                }),
                new textColumn<Raven.Client.Documents.Changes.TrafficWatchChangeBase>(grid,
                    x => trafficWatch.isHttpItem(x) ? x.ResponseStatusCode : "n/a",
                    "HTTP Status", "4%", {
                        extraClass: rowHighlightRules,
                        sortable: "number"
                }),
                new textColumn<Raven.Client.Documents.Changes.TrafficWatchChangeBase>(grid,
                    x => trafficWatch.isHttpItem(x) ? x.RequestSizeInBytes : null,
                    "Request Size", "8%", {
                        extraClass: rowHighlightRules,
                        sortable: "number",
                        transformValue: generalUtils.formatBytesToSize
                    }),
                new textColumn<Raven.Client.Documents.Changes.TrafficWatchChangeBase>(grid,
                    x => trafficWatch.isHttpItem(x) ? x.ResponseSizeInBytes : null,
                    "Response Size", "8%", {
                        extraClass: rowHighlightRules,
                        sortable: "number",
                        transformValue: generalUtils.formatBytesToSize
                    }),
                new textColumn<Raven.Client.Documents.Changes.TrafficWatchChangeBase>(grid,
                    x => x.DatabaseName,
                    "Database Name", "10%", {
                        extraClass: rowHighlightRules,
                        sortable: "string",
                        customComparator: generalUtils.sortAlphaNumeric
                }),
                new textColumn<Raven.Client.Documents.Changes.TrafficWatchChangeBase>(grid,
                    x => trafficWatch.isHttpItem(x) ? x.ElapsedMilliseconds : null,
                    "Duration", "5%", {
                        extraClass: rowHighlightRules,
                        sortable: "number",
                        transformValue: (v, item) => durationProvider(item),
                        useRawValue: () => true
                }),
                new textColumn<Raven.Client.Documents.Changes.TrafficWatchChangeBase>(grid,
                    x => trafficWatch.isHttpItem(x) ? x.HttpMethod : "TCP",
                    "Method", "5%", {
                        extraClass: rowHighlightRules,
                        sortable: "string"
                }),
                new textColumn<Raven.Client.Documents.Changes.TrafficWatchChangeBase>(grid,
                    x => trafficWatch.isHttpItem(x) ? x.Type : (trafficWatch.isTcpItem(x) ? x.Operation : "n/a"),
                    "Type", "5%", {
                        extraClass: rowHighlightRules,
                        sortable: "string"
                }),
                new textColumn<Raven.Client.Documents.Changes.TrafficWatchChangeBase>(grid,
                    x => trafficWatch.formatDetails(x),
                    "Details", "13%", {
                        extraClass: rowHighlightRules,
                        sortable: "string"
                    }),
                new textColumn<Raven.Client.Documents.Changes.TrafficWatchChangeBase>(grid,
                    x => trafficWatch.isHttpItem(x) ? trafficWatch.extractTagFromUrl(x.RequestUri) : "",
                    "Tag", "5%", {
                        extraClass: rowHighlightRules,
                        sortable: "string"
                }),
                new textColumn<Raven.Client.Documents.Changes.TrafficWatchChangeBase>(grid,
                    x => x.CustomInfo,
                    "Custom Info", "8%", {
                        extraClass: rowHighlightRules,
                        sortable: "string"
                }),
                new textColumn<Raven.Client.Documents.Changes.TrafficWatchChangeBase>(grid,
                    x => trafficWatch.isHttpItem(x) ? x.QueryTimings : null,
                    "<i class='icon-play' title='Query timings'></i>", "4%", {
                        extraClass: rowHighlightRules,
                        transformValue: (_, item) => timingsProvider(item),
                        useRawValue: () => true,
                    }),
                new textColumn<Raven.Client.Documents.Changes.TrafficWatchChangeBase>(grid,
                    x => trafficWatch.isPostgresItem(x) ? x.Username : "n/a",
                    "Username", "6%", {
                        extraClass: rowHighlightRules,
                        sortable: "string",
                    }),
            ]
        );

        const runQuery = new runQueryFeature();
        
        this.columnPreview.install("virtual-grid", ".js-traffic-watch-tooltip",
            (item: Raven.Client.Documents.Changes.TrafficWatchChangeBase, column: textColumn<Raven.Client.Documents.Changes.TrafficWatchChangeBase>,
             e: JQuery.TriggeredEvent, onValue: (value: any, valueToCopy?: string, wrapValue?: boolean) => void) => {
                if (column.header === "Duration") {
                    onValue(trafficWatch.isHttpItem(item) ? item.ElapsedMilliseconds.toLocaleString() + " ms" : "n/a");
                } else if (column.header === "Details") {
                    const details = trafficWatch.formatDetails(item);
                    onValue(generalUtils.escapeHtml(details), details);
                } else if (column.header === "Timestamp") {
                    onValue(moment.utc(item.TimeStamp), item.TimeStamp);
                } else if (column.header === "Custom Info") {
                    onValue(generalUtils.escapeHtml(item.CustomInfo), item.CustomInfo);
                } else if (column.header === "Source") {
                    onValue(this.formatSource(item, true), this.formatSource(item, false), false);
                } else if (column.header === "Username") {
                    const username = trafficWatch.isPostgresItem(item) ? item.Username : "n/a";
                    onValue(generalUtils.escapeHtml(username), username);
                }
            }, {
                additionalFeatures: [runQuery]
            });

        $(".traffic-watch .viewport").on("scroll", () => {
            if (!this.duringManualScrollEvent && this.tailEnabled()) {
                this.tailEnabled(false);
            }

            this.duringManualScrollEvent = false;
        });
        
        this.connectWebSocket();
    }

    private fetchTraffic(): JQueryPromise<pagedResult<Raven.Client.Documents.Changes.TrafficWatchChangeBase>> {
        const textFilterDefined = this.filter();
        
        const filterUsingTypeHttp = this.selectedTypeNamesHttp().length !== this.filteredTypeDataHttp.length;
        const filterUsingTypeTcp = this.selectedTypeNamesTcp().length !== this.filteredTypeDataTcp.length;
        
        const filterUsingStatus = this.onlyErrors();

        const filterUsingSize = trafficWatch.parseNumberFilter(this.requestSizeMin()) != null ||
                                trafficWatch.parseNumberFilter(this.requestSizeMax()) != null ||
                                trafficWatch.parseNumberFilter(this.responseSizeMin()) != null ||
                                trafficWatch.parseNumberFilter(this.responseSizeMax()) != null;
        
        if (textFilterDefined || filterUsingTypeHttp || filterUsingTypeTcp || filterUsingStatus || filterUsingSize) {
            this.filteredData = this.allData.filter(item => this.matchesFilters(item));
            this.isDataFiltered(true);
        } else {
            this.filteredData = this.allData;
            this.isDataFiltered(false);
        }
        
        this.updateStats();

        return $.when({
            items: this.filteredData,
            totalResultCount: this.filteredData.length
        });
    }

    connectWebSocket() {
        eventsCollector.default.reportEvent("traffic-watch", "connect");
        
        const ws = new trafficWatchWebSocketClient(data => this.onData(data));
        this.liveClient(ws);
    }
    
    isConnectedToWebSocket() {
        return this.liveClient() && this.liveClient().isConnected();
    }

    private onData(data: Raven.Client.Documents.Changes.TrafficWatchChangeBase) {
        if (this.allData.length === trafficWatch.maxBufferSize) {
            this.isBufferFull(true);
            this.pause();
            return;
        }
        
        this.allData.push(data);
        
        if (trafficWatch.isHttpItem(data)) {
            this.filteredTypeDataHttp.find(x => x.propertyName === data.Type).inc();
        } else if (trafficWatch.isTcpItem(data)) {
            this.filteredTypeDataTcp.find(x => x.propertyName === data.Operation).inc();
        }
        
        this.typesMultiSelectRefreshThrottle();

        if (!this.appendElementsTask) {
            this.appendElementsTask = setTimeout(() => this.onAppendPendingEntries(), 333);
        }
    }

    clearTypeCounter(): void {
        this.filteredTypeDataHttp.forEach(x => x.count(0));
        this.filteredTypeDataTcp.forEach(x => x.count(0));
        trafficWatch.syncMultiSelect();
    }

    private onAppendPendingEntries() {
        this.appendElementsTask = null;
        
        this.gridController().reset(false);
        
        if (this.tailEnabled()) {
            this.scrollDown();
        }
    }
    
    pause() {
        eventsCollector.default.reportEvent("traffic-watch", "pause");
        
        if (this.liveClient()) {
            this.isPauseLogs(true);
            this.liveClient().dispose();
            this.liveClient(null);
        }
    }
    
    resume() {
        this.connectWebSocket();
        this.isPauseLogs(false);
    }

    clear() {
        eventsCollector.default.reportEvent("traffic-watch", "clear");
        this.allData = [];
        this.filteredData = [];
        this.sourceIps = [];
        
        this.isBufferFull(false);
        this.clearTypeCounter();
        this.gridController().reset(true);

        this.updateStats();

        // set flag to true, since grid reset is async
        this.duringManualScrollEvent = true;
        this.tailEnabled(true);
        if (!this.liveClient()) {
            this.resume();
        }
    }

    exportToFile() {
        eventsCollector.default.reportEvent("traffic-watch", "export");

        const now = moment().format("YYYY-MM-DD HH-mm");
        fileDownloader.downloadAsJson(this.allData, "traffic-watch-" + now + ".json");
    }

    toggleTail() {
        this.tailEnabled.toggle();

        if (this.tailEnabled()) {
            this.scrollDown();
        }
    }

    private scrollDown() {
        this.duringManualScrollEvent = true;

        this.gridController().scrollDown();
    }
}

export = trafficWatch;
