import React from "react";
import { fireEvent, rtlRender, waitFor } from "test/rtlTestUtils";
import ImportResultModal from "./ImportResultModal";

type SmugglerResult = Raven.Client.Documents.Smuggler.SmugglerResult;
type Counts = Raven.Client.Documents.Smuggler.SmugglerProgressBase.Counts;
type OperationStatus = Raven.Client.Documents.Operations.OperationStatus;

const counts = (overrides: Partial<Counts> = {}): Counts => ({
    Processed: false,
    Skipped: false,
    ReadCount: 0,
    ErroredCount: 0,
    SizeInBytes: 0,
    ...overrides,
});

const processed = (erroredCount = 0) => counts({ Processed: true, ReadCount: 10, ErroredCount: erroredCount });
const started = () => counts({ StartTime: "2026-09-15T10:00:00.000Z", ReadCount: 5 });

function smugglerResult(overrides: Partial<SmugglerResult>): SmugglerResult {
    return {
        CanMerge: false,
        CompareExchange: null,
        CompareExchangeTombstones: null,
        Conflicts: null,
        Counters: null,
        DatabaseRecord: null,
        Documents: null,
        Identities: null,
        Indexes: null,
        ReplicationHubCertificates: null,
        RevisionDocuments: null,
        Subscriptions: null,
        TimeSeries: null,
        TimeSeriesDeletedRanges: null,
        Tombstones: null,
        Elapsed: null,
        LegacyLastAttachmentEtag: null,
        LegacyLastDocumentEtag: null,
        Message: null,
        Messages: [],
        Progress: null,
        ShouldPersist: false,
        ...overrides,
    };
}

const modal = (progress: SmugglerResult, status: OperationStatus = "InProgress") => (
    <ImportResultModal progress={progress} status={status} startTime={new Date()} endTime={null} onClose={jest.fn()} />
);

describe("ImportResultModal", () => {
    beforeAll(() => {
        Object.defineProperty(HTMLElement.prototype, "scrollHeight", { configurable: true, value: 1000 });
        Object.defineProperty(HTMLElement.prototype, "clientHeight", { configurable: true, value: 300 });
    });

    afterAll(() => {
        Reflect.deleteProperty(HTMLElement.prototype, "scrollHeight");
        Reflect.deleteProperty(HTMLElement.prototype, "clientHeight");
    });

    it("marks a row processed with errors and the whole import as completed with errors", () => {
        const { screen } = rtlRender(modal(smugglerResult({ Subscriptions: processed(2) }), "Completed"));

        const statusIcon = screen.getByText("Processed with errors").querySelector("i");
        expect(statusIcon).toHaveClass("text-warning");
        expect(statusIcon).not.toHaveClass("text-danger");
        expect(screen.getByText("Completed with errors")).toBeInTheDocument();
    });

    it("shows pending for phases the import has not reached yet", () => {
        const { screen } = rtlRender(
            modal(
                smugglerResult({
                    Documents: { ...started(), LastEtag: 0, SkippedCount: 0, Attachments: counts() },
                    Subscriptions: counts(),
                })
            )
        );

        expect(screen.getAllByText("Processing")).toHaveLength(2);
        expect(screen.getByText("Pending").querySelector("i")).toHaveClass("icon-waiting");
        expect(screen.queryByText("Not processed")).not.toBeInTheDocument();
    });

    it("shows error messages after the progress log when the import fails", () => {
        const { screen } = rtlRender(
            <ImportResultModal
                progress={smugglerResult({ Messages: ["Reading documents"] })}
                error={{ Message: "Import failed" } as Raven.Client.Documents.Operations.OperationExceptionResult}
                status="Faulted"
                startTime={new Date()}
                endTime={new Date()}
                onClose={jest.fn()}
            />
        );

        expect(screen.getByRole("log")).toHaveTextContent(/Reading documents\s*Import failed/);
    });

    it("lists only the documents row for a documents-only import", () => {
        const { screen } = rtlRender(
            <ImportResultModal
                isDocumentsOnly
                progress={smugglerResult({
                    Documents: { ...processed(), LastEtag: 0, SkippedCount: 0, Attachments: counts() },
                    Indexes: counts(),
                    Subscriptions: counts(),
                })}
                status="Completed"
                startTime={new Date()}
                endTime={new Date()}
                onClose={jest.fn()}
            />
        );

        expect(screen.getByRole("cell", { name: "Documents" })).toBeInTheDocument();
        expect(screen.getAllByRole("row")).toHaveLength(2);
    });

    it("hides the result table until progress arrives", () => {
        const { screen } = rtlRender(modal(null));

        expect(screen.queryByRole("table")).not.toBeInTheDocument();
    });

    it("tells that a sharded import in progress reports a single shard", () => {
        const { screen } = rtlRender(modal({ ...smugglerResult({}), ShardNumber: 2 } as SmugglerResult));

        expect(screen.getByText(/Report contains progress for shard #2 only/)).toBeInTheDocument();
    });

    it("keeps the log pinned to the bottom until the user scrolls up", async () => {
        const { screen, fireClick, rerender } = rtlRender(modal(smugglerResult({ Messages: ["first"] })));
        await fireClick(screen.getByRole("button", { name: /Show details/ }));

        const log = screen.getByRole("log");
        await waitFor(() => expect(log.closest(".collapse")).toHaveClass("show"));
        expect(log.scrollTop).toBe(1000);

        fireEvent.scroll(log, { target: { scrollTop: 100 } });
        rerender(modal(smugglerResult({ Messages: ["first", "second"] })));
        expect(log.scrollTop).toBe(100);

        fireEvent.scroll(log, { target: { scrollTop: 700 } });
        rerender(modal(smugglerResult({ Messages: ["first", "second", "third"] })));
        expect(log.scrollTop).toBe(1000);
    });

    it("aborts a running operation after the user confirms", async () => {
        const onAbort = jest.fn().mockResolvedValue(true);
        const { screen, fireClick } = rtlRender(
            <ImportResultModal
                progress={null}
                status="InProgress"
                startTime={new Date()}
                endTime={null}
                onClose={jest.fn()}
                onAbort={onAbort}
            />
        );

        await fireClick(screen.getByRole("button", { name: /Abort/ }));
        expect(await screen.findByText("Do you want to abort the current operation?")).toBeInTheDocument();
        expect(onAbort).not.toHaveBeenCalled();

        const abortButtons = screen.getAllByRole("button", { name: /Abort/ });
        await fireClick(abortButtons[abortButtons.length - 1]);
        await waitFor(() => expect(onAbort).toHaveBeenCalledTimes(1));
        await waitFor(() => expect(screen.getByRole("button", { name: /Abort/ })).toBeDisabled());
    });

    it("enables abort again when the abort request fails", async () => {
        const onAbort = jest.fn().mockResolvedValue(false);
        const { screen, fireClick } = rtlRender(
            <ImportResultModal
                progress={null}
                status="InProgress"
                startTime={new Date()}
                endTime={null}
                onClose={jest.fn()}
                onAbort={onAbort}
            />
        );

        await fireClick(screen.getByRole("button", { name: /Abort/ }));
        await screen.findByText("Do you want to abort the current operation?");
        const abortButtons = screen.getAllByRole("button", { name: /Abort/ });
        await fireClick(abortButtons[abortButtons.length - 1]);

        await waitFor(() => expect(onAbort).toHaveBeenCalledTimes(1));
        await waitFor(() => expect(screen.getByRole("button", { name: /Abort/ })).toBeEnabled());
    });
});
