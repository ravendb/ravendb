import moment from "moment";
import { act, waitFor, within } from "@testing-library/react";
import { composeStories } from "@storybook/react-webpack5";
import messagePublisher from "common/messagePublisher";
import { mockServices } from "test/mocks/services/MockServices";
import { RtlScreen, rtlRender_WithWaitForLoad } from "test/rtlTestUtils";
import { ManageServerStubs } from "test/stubs/ManageServerStubs";
import * as stories from "./BackupDecisionLog.stories";

const { Default, ServerBlocked } = composeStories(stories);

const details = ManageServerStubs.backupDecisionLog();
const { Entries: entries } = details;
const reasonOf = (category: string) => entries.find((x) => x.Category === category).Reason;
const failedReason = reasonOf("Failed");
const heldBackReason = entries.find((x) => x.Detail === "BackupDisabled").Reason;

const watchMock = () => mockServices.manageServerService.mock.watchBackupDecisionLog as jest.Mock;
const lastQuery = () => watchMock().mock.lastCall[0] as string;

// Test data times are relative to now, so they may fall on another day and show the date (for example, "2:36 PM", "Dec 6, 11:50 PM" or "Dec 31, 2025, 11:50 PM").
const timePattern = String.raw`([A-Z][a-z]{2} \d{1,2}, (\d{4}, )?)?\d{1,2}:\d\d [AP]M`;

const cardOf = (screen: RtlScreen, title: string | RegExp) =>
    within(screen.getByText(title, { selector: ".card-body *" }).closest(".card-body") as HTMLElement);

async function openFilterCategory(fireClick: (element: Element) => Promise<void>, screen: RtlScreen, name: string) {
    await fireClick(screen.getByRole("button", { name: /Filter/ }));
    await fireClick(screen.getByRole("button", { name }));
}

describe("BackupDecisionLog", () => {
    it("renders the snapshot of the current node", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Default />);

        expect(lastQuery()).toBe("take=512");
        expect(screen.getByText("Node A")).toBeInTheDocument();
        expect(screen.getByText(failedReason)).toBeInTheDocument();
        expect(screen.queryByText(/Showing/)).not.toBeInTheDocument();
    });

    it("shows empty state when there are no decisions", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Default isEmpty />);

        expect(screen.getByText("No decisions yet")).toBeInTheDocument();
    });

    it("shows load error when the connection fails before the snapshot and reconnects", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default isLoadFailing />);

        expect(screen.getByText(/Unable to load the backup decision log/)).toBeInTheDocument();

        mockServices.manageServerService.withBackupDecisionLog();
        await fireClick(screen.getByRole("button", { name: /Refresh/ }));

        expect(await screen.findByText(failedReason)).toBeInTheDocument();
    });

    it("merges updates by id, adds new decisions and shows the running total", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Default />);
        const onMessage = watchMock().mock.lastCall[1];
        const now = moment().toISOString();

        await act(async () =>
            onMessage({
                ...details,
                Type: "Update",
                Databases: null,
                Tasks: null,
                Entries: [
                    { ...entries[0], Count: 6, LastTime: now },
                    {
                        ...entries[0],
                        Id: 100,
                        Category: "Started",
                        Detail: null,
                        Reason: "Started now",
                        FirstTime: now,
                        LastTime: now,
                        Count: 1,
                    },
                ],
                TotalResults: 800,
            })
        );

        expect(screen.getByText("x 6")).toBeInTheDocument();
        expect(screen.getAllByText("x 5")).toHaveLength(2);
        expect(screen.getByText("Started now")).toBeInTheDocument();
        expect(
            screen.getByText(`Showing the newest ${entries.length + 1} of 800 events. Use filters to see older ones.`)
        ).toBeInTheDocument();
    });

    it("renders repeats with range and count", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Default />);

        expect(screen.getAllByText("x 5")).toHaveLength(3);
        expect(screen.getAllByText(/\d [AP]M - \d/)).toHaveLength(3);
    });

    it("renders server-wide and shard markers", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Default />);

        expect(screen.getAllByText("Server-wide")).toHaveLength(2);
        expect(screen.getAllByTitle("Shard 0").length).toBeGreaterThan(0);
    });

    it("shows the server summary in cards", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Default />);

        expect(screen.getByText("1/4")).toBeInTheDocument();
        expect(screen.getByText("Up to 4 databases can back up at once")).toBeInTheDocument();
        expect(cardOf(screen, "Waiting for schedule").getByText(/^Next:/)).toHaveTextContent(
            new RegExp(String.raw`^Next: task 'Daily backup' \(Invoices\) - ${timePattern}$`)
        );
        expect(cardOf(screen, "Waiting for schedule").getByText("2")).toBeInTheDocument();
        expect(cardOf(screen, "Held back").getByText(/^Held back longest:/)).toHaveTextContent(
            `Held back longest: task 'Hourly incremental' (Invoices) - ${heldBackReason}`
        );
        expect(screen.getByText(/^Failed - since/)).toHaveTextContent(new RegExp(`^Failed - since ${timePattern}$`));
        expect(cardOf(screen, /^Failed - since/).getByText(/^Latest:/)).toHaveTextContent(
            new RegExp(String.raw`^Latest: task 'Weekly full backup' \(Orders\) - ${timePattern}$`)
        );
    });

    it("shows backups waiting for others to finish in the running now card", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Default hasBackupsWaitingForSlot />);

        expect(cardOf(screen, "Running now").getByText("3 backups waiting for others to finish")).toBeInTheDocument();
    });

    it("shows a server-wide block in the held back card", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<ServerBlocked />);

        expect(cardOf(screen, "Held back").getByText("Server-wide: Low memory")).toBeInTheDocument();
    });

    describe("filters", () => {
        it("sends the selected events to the server", async () => {
            const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

            await openFilterCategory(fireClick, screen, "Event");
            expect(screen.queryByRole("checkbox", { name: "Info" })).not.toBeInTheDocument();
            await fireClick(screen.getByRole("checkbox", { name: "Failed" }));

            expect(screen.getByRole("button", { name: "Event: Failed" })).toBeInTheDocument();
            expect(lastQuery()).toBe("take=512&category=Failed");
        });

        it("sends the reason text to the server", async () => {
            const { screen, fireClick, fillInput } = await rtlRender_WithWaitForLoad(<Default />);

            await openFilterCategory(fireClick, screen, "Reason");
            await fillInput(screen.getByPlaceholderText("e.g. Task disabled"), "unreachable");

            expect(await screen.findByRole("button", { name: "Reason: unreachable" })).toBeInTheDocument();
            await waitFor(() => expect(lastQuery()).toBe("take=512&reason=unreachable"));
        });

        it("offers databases and tasks from the snapshot and sends the selection", async () => {
            const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

            await openFilterCategory(fireClick, screen, "Database");
            await fireClick(screen.getByRole("checkbox", { name: "Invoices" }));
            await fireClick(screen.getByRole("button", { name: "Back to filters" }));
            await fireClick(screen.getByRole("button", { name: "Task" }));
            await fireClick(screen.getByRole("checkbox", { name: "Hourly incremental (Invoices)" }));

            expect(screen.getByRole("button", { name: "Database: Invoices" })).toBeInTheDocument();
            expect(screen.getByRole("button", { name: "Task: Hourly incremental (Invoices)" })).toBeInTheDocument();
            expect(lastQuery()).toBe("take=512&database=Invoices&taskId=3");
        });

        it("keeps the previous rows with a loader while the filtered snapshot loads", async () => {
            const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

            watchMock().mockImplementation(() => ({ dispose: jest.fn() }));
            await openFilterCategory(fireClick, screen, "Event");
            await fireClick(screen.getByRole("checkbox", { name: "Failed" }));

            expect(screen.getByText(failedReason)).toBeInTheDocument();
            expect(screen.getByTestId("loader")).toBeInTheDocument();
        });

        it("narrows the database list to the searched name", async () => {
            const { screen, fireClick, fillInput } = await rtlRender_WithWaitForLoad(<Default hasManyDatabases />);

            await openFilterCategory(fireClick, screen, "Database");
            await fillInput(screen.getByRole("searchbox", { name: "Search database" }), " inv");

            expect(screen.getByRole("checkbox", { name: "Invoices" })).toBeInTheDocument();
            expect(screen.queryByRole("checkbox", { name: "Orders" })).not.toBeInTheDocument();
        });

        it("shows load error when the filtered connection fails and reconnects", async () => {
            const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

            mockServices.manageServerService.withFailingBackupDecisionLog();
            await openFilterCategory(fireClick, screen, "Database");
            await fireClick(screen.getByRole("checkbox", { name: "Invoices" }));

            expect(await screen.findByText(/Unable to load the backup decision log/)).toBeInTheDocument();
            expect(screen.queryByText(failedReason)).not.toBeInTheDocument();

            mockServices.manageServerService.withBackupDecisionLog();
            await fireClick(screen.getByRole("button", { name: /Refresh/ }));

            expect(await screen.findByText(failedReason)).toBeInTheDocument();
            expect(lastQuery()).toBe("take=512&database=Invoices");
        });

        it("shows load error and stops reconnecting when the server reports an error for the filtered query", async () => {
            const reportError = jest.spyOn(messagePublisher, "reportError").mockImplementation(() => undefined);
            const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
            const dispose = jest.fn();

            watchMock().mockImplementation((_query, onMessage) => {
                setTimeout(() => onMessage({ Type: "Error", Exception: "Invalid task id" }));
                return { dispose };
            });
            await openFilterCategory(fireClick, screen, "Event");
            await fireClick(screen.getByRole("checkbox", { name: "Failed" }));

            expect(await screen.findByText(/Unable to load the backup decision log/)).toBeInTheDocument();
            expect(reportError).toHaveBeenCalledWith("Unable to load the backup decision log", "Invalid task id");
            expect(dispose).toHaveBeenCalled();
            reportError.mockRestore();
        });

        it("shows a reconnecting badge over the last data until a new snapshot arrives", async () => {
            const { screen } = await rtlRender_WithWaitForLoad(<Default />);
            const [, onMessage, onConnectionError] = watchMock().mock.lastCall;

            await act(async () => onConnectionError());

            expect(await screen.findByText("Trying to connect...")).toBeInTheDocument();
            expect(screen.getByText(failedReason)).toBeInTheDocument();

            await act(async () => onMessage({ Type: "Snapshot", ...details }));

            await waitFor(() => expect(screen.queryByText("Trying to connect...")).not.toBeInTheDocument());
        });

        it("ignores a failure of the connection closed by a filter change", async () => {
            const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
            const onClosedConnectionError = watchMock().mock.lastCall[2];

            watchMock().mockImplementation(() => ({ dispose: jest.fn() }));
            await openFilterCategory(fireClick, screen, "Event");
            await fireClick(screen.getByRole("checkbox", { name: "Failed" }));
            act(() => onClosedConnectionError());

            expect(screen.queryByText(/Unable to load the backup decision log/)).not.toBeInTheDocument();
        });

        it("sends the date range picked in the calendar with its start and end times", async () => {
            const { screen, fireClick, fillInput } = await rtlRender_WithWaitForLoad(<Default />);
            const today = moment();
            const todayOption = { name: new RegExp(`Choose ${today.format("dddd, MMMM Do, YYYY")}`) };

            await openFilterCategory(fireClick, screen, "Date range");
            await fireClick(screen.getByRole("gridcell", todayOption));
            await fireClick(screen.getByRole("gridcell", todayOption));
            await fillInput(screen.getByLabelText("Start time"), "08:00");
            await fillInput(screen.getByLabelText("End time"), "17:30");

            const range = `${today.clone().set({ h: 8, m: 0 }).format("L LT")} - ${today.clone().set({ h: 17, m: 30 }).format("L LT")}`;
            expect(screen.getByRole("button", { name: `Date range: ${range}` })).toBeInTheDocument();
            const query = new URLSearchParams(lastQuery());
            expect(query.get("from")).toBe(today.clone().set({ h: 8, m: 0 }).startOf("minute").toISOString());
            expect(query.get("to")).toBe(today.clone().set({ h: 17, m: 30 }).endOf("minute").toISOString());
        });

        it("sends the whole last day when the end time is not changed", async () => {
            const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
            const today = moment();
            const todayOption = { name: new RegExp(`Choose ${today.format("dddd, MMMM Do, YYYY")}`) };

            await openFilterCategory(fireClick, screen, "Date range");
            await fireClick(screen.getByRole("gridcell", todayOption));
            await fireClick(screen.getByRole("gridcell", todayOption));

            const range = `${today.clone().startOf("day").format("L LT")} - ${today.clone().endOf("day").format("L LT")}`;
            expect(screen.getByRole("button", { name: `Date range: ${range}` })).toBeInTheDocument();
            const query = new URLSearchParams(lastQuery());
            expect(query.get("to")).toBe(today.clone().endOf("day").toISOString());
        });

        it("clearing the reason chip removes the reason from the query and the input", async () => {
            const { screen, fireClick, fillInput } = await rtlRender_WithWaitForLoad(<Default />);

            await openFilterCategory(fireClick, screen, "Reason");
            await fillInput(screen.getByPlaceholderText("e.g. Task disabled"), "no such reason");
            await waitFor(() => expect(lastQuery()).toBe("take=512&reason=no+such+reason"));

            await fireClick(screen.getByRole("button", { name: 'Clear "Reason" filter' }));
            expect(screen.queryByRole("button", { name: "Reason: no such reason" })).not.toBeInTheDocument();
            await waitFor(() => expect(lastQuery()).toBe("take=512"));

            await openFilterCategory(fireClick, screen, "Reason");
            expect(screen.getByPlaceholderText("e.g. Task disabled")).toHaveValue("");
        });

        it("shows empty set when filters match nothing", async () => {
            const { screen, fireClick, fillInput } = await rtlRender_WithWaitForLoad(<Default />);

            mockServices.manageServerService.withBackupDecisionLog((x) => {
                x.Entries = [];
                x.TotalResults = 0;
            });
            await openFilterCategory(fireClick, screen, "Reason");
            await fillInput(screen.getByPlaceholderText("e.g. Task disabled"), "no such reason");

            expect(await screen.findByText("No decisions match the current filters")).toBeInTheDocument();
        });

        it("clear removes all filters", async () => {
            const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

            await openFilterCategory(fireClick, screen, "Event");
            await fireClick(screen.getByRole("checkbox", { name: "Failed" }));
            await fireClick(screen.getByRole("button", { name: /Back/ }));
            await fireClick(screen.getByRole("button", { name: "Clear" }));

            expect(screen.queryByRole("button", { name: "Event: Failed" })).not.toBeInTheDocument();
            expect(lastQuery()).toBe("take=512");
        });
    });
});
