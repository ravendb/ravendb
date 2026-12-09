import { composeStories } from "@storybook/react-webpack5";
import { mockServices } from "test/mocks/services/MockServices";
import { commonSelectors, fireEvent, rtlRender_WithWaitForLoad, waitFor, within } from "test/rtlTestUtils";
import { BackupHistoryStubs } from "test/stubs/BackupHistoryStubs";
import * as stories from "./BackupActivityPage.stories";

const {
    Default,
    Sharded,
    ClusterAdmin,
    ReadOnlyAccess,
    Empty,
    BackupsEveryMinute,
    LongRetentionPeriod,
    UnreachableNode,
    LoadError,
    ServerWide,
    ServerWideManyTasks,
} = composeStories(stories);

const OVERLAP_LABEL = /^Overlap,/;
const MANY_BACKUPS_LABEL = /^Daily backup, .*: [\d,]+ backups,/;
const LOG_LINE = "[11:49:56 INFO] Backup completed.";
const TABLE_CELL = ".backup-history-row > div";
const DATABASE_CELL = ".backup-history-row > div:nth-child(2)";

describe("BackupActivityPage", () => {
    it("groups the backups by node and marks the overlapping ones", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Default />);

        const nodeA = screen.getByRole("group", { name: "Node A" });
        expect(within(nodeA).getByText("Daily backup")).toBeInTheDocument();
        expect(within(nodeA).getByText("Weekly snapshot")).toBeInTheDocument();
        expect(within(nodeA).getAllByRole("button", { name: OVERLAP_LABEL }).length).toBeGreaterThan(0);
        expect(screen.getByRole("group", { name: "Node C" })).toBeInTheDocument();
    });

    it("lists the server-wide backups of a node separately, under the name of the server-wide task", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Default />);

        const nodeA = within(screen.getByRole("group", { name: "Node A" }));
        const serverWideBackups = within(nodeA.getByRole("group", { name: "Server-wide" }));

        expect(serverWideBackups.getByText("Nightly backup")).toBeInTheDocument();
        expect(serverWideBackups.queryByText("Daily backup")).not.toBeInTheDocument();
        expect(nodeA.queryByText(/^Server Wide Backup/)).not.toBeInTheDocument();
    });

    it("shows only the backups with the selected status", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        const filterBar = getFilterBar(screen);

        await fireClick(filterBar.getByRole("button", { name: "Filter backups" }));
        await fireClick(filterBar.getByRole("button", { name: "Status" }));
        await fireClick(filterBar.getByRole("checkbox", { name: /^Failed \d+$/ }));

        const runLabels = within(screen.getByRole("group", { name: "Node A" }))
            .getAllByRole("button")
            .map((x) => x.getAttribute("aria-label"))
            .filter((label) => !OVERLAP_LABEL.test(label));

        expect(runLabels.length).toBeGreaterThan(0);
        expect(runLabels.every((label) => /(: Failed|: [\d,]+ backups, [\d,]+ failed)$/.test(label))).toBe(true);
    });

    it("pages only the backups that match the filters", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        const filterBar = getFilterBar(screen);

        await showWithoutGrouping(screen, fireClick);
        await fireClick(filterBar.getByRole("button", { name: "Filter backups" }));
        await fireClick(filterBar.getByRole("button", { name: "Node" }));
        await fireClick(filterBar.getByRole("checkbox", { name: /^Node C/ }));
        await fireClick(filterBar.getByRole("button", { name: "Back to filters" }));
        await fireClick(filterBar.getByRole("button", { name: "Status" }));
        await fireClick(filterBar.getByRole("checkbox", { name: /^Failed/ }));

        const pageRange = await screen.findByText(/^1-\d+ of \d+$/);
        const totalCount = pageRange.textContent.match(/\d+$/)[0];
        expect(filterBar.getByRole("checkbox", { name: `Failed ${totalCount}` })).toBeInTheDocument();
    });

    it("groups backups that run every minute into time slots", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<BackupsEveryMinute databaseType="singleNode" />);

        expect(screen.getByText("Last 7 days")).toBeInTheDocument();
        expect(getManyBackupsCells(screen).length).toBeLessThanOrEqual(7 * 24);
    });

    it("zooms into time slots until it shows single backups, and zooms back out", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<BackupsEveryMinute databaseType="singleNode" />);

        expect(getZoomOutButton(screen)).toBeDisabled();

        await fireClick(getManyBackupsCells(screen).at(-2));
        expect(getZoomOutButton(screen)).toBeEnabled();
        expect(getTimeRange(screen).getByRole("button", { name: "Last 7 days" })).toBeInTheDocument();

        await fireClick((await findManyBackupsCells(screen)).at(-2));
        const singleBackups = await within(screen.getByRole("group", { name: "Node A" })).findAllByRole("button", {
            name: /^Daily backup, .*: Completed$/,
        });
        expect(singleBackups.length).toBeGreaterThan(0);

        await fireClick(getZoomOutButton(screen));
        await fireClick(getZoomOutButton(screen));

        expect(getTimeRange(screen).getByText("Last 7 days")).toBeInTheDocument();
        expect(getTimeRange(screen).queryByRole("button")).not.toBeInTheDocument();
        expect(getZoomOutButton(screen)).toBeDisabled();
    });

    it("zooms and moves along the timeline with the buttons in its header", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

        expect(screen.getByRole("button", { name: "Show the earlier period" })).toBeDisabled();

        await fireClick(screen.getByRole("button", { name: "Zoom in" }));
        expect(getZoomOutButton(screen)).toBeEnabled();
        expect(screen.getByRole("button", { name: "Show the earlier period" })).toBeEnabled();
        expect(screen.getByRole("button", { name: "Show the later period" })).toBeDisabled();

        await fireClick(screen.getByRole("button", { name: "Show the earliest period" }));
        expect(screen.getByRole("button", { name: "Show the earlier period" })).toBeDisabled();
        expect(screen.getByRole("button", { name: "Show the later period" })).toBeEnabled();

        await fireClick(screen.getByRole("button", { name: "Show the latest period" }));
        expect(screen.getByRole("button", { name: "Show the later period" })).toBeDisabled();
    });

    it("keeps every task in the timeline when it has no backups in the shown period", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        const getServerWideSection = () =>
            within(within(screen.getByRole("group", { name: "Node A" })).getByRole("group", { name: "Server-wide" }));

        expect(getServerWideSection().getByRole("toolbar", { name: "Nightly backup" })).toBeInTheDocument();

        await fireClick(screen.getByRole("button", { name: "Zoom in" }));
        await fireClick(screen.getByRole("button", { name: "Show the earliest period" }));

        await waitFor(() =>
            expect(getServerWideSection().queryByRole("toolbar", { name: "Nightly backup" })).not.toBeInTheDocument()
        );
        expect(getServerWideSection().getByText("Nightly backup")).toBeInTheDocument();
    });

    it("goes back to the whole timespan from the breadcrumb of a zoomed timeline", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

        await fireClick(screen.getByRole("button", { name: "Zoom in" }));
        await fireClick(getTimeRange(screen).getByRole("button", { name: "Last 7 days" }));

        expect(getTimeRange(screen).queryByRole("button")).not.toBeInTheDocument();
        expect(getZoomOutButton(screen)).toBeDisabled();
        expect(await screen.findByRole("group", { name: "Node A" })).toBeInTheDocument();
    });

    it("zooms into the time slot of an overlap clicked on the timeline", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

        const overlap = within(screen.getByRole("group", { name: "Node A" })).getAllByRole("button", {
            name: OVERLAP_LABEL,
        })[0];
        const overlapRange = overlap.getAttribute("aria-label").match(/^Overlap, (.+?): /)[1];
        await fireClick(overlap);

        expect(getZoomOutButton(screen)).toBeEnabled();
        expect(getTimeRange(screen).getByText(overlapRange)).toBeInTheDocument();
    });

    it("loads the timeline once", async () => {
        const getTimeline = mockServices.tasksService.getMock("getBackupHistoryTimeline");
        getTimeline.mockClear();

        await rtlRender_WithWaitForLoad(<Default />);

        expect(getTimeline).toHaveBeenCalledTimes(1);
    });

    it("loads the latest backups again on refresh and stays zoomed in", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<BackupsEveryMinute databaseType="singleNode" />);

        await fireClick(getManyBackupsCells(screen).at(-2));

        mockServices.tasksService.withBackupHistory(BackupHistoryStubs.emptyHistory());
        await fireClick(screen.getByRole("button", { name: "Refresh" }));

        expect((await screen.findAllByText(/^No backups found in /)).length).toBeGreaterThan(0);
        expect(getZoomOutButton(screen)).toBeEnabled();
    });

    it("shows the details of a backup clicked on the timeline", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

        const nodeA = screen.getByRole("group", { name: "Node A" });
        await fireClick(within(nodeA).getAllByRole("button", { name: /^Custom local remote/ })[0]);

        const dialog = await screen.findByRole("dialog");
        expect(within(dialog).getByText(/Failed to upload the backup file to S3/)).toBeInTheDocument();
        expect(await within(dialog).findByText(LOG_LINE, { exact: false })).toBeInTheDocument();
    });

    it("merges the incremental backups into their full backup", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        await showList(screen, fireClick);

        expect(screen.getAllByText(/^\d+ incremental backups \(/).length).toBeGreaterThan(0);
        expect(screen.queryByText("Incremental")).not.toBeInTheDocument();

        await fireClick(screen.getAllByRole("button", { name: "Show the incremental backups" })[0]);

        expect((await screen.findAllByText("Incremental")).length).toBeGreaterThan(0);
    });

    it("pages the incremental backups of a group", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<BackupsEveryMinute databaseType="singleNode" />);
        await showList(screen, fireClick);

        await fireClick(screen.getAllByRole("button", { name: "Show the incremental backups" })[0]);

        const incrementals = await screen.findByRole("group", { name: "Incremental backups of Daily backup" });
        expect(await within(incrementals).findByText(/^1-10 of [\d,]+$/)).toBeInTheDocument();
        expect(within(incrementals).getAllByText("Incremental")).toHaveLength(10);

        await fireClick(within(incrementals).getByRole("button", { name: "Next page" }));

        expect(await within(incrementals).findByText(/^11-20 of [\d,]+$/)).toBeInTheDocument();
    });

    it("keeps the total of the first page on the next pages", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<BackupsEveryMinute databaseType="singleNode" />);
        await showWithoutGrouping(screen, fireClick);

        const firstPageRange = await screen.findByText(/^1-\d+ of [\d,]+$/);
        const [, pageSize, totalCount] = firstPageRange.textContent.match(/^1-(\d+) of ([\d,]+)$/);

        await fireClick(screen.getByRole("button", { name: "Next page" }));

        const secondPageRange = `${Number(pageSize) + 1}-${Number(pageSize) * 2} of ${totalCount}`;
        expect(await screen.findByText(secondPageRange)).toBeInTheDocument();
    });

    it("keeps the first shown backup on the page when the page size changes", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        await showWithoutGrouping(screen, fireClick);
        await showItemsPerPage(screen, fireClick, 25);

        await fireClick(screen.getByRole("button", { name: "Next page" }));
        await fireClick(screen.getByRole("button", { name: "Next page" }));
        expect(await screen.findByText(/^51-75 of [\d,]+$/)).toBeInTheDocument();

        await showItemsPerPage(screen, fireClick, 50);

        expect(await screen.findByText(/^51-100 of [\d,]+$/)).toBeInTheDocument();
    });

    it("filters by the backup type shown in the table", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        const filterBar = getFilterBar(screen);

        await showWithoutGrouping(screen, fireClick);
        await fireClick(filterBar.getByRole("button", { name: "Filter backups" }));
        await fireClick(filterBar.getByRole("button", { name: "Backup type" }));
        await fireClick(filterBar.getByRole("checkbox", { name: /^Full \d+$/ }));

        const rowsCount = (await screen.findAllByRole("button", { name: "Show details" })).length;
        expect(screen.getAllByRole("cell", { name: "Full" })).toHaveLength(rowsCount);
    });

    it("lists every backup in a table when the history is not grouped", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        await showWithoutGrouping(screen, fireClick);

        expect((await screen.findAllByRole("cell", { name: "Incremental" })).length).toBeGreaterThan(0);
        expect(screen.getByRole("columnheader", { name: "Task name" })).toBeInTheDocument();
        expect(screen.queryByRole("columnheader", { name: "Database" })).not.toBeInTheDocument();
        expect(screen.queryByText(/^\d+ incremental backups \(/)).not.toBeInTheDocument();
    });

    it("opens the details of a backup from the table of backups that are not grouped", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        await showWithoutGrouping(screen, fireClick);
        await screen.findByRole("table");

        await fireClick(screen.getAllByRole("button", { name: "Show details" })[0]);

        expect(await screen.findByRole("dialog")).toBeInTheDocument();
    });

    it("shows the database of each backup that is not grouped on the server-wide view", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<ServerWide />);
        await showWithoutGrouping(screen, fireClick);

        expect(await screen.findByRole("columnheader", { name: "Database" })).toBeInTheDocument();
        expect(screen.getAllByRole("cell", { name: /^(Orders|Invoices|Customers)$/ }).length).toBeGreaterThan(0);
    });

    it("shows an empty state instead of the table when there are no backups to list", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Empty />);
        await showWithoutGrouping(screen, fireClick);

        expect(await screen.findByText("No backups found in the last 7 days")).toBeInTheDocument();
        expect(screen.queryByRole("table")).not.toBeInTheDocument();
    });

    it("opens the details of a backup in a dialog", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        await showList(screen, fireClick);

        await fireClick(screen.getAllByRole("button", { name: "Show details" })[0]);

        const dialog = await screen.findByRole("dialog");
        expect(await within(dialog).findByRole("row", { name: /^Documents Processed/ })).toBeInTheDocument();
        expect(within(dialog).getByText(LOG_LINE, { exact: false })).toBeInTheDocument();
    });

    it("shows either the timeline or the list", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        const filterBar = getFilterBar(screen);

        expect(screen.getByRole("radio", { name: "Timeline" })).toBeChecked();
        expect(screen.getByRole("group", { name: "Node A" })).toBeInTheDocument();
        expect(screen.queryByRole("button", { name: "Show details" })).not.toBeInTheDocument();
        expect(filterBar.queryByRole("button", { name: /^Group by:/ })).not.toBeInTheDocument();

        await showList(screen, fireClick);

        expect((await screen.findAllByRole("button", { name: "Show details" })).length).toBeGreaterThan(0);
        expect(screen.queryByRole("group", { name: "Node A" })).not.toBeInTheDocument();
        expect(filterBar.getByRole("button", { name: /^Group by:/ })).toBeInTheDocument();
        expect(filterBar.getByRole("button", { name: /^Sort by:/ })).toBeInTheDocument();

        await fireClick(screen.getByRole("radio", { name: "Timeline" }));

        expect(await screen.findByRole("group", { name: "Node A" })).toBeInTheDocument();
        expect(screen.queryByRole("button", { name: "Show details" })).not.toBeInTheDocument();
    });

    it("shows the whole timespan in the list after zooming into the timeline", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<BackupsEveryMinute databaseType="singleNode" />);

        await fireClick(getManyBackupsCells(screen).at(-2));
        expect(getZoomOutButton(screen)).toBeEnabled();
        await showList(screen, fireClick);
        await fireClick(screen.getByRole("radio", { name: "Timeline" }));

        expect(await screen.findByText("Last 7 days")).toBeInTheDocument();
        expect(getZoomOutButton(screen)).toBeDisabled();
    });

    it("shows deleted tasks without links", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

        expect(screen.getByText("Custom local remote")).toHaveAttribute(
            "title",
            "Custom local remote\nBackup, deleted task"
        );

        await showList(screen, fireClick);

        expect(screen.queryByRole("link", { name: "Custom local remote" })).not.toBeInTheDocument();
        expect(screen.getAllByText("Deleted task").length).toBeGreaterThan(0);
    });

    it("shows server-wide tasks without links for a user who is not a cluster admin", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        await showList(screen, fireClick);

        expect(screen.queryByRole("link", { name: /^Server Wide Backup/ })).not.toBeInTheDocument();
    });

    it("links server-wide tasks to their server-wide settings for a cluster admin", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<ClusterAdmin />);
        await showList(screen, fireClick);

        const links = screen.getAllByRole("link", { name: /^Server Wide Backup/ });
        expect(links[0]).toHaveAttribute("href", "#admin/settings/editServerWideBackup?&taskName=Nightly%20backup");
    });

    it("links the task names to the task for a database admin", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        await showList(screen, fireClick);

        expect(screen.getAllByRole("link", { name: "Daily backup" }).length).toBeGreaterThan(0);
    });

    it("shows the task names without links for a read-only user", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<ReadOnlyAccess />);
        await showList(screen, fireClick);

        expect(screen.getAllByText("Daily backup").length).toBeGreaterThan(0);
        expect(screen.queryByRole("link", { name: "Daily backup" })).not.toBeInTheDocument();
    });

    it("shows the shard of each task on a sharded database", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Sharded />);

        const shard = within(screen.getByRole("group", { name: "Node A" })).getByRole("group", { name: "Shard #0" });
        expect(within(shard).getByText("Daily backup")).toBeInTheDocument();

        await showList(screen, fireClick);

        expect(screen.getAllByText("Shard #0").length).toBeGreaterThan(0);
    });

    it("shows an empty state when there are no backups", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Empty />);

        expect(screen.getByText("No backups found in the last 7 days")).toBeInTheDocument();
    });

    it("says that no backups match the filters", async () => {
        const { screen, fillInput } = await rtlRender_WithWaitForLoad(<Default />);

        await fillInput(getFilterBar(screen).getByRole("searchbox", { name: "Search by name" }), "No such task");

        expect(await screen.findByText("No backups match the filters in the last 7 days")).toBeInTheDocument();
    });

    it("offers the retention period as a timespan and marks the default one", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<LongRetentionPeriod />);
        const filterBar = getFilterBar(screen);

        await fireClick(filterBar.getByRole("button", { name: "Filter backups" }));
        await fireClick(filterBar.getByRole("button", { name: "Timespan" }));
        expect(filterBar.getByRole("button", { name: "7 days" })).toHaveAttribute("aria-pressed", "true");
        expect(filterBar.queryByRole("button", { name: "30 days" })).not.toBeInTheDocument();

        await fireClick(filterBar.getByRole("button", { name: "90 days (retention period)" }));

        expect(await screen.findByText("Last 90 days")).toBeInTheDocument();
    });

    it("warns about a node that did not answer", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<UnreachableNode />);

        expect(
            screen.getByText("The history of node C could not be loaded: No answer within 15 seconds")
        ).toBeInTheDocument();
        expect(screen.getByRole("group", { name: "Node A" })).toBeInTheDocument();
    });

    it("groups the backups by database on the server-wide view and links the tasks to their database", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<ServerWide />);

        const nodeA = within(screen.getByRole("group", { name: "Node A" }));
        const invoices = within(nodeA.getByRole("group", { name: "Invoices" }));
        expect(invoices.getByText("Weekly snapshot")).toBeInTheDocument();
        expect(invoices.getAllByRole("button", { name: /^Invoices \/ Daily backup, / }).length).toBeGreaterThan(0);
        expect(nodeA.getByRole("group", { name: "Orders" })).toBeInTheDocument();

        await showList(screen, fireClick);

        const databaseCells = screen.getAllByText(/^(Orders|Invoices|Customers)$/, { selector: DATABASE_CELL });
        expect(new Set(databaseCells.map((x) => x.textContent))).toEqual(new Set(["Orders", "Invoices", "Customers"]));

        const taskLinks = screen.getAllByRole("link", { name: "Daily backup" });
        expect(taskLinks.some((x) => x.getAttribute("href").includes("database=Invoices"))).toBe(true);
    });

    it("shows only the overlapping backups of a collapsed database", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<ServerWide />);

        const invoices = within(
            within(screen.getByRole("group", { name: "Node A" })).getByRole("group", { name: "Invoices" })
        );
        await fireClick(invoices.getByRole("button", { name: /^Invoices/, expanded: true }));

        expect(invoices.queryByText("Weekly snapshot")).not.toBeInTheDocument();
        expect(invoices.queryByRole("button", { name: /^Invoices \/ Daily backup, / })).not.toBeInTheDocument();
        expect(invoices.getAllByRole("button", { name: /^Overlap, / }).length).toBeGreaterThan(0);

        await fireClick(invoices.getByRole("button", { name: /^Invoices/, expanded: false }));

        expect(invoices.getByText("Weekly snapshot")).toBeInTheDocument();
    });

    it("starts with the databases collapsed when the timeline has many tasks and expands all of them at once", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<ServerWideManyTasks tasksCount={40} />);

        const nodeA = within(screen.getByRole("group", { name: "Node A" }));
        expect(nodeA.queryByText("Hourly backup")).not.toBeInTheDocument();

        await fireClick(nodeA.getAllByRole("button", { expanded: false })[0]);

        expect(nodeA.getAllByText("Hourly backup").length).toBeGreaterThan(0);

        await fireClick(screen.getByRole("button", { name: "Expand all" }));

        for (const node of screen.getAllByRole("group", { name: /^Node / })) {
            expect(within(node).queryByRole("button", { expanded: false })).not.toBeInTheDocument();
        }
    });

    it("shows only the backups of the selected databases", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<ServerWide />);
        const filterBar = getFilterBar(screen);

        await fireClick(filterBar.getByRole("button", { name: "Filter backups" }));
        await fireClick(filterBar.getByRole("button", { name: "Database" }));
        await fireClick(filterBar.getByRole("checkbox", { name: "Invoices" }));

        const nodeA = await screen.findByRole("group", { name: "Node A" });
        expect(nodeA).toHaveTextContent("Invoices");
        expect(nodeA).not.toHaveTextContent("Orders");

        await showList(screen, fireClick);

        const databaseCells = await screen.findAllByText(/^(Orders|Invoices|Customers)$/, { selector: DATABASE_CELL });
        expect(databaseCells.every((x) => x.textContent === "Invoices")).toBe(true);
    });

    it("offers the database filter only on the server-wide view", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        const filterBar = getFilterBar(screen);
        await showList(screen, fireClick);

        await fireClick(filterBar.getByRole("button", { name: "Filter backups" }));

        expect(filterBar.queryByRole("button", { name: "Database" })).not.toBeInTheDocument();
        expect(screen.queryByText("Database", { selector: TABLE_CELL })).not.toBeInTheDocument();
    });

    it("shows an error when the history cannot be loaded", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<LoadError />);

        expect(screen.getAllByText(commonSelectors.loadingError).length).toBeGreaterThan(0);
    });
});

type RenderResult = Awaited<ReturnType<typeof rtlRender_WithWaitForLoad>>;
type Screen = RenderResult["screen"];

async function showList(screen: Screen, fireClick: RenderResult["fireClick"]) {
    await fireClick(screen.getByRole("radio", { name: "List" }));
}

async function showItemsPerPage(screen: Screen, fireClick: RenderResult["fireClick"], pageSize: number) {
    fireEvent.keyDown(await screen.findByRole("combobox", { name: "Items per page" }), { key: "ArrowDown" });
    await fireClick(await screen.findByRole("option", { name: String(pageSize) }));
}

async function showWithoutGrouping(screen: Screen, fireClick: RenderResult["fireClick"]) {
    const filterBar = getFilterBar(screen);

    await showList(screen, fireClick);
    await fireClick(filterBar.getByRole("button", { name: /^Group by:/ }));
    await fireClick(filterBar.getByRole("radio", { name: "None" }));
}

function getFilterBar(screen: Screen) {
    return within(screen.getByRole("search", { name: "Backup history filters" }));
}

function getTimeRange(screen: Screen) {
    return within(screen.getByRole("navigation", { name: "Time range" }));
}

function getZoomOutButton(screen: Screen) {
    return screen.getByRole("button", { name: "Zoom out" });
}

function getManyBackupsCells(screen: Screen) {
    return within(screen.getByRole("group", { name: "Node A" })).getAllByRole("button", { name: MANY_BACKUPS_LABEL });
}

async function findManyBackupsCells(screen: Screen) {
    return within(await screen.findByRole("group", { name: "Node A" })).findAllByRole("button", {
        name: MANY_BACKUPS_LABEL,
    });
}
