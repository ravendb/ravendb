import { composeStories } from "@storybook/react-webpack5";
import { mockServices } from "test/mocks/services/MockServices";
import { act, commonSelectors, rtlRender, rtlRender_WithWaitForLoad, waitFor, within } from "test/rtlTestUtils";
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
    TableTimelineLoadError,
    DatabaseNotAvailable,
    ServerWide,
    ServerWideManyTasks,
} = composeStories(stories);

const OVERLAP_LABEL = /^Overlap,/;
const MANY_BACKUPS_LABEL = /^Daily backup, .*: [\d,]+ backups,/;
const LOG_LINE = "[11:49:56 INFO] Backup completed.";
const DATABASE_CELL = ".backup-history-row > div:nth-child(2)";
const TIMELINE_LOAD_WARNING = "The filter counts and the timespan options could not be loaded";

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

        let pageRange = (await screen.findByText(/^1-\d+ of \d+\+?$/)).textContent;
        while (!getNextPageButton(screen).disabled) {
            pageRange = await goToNextPage(screen, fireClick);
        }

        expect(pageRange).not.toContain("+");
        await fireClick(filterBar.getByRole("button", { name: /^Status/ }));
        expect(filterBar.getByRole("checkbox", { name: `Failed ${getLastItemNumber(pageRange)}` })).toBeInTheDocument();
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

    it("shows the one-time backups of a node in one row that names no backup type", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Default />);

        const nodeA = within(screen.getByRole("group", { name: "Node A" }));
        expect(nodeA.getByText("One-time backups")).toHaveAttribute("title", "One-time backups");
        expect(nodeA.getAllByRole("button", { name: /^One-time backups, / })).toHaveLength(2);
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

    it("expands a collapsed database and zooms in when its overlap is clicked", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<ServerWideManyTasks />);

        const nodeA = within(screen.getByRole("group", { name: "Node A" }));
        const database = nodeA
            .getAllByRole("group")
            .find(
                (group) =>
                    within(group).queryByRole("button", { expanded: false }) &&
                    within(group).queryAllByRole("button", { name: OVERLAP_LABEL }).length > 0
            );
        const databaseName = database.getAttribute("aria-label");
        await fireClick(within(database).getAllByRole("button", { name: OVERLAP_LABEL })[0]);

        expect(getZoomOutButton(screen)).toBeEnabled();
        const expandedDatabase = within(
            within(await screen.findByRole("group", { name: "Node A" })).getByRole("group", { name: databaseName })
        );
        expect(expandedDatabase.getByRole("button", { expanded: true })).toBeInTheDocument();
    });

    it("loads the timeline once", async () => {
        const getTimeline = mockServices.tasksService.getMock("getBackupHistoryTimeline");
        getTimeline.mockClear();

        await rtlRender_WithWaitForLoad(<Default />);

        expect(getTimeline).toHaveBeenCalledTimes(1);
    });

    it("loads the timeline in the list only for the counts of the filters, when the filter menu opens", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        const getTimeline = mockServices.tasksService.getMock("getBackupHistoryTimeline");
        const filterBar = getFilterBar(screen);

        await showWithoutGrouping(screen, fireClick);
        await screen.findAllByRole("button", { name: "Show details" });
        getTimeline.mockClear();
        await fireClick(screen.getByRole("button", { name: "Refresh" }));
        await screen.findAllByRole("button", { name: "Show details" });

        expect(getTimeline).not.toHaveBeenCalled();

        await fireClick(filterBar.getByRole("button", { name: "Filter backups" }));
        await fireClick(filterBar.getByRole("button", { name: "Status" }));

        expect(await filterBar.findByRole("checkbox", { name: /^Failed \d+$/ })).toBeInTheDocument();
        expect(getTimeline).toHaveBeenCalledTimes(1);

        await fireClick(filterBar.getByRole("button", { name: "Filter backups" }));
        await fireClick(filterBar.getByRole("button", { name: "Filter backups" }));

        expect(getTimeline).toHaveBeenCalledTimes(1);

        await fireClick(filterBar.getByRole("button", { name: "Status" }));
        await fireClick(filterBar.getByRole("checkbox", { name: /^Failed \d+$/ }));
        await fireClick(filterBar.getByRole("button", { name: "Back to filters" }));
        await fireClick(filterBar.getByRole("button", { name: "Node" }));
        await fireClick(filterBar.getByRole("checkbox", { name: /^Node C/ }));
        await fireClick(filterBar.getByRole("button", { name: /^Filter backups/ }));
        await fireClick(screen.getByTitle('Clear "Node" filter'));
        await fireClick(screen.getByTitle('Change "Status" filter'));

        await waitFor(() => expect(getTimeline).toHaveBeenLastCalledWith(expect.objectContaining({ nodeTags: [] })));
    });

    it("loads the latest backups again on refresh and stays zoomed in", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<BackupsEveryMinute databaseType="singleNode" />);

        await fireClick(getManyBackupsCells(screen).at(-2));

        mockServices.tasksService.withBackupHistory(BackupHistoryStubs.emptyHistory());
        await fireClick(getRefreshButton(screen));

        expect((await screen.findAllByText(/^No backups found in /)).length).toBeGreaterThan(0);
        expect(getZoomOutButton(screen)).toBeEnabled();
    });

    it("spins the refresh until the timeline and the list are loaded again", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        await showList(screen, fireClick);
        await screen.findByText(/^1-25 of [\d,]+$/);

        const getTimeline = mockServices.tasksService.getMock("getBackupHistoryTimeline");
        const listResponse = holdNextResponse(mockServices.tasksService.getMock("getBackupHistory"));

        await fireClick(getRefreshButton(screen));
        await act(() => getTimeline.mock.results.at(-1).value);

        expect(getRefreshButton(screen)).toBeDisabled();
        expect(getRefreshButton(screen)).toHaveAttribute("aria-busy", "true");

        await act(() => listResponse.release());

        expect(getRefreshButton(screen)).toBeEnabled();
        expect(getRefreshButton(screen)).toHaveAttribute("aria-busy", "false");
    });

    it("disables the refresh without spinning it while another page of the list loads", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        await showList(screen, fireClick);
        await screen.findByText(/^1-25 of [\d,]+$/);

        const nextPageResponse = holdNextResponse(mockServices.tasksService.getMock("getBackupHistory"));
        await fireClick(screen.getByRole("button", { name: "Next page" }));

        expect(getRefreshButton(screen)).toBeDisabled();
        expect(getRefreshButton(screen)).toHaveAttribute("aria-busy", "false");

        await act(() => nextPageResponse.release());

        expect(getRefreshButton(screen)).toBeEnabled();
    });

    it("shows a spinner over the grouped backups while another page loads", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        await showList(screen, fireClick);
        await screen.findByText(/^1-25 of [\d,]+$/);

        const nextPageResponse = holdNextResponse(mockServices.tasksService.getMock("getBackupHistory"));
        await fireClick(screen.getByRole("button", { name: "Next page" }));

        expect(screen.getByTestId("loader")).toBeInTheDocument();

        await act(() => nextPageResponse.release());

        expect(screen.queryByTestId("loader")).not.toBeInTheDocument();
        expect(screen.getByText(/^26-50 of [\d,]+$/)).toBeInTheDocument();
    });

    it("links to the server-wide backup activity for every user", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<ReadOnlyAccess />);

        expect(screen.getByRole("link", { name: "Server-Wide Backup Activity" })).toHaveAttribute(
            "href",
            "#admin/settings/backupActivity"
        );
    });

    it("does not link to itself on the server-wide view", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<ServerWide />);

        expect(screen.queryByRole("link", { name: "Server-Wide Backup Activity" })).not.toBeInTheDocument();
    });

    it("shows the details of a backup clicked on the timeline", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

        const getHistory = mockServices.tasksService.getMock("getBackupHistory");
        const nodeA = screen.getByRole("group", { name: "Node A" });
        await fireClick(within(nodeA).getAllByRole("button", { name: /^Custom local remote/ })[0]);

        const dialog = await screen.findByRole("dialog");
        expect(within(dialog).getByText(/Failed to upload the backup file to S3/)).toBeInTheDocument();
        expect(await within(dialog).findByText(LOG_LINE, { exact: false })).toBeInTheDocument();
        expect(getHistory).toHaveBeenLastCalledWith(expect.objectContaining({ nodeTags: ["A"] }));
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

    it("pages the backups that are not grouped past the first loaded batch", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<BackupsEveryMinute databaseType="singleNode" />);
        await showWithoutGrouping(screen, fireClick);
        let pageRange = (await screen.findByText(/^1-\d+ of \d+\+$/)).textContent;
        while (getLastItemNumber(pageRange) <= 100) {
            pageRange = await goToNextPage(screen, fireClick);
        }

        expect(pageRange).toMatch(/\+$/);
        expect(getNextPageButton(screen)).toBeEnabled();
    });

    it("starts again from the first page with its own total after the grouping changes back", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        await showList(screen, fireClick);

        const firstPageRange = (await screen.findByText(/^1-25 of [\d,]+$/)).textContent;
        const totalCount = firstPageRange.split(" of ")[1];
        await fireClick(screen.getByRole("button", { name: "Next page" }));
        expect(await screen.findByText(`26-50 of ${totalCount}`)).toBeInTheDocument();

        await showWithoutGrouping(screen, fireClick);
        await screen.findByRole("table");
        await showGroupedByFullBackup(screen, fireClick);

        expect(await screen.findByText(firstPageRange)).toBeInTheDocument();
    });

    it("starts again from the first page with the filtered total after a filter changes on a later page", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        const filterBar = getFilterBar(screen);
        await showList(screen, fireClick);

        const totalCount = (await screen.findByText(/^1-25 of [\d,]+$/)).textContent.split(" of ")[1];
        await fireClick(screen.getByRole("button", { name: "Next page" }));
        expect(await screen.findByText(`26-50 of ${totalCount}`)).toBeInTheDocument();

        const getHistory = mockServices.tasksService.getMock("getBackupHistory");
        await fireClick(filterBar.getByRole("button", { name: "Filter backups" }));
        await fireClick(filterBar.getByRole("button", { name: "Status" }));
        await fireClick(filterBar.getByRole("checkbox", { name: /^Failed/ }));

        expect(getHistory).toHaveBeenLastCalledWith(expect.objectContaining({ statuses: ["Failed"], start: 0 }));
        const groupCount: number = (await getHistory.mock.results.at(-1).value).Groups.length;
        const expectedRange = groupCount > 25 ? "1-25 of 25+" : `1-${groupCount} of ${groupCount}`;
        expect(await screen.findByText(expectedRange)).toBeInTheDocument();
    });

    it("ignores the timeline responses to older filters that come after the responses to newer ones", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        const filterBar = getFilterBar(screen);
        await showList(screen, fireClick);
        await screen.findByText(/^1-25 of [\d,]+$/);

        const getTimeline = mockServices.tasksService.getMock("getBackupHistoryTimeline");
        const staleTimeline = holdNextResponse(getTimeline, (timeline) => ({ ...timeline, RetentionPeriodInDays: 90 }));

        await fireClick(filterBar.getByRole("button", { name: "Filter backups" }));
        await fireClick(filterBar.getByRole("button", { name: "Node" }));
        await fireClick(filterBar.getByRole("checkbox", { name: /^Node C/ }));
        await fireClick(filterBar.getByRole("checkbox", { name: /^Node A/ }));
        expect(await screen.findByText("1-25 of 25+")).toBeInTheDocument();

        await act(() => staleTimeline.release());
        await fireClick(filterBar.getByRole("button", { name: "Back to filters" }));
        await fireClick(filterBar.getByRole("button", { name: "Timespan" }));

        expect(filterBar.getByRole("button", { name: "30 days (retention period)" })).toBeInTheDocument();
    });

    it("keeps the total of the newer list response when an older one comes after it", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        await showList(screen, fireClick);
        const totalCount = (await screen.findByText(/^1-25 of [\d,]+$/)).textContent.split(" of ")[1];

        const getHistory = mockServices.tasksService.getMock("getBackupHistory");
        const staleHistory = holdNextResponse(getHistory, (history) => ({ ...history, TotalResults: 999_999 }));

        await fireClick(getRefreshButton(screen));
        await fireClick(screen.getByRole("button", { name: "Next page" }));
        expect(await screen.findByText(`26-50 of ${totalCount}`)).toBeInTheDocument();

        await act(() => staleHistory.release());
        await fireClick(screen.getByRole("button", { name: "Next page" }));

        expect(await screen.findByText(new RegExp(`^51-\\d+ of ${totalCount}$`))).toBeInTheDocument();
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

    it("shows the database of each backup that is not grouped on the server-wide view", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<ServerWide />);
        await showWithoutGrouping(screen, fireClick);

        expect(await screen.findByRole("columnheader", { name: "Database" })).toBeInTheDocument();
        expect(screen.getAllByRole("cell", { name: /^(Orders|Invoices|Customers)$/ }).length).toBeGreaterThan(0);
    });

    it("opens the details of a backup from the list", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        await showList(screen, fireClick);

        await fireClick(screen.getAllByRole("button", { name: "Show details" })[0]);

        expect(await screen.findByRole("dialog")).toBeInTheDocument();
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

    it("links server-wide tasks to their server-wide settings for a cluster admin", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<ClusterAdmin />);
        await showList(screen, fireClick);

        const links = screen.getAllByRole("link", { name: /^Server Wide Backup/ });
        expect(links[0]).toHaveAttribute("href", "#admin/settings/editServerWideBackup?&taskName=Nightly%20backup");
    });

    it("links the database tasks, but not the server-wide tasks, for a database admin", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        await showList(screen, fireClick);

        expect(screen.getAllByRole("link", { name: "Daily backup" }).length).toBeGreaterThan(0);
        expect(screen.getAllByText(/^Server Wide Backup/).length).toBeGreaterThan(0);
        expect(screen.queryByRole("link", { name: /^Server Wide Backup/ })).not.toBeInTheDocument();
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

    it("shows an empty state in the timeline and in the list when there are no backups", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Empty />);

        expect(screen.getByText("No backups found in the last 7 days")).toBeInTheDocument();

        await showWithoutGrouping(screen, fireClick);

        expect(await screen.findByText("No backups found in the last 7 days")).toBeInTheDocument();
    });

    it("says that no backups match the filters in the timeline and in the list", async () => {
        const { screen, fillInput, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

        await fillInput(getFilterBar(screen).getByRole("searchbox", { name: "Search by name" }), "No such task");

        expect(await screen.findByText("No backups match the filters in the last 7 days")).toBeInTheDocument();

        await showList(screen, fireClick);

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

    it("keeps the timespan in its chip after the default timespan is picked there", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<LongRetentionPeriod />);
        const filterBar = getFilterBar(screen);

        await fireClick(filterBar.getByRole("button", { name: "Filter backups" }));
        await fireClick(filterBar.getByRole("button", { name: "Timespan" }));
        await fireClick(filterBar.getByRole("button", { name: "90 days (retention period)" }));
        await fireClick(filterBar.getByRole("button", { name: /^Filter backups/ }));

        const chipToggle = await screen.findByTitle('Change "Timespan" filter');
        await fireClick(chipToggle);
        await fireClick(screen.getByRole("button", { name: "7 days" }));

        expect(await screen.findByText("Last 7 days")).toBeInTheDocument();
        expect(chipToggle).toHaveTextContent("Timespan:7 days");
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

        await fireClick(filterBar.getByRole("button", { name: "Filter backups" }));

        expect(filterBar.queryByRole("button", { name: "Database" })).not.toBeInTheDocument();
    });

    it("warns above the list when the timeline cannot be loaded and loads it again on retry", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<TableTimelineLoadError />);
        await showList(screen, fireClick);

        expect(await screen.findByText(TIMELINE_LOAD_WARNING)).toBeInTheDocument();
        expect(await screen.findByText(/^1-25 of [\d,]+$/)).toBeInTheDocument();

        const getTimeline = mockServices.tasksService.getMock("getBackupHistoryTimeline");
        const callsCount = getTimeline.mock.calls.length;
        await fireClick(screen.getByRole("button", { name: "Retry" }));

        expect(getTimeline).toHaveBeenCalledTimes(callsCount + 1);
        expect(await screen.findByText(TIMELINE_LOAD_WARNING)).toBeInTheDocument();
    });

    it("says that the database is not available when there is no active database", async () => {
        const { screen } = rtlRender(<DatabaseNotAvailable />);

        expect(await screen.findByText("The database is not available")).toBeInTheDocument();
        expect(screen.queryByRole("group", { name: /^Node / })).not.toBeInTheDocument();
    });

    it("shows an error when the history cannot be loaded", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<LoadError />);

        expect(screen.getAllByText(commonSelectors.loadingError).length).toBeGreaterThan(0);
    });
});

type RenderResult = Awaited<ReturnType<typeof rtlRender_WithWaitForLoad>>;

function holdNextResponse<TQuery, TResponse>(
    mock: jest.MockInstance<Promise<TResponse>, [TQuery]>,
    changeResponse: (response: TResponse) => TResponse = (response) => response
) {
    const load = mock.getMockImplementation();
    let release: () => void;
    const released = new Promise<void>((resolve) => {
        release = resolve;
    });
    let response: Promise<TResponse>;

    mock.mockImplementationOnce((query) => {
        response = released.then(() => load(query)).then(changeResponse);
        return response;
    });

    return {
        release: () => {
            release();
            return response;
        },
    };
}
type Screen = RenderResult["screen"];

async function showList(screen: Screen, fireClick: RenderResult["fireClick"]) {
    await fireClick(screen.getByRole("radio", { name: "List" }));
}

async function showWithoutGrouping(screen: Screen, fireClick: RenderResult["fireClick"]) {
    await showList(screen, fireClick);
    await selectGroupBy(screen, fireClick, "None");
}

function getPageRange(screen: Screen) {
    return screen.getByText(/^\d+-\d+ of \d+\+?$/).textContent;
}

function getLastItemNumber(pageRange: string) {
    return Number(pageRange.split(" of ")[0].split("-")[1]);
}

function getNextPageButton(screen: Screen) {
    return screen.getByRole<HTMLButtonElement>("button", { name: "Next page" });
}

async function goToNextPage(screen: Screen, fireClick: RenderResult["fireClick"]) {
    const previousPageRange = getPageRange(screen);
    await fireClick(getNextPageButton(screen));
    await waitFor(() => expect(getPageRange(screen)).not.toBe(previousPageRange));

    return getPageRange(screen);
}

async function showGroupedByFullBackup(screen: Screen, fireClick: RenderResult["fireClick"]) {
    await selectGroupBy(screen, fireClick, "Merge incremental backups");
}

async function selectGroupBy(screen: Screen, fireClick: RenderResult["fireClick"], groupBy: string) {
    const filterBar = getFilterBar(screen);

    await fireClick(filterBar.getByRole("button", { name: /^Group by:/ }));
    await fireClick(filterBar.getByRole("radio", { name: groupBy }));
}

function getFilterBar(screen: Screen) {
    return within(screen.getByRole("search", { name: "Backup history filters" }));
}

function getRefreshButton(screen: Screen) {
    return screen.getByRole("button", { name: "Refresh" });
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
