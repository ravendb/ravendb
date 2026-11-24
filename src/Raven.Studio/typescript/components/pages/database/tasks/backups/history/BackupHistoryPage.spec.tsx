import { composeStories } from "@storybook/react-webpack5";
import { commonSelectors, rtlRender_WithWaitForLoad, within } from "test/rtlTestUtils";
import * as stories from "./BackupHistoryPage.stories";

const { Default, Sharded, ReadOnlyAccess, Empty, UnreachableNode, LoadError } = composeStories(stories);

const OVERLAP_LABEL = /^Overlap from/;
const LOG_LINE = "[11:49:56 INFO] Backup completed.";

describe("BackupHistoryPage", () => {
    it("groups the backups by node and marks the overlapping ones", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Default />);

        const nodeA = screen.getByRole("group", { name: "Node A" });
        expect(within(nodeA).getByText("Daily backup")).toBeInTheDocument();
        expect(within(nodeA).getByText("Weekly snapshot")).toBeInTheDocument();
        expect(within(nodeA).getAllByRole("button", { name: OVERLAP_LABEL }).length).toBeGreaterThan(0);
        expect(screen.getByRole("group", { name: "Node C" })).toBeInTheDocument();
    });

    it("shows only the backups with the selected status", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

        await fireClick(screen.getByRole("button", { name: "Filter backups" }));
        await fireClick(screen.getByRole("button", { name: "Status" }));
        await fireClick(screen.getByRole("checkbox", { name: "Failed" }));

        const runLabels = within(screen.getByRole("group", { name: "Node A" }))
            .getAllByRole("button")
            .map((x) => x.getAttribute("aria-label"))
            .filter((label) => !OVERLAP_LABEL.test(label));

        expect(runLabels.length).toBeGreaterThan(0);
        expect(runLabels.every((label) => label.includes(", Failed,"))).toBe(true);
    });

    it("shows the whole timespan on the days scale", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        expect(screen.getByText("Last 24 hours")).toBeInTheDocument();

        await fireClick(screen.getByRole("tab", { name: "Days" }));

        expect(screen.getByText("Last 7 days")).toBeInTheDocument();
        expect(screen.queryByRole("button", { name: "Previous 24 hours" })).not.toBeInTheDocument();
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

        expect(screen.getAllByText(/^\d+ incremental backups \(/).length).toBeGreaterThan(0);
        expect(screen.queryByText("Incremental")).not.toBeInTheDocument();

        await fireClick(screen.getAllByRole("button", { name: "Show the incremental backups" })[0]);

        expect((await screen.findAllByText("Incremental")).length).toBeGreaterThan(0);
    });

    it("lists every backup when the history is not grouped", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

        await fireClick(screen.getByRole("button", { name: /^Group by:/ }));
        await fireClick(screen.getByRole("radio", { name: "None" }));

        expect((await screen.findAllByText("Incremental")).length).toBeGreaterThan(0);
        expect(screen.queryByText(/^\d+ incremental backups \(/)).not.toBeInTheDocument();
    });

    it("shows the log of a backup", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

        await fireClick(screen.getAllByRole("button", { name: "Show details" })[0]);

        expect(await screen.findByText(LOG_LINE, { exact: false })).toBeInTheDocument();
        expect(screen.getByRole("button", { name: "Hide details" })).toBeInTheDocument();
    });

    it("hides and shows the timeline", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);

        await fireClick(screen.getByRole("button", { name: "Hide the timeline" }));
        expect(screen.queryByRole("tab", { name: "Days" })).not.toBeInTheDocument();

        await fireClick(screen.getByRole("button", { name: "Show the timeline" }));
        expect(screen.getByRole("tab", { name: "Days" })).toBeInTheDocument();
    });

    it("links the task names to the task for a database admin", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Default />);

        expect(screen.getAllByRole("link", { name: "Daily backup" }).length).toBeGreaterThan(0);
    });

    it("shows the task names without links for a read-only user", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<ReadOnlyAccess />);

        expect(screen.queryByRole("link", { name: "Daily backup" })).not.toBeInTheDocument();
    });

    it("shows the shard of each task on a sharded database", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Sharded />);

        expect(screen.getAllByText("Backup, shard #0").length).toBeGreaterThan(0);
    });

    it("shows an empty state when there are no backups", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Empty />);

        expect(screen.getByText("No backups found in the last 24 hours")).toBeInTheDocument();
        expect(screen.getByText("No backups found in the last 7 days")).toBeInTheDocument();
    });

    it("warns about a node that did not answer", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<UnreachableNode />);

        expect(
            screen.getByText("The history of node C could not be loaded: No answer within 15 seconds")
        ).toBeInTheDocument();
        expect(screen.getByRole("group", { name: "Node A" })).toBeInTheDocument();
    });

    it("shows an error when the history cannot be loaded", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<LoadError />);

        expect(screen.getAllByText(commonSelectors.loadingError).length).toBeGreaterThan(0);
    });
});
