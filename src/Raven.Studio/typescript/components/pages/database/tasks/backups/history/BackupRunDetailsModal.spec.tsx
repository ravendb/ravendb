import { composeStories } from "@storybook/react-webpack5";
import { commonSelectors, rtlRender_WithWaitForLoad, within } from "test/rtlTestUtils";
import * as stories from "./BackupRunDetailsModal.stories";

const { Default, Failed, Skipped, SkippedManyTimes, Snapshot, NoDetails, LoadError, NodeUnreachable } =
    composeStories(stories);

const LOG_LINE = "[11:49:56 INFO] Backup completed.";

describe("BackupRunDetailsModal", () => {
    it("shows what the backup processed and where it was uploaded", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Default />);
        const dialog = within(screen.getByRole("dialog"));

        expect(dialog.getByRole("row", { name: /^Documents Processed 1,061/ })).toBeInTheDocument();
        expect(dialog.getByRole("row", { name: /^Backed up files Skipped/ })).toBeInTheDocument();
        expect(dialog.getByRole("row", { name: /^Amazon S3 Uploaded 45.97 MB/ })).toBeInTheDocument();
        expect(dialog.queryByText("Google Cloud")).not.toBeInTheDocument();
    });

    it("shows the log when the user asks for it", async () => {
        const { screen, fireClick } = await rtlRender_WithWaitForLoad(<Default />);
        const dialog = within(screen.getByRole("dialog"));

        expect(dialog.getByRole("button", { name: "Show log" })).toHaveAttribute("aria-expanded", "false");

        await fireClick(dialog.getByRole("button", { name: "Show log" }));

        expect(dialog.getByRole("button", { name: "Hide log" })).toHaveAttribute("aria-expanded", "true");
        expect(dialog.getByText(LOG_LINE, { exact: false })).toBeInTheDocument();
    });

    it("shows the error, the failed upload and the log of a failed backup", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Failed />);
        const dialog = within(screen.getByRole("dialog"));

        expect(dialog.getAllByText(/Failed to upload the backup file to S3/).length).toBeGreaterThan(0);
        expect(dialog.getByRole("row", { name: /^Revisions Not processed/ })).toBeInTheDocument();
        expect(dialog.getByRole("row", { name: /^Amazon S3 Failed 15 MB of 45.97 MB/ })).toBeInTheDocument();
        expect(dialog.getByRole("row", { name: /^FTP Failed -/ })).toBeInTheDocument();
        expect(dialog.getByRole("button", { name: "Hide log" })).toHaveAttribute("aria-expanded", "true");
    });

    it("shows only the reason of a skipped backup", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Skipped />);
        const dialog = within(screen.getByRole("dialog"));

        expect(dialog.getByText(/^Skipping incremental backup because no changes were made/)).toBeInTheDocument();
        expect(dialog.queryByRole("table")).not.toBeInTheDocument();
        expect(dialog.queryByRole("button", { name: "Show log" })).not.toBeInTheDocument();
    });

    it("shows how many times a backup was skipped in a row and when", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<SkippedManyTimes />);
        const dialog = within(screen.getByRole("dialog"));

        expect(dialog.getByText("480 times")).toBeInTheDocument();
        expect(dialog.getByText("First skip")).toBeInTheDocument();
        expect(dialog.getByText("Last skip")).toBeInTheDocument();
        expect(dialog.getByTitle(/^Skipped 480 times in a row, last on /)).toHaveTextContent("Skipped ×480");
    });

    it("shows the number of backed up files of a snapshot", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<Snapshot />);

        expect(
            within(screen.getByRole("dialog")).getByRole("row", { name: /^Backed up files Processed 42/ })
        ).toBeInTheDocument();
    });

    it("says that no details were saved for the backup", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<NoDetails />);
        const dialog = within(screen.getByRole("dialog"));

        expect(dialog.getByText("No details were saved for this backup")).toBeInTheDocument();
        expect(dialog.queryByRole("button", { name: "Show log" })).not.toBeInTheDocument();
    });

    it("shows an error when the details cannot be loaded", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<LoadError />);

        expect(within(screen.getByRole("dialog")).getByText(commonSelectors.loadingError)).toBeInTheDocument();
    });

    it("says that the node of the backup did not answer instead of saying that the backup is gone", async () => {
        const { screen } = await rtlRender_WithWaitForLoad(<NodeUnreachable />);
        const dialog = within(screen.getByRole("dialog"));

        expect(
            dialog.getByText("The history of node A could not be loaded: No answer within 15 seconds")
        ).toBeInTheDocument();
        expect(dialog.getByRole("button", { name: "Refresh" })).toBeInTheDocument();
        expect(dialog.queryByText("This backup is no longer in the history")).not.toBeInTheDocument();
    });
});
