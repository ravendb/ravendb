import { rtlRender } from "test/rtlTestUtils";
import React from "react";
import { composeStories } from "@storybook/react-webpack5";
import * as stories from "./BackupsPage.stories";

const { Default, Empty, DatabaseAdminAccess, ReadOnlyAccess } = composeStories(stories);

describe("BackupsPage", function () {
    it("can render empty view", async () => {
        const { screen } = rtlRender(<Empty />);

        expect(await screen.findByText(/Create a Periodic Backup/)).toBeInTheDocument();
        expect(await screen.findByText(/Create a Backup/)).toBeInTheDocument();
        expect(await screen.findByText(/Restore a database from a backup/)).toBeInTheDocument();

        expect(await screen.findByText(/No periodic backup tasks created/)).toBeInTheDocument();
        expect(await screen.findByText(/No manual backup created/)).toBeInTheDocument();
    });

    it("can render full view", async () => {
        const { screen } = rtlRender(<Default />);

        expect(await screen.findByText(/Raven Backup/)).toBeInTheDocument();

        expect(screen.queryByText(/No periodic backup tasks created/)).not.toBeInTheDocument();
        expect(screen.queryByText(/No manual backup created/)).not.toBeInTheDocument();
    });

    it("disables the actions for a user without access, but links to the backup activity", async () => {
        const { screen } = rtlRender(<ReadOnlyAccess />);

        expect(await screen.findByRole("button", { name: /Create a Periodic Backup/ })).toBeDisabled();
        expect(screen.getByRole("button", { name: /Create a Backup/ })).toBeDisabled();
        expect(screen.getByRole("button", { name: /Restore a database from a backup/ })).toBeDisabled();
        expect(screen.getByRole("link", { name: /Backup activity/ })).toHaveAttribute(
            "href",
            expect.stringContaining("#databases/tasks/backupActivity")
        );
    });

    it("lets a database admin create backups, but not restore a database or manage server-wide tasks", async () => {
        const { screen } = rtlRender(<DatabaseAdminAccess />);

        expect(await screen.findByRole("button", { name: /Create a Periodic Backup/ })).toBeEnabled();
        expect(screen.getByRole("button", { name: /Create a Backup/ })).toBeEnabled();
        expect(screen.getByRole("button", { name: /Restore a database from a backup/ })).toBeDisabled();
        expect(screen.getByRole("button", { name: "Go to Server-Wide Tasks View" })).toHaveAttribute(
            "aria-disabled",
            "true"
        );
    });

    describe("Periodic Backup", function () {
        it("can render enabled", async () => {
            const { screen, fireClick } = rtlRender(<Default />);
            expect(await screen.findByText(/Enabled/)).toBeInTheDocument();
            expect(screen.queryByText(/Disabled/)).not.toBeInTheDocument();

            const detailsBtn = await screen.findByTitle(/Click for details/);

            await fireClick(detailsBtn);

            expect(await screen.findByText(/Last Full Backup/)).toBeInTheDocument();
            expect(await screen.findByText(/Last Incremental Backup/)).toBeInTheDocument();
            expect(await screen.findByText(/Next Estimated Backup/)).toBeInTheDocument();
            expect(await screen.findByText(/Retention Policy/)).toBeInTheDocument();
        });
    });
});
