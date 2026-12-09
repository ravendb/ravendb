import { Meta, StoryObj } from "@storybook/react-webpack5";
import { userEvent } from "storybook/test";
import BackupDecisionLog from "components/pages/resources/manageServer/backupDecisionLog/BackupDecisionLog";
import { BackupDecisionLogDetails } from "components/pages/resources/manageServer/backupDecisionLog/backupDecisionLogTypes";
import { mockServices } from "test/mocks/services/MockServices";
import { mockStore } from "test/mocks/store/MockStore";
import { withBootstrap5, withForceRerender, withStorybookContexts } from "test/storybookTestUtils";
import { ManageServerStubs } from "test/stubs/ManageServerStubs";

interface BackupDecisionLogStoryArgs {
    isLoadFailing: boolean;
    isEmpty: boolean;
    isServerBlocked: boolean;
    isSharded: boolean;
    hasManyRepeats: boolean;
    hasBackupsWaitingForSlot: boolean;
    hasLongValues: boolean;
    hasManyDatabases: boolean;
}

export default {
    title: "Pages/ManageServer/Backup Decision Log",
    decorators: [withStorybookContexts, withBootstrap5, withForceRerender],
    render: (args) => {
        const { manageServerService } = mockServices;

        mockStore.cluster.with_Cluster();

        if (args.isLoadFailing) {
            manageServerService.withFailingBackupDecisionLog();
        } else {
            manageServerService.withBackupDecisionLog(getDetails(args));
        }

        return <BackupDecisionLog />;
    },
    args: {
        isLoadFailing: false,
        isEmpty: false,
        isServerBlocked: false,
        isSharded: false,
        hasManyRepeats: false,
        hasBackupsWaitingForSlot: false,
        hasLongValues: false,
        hasManyDatabases: false,
    },
} satisfies Meta<BackupDecisionLogStoryArgs>;

type Story = StoryObj<BackupDecisionLogStoryArgs>;

export const Default: Story = {};

export const Empty: Story = {
    args: { isEmpty: true },
};

export const LoadError: Story = {
    args: { isLoadFailing: true },
};

export const WithDatabaseFilter: Story = {
    play: async ({ canvas }) => {
        await userEvent.click(await canvas.findByRole("button", { name: /Filter/ }));
        await userEvent.click(await canvas.findByRole("button", { name: "Database" }));
        await userEvent.click(await canvas.findByLabelText("Invoices"));
    },
};

export const ManyCollapsedRepeats: Story = {
    args: { hasManyRepeats: true },
};

export const ShardedEntries: Story = {
    args: { isSharded: true },
};

export const ServerBlocked: Story = {
    args: { isServerBlocked: true },
};

export const BackupsWaitingForSlot: Story = {
    args: { hasBackupsWaitingForSlot: true },
};

export const ManyDatabases: Story = {
    args: { hasManyDatabases: true },
};

export const LongValues: Story = {
    args: { hasLongValues: true, isServerBlocked: true },
};

const LONG_REASON =
    "Cannot start the backup because the destination 'S3 bucket ravendb-production-backups-eu-central-1' rejected the upload: the request signature does not match and the access key may have been rotated";

const MORE_DATABASES = ["Analytics", "Archive", "Billing", "Customers", "Inventory", "Payroll", "Shipping"];

function getDetails(args: BackupDecisionLogStoryArgs): BackupDecisionLogDetails {
    const details = ManageServerStubs.backupDecisionLog();

    if (args.isEmpty) {
        details.Entries = [];
        details.TotalResults = 0;
    }
    if (args.hasManyRepeats) {
        details.Entries = details.Entries.map((entry, index) => ({ ...entry, Count: 20 * (index + 1) }));
    }
    if (args.isSharded) {
        details.Entries = details.Entries.map((entry, index) =>
            entry.Source === "Server" ? entry : { ...entry, Database: "Orders", Shard: index % 3 }
        );
    }
    if (args.hasLongValues) {
        details.Entries = details.Entries.map((entry) => ({ ...entry, Reason: LONG_REASON }));
    }
    if (args.isServerBlocked) {
        details.Summary.ServerBlock = {
            Detail: "LowMemory",
            Reason: args.hasLongValues
                ? "The server is low on memory (available 512 MB of 32 GB), scheduled backups are held back until memory is released"
                : "The server is low on memory, scheduled backups are held back",
            Since: details.RunnerStartTime,
        };
    }
    if (args.hasManyDatabases) {
        details.Databases = [...details.Databases, ...MORE_DATABASES];
    }
    if (args.hasBackupsWaitingForSlot) {
        details.Summary.Running.DatabasesBackingUp = details.Summary.Running.Max;
        details.Summary.Running.WaitingForSlot = 3;
    }

    return details;
}
