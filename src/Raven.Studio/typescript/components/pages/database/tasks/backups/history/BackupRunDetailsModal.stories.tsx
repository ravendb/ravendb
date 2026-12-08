import { Meta, StoryObj } from "@storybook/react-webpack5";
import { withBootstrap5, withForceRerender, withStorybookContexts } from "test/storybookTestUtils";
import { mockServices } from "test/mocks/services/MockServices";
import { BackupHistoryStubs } from "test/stubs/BackupHistoryStubs";
import { BackupRunDetailsModal } from "./BackupRunDetailsModal";
import { getRunReference } from "./backupHistoryUtils";
import BackupRunType = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunType;

interface BackupRunDetailsStoryArgs {
    isFailed: boolean;
    runType: BackupRunType;
    isServerWide: boolean;
    isSharded: boolean;
    hasDetails: boolean;
    hasLoadError: boolean;
    hasLongValues: boolean;
}

export default {
    title: "Pages/Tasks/Backups/Backup Activity/Backup Details",
    decorators: [withStorybookContexts, withBootstrap5, withForceRerender],
    render: (args) => {
        commonInit(args);

        const run = BackupHistoryStubs.historyRun({
            status: args.isFailed ? "Failed" : "Completed",
            runType: args.runType,
            shardNumber: args.isSharded ? 1 : undefined,
            hasLongValues: args.hasLongValues,
        });

        return (
            <BackupRunDetailsModal
                run={getRunReference(run)}
                isServerWide={args.isServerWide}
                onClose={() => {
                    // nothing to close in a story
                }}
            />
        );
    },
    argTypes: {
        runType: {
            control: "select",
            options: ["Full", "Incremental", "Snapshot"] satisfies BackupRunType[],
        },
    },
    args: {
        isFailed: false,
        runType: "Full",
        isServerWide: false,
        isSharded: false,
        hasDetails: true,
        hasLoadError: false,
        hasLongValues: false,
    },
} satisfies Meta<BackupRunDetailsStoryArgs>;

type Story = StoryObj<BackupRunDetailsStoryArgs>;

export const Default: Story = {};

export const Failed: Story = {
    args: { isFailed: true },
};

export const Snapshot: Story = {
    args: { runType: "Snapshot" },
};

export const ServerWide: Story = {
    args: { isServerWide: true },
};

export const Sharded: Story = {
    args: { isSharded: true },
};

export const NoDetails: Story = {
    args: { hasDetails: false },
};

export const LoadError: Story = {
    args: { hasLoadError: true },
};

export const LongValues: Story = {
    args: { isFailed: true, isServerWide: true, hasLongValues: true },
};

function commonInit({ isFailed, runType, hasDetails, hasLoadError, hasLongValues }: BackupRunDetailsStoryArgs) {
    const { tasksService } = mockServices;

    if (hasLoadError) {
        tasksService.withBackupResultError();
    } else if (!hasDetails) {
        tasksService.withoutBackupResult();
    } else {
        tasksService.withBackupResult(
            BackupHistoryStubs.backupResult({ isSnapshot: runType === "Snapshot", isFailed, hasLongValues })
        );
    }
}
