import { Meta, StoryObj } from "@storybook/react-webpack5";
import { fn } from "storybook/test";
import { withBootstrap5, withForceRerender, withStorybookContexts } from "test/storybookTestUtils";
import { mockServices } from "test/mocks/services/MockServices";
import { BackupHistoryStubs } from "test/stubs/BackupHistoryStubs";
import { BackupRunAtLocationModal, BackupRunDetailsModal } from "./BackupRunDetailsModal";
import { BackupRunLocation, getRunReference } from "./backupHistoryUtils";
import BackupHistoryRun = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryRun;
import BackupRunStatus = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunStatus;
import BackupRunType = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunType;

interface BackupRunDetailsStoryArgs {
    status: BackupRunStatus;
    skippedCount: number;
    runType: BackupRunType;
    isServerWide: boolean;
    isSharded: boolean;
    hasDetails: boolean;
    hasLoadError: boolean;
    hasLongValues: boolean;
    isNodeUnreachable: boolean;
    onClose: () => void;
}

export default {
    title: "Pages/Tasks/Backups/Backup Activity/Backup Details",
    decorators: [withStorybookContexts, withBootstrap5, withForceRerender],
    render: (args) => {
        commonInit(args);

        const run = BackupHistoryStubs.historyRun({
            status: args.status,
            skippedCount: args.skippedCount,
            runType: args.runType,
            shardNumber: args.isSharded ? 1 : undefined,
            hasLongValues: args.hasLongValues,
        });

        if (args.isNodeUnreachable) {
            return (
                <BackupRunAtLocationModal
                    location={getLocation(run)}
                    isServerWide={args.isServerWide}
                    onClose={args.onClose}
                />
            );
        }

        return (
            <BackupRunDetailsModal run={getRunReference(run)} isServerWide={args.isServerWide} onClose={args.onClose} />
        );
    },
    argTypes: {
        status: {
            control: "select",
            options: ["Completed", "Failed", "Skipped", "Canceled"] satisfies BackupRunStatus[],
        },
        runType: {
            control: "select",
            options: ["Full", "Incremental", "Snapshot"] satisfies BackupRunType[],
        },
    },
    args: {
        status: "Completed",
        skippedCount: 1,
        runType: "Full",
        isServerWide: false,
        isSharded: false,
        hasDetails: true,
        hasLoadError: false,
        hasLongValues: false,
        isNodeUnreachable: false,
        onClose: fn(),
    },
} satisfies Meta<BackupRunDetailsStoryArgs>;

type Story = StoryObj<BackupRunDetailsStoryArgs>;

export const Default: Story = {};

export const Failed: Story = {
    args: { status: "Failed" },
};

export const Skipped: Story = {
    args: { status: "Skipped", runType: "Incremental" },
};

export const SkippedManyTimes: Story = {
    args: { status: "Skipped", runType: "Incremental", skippedCount: 480 },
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

export const NodeUnreachable: Story = {
    args: { isNodeUnreachable: true },
};

export const LongValues: Story = {
    args: { status: "Failed", isServerWide: true, hasLongValues: true },
};

function getLocation(run: BackupHistoryRun): BackupRunLocation {
    return {
        databaseName: run.DatabaseName,
        taskId: run.TaskId,
        shardNumber: run.ShardNumber,
        nodeTag: run.NodeTag,
        taskName: run.TaskName,
        createdAt: run.CreatedAt,
    };
}

function commonInit({
    status,
    runType,
    hasDetails,
    hasLoadError,
    hasLongValues,
    isNodeUnreachable,
}: BackupRunDetailsStoryArgs) {
    const { tasksService } = mockServices;

    if (isNodeUnreachable) {
        tasksService.withBackupHistory(BackupHistoryStubs.historyOfUnreachableNode("A"));
    }

    if (hasLoadError) {
        tasksService.withBackupResultError();
    } else if (!hasDetails) {
        tasksService.withoutBackupResult();
    } else if (status === "Skipped") {
        tasksService.withBackupResult(BackupHistoryStubs.skippedBackupResult());
    } else {
        tasksService.withBackupResult(
            BackupHistoryStubs.backupResult({
                isSnapshot: runType === "Snapshot",
                isFailed: status === "Failed",
                hasLongValues,
            })
        );
    }
}
