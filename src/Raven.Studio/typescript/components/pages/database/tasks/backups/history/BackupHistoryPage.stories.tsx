import { Meta, StoryObj } from "@storybook/react-webpack5";
import { userEvent } from "storybook/test";
import {
    databaseAccessArgType,
    databaseArgType,
    DatabaseType,
    withBootstrap5,
    withForceRerender,
    withStorybookContexts,
} from "test/storybookTestUtils";
import { mockServices } from "test/mocks/services/MockServices";
import { mockStore } from "test/mocks/store/MockStore";
import { BackupHistoryStubs } from "test/stubs/BackupHistoryStubs";
import BackupHistoryPage from "./BackupHistoryPage";

interface BackupHistoryStoryArgs {
    databaseType: DatabaseType;
    databaseAccess: databaseAccessLevel;
    isEmpty: boolean;
    hasLongValues: boolean;
    hasUnreachableNode: boolean;
    hasLoadError: boolean;
}

export default {
    title: "Pages/Tasks/Backup History",
    decorators: [withStorybookContexts, withBootstrap5, withForceRerender],
    parameters: {
        design: {
            type: "figma",
            url: "https://www.figma.com/design/MJ7dtcrwfaTbzxZ9KdETUS/Pages---Backups?node-id=1330-1771",
        },
    },
    render: (args) => {
        commonInit(args);
        return <BackupHistoryPage />;
    },
    argTypes: {
        databaseType: databaseArgType,
        databaseAccess: databaseAccessArgType,
    },
    args: {
        databaseType: "cluster",
        databaseAccess: "DatabaseAdmin",
        isEmpty: false,
        hasLongValues: false,
        hasUnreachableNode: false,
        hasLoadError: false,
    },
} satisfies Meta<BackupHistoryStoryArgs>;

type Story = StoryObj<BackupHistoryStoryArgs>;

export const Default: Story = {};

export const Sharded: Story = {
    args: { databaseType: "sharded" },
};

export const SingleNode: Story = {
    args: { databaseType: "singleNode" },
};

export const TimelineHidden: Story = {
    play: async ({ canvas }) => {
        await userEvent.click(await canvas.findByRole("button", { name: "Hide the timeline" }));
    },
};

export const ReadOnlyAccess: Story = {
    args: { databaseAccess: "DatabaseRead" },
};

export const Empty: Story = {
    args: { isEmpty: true },
};

export const LongValues: Story = {
    args: { hasLongValues: true },
};

export const UnreachableNode: Story = {
    args: { hasUnreachableNode: true },
};

export const LoadError: Story = {
    args: { hasLoadError: true },
};

function commonInit({
    databaseType,
    databaseAccess,
    isEmpty,
    hasLongValues,
    hasUnreachableNode,
    hasLoadError,
}: BackupHistoryStoryArgs) {
    const { cluster, accessManager } = mockStore;
    const { tasksService } = mockServices;

    tasksService.withBackupResult();

    const nodeTags = databaseType === "singleNode" ? ["A"] : ["A", "B", "C"];
    cluster.with_Cluster(nodeTags);

    const db = getActiveDatabase(databaseType);
    accessManager.with_databaseAccess({ [db.name]: databaseAccess });

    if (hasLoadError) {
        tasksService.withBackupHistoryError();
    } else if (isEmpty) {
        tasksService.withBackupHistory(BackupHistoryStubs.emptyHistory());
    } else if (hasUnreachableNode) {
        tasksService.withBackupHistory(BackupHistoryStubs.historyWithUnreachableNode());
    } else {
        tasksService.withBackupHistory(
            BackupHistoryStubs.history({ nodeTags, hasLongValues, isSharded: databaseType === "sharded" })
        );
    }
}

function getActiveDatabase(databaseType: DatabaseType) {
    const { databases } = mockStore;

    switch (databaseType) {
        case "sharded":
            return databases.withActiveDatabase_Sharded();
        case "cluster":
            return databases.withActiveDatabase_NonSharded_Cluster();
        default:
            return databases.withActiveDatabase_NonSharded_SingleNode();
    }
}
