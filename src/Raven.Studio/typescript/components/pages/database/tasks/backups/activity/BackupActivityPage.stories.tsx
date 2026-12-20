import { Meta, StoryObj } from "@storybook/react-webpack5";
import { userEvent, within } from "storybook/test";
import {
    databaseAccessArgType,
    databaseArgType,
    DatabaseType,
    securityClearanceArgType,
    withBootstrap5,
    withForceRerender,
    withStorybookContexts,
} from "test/storybookTestUtils";
import { mockServices } from "test/mocks/services/MockServices";
import { mockStore } from "test/mocks/store/MockStore";
import { BackupHistoryStubs, LONG_DATABASE_NAME } from "test/stubs/BackupHistoryStubs";
import { DatabasesStubs } from "test/stubs/DatabasesStubs";
import BackupActivityPage, { ServerWideBackupActivityPage } from "./BackupActivityPage";
import SecurityClearance = Raven.Client.ServerWide.Operations.Certificates.SecurityClearance;

interface BackupActivityStoryArgs {
    isServerWide: boolean;
    hasActiveDatabase: boolean;
    databaseType: DatabaseType;
    securityClearance: SecurityClearance;
    databaseAccess: databaseAccessLevel;
    isEmpty: boolean;
    hasLongValues: boolean;
    hasBackupsEveryMinute: boolean;
    hasOnlyDailyBackup: boolean;
    hasUnreachableNode: boolean;
    hasLoadError: boolean;
    hasTimelineLoadError: boolean;
    tasksCount: number;
    retentionPeriodInDays: number;
}

export default {
    title: "Pages/Tasks/Backups/Backup Activity/Backup Activity Page",
    decorators: [withStorybookContexts, withBootstrap5, withForceRerender],
    parameters: {
        design: {
            type: "figma",
            url: "https://www.figma.com/design/MJ7dtcrwfaTbzxZ9KdETUS/Pages---Backups?node-id=1330-1771",
        },
    },
    render: (args) => {
        commonInit(args);
        return args.isServerWide ? <ServerWideBackupActivityPage /> : <BackupActivityPage />;
    },
    argTypes: {
        databaseType: databaseArgType,
        securityClearance: securityClearanceArgType,
        databaseAccess: databaseAccessArgType,
    },
    args: {
        isServerWide: false,
        hasActiveDatabase: true,
        databaseType: "cluster",
        securityClearance: "ValidUser",
        databaseAccess: "DatabaseAdmin",
        isEmpty: false,
        hasLongValues: false,
        hasBackupsEveryMinute: false,
        hasOnlyDailyBackup: false,
        hasUnreachableNode: false,
        hasLoadError: false,
        hasTimelineLoadError: false,
        tasksCount: 0,
        retentionPeriodInDays: 30,
    },
} satisfies Meta<BackupActivityStoryArgs>;

type Story = StoryObj<BackupActivityStoryArgs>;

export const Default: Story = {};

export const Sharded: Story = {
    args: { databaseType: "sharded" },
};

export const SingleNode: Story = {
    args: { databaseType: "singleNode" },
};

export const Table: Story = {
    play: showList,
};

export const TableSharded: Story = {
    args: { databaseType: "sharded" },
    play: showList,
};

export const TableEmpty: Story = {
    args: { isEmpty: true },
    play: showList,
};

export const TableLongValues: Story = {
    args: { hasLongValues: true },
    play: showList,
};

export const ClusterAdmin: Story = {
    args: { securityClearance: "ClusterAdmin" },
    play: showList,
};

export const ReadOnlyAccess: Story = {
    args: { databaseAccess: "DatabaseRead" },
    play: showList,
};

export const Empty: Story = {
    args: { isEmpty: true },
};

export const LongValues: Story = {
    args: { hasLongValues: true },
};

export const BackupsEveryMinute: Story = {
    args: { hasBackupsEveryMinute: true },
};

export const DailyTwoHourBackup: Story = {
    args: { hasOnlyDailyBackup: true },
};

export const ManyTasks: Story = {
    args: { tasksCount: 100 },
};

export const ZoomedIn: Story = {
    args: { hasBackupsEveryMinute: true },
    play: async ({ canvas }) => {
        const nodeA = await canvas.findByRole("group", { name: "Node A" });
        const cells = await within(nodeA).findAllByRole("button", { name: /^Daily backup, .*: [\d,]+ backups/ });
        await userEvent.click(cells.at(-2));
    },
};

export const TasksWithoutBackupsInPeriod: Story = {
    play: async ({ canvas }) => {
        await userEvent.click(await canvas.findByRole("button", { name: "Zoom in" }));
        await userEvent.click(await canvas.findByRole("button", { name: "Show the earliest period" }));
    },
};

export const ExpandedGroupOfBackupsEveryMinute: Story = {
    args: { hasBackupsEveryMinute: true },
    play: async ({ canvas }) => {
        await showList({ canvas });
        const expandButtons = await canvas.findAllByRole("button", { name: "Show the incremental backups" });
        await userEvent.click(expandButtons[0]);
    },
};

export const NotGrouped: Story = {
    play: showRunsTable,
};

export const NotGroupedSharded: Story = {
    args: { databaseType: "sharded" },
    play: showRunsTable,
};

export const NotGroupedLongValues: Story = {
    args: { hasLongValues: true },
    play: showRunsTable,
};

export const NotGroupedEmpty: Story = {
    args: { isEmpty: true },
    play: showWithoutGrouping,
};

export const NoMatchingBackups: Story = {
    play: async ({ canvas }) => {
        await userEvent.type(await canvas.findByRole("searchbox", { name: "Search by name" }), "No such task");
    },
};

export const LongRetentionPeriod: Story = {
    args: { retentionPeriodInDays: 90 },
    play: async ({ canvas }) => {
        await userEvent.click(await canvas.findByRole("button", { name: "Filter backups" }));
        await userEvent.click(await canvas.findByRole("button", { name: "Timespan" }));
    },
};

export const UnreachableNode: Story = {
    args: { hasUnreachableNode: true },
};

export const LoadError: Story = {
    args: { hasLoadError: true },
};

export const TableTimelineLoadError: Story = {
    args: { hasTimelineLoadError: true },
    play: showList,
};

export const DatabaseNotAvailable: Story = {
    args: { hasActiveDatabase: false },
};

export const ServerWide: Story = {
    args: { isServerWide: true },
};

export const ServerWideLongValues: Story = {
    args: { isServerWide: true, hasLongValues: true },
};

export const ServerWideManyTasks: Story = {
    args: { isServerWide: true, tasksCount: 100 },
};

export const ServerWideManyTasksOneDatabaseExpanded: Story = {
    args: { isServerWide: true, tasksCount: 100 },
    play: async ({ canvas }) => {
        const nodeA = await canvas.findByRole("group", { name: "Node A" });
        const [firstDatabase] = await within(nodeA).findAllByRole("button", { expanded: false });
        await userEvent.click(firstDatabase);
    },
};

export const ServerWideSharded: Story = {
    args: { isServerWide: true, databaseType: "sharded" },
};

export const ServerWideTable: Story = {
    args: { isServerWide: true },
    play: showList,
};

export const ServerWideNotGrouped: Story = {
    args: { isServerWide: true },
    play: showRunsTable,
};

export const ServerWideNotGroupedLongValues: Story = {
    args: { isServerWide: true, hasLongValues: true },
    play: showRunsTable,
};

export const ServerWideDatabaseFilter: Story = {
    args: { isServerWide: true },
    play: async ({ canvas }) => {
        await userEvent.click(await canvas.findByRole("button", { name: "Filter backups" }));
        await userEvent.click(await canvas.findByRole("button", { name: "Database" }));
    },
};

const SERVER_WIDE_DATABASE_NAMES = ["Orders", "Invoices", "Customers"];

const MANY_DATABASE_NAMES = [
    "Accounting",
    "Analytics",
    "Billing",
    "Catalog",
    "Customers",
    "Deliveries",
    "Documents",
    "Employees",
    "Events",
    "Finance",
    "Inventory",
    "Invoices",
    "Logistics",
    "Marketing",
    "Messages",
    "Notifications",
    "Orders",
    "Payments",
    "Products",
    "Reports",
    "Reviews",
    "Shipments",
    "Suppliers",
    "Support",
    "Warehouses",
];

type PlayContext = Pick<Parameters<Story["play"]>[0], "canvas">;

async function showList({ canvas }: PlayContext) {
    await userEvent.click(await canvas.findByRole("radio", { name: "List" }));
}

async function showWithoutGrouping({ canvas }: PlayContext) {
    await showList({ canvas });
    await userEvent.click(await canvas.findByRole("button", { name: /^Group by:/ }));
    await userEvent.click(await canvas.findByRole("radio", { name: "None" }));
    await userEvent.keyboard("{Escape}");
}

async function showRunsTable(context: PlayContext) {
    await showWithoutGrouping(context);
    await context.canvas.findByRole("table");
}

function commonInit({
    isServerWide,
    hasActiveDatabase,
    databaseType,
    securityClearance,
    databaseAccess,
    isEmpty,
    hasLongValues,
    hasBackupsEveryMinute,
    hasOnlyDailyBackup,
    hasUnreachableNode,
    hasLoadError,
    hasTimelineLoadError,
    tasksCount,
    retentionPeriodInDays,
}: BackupActivityStoryArgs) {
    const { cluster, accessManager } = mockStore;
    const { tasksService } = mockServices;

    tasksService.withBackupResult();

    const nodeTags = databaseType === "singleNode" ? ["A"] : ["A", "B", "C"];
    cluster.with_Cluster(nodeTags);

    const databaseNames = isServerWide
        ? initServerWideDatabases(getServerWideDatabaseNames(hasLongValues, tasksCount))
        : initActiveDatabase(databaseType, hasActiveDatabase);
    accessManager.with_securityClearance(securityClearance);
    accessManager.with_databaseAccess(
        Object.fromEntries(databaseNames.map((databaseName) => [databaseName, databaseAccess]))
    );

    if (hasLoadError) {
        tasksService.withBackupHistoryError();
    } else if (isEmpty) {
        tasksService.withBackupHistory(BackupHistoryStubs.emptyHistory(), retentionPeriodInDays);
    } else if (hasOnlyDailyBackup) {
        tasksService.withBackupHistory(
            BackupHistoryStubs.dailyBackupHistory({
                databaseNames,
                nodeTags,
                days: retentionPeriodInDays,
                isSharded: databaseType === "sharded",
            }),
            retentionPeriodInDays
        );
    } else if (tasksCount > 0) {
        tasksService.withBackupHistory(
            BackupHistoryStubs.manyTasksHistory({ databaseNames, nodeTags, tasksCount, days: retentionPeriodInDays }),
            retentionPeriodInDays
        );
    } else if (hasUnreachableNode) {
        tasksService.withBackupHistory(BackupHistoryStubs.historyWithUnreachableNode(), retentionPeriodInDays);
    } else {
        tasksService.withBackupHistory(
            BackupHistoryStubs.history({
                databaseNames,
                nodeTags,
                hasLongValues,
                isSharded: databaseType === "sharded",
                hasBackupsEveryMinute,
                days: hasBackupsEveryMinute ? 8 : undefined,
            }),
            retentionPeriodInDays
        );
    }

    if (hasTimelineLoadError) {
        tasksService.withBackupHistoryTimelineError();
    }
}

function getServerWideDatabaseNames(hasLongValues: boolean, tasksCount: number) {
    if (tasksCount > 0) {
        return MANY_DATABASE_NAMES;
    }

    return hasLongValues ? [LONG_DATABASE_NAME, ...SERVER_WIDE_DATABASE_NAMES] : SERVER_WIDE_DATABASE_NAMES;
}

function initServerWideDatabases(databaseNames: string[]) {
    mockStore.databases.withDatabases(
        databaseNames.map((name) => ({ ...DatabasesStubs.nonShardedClusterDatabase().toDto(), name }))
    );

    return databaseNames;
}

function initActiveDatabase(databaseType: DatabaseType, hasActiveDatabase: boolean) {
    if (!hasActiveDatabase) {
        mockStore.databases.withoutActiveDatabase();
        return [];
    }

    return [getActiveDatabase(databaseType).name];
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
