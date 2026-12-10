import React from "react";
import { Meta, StoryObj } from "@storybook/react-webpack5";
import {
    databaseAccessArgType,
    databaseArgType,
    DatabaseType,
    securityClearanceArgType,
    withBootstrap5,
    withForceRerender,
    withStorybookContexts,
} from "test/storybookTestUtils";
import clusterTopologyManager from "common/shell/clusterTopologyManager";
import { mockServices } from "test/mocks/services/MockServices";
import { TasksStubs } from "test/stubs/TasksStubs";
import { BackupsPage } from "./BackupsPage";
import { mockStore } from "test/mocks/store/MockStore";
import assertUnreachable from "components/utils/assertUnreachable";
import SecurityClearance = Raven.Client.ServerWide.Operations.Certificates.SecurityClearance;

interface BackupsPageStoryArgs {
    isEmpty: boolean;
    isDisabled: boolean;
    isEncrypted: boolean;
    databaseType: DatabaseType;
    securityClearance: SecurityClearance;
    databaseAccess: databaseAccessLevel;
}

export default {
    title: "Pages/Tasks/Backups/Backups Page",
    decorators: [withStorybookContexts, withForceRerender, withBootstrap5],
    parameters: {
        design: {
            type: "figma",
            url: "https://www.figma.com/design/MJ7dtcrwfaTbzxZ9KdETUS/Pages---Backups?node-id=0-1&t=GpTL2Q8MFkRYsMfj-1",
        },
    },
    render: (args) => {
        commonInit(args);
        return <BackupsPage />;
    },
    argTypes: {
        databaseType: databaseArgType,
        securityClearance: securityClearanceArgType,
        databaseAccess: databaseAccessArgType,
    },
    args: {
        isEmpty: false,
        isDisabled: false,
        isEncrypted: false,
        databaseType: "cluster",
        securityClearance: "ClusterAdmin",
        databaseAccess: "DatabaseAdmin",
    },
} satisfies Meta<BackupsPageStoryArgs>;

type Story = StoryObj<BackupsPageStoryArgs>;

export const Default: Story = {};

export const Empty: Story = {
    args: { isEmpty: true },
};

export const Disabled: Story = {
    args: { isDisabled: true },
};

export const Encrypted: Story = {
    args: { isEncrypted: true },
};

export const Sharded: Story = {
    args: { databaseType: "sharded" },
};

export const DatabaseAdminAccess: Story = {
    args: { securityClearance: "ValidUser", databaseAccess: "DatabaseAdmin" },
};

export const ReadOnlyAccess: Story = {
    args: { securityClearance: "ValidUser", databaseAccess: "DatabaseRead" },
};

function commonInit({
    isEmpty,
    isDisabled,
    isEncrypted,
    databaseType,
    securityClearance,
    databaseAccess,
}: BackupsPageStoryArgs) {
    const { accessManager } = mockStore;
    const { tasksService } = mockServices;

    const db = initActiveDatabase(databaseType);
    accessManager.with_securityClearance(securityClearance);
    accessManager.with_databaseAccess({ [db.name]: databaseAccess });

    clusterTopologyManager.default.localNodeTag = ko.pureComputed(() => "A");

    if (isEmpty) {
        tasksService.withGetTasks((dto) => {
            dto.SubscriptionsCount = 0;
            dto.OngoingTasks = [];
            dto.PullReplications = [];
        });
        tasksService.withGetEtlProgress((dto) => {
            dto.Results = [];
        });
        tasksService.withGetManualBackup((x) => (x.Status = null));
        return;
    }

    tasksService.withGetTasks((x) => {
        const ongoingTask = TasksStubs.getPeriodicBackupListItem();
        if (isDisabled) {
            ongoingTask.TaskState = "Disabled";
        }
        if (isEncrypted) {
            ongoingTask.IsEncrypted = true;
        }
        x.OngoingTasks = [ongoingTask];
        x.PullReplications = [];
        x.SubscriptionsCount = 0;
    });
    tasksService.withGetEtlProgress();
    tasksService.withGetManualBackup();
}

function initActiveDatabase(databaseType: DatabaseType) {
    const { databases } = mockStore;

    switch (databaseType) {
        case "sharded":
            return databases.withActiveDatabase_Sharded();
        case "cluster":
            return databases.withActiveDatabase_NonSharded_Cluster();
        case "singleNode":
            return databases.withActiveDatabase_NonSharded_SingleNode();
        default:
            assertUnreachable(databaseType);
    }
}
