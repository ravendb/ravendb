import React from "react";
import { Meta, StoryObj } from "@storybook/react-webpack5";
import { userEvent } from "storybook/test";
import {
    databaseArgType,
    DatabaseType,
    withBootstrap5,
    withForceRerender,
    withStorybookContexts,
} from "test/storybookTestUtils";
import { mockStore } from "test/mocks/store/MockStore";
import { mockServices } from "test/mocks/services/MockServices";
import assertUnreachable from "components/utils/assertUnreachable";
import ImportCollectionFromCsv from "components/pages/database/tasks/importData/importFromCsv/ImportCollectionFromCsv";

interface ImportCollectionFromCsvStoryArgs {
    databaseType: DatabaseType;
    hasLongValues: boolean;
    hasValidationErrors: boolean;
    hasDetectedOptions: boolean;
}

const LONG_FILE_NAME =
    "northwind-orders-export-from-the-legacy-erp-system-including-all-historical-records-since-2015-final-v2.csv";

const LONG_COLLECTION_NAME = "NorthwindOrdersImportedFromTheLegacyErpSystemIncludingAllHistoricalRecordsSince2015";

const SEMICOLON_FILE_CONTENT = "# legacy export\nName;Title\nAndrew;'Vice President, Sales'";

function init({ databaseType }: ImportCollectionFromCsvStoryArgs) {
    const { accessManager, databases } = mockStore;
    const { tasksService } = mockServices;

    let db;
    switch (databaseType) {
        case "sharded":
            db = databases.withActiveDatabase_Sharded();
            break;
        case "cluster":
            db = databases.withActiveDatabase_NonSharded_Cluster();
            break;
        case "singleNode":
            db = databases.withActiveDatabase_NonSharded_SingleNode();
            break;
        default:
            assertUnreachable(databaseType);
    }

    accessManager.with_databaseAccess({ [db.name]: "DatabaseReadWrite" });
    tasksService.withImportCollectionFromCsv();
}

export default {
    title: "Pages/Tasks/Import Data/Import From CSV",
    decorators: [withStorybookContexts, withBootstrap5, withForceRerender],
    argTypes: {
        databaseType: databaseArgType,
    },
    args: {
        databaseType: "singleNode",
        hasLongValues: false,
        hasValidationErrors: false,
        hasDetectedOptions: false,
    },
    render: (args) => {
        init(args);
        return <ImportCollectionFromCsv />;
    },
    play: async ({ canvas, args }) => {
        if (args.hasValidationErrors) {
            await userEvent.click(await canvas.findByLabelText("Allow comments"));
            await userEvent.type(canvas.getByRole("textbox", { name: "Comment character" }), ",");
            await userEvent.click(canvas.getByRole("button", { name: /Import collection/ }));
        }
        if (args.hasLongValues) {
            await userEvent.upload(
                await canvas.findByTestId("file-input"),
                new File(["Name\nChai"], LONG_FILE_NAME, { type: "text/csv" })
            );
            await userEvent.type(canvas.getByPlaceholderText("e.g. Orders"), LONG_COLLECTION_NAME);
        }
        if (args.hasDetectedOptions) {
            await userEvent.upload(
                await canvas.findByTestId("file-input"),
                new File([SEMICOLON_FILE_CONTENT], "employees.csv", { type: "text/csv" })
            );
        }
    },
} satisfies Meta<ImportCollectionFromCsvStoryArgs>;

type Story = StoryObj<ImportCollectionFromCsvStoryArgs>;

export const Default: Story = {
    name: "Import From CSV",
};

export const Sharded: Story = {
    args: { databaseType: "sharded" },
};

export const LongValues: Story = {
    args: { hasLongValues: true },
};

export const ValidationErrors: Story = {
    args: { hasValidationErrors: true },
};

export const DetectedOptions: Story = {
    args: { hasDetectedOptions: true },
};
