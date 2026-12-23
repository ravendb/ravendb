import React from "react";
import { composeStories } from "@storybook/react-webpack5";
import * as stories from "./stories/ImportDatabaseFromFile.stories";
import { act, rtlRender, waitFor } from "test/rtlTestUtils";
import { mockServices } from "test/mocks/services/MockServices";
import { mockStore } from "test/mocks/store/MockStore";
import { defaultTransformScript } from "./useImportFromFileForm";
import {
    adminDefaultDto,
    adminDefaultOperateOnTypes,
    adminDefaultRecordTypes,
    allConnectionStringTokens,
    allOngoingTaskTokens,
    allSettingTokens,
    operateOnTypesOf,
    recordTypesOf,
    without,
} from "./importFromFileTestUtils";

type ImportOptions = Raven.Client.Documents.Smuggler.DatabaseSmugglerImportOptions;
type DatabaseRecordItemType = Raven.Client.Documents.Smuggler.DatabaseRecordItemType;
type LicenseType = Raven.Server.Commercial.LicenseType;
type Rendered = ReturnType<typeof rtlRender>;

const { Default } = composeStories(stories);

const selectors = {
    importButton: /Import database/,
    commandButton: /Use import command/,
    fileInput: "file-input",
    noIncludeAlert: /At least one 'include' option must be checked/,
    licenseAlert: /Some data may not be imported/,
    accessAlert: /Some data cannot be imported/,
    limitWarning: "restricted-switch-warning",
};

const enterpriseAiOnlyFlags: Partial<LicenseStatus> = {
    HasGenAi: false,
    HasAiAgent: false,
};

const enterpriseOnlyFlags: Partial<LicenseStatus> = {
    HasEmbeddingsGeneration: false,
    HasPullReplicationAsHub: false,
    HasElasticSearchEtl: false,
    HasQueueEtl: false,
    HasSnowflakeEtl: false,
    HasOlapEtl: false,
    HasQueueSink: false,
    HasCdcSink: false,
    HasRemoteAttachments: false,
    HasDocumentsCompression: false,
    HasDataArchival: false,
    HasPostgreSqlIntegration: false,
};

const professionalOnlyFlags: Partial<LicenseStatus> = {
    HasExternalReplication: false,
    HasPullReplicationAsSink: false,
    HasPeriodicBackup: false,
    HasRavenEtl: false,
    HasSqlEtl: false,
    CanSetupDefaultRevisionsConfiguration: false,
    HasTimeSeriesRollupsAndRetention: false,
    HasClientConfiguration: false,
    HasSchemaValidation: false,
};

const licenseTiers: Partial<Record<LicenseType, Partial<LicenseStatus>>> = {
    Community: { ...enterpriseAiOnlyFlags, ...enterpriseOnlyFlags, ...professionalOnlyFlags },
    Professional: { ...enterpriseAiOnlyFlags, ...enterpriseOnlyFlags },
    Enterprise: enterpriseAiOnlyFlags,
};

const enterpriseDefaultRecordTypes: DatabaseRecordItemType[] = [
    ...allSettingTokens,
    ...without(allOngoingTaskTokens, "GenAiEtls", "AiAgents"),
    // AI connection strings stay: embeddings generation (Enterprise) still uses them
    ...allConnectionStringTokens,
    "IndexesHistory",
];

const professionalDefaultRecordTypes: DatabaseRecordItemType[] = [
    "Settings",
    "ConflictSolverConfig",
    "Client",
    "Revisions",
    "Refresh",
    "Expiration",
    "SchemaValidation",
    "TimeSeries",
    "Sorters",
    "Analyzers",
    "PeriodicBackups",
    "ExternalReplications",
    "RavenEtls",
    "SqlEtls",
    "SinkPullReplications",
    "RavenConnectionStrings",
    "SqlConnectionStrings",
    "IndexesHistory",
];

const communityDefaultRecordTypes: DatabaseRecordItemType[] = [
    "Settings",
    "ConflictSolverConfig",
    "Refresh",
    "Expiration",
    "Sorters",
    "Analyzers",
    "IndexesHistory",
];

const tasksMocks = () => ({
    importDatabaseFromFile: jest.mocked(mockServices.tasksService.mock.importDatabaseFromFile),
    validateSmugglerOptions: jest.mocked(mockServices.tasksService.mock.validateSmugglerOptions),
    getNextOperationId: jest.mocked(mockServices.tasksService.mock.getNextOperationId),
});

async function selectFile({ screen, user }: Rendered, name = "dump.ravendbdump") {
    const file = new File(["dump"], name);
    await user.upload(screen.getByTestId(selectors.fileInput), file);
    return file;
}

const getSwitch = ({ screen }: Rendered, label: string | RegExp) =>
    (screen.getByText(label, { selector: "label" }) as HTMLLabelElement).control;

const toggle = (rendered: Rendered, label: string | RegExp) => rendered.fireClick(getSwitch(rendered, label));

async function addCollections({ screen, fillInput, fireClick }: Rendered, text: string) {
    await fillInput(screen.getByRole("textbox", { name: "Collections to import" }), text);
    await fireClick(screen.getByRole("button", { name: /^Add$/ }));
}

async function clickImport({ screen, fireClick }: Rendered) {
    const button = screen.getByRole("button", { name: selectors.importButton });
    await waitFor(() => expect(button).toBeEnabled());
    await fireClick(button);
}

async function importAndGetDto(rendered: Rendered): Promise<ImportOptions> {
    await clickImport(rendered);
    const { importDatabaseFromFile } = tasksMocks();
    await waitFor(() => expect(importDatabaseFromFile).toHaveBeenCalledTimes(1));
    return importDatabaseFromFile.mock.calls[0][3];
}

async function expectImportRejected(rendered: Rendered) {
    await clickImport(rendered);
    const { importDatabaseFromFile, validateSmugglerOptions } = tasksMocks();
    await act(async () => {
        await Promise.resolve();
    });
    expect(validateSmugglerOptions).not.toHaveBeenCalled();
    expect(importDatabaseFromFile).not.toHaveBeenCalled();
}

function expectLocked(rendered: Rendered, labels: (string | RegExp)[]) {
    labels.forEach((label) => {
        const input = getSwitch(rendered, label);
        expect(input).toBeDisabled();
        expect(input).not.toBeChecked();
    });
}

function expectUsable(rendered: Rendered, labels: (string | RegExp)[]) {
    labels.forEach((label) => {
        const input = getSwitch(rendered, label);
        expect(input).toBeEnabled();
        expect(input).toBeChecked();
    });
}

describe("ImportDatabaseFromFile", () => {
    beforeEach(() => {
        const { importDatabaseFromFile, validateSmugglerOptions, getNextOperationId } = tasksMocks();
        importDatabaseFromFile.mockClear();
        validateSmugglerOptions.mockClear();
        getNextOperationId.mockClear();
    });

    describe("file selection", () => {
        it("keeps both action buttons disabled until a file is selected", async () => {
            const rendered = rtlRender(<Default />);
            const { screen } = rendered;

            expect(screen.getByRole("button", { name: selectors.importButton })).toBeDisabled();
            expect(screen.getByRole("button", { name: selectors.commandButton })).toBeDisabled();

            await selectFile(rendered);

            await waitFor(() => expect(screen.getByRole("button", { name: selectors.importButton })).toBeEnabled());
            expect(screen.getByRole("button", { name: selectors.commandButton })).toBeEnabled();
        });

        it("uploads the selected file together with the options", async () => {
            const rendered = rtlRender(<Default />);
            const file = await selectFile(rendered);

            await importAndGetDto(rendered);

            const { importDatabaseFromFile, validateSmugglerOptions, getNextOperationId } = tasksMocks();
            expect(validateSmugglerOptions).toHaveBeenCalledTimes(1);
            expect(getNextOperationId).toHaveBeenCalledTimes(1);
            expect(importDatabaseFromFile.mock.calls[0][2]).toBe(file);
        });

        it("rejects a snapshot file and never calls the server", async () => {
            const rendered = rtlRender(<Default />);
            await selectFile(rendered, "backup.ravendb-snapshot");

            await expectImportRejected(rendered);

            expect(rendered.screen.getByText(/RavenDB Snapshot file/)).toBeInTheDocument();
        });
    });

    describe("default DTO", () => {
        it("sends the admin defaults exactly when nothing is changed", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            await selectFile(rendered);

            const dto = await importAndGetDto(rendered);

            expect(dto).toEqual(adminDefaultDto);
        });

        it("omits Indexes and admin-only settings for a read-write user", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures databaseAccess="DatabaseReadWrite" />);
            await selectFile(rendered);

            const dto = await importAndGetDto(rendered);

            expect(operateOnTypesOf(dto)).toEqual(without(adminDefaultOperateOnTypes, "Indexes"));
            expect(recordTypesOf(dto)).toEqual([
                "Settings",
                "ConflictSolverConfig",
                "Refresh",
                "DocumentsCompression",
                "SchemaValidation",
                "DataArchival",
                "TimeSeries",
                "Sorters",
                "Analyzers",
                "PostgreSQLIntegration",
            ]);
            expect(rendered.screen.getByText(selectors.accessAlert)).toBeInTheDocument();
        });
    });

    describe("default DTO per license tier", () => {
        it("Enterprise AI / Developer: every feature licensed - record types collapse to None", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures licenseType="EnterpriseAi" />);
            await selectFile(rendered);

            const dto = await importAndGetDto(rendered);

            expect(recordTypesOf(dto)).toEqual(["None"]);
            expect(dto.IncludeArchived).toBe(true);
            expect(rendered.screen.queryByText(selectors.licenseAlert)).not.toBeInTheDocument();
        });

        it("Enterprise: emits everything except the AI-only tasks", async () => {
            const rendered = rtlRender(
                <Default hasAllLicenseFeatures licenseType="Enterprise" licenseOverrides={licenseTiers.Enterprise} />
            );
            await selectFile(rendered);

            const dto = await importAndGetDto(rendered);

            expect(recordTypesOf(dto)).toEqual(enterpriseDefaultRecordTypes);
            expect(dto.IncludeArchived).toBe(true);
            expect(rendered.screen.getByText(selectors.licenseAlert)).toBeInTheDocument();
        });

        it("Professional: emits only the Professional+ settings, tasks and connection strings", async () => {
            const rendered = rtlRender(
                <Default
                    hasAllLicenseFeatures
                    licenseType="Professional"
                    licenseOverrides={licenseTiers.Professional}
                />
            );
            await selectFile(rendered);

            const dto = await importAndGetDto(rendered);

            expect(recordTypesOf(dto)).toEqual(professionalDefaultRecordTypes);
            expect(dto.IncludeArchived).toBe(false);
            expect(rendered.screen.getByText(selectors.licenseAlert)).toBeInTheDocument();
        });

        it("Community: emits only the ungated settings - no tasks, no connection strings", async () => {
            const rendered = rtlRender(
                <Default hasAllLicenseFeatures licenseType="Community" licenseOverrides={licenseTiers.Community} />
            );
            await selectFile(rendered);

            const dto = await importAndGetDto(rendered);

            expect(recordTypesOf(dto)).toEqual(communityDefaultRecordTypes);
            expect(dto.IncludeArchived).toBe(false);
            expect(operateOnTypesOf(dto)).toEqual(adminDefaultOperateOnTypes);
            expect(rendered.screen.getByText(selectors.licenseAlert)).toBeInTheDocument();
        });

        it("keeps restricted tasks out after Reset to default re-enables 'include all tasks'", async () => {
            const rendered = rtlRender(
                <Default
                    hasAllLicenseFeatures
                    licenseType="Professional"
                    licenseOverrides={licenseTiers.Professional}
                />
            );
            await selectFile(rendered);

            await rendered.fireClick(rendered.screen.getByRole("button", { name: /Reset to default/ }));

            const dto = await importAndGetDto(rendered);
            expect(recordTypesOf(dto)).toIncludeSameMembers([...professionalDefaultRecordTypes, "QueueSinks"]);
        });

        it("lists every allowed record type when the user asks for everything", async () => {
            const rendered = rtlRender(
                <Default
                    hasAllLicenseFeatures
                    licenseType="Professional"
                    licenseOverrides={licenseTiers.Professional}
                />
            );
            const { screen, fireClick } = rendered;
            await selectFile(rendered);

            await fireClick(screen.getByRole("button", { name: /Reset to default/ }));
            await fireClick(screen.getByRole("button", { name: /Import all settings/ }));

            const dto = await importAndGetDto(rendered);
            expect(recordTypesOf(dto)).toIncludeSameMembers([
                ...professionalDefaultRecordTypes,
                "LockMode",
                "QueueSinks",
            ]);
        });

        it("re-applies the gating when the license status arrives after mount", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures licenseType="EnterpriseAi" />);
            await selectFile(rendered);

            await act(async () => {
                mockStore.license.with_License({ Type: "Community", ...licenseTiers.Community });
            });

            const dto = await importAndGetDto(rendered);

            expect(recordTypesOf(dto)).toEqual(communityDefaultRecordTypes);
            expect(dto.IncludeArchived).toBe(false);
        });
    });

    describe("locking and restrictions in the UI", () => {
        it("keeps every option locked until a file is selected", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);

            expect(getSwitch(rendered, "Include Documents")).toBeDisabled();
            expect(getSwitch(rendered, "Include Indexes")).toBeDisabled();
            expect(getSwitch(rendered, /Use transform script/)).toBeDisabled();

            await selectFile(rendered);

            expect(getSwitch(rendered, "Include Documents")).toBeEnabled();
            expect(getSwitch(rendered, "Include Indexes")).toBeEnabled();
            expect(getSwitch(rendered, /Use transform script/)).toBeEnabled();
        });

        it("Community: locks the licensed document toggle and settings rows, leaves the rest usable", async () => {
            const rendered = rtlRender(
                <Default hasAllLicenseFeatures licenseType="Community" licenseOverrides={licenseTiers.Community} />
            );
            await selectFile(rendered);

            expectLocked(rendered, ["Include Archived Documents"]);
            expectUsable(rendered, ["Include Expired Documents", "Include Documents"]);

            expectLocked(rendered, [
                "Client Configuration",
                "Revisions Configuration",
                "Documents Compression",
                "Document Schema",
                "Data Archival",
                "Time Series Configuration",
                "PostgreSQL Integration",
            ]);
            expectUsable(rendered, [
                "Settings",
                "Conflict Solver Configuration",
                "Document Refresh",
                "Document Expiration",
                "Custom Sorters",
                "Custom Analyzers",
            ]);
        });

        it("Professional: locks the Enterprise-only tasks and connection strings in the customize panel", async () => {
            const rendered = rtlRender(
                <Default
                    hasAllLicenseFeatures
                    licenseType="Professional"
                    licenseOverrides={licenseTiers.Professional}
                />
            );
            const { screen } = rendered;
            await selectFile(rendered);

            expect(screen.getByRole("button", { name: /Reset to default/ })).toBeInTheDocument();

            expectLocked(rendered, [
                "Snowflake ETLs",
                "OLAP ETLs",
                "Elasticsearch ETLs",
                /^Queue ETLs/,
                "Replication Hubs",
                "Embeddings Generation",
                "GenAI",
                "CDC Sinks",
                "AI Agents",
                "Remote Attachments",
            ]);
            expectUsable(rendered, [
                "Periodic Backups",
                "External Replications",
                "RavenDB ETLs",
                "SQL ETLs",
                "Replication Sinks",
            ]);

            expectLocked(rendered, [
                "Snowflake Connection Strings",
                "OLAP Connection Strings",
                "Elasticsearch Connection Strings",
                /^Queue Connection Strings/,
                "AI Connection Strings",
            ]);
            expectUsable(rendered, ["RavenDB Connection Strings", "SQL Connection Strings"]);

            expect(screen.getAllByTestId("license-restricted-badge")).toHaveLength(19);
        });

        it("keeps tasks restricted after mount unchecked when the customized tasks are reset to default", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures licenseType="EnterpriseAi" />);
            const { screen, fireClick } = rendered;
            await selectFile(rendered);

            await act(async () => {
                mockStore.license.with_License({ Type: "Community", ...licenseTiers.Community });
            });
            const customizeTasksButton = screen.getByRole("button", { name: /Reset to default/ });
            await fireClick(customizeTasksButton);
            await fireClick(customizeTasksButton);

            expect(getSwitch(rendered, "OLAP ETLs")).not.toBeChecked();
            expect(getSwitch(rendered, "OLAP Connection Strings")).not.toBeChecked();
        });

        it("locks only the rows of a single missing feature and drops just those from the DTO", async () => {
            const rendered = rtlRender(
                <Default hasAllLicenseFeatures licenseType="Enterprise" licenseOverrides={{ HasSqlEtl: false }} />
            );
            const { screen } = rendered;
            await selectFile(rendered);

            expectLocked(rendered, ["SQL ETLs", "SQL Connection Strings"]);
            expectUsable(rendered, ["RavenDB ETLs", "Snowflake ETLs", "RavenDB Connection Strings"]);
            expect(screen.getAllByTestId("license-restricted-badge")).toHaveLength(2);

            const dto = await importAndGetDto(rendered);
            expect(recordTypesOf(dto)).toEqual([
                ...without(
                    [...allSettingTokens, ...allOngoingTaskTokens, ...allConnectionStringTokens],
                    "SqlEtls",
                    "SqlConnectionStrings"
                ),
                "IndexesHistory",
            ]);
        });

        it("sharded database: locks the tasks the shards cannot run and PostgreSQL, keeps connection strings", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures isSharded />);
            const { screen } = rendered;
            await selectFile(rendered);

            expectLocked(rendered, [
                /^Queue ETLs/,
                "Replication Hubs",
                "Replication Sinks",
                "GenAI",
                "CDC Sinks",
                "AI Agents",
                "Remote Attachments",
                "PostgreSQL Integration",
            ]);
            expectUsable(rendered, [
                "Periodic Backups",
                "RavenDB ETLs",
                "Elasticsearch ETLs",
                "Embeddings Generation",
                /^Queue Connection Strings/,
                "AI Connection Strings",
                "Documents Compression",
            ]);

            expect(screen.queryAllByTestId("license-restricted-badge")).toHaveLength(0);
            expect(screen.getByText(selectors.accessAlert)).toBeInTheDocument();
            expect(screen.queryByText(selectors.licenseAlert)).not.toBeInTheDocument();

            const dto = await importAndGetDto(rendered);
            expect(recordTypesOf(dto)).toEqual([
                ...without(allSettingTokens, "PostgreSQLIntegration"),
                ...without(
                    allOngoingTaskTokens,
                    "QueueEtls",
                    "HubPullReplications",
                    "SinkPullReplications",
                    "GenAiEtls",
                    "CdcSinks",
                    "AiAgents",
                    "RemoteAttachments"
                ),
                ...allConnectionStringTokens,
                "IndexesHistory",
            ]);
        });

        it("read-write access: locks every task and connection string without a license badge", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures databaseAccess="DatabaseReadWrite" />);
            const { screen } = rendered;
            await selectFile(rendered);

            expectLocked(rendered, [
                "Periodic Backups",
                "RavenDB ETLs",
                "Replication Hubs",
                "RavenDB Connection Strings",
            ]);
            expect(screen.getByRole("checkbox", { name: "Select all ongoing tasks" })).toBeDisabled();
            expect(screen.getByRole("checkbox", { name: "Select all connection strings" })).toBeDisabled();
            expect(screen.queryAllByTestId("license-restricted-badge")).toHaveLength(0);
        });
    });

    describe("documents and extensions", () => {
        it("drops Documents and cascades Attachments off when documents are excluded", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            await selectFile(rendered);

            await toggle(rendered, "Include Documents");

            expect(getSwitch(rendered, "Include Attachments")).not.toBeChecked();
            const dto = await importAndGetDto(rendered);
            expect(operateOnTypesOf(dto)).toEqual(without(adminDefaultOperateOnTypes, "Documents", "Attachments"));
        });

        it("maps the three document flags one to one", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            await selectFile(rendered);

            await toggle(rendered, /Include Artificial Documents/);
            await toggle(rendered, "Include Archived Documents");
            await toggle(rendered, "Include Expired Documents");

            const dto = await importAndGetDto(rendered);
            expect(dto.IncludeArtificial).toBe(true);
            expect(dto.IncludeArchived).toBe(false);
            expect(dto.IncludeExpired).toBe(false);
            expect(operateOnTypesOf(dto)).toEqual(adminDefaultOperateOnTypes);
        });

        it("sends the hand-typed collection list when collections are customized", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick } = rendered;
            await selectFile(rendered);

            await fireClick(screen.getByRole("button", { name: /Customize imported collections/ }));
            await addCollections(rendered, "Orders");
            await waitFor(() => expect(getSwitch(rendered, "Orders")).toBeChecked());

            const dto = await importAndGetDto(rendered);
            expect(dto.Collections).toEqual(["Orders"]);
        });

        it("keeps a switched-off collection on the list but leaves it out of the import", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick } = rendered;
            await selectFile(rendered);

            await fireClick(screen.getByRole("button", { name: /Customize imported collections/ }));
            await addCollections(rendered, "Orders, Employees");
            await waitFor(() => expect(getSwitch(rendered, "Employees")).toBeChecked());

            await toggle(rendered, "Orders");

            expect(getSwitch(rendered, "Orders")).not.toBeChecked();
            const dto = await importAndGetDto(rendered);
            expect(dto.Collections).toEqual(["Employees"]);
        });

        it("switches every listed collection off and back on with Select all", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick } = rendered;
            await selectFile(rendered);

            await fireClick(screen.getByRole("button", { name: /Customize imported collections/ }));
            await addCollections(rendered, "Orders, Employees");
            await waitFor(() => expect(getSwitch(rendered, "Employees")).toBeChecked());

            const selectAll = document.getElementById("select-all-collections");
            expect(selectAll).toBeChecked();

            await fireClick(selectAll);
            expect(getSwitch(rendered, "Orders")).not.toBeChecked();
            expect(getSwitch(rendered, "Employees")).not.toBeChecked();

            await fireClick(selectAll);
            expect(getSwitch(rendered, "Orders")).toBeChecked();

            const dto = await importAndGetDto(rendered);
            expect(dto.Collections).toEqual(["Orders", "Employees"]);
        });

        it("adds each comma-separated name once, ignoring blanks and repeats", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick } = rendered;
            await selectFile(rendered);

            await fireClick(screen.getByRole("button", { name: /Customize imported collections/ }));
            await addCollections(rendered, " Orders, Employees,, orders ,");

            expect(await screen.findByText("Orders")).toBeInTheDocument();
            expect(screen.getByText("Employees")).toBeInTheDocument();

            const dto = await importAndGetDto(rendered);
            expect(dto.Collections).toEqual(["Orders", "Employees"]);
        });

        it("asks for a name and keeps the list empty when only blanks and commas are added", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick } = rendered;
            await selectFile(rendered);

            await fireClick(screen.getByRole("button", { name: /Customize imported collections/ }));
            await addCollections(rendered, " ,, ");

            expect(await screen.findByText("Enter a collection name")).toBeInTheDocument();
            expect(screen.getByText(/No collections added/)).toBeInTheDocument();
        });

        it("adds the new names and leaves names already on the list in the field with an error", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick } = rendered;
            await selectFile(rendered);

            await fireClick(screen.getByRole("button", { name: /Customize imported collections/ }));
            await addCollections(rendered, "Orders, Employees");
            expect(await screen.findByText("Orders")).toBeInTheDocument();

            await addCollections(rendered, "orders, Products, EMPLOYEES");

            expect(await screen.findByText('"orders", "EMPLOYEES" are already on the list')).toBeInTheDocument();
            expect(screen.getByText("Products")).toBeInTheDocument();
            expect(screen.getByRole("textbox", { name: "Collections to import" })).toHaveValue("orders, EMPLOYEES");
            expect(screen.queryByText("orders")).not.toBeInTheDocument();

            const dto = await importAndGetDto(rendered);
            expect(dto.Collections).toEqual(["Orders", "Employees", "Products"]);
        });

        it("adds nothing when every name is already on the list", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick } = rendered;
            await selectFile(rendered);

            await fireClick(screen.getByRole("button", { name: /Customize imported collections/ }));
            await addCollections(rendered, "Orders");
            expect(await screen.findByText("Orders")).toBeInTheDocument();

            await addCollections(rendered, "orders");

            expect(await screen.findByText('"orders" is already on the list')).toBeInTheDocument();
            expect(screen.getByRole("textbox", { name: "Collections to import" })).toHaveValue("orders");
        });

        it("checks the current list when names are added with Enter more than once", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick, fillInput, user } = rendered;
            await selectFile(rendered);

            await fireClick(screen.getByRole("button", { name: /Customize imported collections/ }));
            const input = screen.getByRole("textbox", { name: "Collections to import" });

            await fillInput(input, "Orders, Employees");
            await user.keyboard("{Enter}");
            await waitFor(() => expect(getSwitch(rendered, "Employees")).toBeChecked());

            await fillInput(input, "orders, Products");
            await user.keyboard("{Enter}");

            expect(await screen.findByText('"orders" is already on the list')).toBeInTheDocument();
            expect(getSwitch(rendered, "Orders")).toBeChecked();
            expect(getSwitch(rendered, "Employees")).toBeChecked();
            expect(getSwitch(rendered, "Products")).toBeChecked();

            const dto = await importAndGetDto(rendered);
            expect(dto.Collections).toEqual(["Orders", "Employees", "Products"]);
        });

        it("ignores the listed names when switching back to importing all collections", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick } = rendered;
            await selectFile(rendered);

            await fireClick(screen.getByRole("button", { name: /Customize imported collections/ }));
            await addCollections(rendered, "Orders");
            expect(await screen.findByText("Orders")).toBeInTheDocument();

            await fireClick(screen.getByRole("button", { name: /Import all collections/ }));

            await waitFor(() =>
                expect(screen.queryByRole("textbox", { name: "Collections to import" })).not.toBeInTheDocument()
            );
            const dto = await importAndGetDto(rendered);
            expect(dto.Collections).toBeNull();
        });

        it("turns a pasted multi-line list into comma-separated names", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick, user } = rendered;
            await selectFile(rendered);

            await fireClick(screen.getByRole("button", { name: /Customize imported collections/ }));
            const input = screen.getByRole("textbox", { name: "Collections to import" });
            await user.click(input);
            await user.paste("Orders\r\nEmployees\n\nCompanies");

            await waitFor(() => expect(input).toHaveValue("Orders, Employees, Companies"));
        });

        it("clears the error when a multi-line list is pasted", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick, user } = rendered;
            await selectFile(rendered);

            await fireClick(screen.getByRole("button", { name: /Customize imported collections/ }));
            await addCollections(rendered, ",");
            expect(await screen.findByText("Enter a collection name")).toBeInTheDocument();

            const input = screen.getByRole("textbox", { name: "Collections to import" });
            await user.clear(input);
            await user.paste("Orders\nEmployees");

            await waitFor(() => expect(screen.queryByText("Enter a collection name")).not.toBeInTheDocument());
        });
    });

    describe("configuration", () => {
        it("drops IndexesHistory from the whole record when index history is unchecked", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            await selectFile(rendered);

            await toggle(rendered, "Include Index History");

            const dto = await importAndGetDto(rendered);
            expect(recordTypesOf(dto)).toEqual(without(adminDefaultRecordTypes, "IndexesHistory"));
            expect(operateOnTypesOf(dto)).toEqual(adminDefaultOperateOnTypes);
        });

        it("turns Remove Analyzers into a flag and Indexes off cascades it back", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            await selectFile(rendered);

            await toggle(rendered, "Remove Analyzers");
            expect(getSwitch(rendered, "Remove Analyzers")).toBeChecked();

            await toggle(rendered, "Include Indexes");
            expect(getSwitch(rendered, "Remove Analyzers")).not.toBeChecked();

            const dto = await importAndGetDto(rendered);
            expect(dto.RemoveAnalyzers).toBe(false);
            expect(operateOnTypesOf(dto)).toEqual(without(adminDefaultOperateOnTypes, "Indexes"));
        });

        it("lists every setting explicitly when tasks are excluded", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            await selectFile(rendered);

            await toggle(rendered, /Include Connection Strings & Ongoing Tasks/);

            const dto = await importAndGetDto(rendered);
            expect(recordTypesOf(dto)).toEqual([...allSettingTokens, "LockMode", "IndexesHistory"]);
        });

        it("emits only the checked tasks once ongoing tasks are customized", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick } = rendered;
            await selectFile(rendered);

            await fireClick(screen.getAllByRole("button", { name: /^Customize$/ })[0]);
            await fireClick(screen.getByRole("checkbox", { name: "Select all ongoing tasks" }));
            await toggle(rendered, "RavenDB ETLs");

            const dto = await importAndGetDto(rendered);
            expect(recordTypesOf(dto)).toEqual([
                ...allSettingTokens,
                "RavenEtls",
                ...allConnectionStringTokens,
                "LockMode",
                "IndexesHistory",
            ]);
        });

        it("returns to None after Reset to default", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick } = rendered;
            await selectFile(rendered);

            await fireClick(screen.getAllByRole("button", { name: /^Customize$/ })[0]);
            await toggle(rendered, "RavenDB ETLs");
            await fireClick(screen.getByRole("button", { name: /Reset to default/ }));

            const dto = await importAndGetDto(rendered);
            expect(recordTypesOf(dto)).toEqual(["None"]);
        });

        it("emits only the checked settings once settings are customized", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick } = rendered;
            await selectFile(rendered);

            await fireClick(screen.getAllByRole("button", { name: /^Customize$/ })[1]);
            await fireClick(screen.getByRole("checkbox", { name: "Select all database settings" }));
            await toggle(rendered, "Custom Sorters");

            const dto = await importAndGetDto(rendered);
            expect(recordTypesOf(dto)).toEqual([
                "Sorters",
                ...allOngoingTaskTokens,
                ...allConnectionStringTokens,
                "QueueSinks",
                "IndexesHistory",
            ]);
        });

        it("blocks the import when nothing is left to include", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick } = rendered;
            await selectFile(rendered);

            const documentsBulk = screen.getByRole("button", { name: "Select all" });
            const entitiesBulk = screen.getByRole("button", { name: "Deselect all" });
            await fireClick(documentsBulk);
            expect(documentsBulk).toHaveTextContent("Deselect all");
            await fireClick(documentsBulk);
            await fireClick(entitiesBulk);
            expect(entitiesBulk).toHaveTextContent("Select all");
            await fireClick(screen.getAllByRole("button", { name: /^Customize$/ })[1]);
            await fireClick(screen.getByRole("checkbox", { name: "Select all database settings" }));

            expect(screen.getByText(selectors.noIncludeAlert)).toBeInTheDocument();
            expect(screen.getByRole("button", { name: selectors.importButton })).toBeDisabled();
            expect(tasksMocks().importDatabaseFromFile).not.toHaveBeenCalled();
        });
    });

    describe("processing", () => {
        it("sends the transform script only while the toggle is on", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            await selectFile(rendered);

            await toggle(rendered, /Use transform script/);

            const dto = await importAndGetDto(rendered);
            expect(dto.TransformScript).toBe(defaultTransformScript);
            expect(tasksMocks().validateSmugglerOptions.mock.calls[0][0]).toEqual({
                TransformScript: defaultTransformScript,
            });
        });

        it("casts the max read ops input to a number", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fillInput } = rendered;
            await selectFile(rendered);

            await toggle(rendered, "Set max read operations per second");
            await fillInput(screen.getByPlaceholderText("Max read operations per second"), "500");

            const dto = await importAndGetDto(rendered);
            expect(dto.MaxReadOpsPerSecond).toBe(500);
        });

        it("refuses to import with max read ops enabled but empty", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            await selectFile(rendered);

            await toggle(rendered, "Set max read operations per second");

            await expectImportRejected(rendered);
            expect(rendered.screen.getByText("Required")).toBeInTheDocument();
        });

        it("sends the encryption key only when the file is marked encrypted", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fillInput } = rendered;
            await selectFile(rendered);

            await toggle(rendered, "Imported file is encrypted");
            await fillInput(screen.getByPlaceholderText("Key"), "c2VjcmV0");

            const dto = await importAndGetDto(rendered);
            expect(dto.EncryptionKey).toBe("c2VjcmV0");
        });

        it("refuses to import an encrypted file without a key", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            await selectFile(rendered);

            await toggle(rendered, "Imported file is encrypted");

            await expectImportRejected(rendered);
            expect(rendered.screen.getByText("Required")).toBeInTheDocument();
        });
    });

    describe("license limits", () => {
        async function expectLimitPopover({ screen, user }: Rendered, warningIcon: HTMLElement, message: RegExp) {
            await user.hover(warningIcon.closest("div"));
            expect(await screen.findByText(message)).toBeInTheDocument();
        }

        it("explains the subscription limit of a limited license", async () => {
            const rendered = rtlRender(<Default />);

            const [subscriptionsWarning] = rendered.screen.getAllByTestId(selectors.limitWarning);
            await expectLimitPopover(
                rendered,
                subscriptionsWarning,
                /limits subscriptions to 3 per database and 15 per cluster/
            );
        });

        it("explains the sorter and analyzer limits in the customized settings list", async () => {
            const rendered = rtlRender(<Default />);
            const { screen, fireClick } = rendered;
            await selectFile(rendered);
            await fireClick(screen.getAllByRole("button", { name: /^Customize$/ })[1]);

            const [, sortersWarning, analyzersWarning] = screen.getAllByTestId(selectors.limitWarning);
            await expectLimitPopover(
                rendered,
                sortersWarning,
                /limits custom sorters to 1 per database and 5 per cluster/
            );
            await expectLimitPopover(
                rendered,
                analyzersWarning,
                /limits custom analyzers to 1 per database and 5 per cluster/
            );
        });

        it("shows no limit warnings for an unlimited license", async () => {
            const rendered = rtlRender(<Default hasAllLicenseFeatures />);
            const { screen, fireClick } = rendered;
            await selectFile(rendered);
            await fireClick(screen.getAllByRole("button", { name: /^Customize$/ })[1]);

            expect(screen.queryAllByTestId(selectors.limitWarning)).toHaveLength(0);
        });
    });
});
