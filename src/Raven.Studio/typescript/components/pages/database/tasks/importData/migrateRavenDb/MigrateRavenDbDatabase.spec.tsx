import React from "react";
import { composeStories } from "@storybook/react-webpack5";
import { act, rtlRender, waitFor } from "test/rtlTestUtils";
import { mockServices } from "test/mocks/services/MockServices";
import { TasksStubs } from "test/stubs/TasksStubs";
import { mockJQueryError } from "test/mocks/utils";
import notificationCenter from "common/notifications/notificationCenter";
import * as stories from "components/pages/database/tasks/importData/migrateRavenDb/stories/MigrateRavenDbDatabase.stories";

type BuildInfoWithResourceNames = Raven.Server.Smuggler.Migration.BuildInfoWithResourceNames;
type Rendered = ReturnType<typeof rtlRender>;

const { Default, Sharded, NoOperator, LegacyServer, ServerError, EmptyDatabase } = composeStories(stories);

const SERVER_URL = "http://raven-old-1:8080";
const OTHER_SERVER_URL = "https://raven-old-2:8080";

const LEGACY_BUILD_INFO: BuildInfoWithResourceNames = {
    ...TasksStubs.remoteServerBuildInfo(),
    MajorVersion: "V35",
    BuildVersion: 35286,
    ProductVersion: "3.5",
    FullVersion: "",
};

const tasksMocks = () => ({
    getRemoteServerBuildInfo: jest.mocked(mockServices.tasksService.mock.getRemoteServerBuildInfo),
    migrateRavenDbDatabase: jest.mocked(mockServices.tasksService.mock.migrateRavenDbDatabase),
});

const getSwitch = ({ screen }: Rendered, label: string) => screen.getByLabelText(label);

async function typeServerUrl({ screen, fillInput }: Rendered, url: string) {
    await fillInput(screen.getByRole("combobox", { name: "Server URL" }), url);
}

async function detectVersion(rendered: Rendered, url = SERVER_URL) {
    await typeServerUrl(rendered, url);
    await act(() => jest.advanceTimersByTimeAsync(700));
}

async function selectDatabase({ screen, fillInput }: Rendered) {
    await fillInput(screen.getByRole("combobox", { name: "Database name" }), "Northwind");
}

describe("MigrateRavenDbDatabase", () => {
    let monitorOperation: jest.SpyInstance;

    beforeEach(() => {
        jest.useFakeTimers();
        monitorOperation = jest
            .spyOn(notificationCenter.instance, "monitorOperation")
            .mockImplementation(() => $.Deferred());
        tasksMocks().getRemoteServerBuildInfo.mockClear();
        tasksMocks().migrateRavenDbDatabase.mockClear();
    });

    afterEach(() => {
        monitorOperation.mockRestore();
        jest.useRealTimers();
    });

    it("detects the source version, migrates the chosen database and shows the migration progress", async () => {
        const rendered = rtlRender(<Default />);
        const { screen, fillInput, fireClick } = rendered;

        expect(getSwitch(rendered, "Include Documents")).toBeDisabled();

        await detectVersion(rendered);

        expect(await screen.findByText("7.1.3")).toBeInTheDocument();
        const migrateButton = screen.getByRole("button", { name: /Migrate database/ });
        expect(getSwitch(rendered, "Include Documents")).toBeDisabled();
        expect(migrateButton).toBeDisabled();

        await fillInput(screen.getByRole("combobox", { name: "Database name" }), "Northwind");
        expect(getSwitch(rendered, "Include Documents")).toBeEnabled();
        await waitFor(() => expect(migrateButton).toBeEnabled());
        await fireClick(migrateButton);

        const { migrateRavenDbDatabase } = tasksMocks();
        await waitFor(() => expect(migrateRavenDbDatabase).toHaveBeenCalledTimes(1));
        const [databaseName, dto] = migrateRavenDbDatabase.mock.calls[0];
        expect(dto.ServerUrl).toBe(SERVER_URL);
        expect(dto.MigrationSettings.DatabaseName).toBe("Northwind");
        expect(dto.BuildMajorVersion).toBe("V7");
        await waitFor(() => expect(monitorOperation).toHaveBeenCalledWith(databaseName, 1234, expect.any(Function)));
        expect(await screen.findByRole("heading", { name: /Database migration/ })).toBeInTheDocument();
    });

    it("aborts a running migration and shows it as canceled", async () => {
        const operation = $.Deferred();
        monitorOperation.mockImplementation(() => operation);
        const killOperation = jest.mocked(mockServices.databasesService.mock.killOperation);
        const rendered = rtlRender(<Default />);
        const { screen, fillInput, fireClick } = rendered;

        await detectVersion(rendered);
        await fillInput(screen.getByRole("combobox", { name: "Database name" }), "Northwind");
        const migrateButton = screen.getByRole("button", { name: /Migrate database/ });
        await waitFor(() => expect(migrateButton).toBeEnabled());
        await fireClick(migrateButton);

        await fireClick(await screen.findByRole("button", { name: /Abort/ }));
        const abortButtons = await screen.findAllByRole("button", { name: /Abort/ });
        await fireClick(abortButtons[abortButtons.length - 1]);

        const [databaseName] = tasksMocks().migrateRavenDbDatabase.mock.calls[0];
        await waitFor(() => expect(killOperation).toHaveBeenCalledWith(databaseName, 1234));

        act(() => {
            operation.reject({ Message: "The operation was canceled" });
        });
        expect(await screen.findByText("Canceled")).toBeInTheDocument();
        expect(screen.queryByText("Failed")).not.toBeInTheDocument();
    });

    it("keeps the result of a newer migration when an older one finishes", async () => {
        const firstOperation = $.Deferred();
        const secondOperation = $.Deferred();
        monitorOperation.mockImplementationOnce(() => firstOperation).mockImplementationOnce(() => secondOperation);
        const rendered = rtlRender(<Default />);
        const { screen, fillInput, fireClick } = rendered;

        await detectVersion(rendered);
        await fillInput(screen.getByRole("combobox", { name: "Database name" }), "Northwind");
        const migrateButton = screen.getByRole("button", { name: /Migrate database/ });
        await waitFor(() => expect(migrateButton).toBeEnabled());
        await fireClick(migrateButton);
        const [closeButton] = await screen.findAllByRole("button", { name: "Close" });
        await fireClick(closeButton);
        await waitFor(() => expect(migrateButton).toBeEnabled());
        await fireClick(migrateButton);
        await waitFor(() => expect(monitorOperation).toHaveBeenCalledTimes(2));

        act(() => {
            firstOperation.resolve({ Messages: [] });
        });

        expect(await screen.findByText("In progress")).toBeInTheDocument();
        expect(screen.queryByText("Completed")).not.toBeInTheDocument();
    });

    it("disables the toggles the source version does not support", async () => {
        const rendered = rtlRender(<Default sourceVersion="V54" />);

        await detectVersion(rendered);

        expect(await rendered.screen.findByText("5.4.121")).toBeInTheDocument();
        await selectDatabase(rendered);
        expect(getSwitch(rendered, "Include Time Series")).toBeEnabled();
        expect(getSwitch(rendered, "Include Time Series Deleted Ranges")).toBeDisabled();
    });

    it("disables Index History on a source without index history", async () => {
        const rendered = rtlRender(<Default sourceVersion="V41" />);

        await detectVersion(rendered);

        expect(await rendered.screen.findByText("4.1.10")).toBeInTheDocument();
        await selectDatabase(rendered);
        expect(getSwitch(rendered, "Include Index History")).toBeDisabled();
        expect(getSwitch(rendered, "Include Index History")).not.toBeChecked();
    });

    it("marks the tasks a 5.4 source cannot have and migrates the record types it knows", async () => {
        const rendered = rtlRender(<Default sourceVersion="V54" />);
        const { screen, fireClick } = rendered;
        await detectVersion(rendered);
        expect(await screen.findByText("5.4.121")).toBeInTheDocument();
        await selectDatabase(rendered);

        const [customizeTasksButton] = screen.getAllByRole("button", { name: "Customize" });
        await fireClick(customizeTasksButton);

        expect(getSwitch(rendered, "GenAI")).toBeDisabled();
        expect(getSwitch(rendered, "Queue ETLs (Kafka, RabbitMQ, Azure Queue Storage, Amazon SQS)")).toBeEnabled();

        await fireClick(screen.getByRole("button", { name: "Reset to default" }));
        const migrateButton = screen.getByRole("button", { name: /Migrate database/ });
        await waitFor(() => expect(migrateButton).toBeEnabled());
        await fireClick(migrateButton);

        const { migrateRavenDbDatabase } = tasksMocks();
        await waitFor(() => expect(migrateRavenDbDatabase).toHaveBeenCalledTimes(1));
        const [, dto] = migrateRavenDbDatabase.mock.calls[0];
        const recordTypes = dto.MigrationSettings.OperateOnDatabaseRecordTypes.split(",");
        expect(recordTypes).toEqual(expect.arrayContaining(["Settings", "Revisions", "QueueEtls"]));
        expect(recordTypes).not.toContain("GenAiEtls");
        expect(recordTypes).not.toContain("IndexesHistory");
    });

    it("warns when document extensions are migrated without the documents", async () => {
        const rendered = rtlRender(<Default />);
        await detectVersion(rendered);
        expect(await rendered.screen.findByText("7.1.3")).toBeInTheDocument();
        await selectDatabase(rendered);

        await rendered.fireClick(getSwitch(rendered, "Include Documents"));

        expect(
            rendered.screen.getByText(
                /You are migrating Counters, Time Series, Revisions data without including the Documents/
            )
        ).toBeInTheDocument();
    });

    it("locks the sections again as soon as the server url changes", async () => {
        const rendered = rtlRender(<Default />);
        await detectVersion(rendered);
        expect(await rendered.screen.findByText("7.1.3")).toBeInTheDocument();

        await typeServerUrl(rendered, OTHER_SERVER_URL);

        expect(rendered.screen.queryByText("7.1.3")).not.toBeInTheDocument();
        expect(getSwitch(rendered, "Include Documents")).toBeDisabled();
    });

    it("ignores the response of an older request that arrives after the latest one", async () => {
        const rendered = rtlRender(<Default />);
        const resolvers = new Map<string, (info: BuildInfoWithResourceNames) => void>();
        tasksMocks().getRemoteServerBuildInfo.mockImplementation(
            (args) => new Promise((resolve) => resolvers.set(args.serverUrl, resolve))
        );

        await detectVersion(rendered, SERVER_URL);
        await detectVersion(rendered, OTHER_SERVER_URL);

        await act(async () => resolvers.get(OTHER_SERVER_URL)(TasksStubs.remoteServerBuildInfo()));
        await act(async () =>
            resolvers.get(SERVER_URL)({
                ...TasksStubs.remoteServerBuildInfo(),
                MajorVersion: "V5",
                FullVersion: "5.4.121",
            })
        );

        expect(rendered.screen.getByText("7.1.3")).toBeInTheDocument();
        expect(rendered.screen.queryByText("5.4.121")).not.toBeInTheDocument();
    });

    it("shows the legacy options and refetches silently when credentials change", async () => {
        const rendered = rtlRender(<LegacyServer />);
        const { screen, fillInput, fireClick } = rendered;

        await detectVersion(rendered);

        expect(await screen.findByText("3.5 (build: 35286)")).toBeInTheDocument();
        await selectDatabase(rendered);
        expect(getSwitch(rendered, "Include Legacy Attachments")).toBeEnabled();
        expect(getSwitch(rendered, "Include Attachments")).toBeDisabled();

        await fireClick(screen.getByRole("tab", { name: "API Key" }));
        await fillInput(screen.getByLabelText("API Key"), "migration/s3cr3t-k3y");

        expect(getSwitch(rendered, "Include Documents")).toBeEnabled();
        await act(() => jest.advanceTimersByTimeAsync(700));

        const { getRemoteServerBuildInfo } = tasksMocks();
        expect(getRemoteServerBuildInfo).toHaveBeenLastCalledWith(
            expect.objectContaining({ apiKey: "migration/s3cr3t-k3y" })
        );
        expect(getSwitch(rendered, "Include Documents")).toBeEnabled();
    });

    it("turns legacy attachments off when documents are excluded", async () => {
        const rendered = rtlRender(<LegacyServer />);
        const { screen, fireClick } = rendered;

        await detectVersion(rendered);
        expect(await screen.findByText("3.5 (build: 35286)")).toBeInTheDocument();
        await selectDatabase(rendered);

        expect(getSwitch(rendered, "Include Legacy Attachments")).toBeChecked();

        await fireClick(getSwitch(rendered, "Include Documents"));

        expect(getSwitch(rendered, "Include Legacy Attachments")).not.toBeChecked();
    });

    it("keeps the detected version and credential inputs when a credential refetch fails", async () => {
        const rendered = rtlRender(<LegacyServer />);
        const { screen, fillInput, fireClick } = rendered;
        await detectVersion(rendered);
        expect(await screen.findByText("3.5 (build: 35286)")).toBeInTheDocument();

        tasksMocks().getRemoteServerBuildInfo.mockRejectedValue(mockJQueryError("Invalid API key"));
        await fireClick(screen.getByRole("tab", { name: "API Key" }));
        await fillInput(screen.getByLabelText("API Key"), "migration");
        await act(() => jest.advanceTimersByTimeAsync(700));

        expect(await screen.findByText("Invalid API key")).toBeInTheDocument();
        expect(screen.getByText("3.5 (build: 35286)")).toBeInTheDocument();
        expect(screen.getByLabelText("API Key")).toHaveValue("migration");
        expect(screen.getByRole("button", { name: /Migrate database/ })).toBeDisabled();
    });

    it("blocks Migrate while the legacy server reports unauthorized access", async () => {
        const rendered = rtlRender(<LegacyServer />);
        tasksMocks().getRemoteServerBuildInfo.mockResolvedValue({ ...LEGACY_BUILD_INFO, Authorized: false });

        await detectVersion(rendered);
        await rendered.fillInput(rendered.screen.getByRole("combobox", { name: "Database name" }), "Northwind");

        expect(await rendered.screen.findByText(/Unauthorized access to the server/)).toBeInTheDocument();
        expect(rendered.screen.getByRole("button", { name: /Migrate database/ })).toBeDisabled();
    });

    it("blocks Migrate until changed credentials are verified", async () => {
        const rendered = rtlRender(<LegacyServer />);
        const { screen, fillInput, fireClick } = rendered;
        await detectVersion(rendered);
        expect(await screen.findByText("3.5 (build: 35286)")).toBeInTheDocument();
        await fillInput(screen.getByRole("combobox", { name: "Database name" }), "Northwind");
        const migrateButton = screen.getByRole("button", { name: /Migrate database/ });
        await waitFor(() => expect(migrateButton).toBeEnabled());

        await fireClick(screen.getByRole("tab", { name: "API Key" }));
        await fillInput(screen.getByLabelText("API Key"), "migration/s3cr3t-k3y");

        expect(migrateButton).toBeDisabled();
        await act(() => jest.advanceTimersByTimeAsync(700));
        await waitFor(() => expect(migrateButton).toBeEnabled());
    });

    it("drops legacy credentials when the url switches to a 4.x+ server", async () => {
        const rendered = rtlRender(<Default />);
        const { screen, fillInput, fireClick } = rendered;
        tasksMocks().getRemoteServerBuildInfo.mockImplementation(async (args) =>
            args.serverUrl === SERVER_URL ? LEGACY_BUILD_INFO : TasksStubs.remoteServerBuildInfo()
        );

        await detectVersion(rendered, SERVER_URL);
        expect(await screen.findByText("3.5 (build: 35286)")).toBeInTheDocument();
        await fireClick(screen.getByRole("tab", { name: "Windows Credentials" }));
        await fillInput(screen.getByLabelText("User name"), "john.doe");

        await detectVersion(rendered, OTHER_SERVER_URL);
        expect(await screen.findByText("7.1.3")).toBeInTheDocument();
        await fillInput(screen.getByRole("combobox", { name: "Database name" }), "Northwind");
        const migrateButton = screen.getByRole("button", { name: /Migrate database/ });
        await waitFor(() => expect(migrateButton).toBeEnabled());
        await fireClick(migrateButton);

        const { migrateRavenDbDatabase } = tasksMocks();
        await waitFor(() => expect(migrateRavenDbDatabase).toHaveBeenCalledTimes(1));
        const [, dto] = migrateRavenDbDatabase.mock.calls[0];
        expect(dto).toMatchObject({
            ServerUrl: OTHER_SERVER_URL,
            UserName: null,
            Password: null,
            Domain: null,
            ApiKey: null,
        });
    });

    it("shows the error returned for the source server", async () => {
        const rendered = rtlRender(<ServerError />);

        await detectVersion(rendered);

        expect(await rendered.screen.findByText(/Could not connect to the source server/)).toBeInTheDocument();
        expect(getSwitch(rendered, "Include Documents")).toBeDisabled();
    });

    it("skips version detection and explains the missing access below Operator", async () => {
        const rendered = rtlRender(<NoOperator />);
        const { screen, user } = rendered;

        await detectVersion(rendered);

        expect(
            screen.getByText(
                "Migrating requires Operator security clearance (needed to detect the source server version)."
            )
        ).toBeInTheDocument();
        expect(tasksMocks().getRemoteServerBuildInfo).not.toHaveBeenCalled();

        const migrateButton = screen.getByRole("button", { name: /Migrate database/ });
        expect(migrateButton).toBeDisabled();
        jest.useRealTimers();
        await user.hover(migrateButton);
        expect(await screen.findByText(/Database Admin access required/)).toBeInTheDocument();
    });

    it("sends no credentials to a new url until it is detected as a legacy source", async () => {
        const rendered = rtlRender(<LegacyServer />);
        const { screen, fillInput, fireClick } = rendered;
        await detectVersion(rendered);
        expect(await screen.findByText("3.5 (build: 35286)")).toBeInTheDocument();
        await fireClick(screen.getByRole("tab", { name: "API Key" }));
        await fillInput(screen.getByLabelText("API Key"), "migration/s3cr3t-k3y");
        await act(() => jest.advanceTimersByTimeAsync(700));

        await detectVersion(rendered, OTHER_SERVER_URL);

        expect(tasksMocks().getRemoteServerBuildInfo).toHaveBeenLastCalledWith(
            expect.objectContaining({ serverUrl: OTHER_SERVER_URL, apiKey: "", userName: "", password: "" })
        );
    });

    it("migrates RavenFS from a legacy source with only the server section", async () => {
        const rendered = rtlRender(<LegacyServer />);
        const { screen, fillInput, fireClick } = rendered;
        await detectVersion(rendered);
        expect(await screen.findByText("3.5 (build: 35286)")).toBeInTheDocument();

        await fireClick(screen.getByLabelText("RavenFS"));
        await fillInput(screen.getByRole("combobox", { name: "File system name" }), "Files");

        expect(screen.queryByText("Data to import")).not.toBeInTheDocument();
        const migrateButton = screen.getByRole("button", { name: /Migrate database/ });
        await waitFor(() => expect(migrateButton).toBeEnabled());
        await fireClick(migrateButton);

        const { migrateRavenDbDatabase } = tasksMocks();
        await waitFor(() => expect(migrateRavenDbDatabase).toHaveBeenCalledTimes(1));
        const [, dto] = migrateRavenDbDatabase.mock.calls[0];
        expect(dto.MigrationSettings).toMatchObject({
            DatabaseName: "Files",
            ImportRavenFs: true,
            OperateOnTypes: "None",
        });
    });

    it("shows the feature as not available on a sharded database", () => {
        const { screen } = rtlRender(<Sharded />);

        expect(screen.getByText(/is not available for/)).toBeInTheDocument();
        expect(screen.queryByRole("button", { name: /Migrate database/ })).not.toBeInTheDocument();
    });

    it("warns about overwriting a database that has data", async () => {
        const { screen } = rtlRender(<Default />);

        expect(await screen.findByText(/Migration will overwrite/)).toBeInTheDocument();
    });

    it("does not warn about overwriting an empty database", async () => {
        const { screen } = rtlRender(<EmptyDatabase />);
        await act(() => jest.advanceTimersByTimeAsync(0));

        expect(screen.queryByText(/Migration will overwrite/)).not.toBeInTheDocument();
    });
});
