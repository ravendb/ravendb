import React from "react";
import { composeStories } from "@storybook/react-webpack5";
import { act, rtlRender, waitFor } from "test/rtlTestUtils";
import { mockServices } from "test/mocks/services/MockServices";
import notificationCenter from "common/notifications/notificationCenter";
import messagePublisher from "common/messagePublisher";
import * as stories from "components/pages/database/tasks/importData/importFromCsv/stories/ImportCollectionFromCsv.stories";

type Rendered = ReturnType<typeof rtlRender>;

const { Default, Sharded } = composeStories(stories);

const CSV_FILE = new File(["Name,Price\nChai,18"], "products.csv", { type: "text/csv" });

const importCollectionFromCsv = () => jest.mocked(mockServices.tasksService.mock.importCollectionFromCsv);

const DETECTED_OPTIONS_NOTE = "CSV options were detected from the file. You can change them below.";

const SEMICOLON_FILE = new File(["# legacy export\nName;Title\nAndrew;'Vice President, Sales'"], "employees.csv");

async function selectFile({ screen, user }: Rendered, file = CSV_FILE) {
    await user.upload(screen.getByTestId("file-input"), file);
    await screen.findByText(new RegExp(file.name.replace(".", "\\.")));
}

async function clickImport({ screen, user }: Rendered) {
    await user.click(screen.getByRole("button", { name: /Import collection/ }));
}

describe("ImportCollectionFromCsv", () => {
    let monitorOperation: jest.SpyInstance;

    beforeEach(() => {
        monitorOperation = jest
            .spyOn(notificationCenter.instance, "monitorOperation")
            .mockImplementation(() => $.Deferred());
        importCollectionFromCsv().mockClear();
    });

    afterEach(() => {
        monitorOperation.mockRestore();
    });

    it("imports the selected file with the chosen CSV options and opens the result modal", async () => {
        const rendered = rtlRender(<Default />);
        const { screen, user } = rendered;

        await selectFile(rendered);

        await user.type(screen.getByPlaceholderText("e.g. Orders"), "Products");
        await user.click(screen.getByRole("combobox", { name: "Fields delimiter" }));
        await user.click(screen.getByText("Semicolon"));
        await user.click(screen.getByLabelText("Allow comments"));
        await user.type(screen.getByRole("textbox", { name: "Comment character" }), "#");

        await clickImport(rendered);

        await waitFor(() => expect(importCollectionFromCsv()).toHaveBeenCalledTimes(1));
        const [, operationId, file, collectionName, csvConfig] = importCollectionFromCsv().mock.calls[0];
        expect(operationId).toBe(1234);
        expect(file).toBe(CSV_FILE);
        expect(collectionName).toBe("Products");
        expect(csvConfig).toEqual({
            Delimiter: ";",
            Quote: '"',
            TrimOptions: "None",
            AllowComments: true,
            Comment: "#",
        });
        expect(await screen.findByText("CSV import")).toBeInTheDocument();
    });

    it.each([
        ["the operation fails before the upload", true],
        ["the upload fails before the operation", false],
    ])(
        "aborts a running import and shows it as canceled without an upload error when %s",
        async (_, isOperationFirst) => {
            const operation = $.Deferred();
            monitorOperation.mockImplementation(() => operation);
            const killOperation = jest.mocked(mockServices.databasesService.mock.killOperation);
            let rejectUpload: (error: unknown) => void;
            importCollectionFromCsv().mockImplementationOnce(() => new Promise((_, reject) => (rejectUpload = reject)));
            const reportError = jest.spyOn(messagePublisher, "reportError").mockImplementation(() => undefined);
            const rendered = rtlRender(<Default />);
            const { screen, user } = rendered;

            await selectFile(rendered);
            await clickImport(rendered);
            await user.click(await screen.findByRole("button", { name: /Abort/ }));
            const abortButtons = await screen.findAllByRole("button", { name: /Abort/ });
            await user.click(abortButtons[abortButtons.length - 1]);
            await waitFor(() => expect(killOperation).toHaveBeenCalledWith(expect.any(String), 1234));

            const rejectOperation = () => operation.reject({ Message: "The operation was canceled" });
            const failUpload = () => rejectUpload({ responseText: "The operation was canceled", statusText: "error" });

            const [failFirst, failSecond] = isOperationFirst
                ? [rejectOperation, failUpload]
                : [failUpload, rejectOperation];

            await act(async () => {
                failFirst();
            });
            expect(await screen.findByText("Canceled")).toBeInTheDocument();

            await act(async () => {
                failSecond();
            });
            expect(screen.getByText("Canceled")).toBeInTheDocument();
            expect(reportError).not.toHaveBeenCalled();
            reportError.mockRestore();
        }
    );

    it.each([
        ["the imported collection", CSV_FILE, "Go to Products", "collection=Products"],
        [
            "all documents when the file sets the collection per row",
            new File(["@id,@metadata.@collection,Name\nregions/1,Regions,Eastern"], "regions.csv"),
            "Go to documents",
            "documents?",
        ],
    ])("links to %s after the import completes", async (_, file, linkName, expectedHref) => {
        resolveImportWithReadCount(3);
        const rendered = rtlRender(<Default />);

        await selectFile(rendered, file);
        await clickImport(rendered);

        const link = await rendered.screen.findByRole("link", { name: linkName });
        expect(link).toHaveAttribute("href", expect.stringContaining(expectedHref));
    });

    it("shows the import as failed and reports the error when the upload fails", async () => {
        importCollectionFromCsv().mockRejectedValueOnce({ responseText: "Disk full", statusText: "error" });
        const reportError = jest.spyOn(messagePublisher, "reportError").mockImplementation(() => undefined);
        const rendered = rtlRender(<Default />);

        await selectFile(rendered);
        await clickImport(rendered);

        expect(await rendered.screen.findByText("Failed")).toBeInTheDocument();
        expect(reportError).toHaveBeenCalledWith("Failed to upload data", "Disk full", "error");
        reportError.mockRestore();
    });

    it("does not link to the documents when nothing was imported", async () => {
        resolveImportWithReadCount(0);
        const rendered = rtlRender(<Default />);

        await selectFile(rendered);
        await clickImport(rendered);

        expect(await rendered.screen.findByText("Completed")).toBeInTheDocument();
        expect(rendered.screen.queryByRole("link", { name: /Go to/ })).not.toBeInTheDocument();
    });

    function resolveImportWithReadCount(readCount: number) {
        monitorOperation.mockImplementation(() =>
            $.Deferred().resolve({
                Messages: ["[10:00:00 INFO] Import collection: Products"],
                Documents: {
                    Processed: true,
                    Skipped: false,
                    ReadCount: readCount,
                    ErroredCount: 0,
                    SizeInBytes: 0,
                    SkippedCount: 0,
                    LastEtag: 0,
                    Attachments: null,
                },
            })
        );
    }

    it("fills the CSV options detected from the selected file", async () => {
        const rendered = rtlRender(<Default />);
        const { screen } = rendered;

        await selectFile(rendered, SEMICOLON_FILE);

        expect(await screen.findByText(DETECTED_OPTIONS_NOTE)).toBeInTheDocument();
        expect(screen.getByText("Semicolon")).toBeInTheDocument();
        expect(screen.getByText("Single quote")).toBeInTheDocument();
        expect(screen.getByLabelText("Allow comments")).toBeChecked();
        expect(screen.getByRole("textbox", { name: "Comment character" })).toHaveValue("#");
    });

    it("keeps the CSV option the user already changed and detects the others", async () => {
        const rendered = rtlRender(<Default />);
        const { screen, user } = rendered;

        await user.click(screen.getByRole("combobox", { name: "Fields delimiter" }));
        await user.click(screen.getByText("Tab"));
        await selectFile(rendered, SEMICOLON_FILE);

        expect(await screen.findByText(DETECTED_OPTIONS_NOTE)).toBeInTheDocument();
        expect(screen.getByText("Tab")).toBeInTheDocument();
        expect(screen.getByText("Single quote")).toBeInTheDocument();
    });

    it("detects the delimiter of another file when the user changed only the whitespace option", async () => {
        const rendered = rtlRender(<Default />);
        const { screen, user } = rendered;

        await selectFile(rendered, SEMICOLON_FILE);
        await screen.findByText(DETECTED_OPTIONS_NOTE);
        await user.click(screen.getByRole("combobox", { name: "Whitespace" }));
        await user.click(screen.getByText("Trim whitespace around fields"));
        await selectFile(rendered);
        await clickImport(rendered);

        await waitFor(() => expect(importCollectionFromCsv()).toHaveBeenCalledTimes(1));
        const [, , , , csvConfig] = importCollectionFromCsv().mock.calls[0];
        expect(csvConfig).toMatchObject({ Delimiter: ",", TrimOptions: "Trim" });
    });

    it("still shows the detected options note when the same file is picked again", async () => {
        const rendered = rtlRender(<Default />);
        const { screen, user } = rendered;

        await selectFile(rendered, SEMICOLON_FILE);
        await screen.findByText(DETECTED_OPTIONS_NOTE);
        await user.upload(screen.getByTestId("file-input"), SEMICOLON_FILE);

        expect(await screen.findByText(DETECTED_OPTIONS_NOTE)).toBeInTheDocument();
    });

    it("shows the comment character conflict when the detected delimiter matches it", async () => {
        const rendered = rtlRender(<Default />);
        const { screen, user } = rendered;

        await user.click(screen.getByLabelText("Allow comments"));
        await user.type(screen.getByRole("textbox", { name: "Comment character" }), ";");
        await selectFile(rendered, SEMICOLON_FILE);

        expect(
            await screen.findByText(
                "The comment character must differ from the fields delimiter and the text qualifier"
            )
        ).toBeInTheDocument();
    });

    it("keeps the delimiter the user changed back after detection when the same file is picked again", async () => {
        const rendered = rtlRender(<Default />);
        const { screen, user } = rendered;

        await selectFile(rendered, SEMICOLON_FILE);
        await screen.findByText(DETECTED_OPTIONS_NOTE);
        await user.click(screen.getByRole("combobox", { name: "Fields delimiter" }));
        await user.click(screen.getByText("Comma"));
        await user.upload(screen.getByTestId("file-input"), SEMICOLON_FILE);
        await clickImport(rendered);

        await waitFor(() => expect(importCollectionFromCsv()).toHaveBeenCalledTimes(1));
        const [, , , , csvConfig] = importCollectionFromCsv().mock.calls[0];
        expect(csvConfig.Delimiter).toBe(",");
    });

    it("keeps comments turned off by the user after detection when the same file is picked again", async () => {
        const rendered = rtlRender(<Default />);
        const { screen, user } = rendered;

        await selectFile(rendered, SEMICOLON_FILE);
        await screen.findByText(DETECTED_OPTIONS_NOTE);
        await user.click(screen.getByLabelText("Allow comments"));
        await user.upload(screen.getByTestId("file-input"), SEMICOLON_FILE);
        await clickImport(rendered);

        await waitFor(() => expect(importCollectionFromCsv()).toHaveBeenCalledTimes(1));
        const [, , , , csvConfig] = importCollectionFromCsv().mock.calls[0];
        expect(csvConfig.AllowComments).toBe(false);
    });

    it("detects the CSV options again when another file is picked without changing them", async () => {
        const rendered = rtlRender(<Default />);
        const { screen } = rendered;

        await selectFile(rendered, SEMICOLON_FILE);
        await screen.findByText(DETECTED_OPTIONS_NOTE);
        await selectFile(rendered);
        await clickImport(rendered);

        await waitFor(() => expect(importCollectionFromCsv()).toHaveBeenCalledTimes(1));
        const [, , , , csvConfig] = importCollectionFromCsv().mock.calls[0];
        expect(csvConfig).toMatchObject({ Delimiter: ",", Quote: '"', AllowComments: false });
    });

    it("does not import with a comment character equal to the delimiter", async () => {
        const rendered = rtlRender(<Default />);
        const { screen, user } = rendered;

        await selectFile(rendered);
        await user.click(screen.getByLabelText("Allow comments"));
        await user.type(screen.getByRole("textbox", { name: "Comment character" }), ",");
        await clickImport(rendered);

        expect(
            await screen.findByText(
                "The comment character must differ from the fields delimiter and the text qualifier"
            )
        ).toBeInTheDocument();
        expect(importCollectionFromCsv()).not.toHaveBeenCalled();
    });

    it("shows the comment character conflict as soon as the delimiter changes to match it", async () => {
        const { screen, user } = rtlRender(<Default />);

        await user.click(screen.getByLabelText("Allow comments"));
        await user.type(screen.getByRole("textbox", { name: "Comment character" }), ";");
        await user.click(screen.getByRole("combobox", { name: "Fields delimiter" }));
        await user.click(screen.getByText("Semicolon"));

        expect(
            await screen.findByText(
                "The comment character must differ from the fields delimiter and the text qualifier"
            )
        ).toBeInTheDocument();
    });

    it("does not import without a file or with a comment character longer than one character", async () => {
        const rendered = rtlRender(<Default />);
        const { screen, user } = rendered;

        await clickImport(rendered);
        expect(await screen.findByText("Select a CSV file to import")).toBeInTheDocument();

        await selectFile(rendered);
        await user.click(screen.getByLabelText("Allow comments"));
        await user.type(screen.getByRole("textbox", { name: "Comment character" }), "##");
        await clickImport(rendered);

        expect(await screen.findByText("Enter only one comment character")).toBeInTheDocument();
        expect(importCollectionFromCsv()).not.toHaveBeenCalled();
    });

    it("does not import an empty file", async () => {
        const rendered = rtlRender(<Default />);

        await selectFile(rendered, new File([], "empty.csv"));
        await clickImport(rendered);

        expect(await rendered.screen.findByText("The selected file is empty")).toBeInTheDocument();
        expect(importCollectionFromCsv()).not.toHaveBeenCalled();
    });

    it("warns that a file with only the header row has no rows to import", async () => {
        const rendered = rtlRender(<Default />);

        await selectFile(rendered, new File(["Name,Price\n"], "headers.csv"));

        expect(await rendered.screen.findByText("This file has no rows to import.")).toBeInTheDocument();
    });

    it("disables the collection field when the file sets the collection per row", async () => {
        const rendered = rtlRender(<Default />);
        const { screen } = rendered;

        await selectFile(rendered, new File(["@id,@metadata.@collection,Name\nregions/1,Regions,Eastern"], "r.csv"));

        expect(await screen.findByText(/so this field isn't used/)).toBeInTheDocument();
        expect(screen.getByPlaceholderText("e.g. Orders")).toBeDisabled();
    });

    it("shows that the import is not available for a sharded database", () => {
        const { screen } = rtlRender(<Sharded />);

        expect(screen.getByText(/is not available for/)).toBeInTheDocument();
        expect(screen.queryByRole("button", { name: /Import collection/ })).not.toBeInTheDocument();
    });
});
