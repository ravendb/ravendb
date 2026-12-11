import { TranslationKey } from "common/i18n/resources";
import { ImportFromCsvFormData } from "components/pages/database/tasks/importData/importFromCsv/importFromCsvValidation";

type CsvImportOptions = Raven.Server.Smuggler.Documents.CsvImportOptions;
type CsvTrimOptions = Raven.Server.Smuggler.Documents.CsvTrimOptions;

interface CsvOptionDefinition {
    value: string;
    labelKey: TranslationKey<"importData">;
}

export const DELIMITER_OPTIONS = [
    { value: ",", labelKey: "csv.delimiters.comma" },
    { value: ";", labelKey: "csv.delimiters.semicolon" },
    { value: "\t", labelKey: "csv.delimiters.tab" },
    { value: " ", labelKey: "csv.delimiters.space" },
] satisfies CsvOptionDefinition[];

export const QUOTE_OPTIONS = [
    { value: '"', labelKey: "csv.quotes.double" },
    { value: "'", labelKey: "csv.quotes.single" },
] satisfies CsvOptionDefinition[];

export const TRIM_OPTIONS: CsvTrimOptions[] = ["None", "Trim", "InsideQuotes"];

export const DEFAULT_IMPORT_FROM_CSV_FORM_DATA: ImportFromCsvFormData = {
    source: {
        file: null,
        collectionName: "",
    },
    csvOptions: {
        delimiter: ",",
        quote: '"',
        trimOptions: "None",
        isAllowComments: false,
        commentCharacter: "",
    },
};

export function toCsvImportOptionsDto({
    delimiter,
    quote,
    trimOptions,
    isAllowComments,
    commentCharacter,
}: ImportFromCsvFormData["csvOptions"]): CsvImportOptions {
    return {
        Delimiter: delimiter,
        Quote: quote,
        TrimOptions: trimOptions,
        AllowComments: isAllowComments,
        Comment: isAllowComments ? commentCharacter.trim() : undefined,
    };
}

export const CSV_FILE_EXTENSIONS = ["csv", "tsv", "txt"];

const CSV_SAMPLE_BYTES = 64 * 1024;

export function readCsvSample(file: File): Promise<string> {
    return new Promise((resolve, reject) => {
        const reader = new FileReader();
        reader.onload = () => resolve(String(reader.result ?? ""));
        reader.onerror = () => reject(reader.error);
        reader.readAsText(file.slice(0, CSV_SAMPLE_BYTES));
    });
}

export function splitNonEmptyLines(sample: string): string[] {
    return sample.split(/\r?\n/).filter((line) => line.trim() !== "");
}

export function isCommentLine(line: string, commentCharacter: string): boolean {
    return line.trimStart().startsWith(commentCharacter);
}

export function getActiveCommentCharacter({
    isAllowComments,
    commentCharacter,
}: Pick<ImportFromCsvFormData["csvOptions"], "isAllowComments" | "commentCharacter">): string | null {
    return isAllowComments ? commentCharacter.trim() || null : null;
}

function getCsvLines(sample: string, commentCharacter: string | null): string[] {
    return splitNonEmptyLines(sample).filter((line) => !commentCharacter || !isCommentLine(line, commentCharacter));
}

export function hasCollectionColumn(sample: string, commentCharacter: string | null): boolean {
    return getCsvLines(sample, commentCharacter)[0]?.includes("@metadata.@collection") ?? false;
}

export function hasNoRowsToImport(file: File, sample: string, commentCharacter: string | null): boolean {
    return file.size > 0 && file.size <= CSV_SAMPLE_BYTES && getCsvLines(sample, commentCharacter).length <= 1;
}

const IMPORT_COLLECTION_MESSAGE = /Import collection: (.+)$/;

export function getImportedCollectionName(messages: string[] = []): string | null {
    for (const message of messages) {
        const collection = message.match(IMPORT_COLLECTION_MESSAGE)?.[1]?.trim();
        if (collection) {
            return collection;
        }
    }
    return null;
}
