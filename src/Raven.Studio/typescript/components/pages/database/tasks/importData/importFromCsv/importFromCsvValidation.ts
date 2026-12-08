import * as yup from "yup";
import { yupResolver } from "@hookform/resolvers/yup";
import { createTranslator } from "common/i18n/i18n";

type CsvTrimOptions = Raven.Server.Smuggler.Documents.CsvTrimOptions;

const t = createTranslator("importData");

const importFromCsvSchema = yup.object({
    source: yup.object({
        file: yup
            .mixed<File>()
            .nullable()
            .required(() => t("csv.validation.fileRequired")),
        collectionName: yup.string(),
    }),
    csvOptions: yup.object({
        delimiter: yup.string().required(),
        quote: yup.string().required(),
        trimOptions: yup.mixed<CsvTrimOptions>().required(),
        isAllowComments: yup.boolean(),
        commentCharacter: yup.string().when("isAllowComments", {
            is: true,
            then: (schema) =>
                schema
                    .trim()
                    .required(() => t("csv.validation.commentRequired"))
                    .length(1, () => t("csv.validation.commentSingleCharacter"))
                    .test(
                        "differs-from-delimiter-and-quote",
                        () => t("csv.validation.commentConflict"),
                        (value, context) => value !== context.parent.delimiter && value !== context.parent.quote
                    ),
        }),
    }),
});

export type ImportFromCsvFormData = yup.InferType<typeof importFromCsvSchema>;

export const importFromCsvYupResolver = yupResolver(importFromCsvSchema);
