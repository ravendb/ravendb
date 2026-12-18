import React from "react";
import { useFormContext, useWatch } from "react-hook-form";
import Card from "react-bootstrap/Card";
import { FormGroup, FormInput, FormLabel, FormSelect, FormSwitch } from "components/common/Form";
import { SelectOption } from "components/common/select/Select";
import { useStudioTranslation } from "components/hooks/useStudioTranslation";
import ImportSection from "components/pages/database/tasks/importData/shared/ImportSection";
import { ImportFromCsvFormData } from "components/pages/database/tasks/importData/importFromCsv/importFromCsvValidation";
import { CSV_OPTIONS_SECTION } from "components/pages/database/tasks/importData/importFromCsv/importFromCsvNav";
import {
    DELIMITER_OPTIONS,
    QUOTE_OPTIONS,
    TRIM_OPTIONS,
} from "components/pages/database/tasks/importData/importFromCsv/importFromCsvUtils";

type CsvTrimOptions = Raven.Server.Smuggler.Documents.CsvTrimOptions;

const REVALIDATE_COMMENT_CHARACTER = { deps: "csvOptions.commentCharacter" } as const;

export default function CsvOptionsSection() {
    const t = useStudioTranslation("importData");
    const { control, trigger } = useFormContext<ImportFromCsvFormData>();
    const isAllowComments = useWatch({ control, name: "csvOptions.isAllowComments" });

    const delimiterOptions: SelectOption[] = DELIMITER_OPTIONS.map(({ value, labelKey }) => ({
        value,
        label: t(labelKey),
    }));
    const quoteOptions: SelectOption[] = QUOTE_OPTIONS.map(({ value, labelKey }) => ({ value, label: t(labelKey) }));
    const trimOptions: SelectOption<CsvTrimOptions>[] = TRIM_OPTIONS.map((value) => ({
        value,
        label: t(`csv.trimOptions.${value}`),
    }));

    return (
        <ImportSection<ImportFromCsvFormData>
            id={CSV_OPTIONS_SECTION.id}
            title={t(CSV_OPTIONS_SECTION.label)}
            errorPaths={["csvOptions"]}
        >
            <Card className="p-4">
                <FormGroup>
                    <FormLabel>{t("csv.fieldsDelimiter")}</FormLabel>
                    <FormSelect
                        control={control}
                        name="csvOptions.delimiter"
                        rules={REVALIDATE_COMMENT_CHARACTER}
                        aria-label={t("csv.fieldsDelimiter")}
                        options={delimiterOptions}
                        isSearchable={false}
                    />
                </FormGroup>
                <FormGroup>
                    <FormLabel>{t("csv.textQualifier")}</FormLabel>
                    <FormSelect
                        control={control}
                        name="csvOptions.quote"
                        rules={REVALIDATE_COMMENT_CHARACTER}
                        aria-label={t("csv.textQualifier")}
                        options={quoteOptions}
                        isSearchable={false}
                    />
                </FormGroup>
                <FormGroup>
                    <FormLabel>{t("csv.whitespace")}</FormLabel>
                    <FormSelect
                        control={control}
                        name="csvOptions.trimOptions"
                        aria-label={t("csv.whitespace")}
                        options={trimOptions}
                        isSearchable={false}
                    />
                </FormGroup>
                <FormGroup marginClass="mb-0">
                    <FormSwitch
                        control={control}
                        name="csvOptions.isAllowComments"
                        className="mb-2"
                        afterChange={(isAllowed) => !isAllowed && trigger("csvOptions.commentCharacter")}
                    >
                        {t("csv.allowComments")}
                    </FormSwitch>
                    <FormInput
                        control={control}
                        name="csvOptions.commentCharacter"
                        type="text"
                        autoComplete="off"
                        aria-label={t("csv.commentCharacter")}
                        placeholder={t("csv.commentCharacterPlaceholder")}
                        disabled={!isAllowComments}
                    />
                </FormGroup>
            </Card>
        </ImportSection>
    );
}
