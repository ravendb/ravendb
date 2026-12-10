import React, { useState } from "react";
import { useController, useFormContext, useFormState, useWatch } from "react-hook-form";
import Card from "react-bootstrap/Card";
import { FormGroup, FormInput, FormValidationMessage } from "components/common/Form";
import { Icon } from "components/common/Icon";
import useBoolean from "components/hooks/useBoolean";
import { detectCsvOptions } from "components/pages/database/tasks/importData/importFromCsv/detectCsvOptions";
import {
    CSV_FILE_EXTENSIONS,
    DEFAULT_IMPORT_FROM_CSV_FORM_DATA,
    getActiveCommentCharacter,
    hasCollectionColumn,
    hasNoRowsToImport,
    readCsvSample,
} from "components/pages/database/tasks/importData/importFromCsv/importFromCsvUtils";
import FieldLabel from "components/common/FieldLabel";
import OptionalLabel from "components/common/OptionalLabel";
import FileDropzone from "components/common/FileDropzone";
import { StudioTrans } from "components/common/i18n/StudioTrans";
import { useStudioTranslation } from "components/hooks/useStudioTranslation";
import ImportSection from "components/pages/database/tasks/importData/shared/ImportSection";
import { ImportFromCsvFormData } from "components/pages/database/tasks/importData/importFromCsv/importFromCsvValidation";
import { SOURCE_AND_DESTINATION_SECTION } from "components/pages/database/tasks/importData/importFromCsv/importFromCsvNav";

const DETECTED_CSV_OPTIONS = ["delimiter", "quote", "isAllowComments", "commentCharacter"] as const;

type DetectedCsvOptions = Pick<ImportFromCsvFormData["csvOptions"], (typeof DETECTED_CSV_OPTIONS)[number]>;

export default function SourceAndDestinationSection() {
    const t = useStudioTranslation("importData");
    const { control, resetField, getValues, getFieldState, trigger } = useFormContext<ImportFromCsvFormData>();
    const csvOptionsFormState = useFormState({ control, name: "csvOptions" });
    const {
        field: fileField,
        fieldState: fileFieldState,
        formState: { isSubmitting },
    } = useController({ control, name: "source.file" });
    const { value: hasDetectedOptions, setValue: setHasDetectedOptions } = useBoolean(false);
    const [fileSample, setFileSample] = useState<string | null>(null);
    const commentCharacter = getActiveCommentCharacter(useWatch({ control, name: "csvOptions" }));
    const isCollectionFromFile = fileSample != null && hasCollectionColumn(fileSample, commentCharacter);
    const hasNoRows =
        fileField.value != null &&
        fileSample != null &&
        hasNoRowsToImport(fileField.value, fileSample, commentCharacter);

    const handleFilesChange = async (files: File[]) => {
        const file = files[0] ?? null;
        fileField.onChange(file);
        setHasDetectedOptions(false);
        setFileSample(null);
        if (!file) {
            return;
        }

        let sample: string;
        try {
            sample = await readCsvSample(file);
        } catch {
            return;
        }
        if (getValues("source.file") !== file) {
            return;
        }
        setFileSample(sample);

        const { delimiter, quote, commentCharacter } = detectCsvOptions(sample);
        const detected: DetectedCsvOptions = {
            delimiter,
            quote,
            isAllowComments: !!commentCharacter,
            commentCharacter: commentCharacter ?? "",
        };
        const uneditedOptions = DETECTED_CSV_OPTIONS.filter(
            (option) => !getFieldState(`csvOptions.${option}`, csvOptionsFormState).isDirty
        );

        uneditedOptions.forEach((option) => resetField(`csvOptions.${option}`, { defaultValue: detected[option] }));
        if (!uneditedOptions.includes("commentCharacter")) {
            await trigger("csvOptions.commentCharacter");
        }
        setHasDetectedOptions(
            uneditedOptions.some((option) => detected[option] !== DEFAULT_IMPORT_FROM_CSV_FORM_DATA.csvOptions[option])
        );
    };

    return (
        <ImportSection<ImportFromCsvFormData>
            id={SOURCE_AND_DESTINATION_SECTION.id}
            title={t(SOURCE_AND_DESTINATION_SECTION.label)}
            errorPaths={["source"]}
        >
            <Card className="p-4">
                <FormGroup>
                    <FieldLabel
                        tooltip={
                            <ul className="mb-0 ps-3">
                                <li>{t("csv.fileInfo.headersRequired")}</li>
                                <li>{t("csv.fileInfo.columnsAsProperties")}</li>
                            </ul>
                        }
                    >
                        {t("csv.selectFile")}
                    </FieldLabel>
                    <FileDropzone
                        onChange={handleFilesChange}
                        maxFiles={1}
                        validExtensions={CSV_FILE_EXTENSIONS}
                        disabled={isSubmitting}
                    />
                    {fileFieldState.error && (
                        <FormValidationMessage className="mt-1">{fileFieldState.error.message}</FormValidationMessage>
                    )}
                    {hasDetectedOptions && (
                        <div className="text-muted small mt-2">
                            <Icon icon="info" /> {t("csv.detectedOptions")}
                        </div>
                    )}
                    {hasNoRows && (
                        <div className="text-warning small mt-2">
                            <Icon icon="warning" /> {t("csv.noRows")}
                        </div>
                    )}
                </FormGroup>
                <FormGroup marginClass="mb-0">
                    <FieldLabel
                        tooltip={
                            <ul className="mb-0 ps-3">
                                <li>
                                    <StudioTrans
                                        ns="importData"
                                        i18nKey="csv.collectionInfo.fromColumn"
                                        components={{ strong: <strong /> }}
                                    />
                                </li>
                                <li>{t("csv.collectionInfo.fromInput")}</li>
                                <li>{t("csv.collectionInfo.fromFileName")}</li>
                            </ul>
                        }
                    >
                        {t("csv.collection")} <OptionalLabel />
                    </FieldLabel>
                    <FormInput
                        control={control}
                        name="source.collectionName"
                        type="text"
                        autoComplete="off"
                        placeholder={t("csv.collectionPlaceholder")}
                        disabled={isCollectionFromFile}
                    />
                    {isCollectionFromFile && (
                        <div className="text-muted small mt-2">
                            <Icon icon="info" />{" "}
                            <StudioTrans
                                ns="importData"
                                i18nKey="csv.collectionFromColumn"
                                components={{ strong: <strong /> }}
                            />
                        </div>
                    )}
                </FormGroup>
            </Card>
        </ImportSection>
    );
}
