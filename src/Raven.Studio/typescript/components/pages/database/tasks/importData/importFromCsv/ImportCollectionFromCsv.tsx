import React from "react";
import { FieldErrors, FormProvider, useForm } from "react-hook-form";
import Button from "react-bootstrap/Button";
import ProgressBar from "react-bootstrap/ProgressBar";
import { Icon } from "components/common/Icon";
import FeatureNotAvailable from "components/common/FeatureNotAvailable";
import { StudioTrans } from "components/common/i18n/StudioTrans";
import { useAppUrls } from "components/hooks/useAppUrls";
import { useDirtyFlag } from "components/hooks/useDirtyFlag";
import { uploadInProgressDialog } from "components/pages/database/tasks/importData/shared/uploadInProgressDialog";
import ImportedDocumentsLink from "components/pages/database/tasks/importData/importFromCsv/ImportedDocumentsLink";
import { useStudioTranslation } from "components/hooks/useStudioTranslation";
import { useAppSelector } from "components/store";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import ImportPageLayout from "components/pages/database/tasks/importData/shared/ImportPageLayout";
import ImportResultModal from "components/pages/database/tasks/importData/shared/ImportResultModal";
import { useImportPageScroll } from "components/pages/database/tasks/importData/shared/useImportPageScroll";
import {
    getFirstErrorPath,
    getSectionIdForErrorPath,
} from "components/pages/database/tasks/importData/shared/importNav";
import {
    ImportFromCsvFormData,
    importFromCsvYupResolver,
} from "components/pages/database/tasks/importData/importFromCsv/importFromCsvValidation";
import {
    DEFAULT_IMPORT_FROM_CSV_FORM_DATA,
    getImportedCollectionName,
} from "components/pages/database/tasks/importData/importFromCsv/importFromCsvUtils";
import {
    ERROR_FIELD_TARGETS,
    SECTION_NAV,
} from "components/pages/database/tasks/importData/importFromCsv/importFromCsvNav";
import { useImportFromCsvOperation } from "components/pages/database/tasks/importData/importFromCsv/useImportFromCsvOperation";
import SourceAndDestinationSection from "components/pages/database/tasks/importData/importFromCsv/SourceAndDestinationSection";
import CsvOptionsSection from "components/pages/database/tasks/importData/importFromCsv/CsvOptionsSection";

export default function ImportCollectionFromCsv() {
    const isSharded = useAppSelector(databaseSelectors.activeDatabase)?.isSharded;

    if (isSharded) {
        return (
            <FeatureNotAvailable>
                <span>
                    <StudioTrans
                        ns="importData"
                        i18nKey="csv.shardedNotAvailable"
                        components={{ icon: <Icon icon="sharding" color="shard" margin="m-0" /> }}
                    />
                </span>
            </FeatureNotAvailable>
        );
    }

    return <ImportCollectionFromCsvForm />;
}

function ImportCollectionFromCsvForm() {
    const t = useStudioTranslation("importData");
    const { forCurrentDatabase } = useAppUrls();
    const form = useForm<ImportFromCsvFormData>({
        resolver: importFromCsvYupResolver,
        mode: "onChange",
        defaultValues: DEFAULT_IMPORT_FROM_CSV_FORM_DATA,
    });
    const { handleSubmit, formState } = form;
    const scroll = useImportPageScroll(SECTION_NAV);
    const {
        startImport,
        uploadPercent,
        isUploading,
        isCollectionFromFile,
        operationState,
        isResultModalOpen,
        closeResultModal,
        abortOperation,
    } = useImportFromCsvOperation();

    useDirtyFlag(isUploading, uploadInProgressDialog);

    const onInvalidSubmit = (errors: FieldErrors<ImportFromCsvFormData>) => {
        const sectionId = getSectionIdForErrorPath(getFirstErrorPath(errors) ?? "", ERROR_FIELD_TARGETS);
        if (sectionId) {
            scroll.selectSection(sectionId);
        }
    };

    return (
        <FormProvider {...form}>
            <ImportPageLayout
                title={t("csv.title")}
                icon="import-database"
                backUrl={forCurrentDatabase.importDataOptionsUrl()}
                scroll={scroll}
                actions={
                    <Button
                        variant="primary"
                        className="rounded-pill"
                        disabled={isUploading || formState.isSubmitting}
                        onClick={handleSubmit(startImport, onInvalidSubmit)}
                    >
                        <Icon icon="import" /> {t("csv.importButton")}
                    </Button>
                }
                banner={
                    isUploading && (
                        <ProgressBar
                            now={uploadPercent}
                            striped
                            animated
                            label={`${uploadPercent}%`}
                            visuallyHidden
                            className="mb-3"
                        />
                    )
                }
            >
                <SourceAndDestinationSection />
                <CsvOptionsSection />
            </ImportPageLayout>
            {isResultModalOpen && operationState && (
                <ImportResultModal
                    title={t("resultModal.title", { context: "csvImport" })}
                    isDocumentsOnly
                    progress={operationState.progress}
                    error={operationState.error}
                    status={operationState.status}
                    startTime={operationState.startTime}
                    endTime={operationState.endTime}
                    onClose={closeResultModal}
                    onAbort={abortOperation}
                    footerActions={
                        operationState.status === "Completed" &&
                        operationState.progress?.Documents?.ReadCount > 0 && (
                            <ImportedDocumentsLink
                                collection={
                                    isCollectionFromFile
                                        ? null
                                        : getImportedCollectionName(operationState.progress?.Messages)
                                }
                                onClick={closeResultModal}
                            />
                        )
                    }
                />
            )}
        </FormProvider>
    );
}
