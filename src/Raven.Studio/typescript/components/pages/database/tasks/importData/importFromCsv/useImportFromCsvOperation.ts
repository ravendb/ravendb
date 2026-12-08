import { useState } from "react";
import { useAppSelector } from "components/store";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import { useServices } from "components/hooks/useServices";
import { useEventsCollector } from "components/hooks/useEventsCollector";
import { useStudioTranslation } from "components/hooks/useStudioTranslation";
import messagePublisher from "common/messagePublisher";
import { useImportUpload } from "components/pages/database/tasks/importData/shared/useImportUpload";
import { ImportFromCsvFormData } from "components/pages/database/tasks/importData/importFromCsv/importFromCsvValidation";
import {
    hasCollectionColumn,
    readCsvSample,
    toCsvImportOptionsDto,
} from "components/pages/database/tasks/importData/importFromCsv/importFromCsvUtils";

export function useImportFromCsvOperation() {
    const databaseName = useAppSelector(databaseSelectors.activeDatabaseName);
    const { tasksService } = useServices();
    const { reportEvent } = useEventsCollector();
    const t = useStudioTranslation("importData");
    const { upload, isAbortRequested, ...uploadState } = useImportUpload();

    const [isCollectionFromFile, setIsCollectionFromFile] = useState(false);

    const startImport = async ({ source, csvOptions }: ImportFromCsvFormData) => {
        reportEvent("csv", "import");

        const sample = await readCsvSample(source.file).catch((): string => "");
        setIsCollectionFromFile(
            hasCollectionColumn(sample, csvOptions.isAllowComments ? csvOptions.commentCharacter.trim() : null)
        );

        await upload(async (operationId, onUploadProgress) => {
            try {
                return await tasksService.importCollectionFromCsv(
                    databaseName,
                    operationId,
                    source.file,
                    source.collectionName.trim(),
                    toCsvImportOptionsDto(csvOptions),
                    onUploadProgress
                );
            } catch (error) {
                if (!isAbortRequested()) {
                    messagePublisher.reportError(t("csv.uploadFailed"), error?.responseText, error?.statusText);
                }
                throw error;
            }
        });
    };

    return {
        startImport,
        isCollectionFromFile,
        ...uploadState,
    };
}
