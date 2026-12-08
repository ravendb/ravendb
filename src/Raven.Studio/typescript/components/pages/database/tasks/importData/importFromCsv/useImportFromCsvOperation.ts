import { useState } from "react";
import { useAppSelector } from "components/store";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import { useServices } from "components/hooks/useServices";
import { useEventsCollector } from "components/hooks/useEventsCollector";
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
    const { upload, ...uploadState } = useImportUpload();

    const [isCollectionFromFile, setIsCollectionFromFile] = useState(false);

    const startImport = async ({ source, csvOptions }: ImportFromCsvFormData) => {
        reportEvent("csv", "import");

        const sample = await readCsvSample(source.file).catch((): string => "");
        setIsCollectionFromFile(
            hasCollectionColumn(sample, csvOptions.isAllowComments ? csvOptions.commentCharacter.trim() : null)
        );

        await upload((operationId, onUploadProgress) =>
            tasksService.importCollectionFromCsv(
                databaseName,
                operationId,
                source.file,
                source.collectionName.trim(),
                toCsvImportOptionsDto(csvOptions),
                onUploadProgress
            )
        );
    };

    return {
        startImport,
        isCollectionFromFile,
        ...uploadState,
    };
}
