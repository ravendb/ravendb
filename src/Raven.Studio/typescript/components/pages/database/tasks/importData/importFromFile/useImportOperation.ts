import { useAppSelector } from "components/store";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import { useServices } from "components/hooks/useServices";
import { useEventsCollector } from "components/hooks/useEventsCollector";
import activeDatabaseTracker from "common/shell/activeDatabaseTracker";
import collectionsTracker from "common/helpers/database/collectionsTracker";
import messagePublisher from "common/messagePublisher";
import { useStudioTranslation } from "components/hooks/useStudioTranslation";
import { useImportRestrictions } from "components/pages/database/tasks/importData/shared/useImportRestrictions";
import { useImportUpload } from "components/pages/database/tasks/importData/shared/useImportUpload";
import { hasAnyInclude, toImportDto } from "./importFromFileUtils";
import { ImportFromFileFormData } from "./importFromFileValidation";

type SmugglerResult = Raven.Client.Documents.Smuggler.SmugglerResult;

export function useImportOperation() {
    const t = useStudioTranslation("importData");
    const databaseName = useAppSelector(databaseSelectors.activeDatabaseName);
    const { tasksService } = useServices();
    const { reportEvent } = useEventsCollector();
    const { restrictedSettingKeys, restrictedOngoingTaskKeys, restrictedConnectionStringKeys } =
        useImportRestrictions();
    const { upload, ...uploadState } = useImportUpload();

    const startImport = async (formData: ImportFromFileFormData) => {
        if (
            !hasAnyInclude(formData, restrictedSettingKeys, restrictedOngoingTaskKeys, restrictedConnectionStringKeys)
        ) {
            return;
        }

        reportEvent("database", "import");

        const dto = toImportDto(
            formData,
            restrictedSettingKeys,
            restrictedOngoingTaskKeys,
            restrictedConnectionStringKeys
        );

        try {
            await tasksService.validateSmugglerOptions(
                {
                    TransformScript: dto.TransformScript,
                } as Raven.Server.Smuggler.Documents.Data.DatabaseSmugglerOptionsServerSide,
                databaseName
            );
        } catch (error) {
            messagePublisher.reportError(
                t("importFile.invalidOptions"),
                error?.responseText ?? String(error),
                error?.statusText
            );
            return;
        }

        await upload(
            (operationId, onUploadProgress) =>
                tasksService.importDatabaseFromFile(databaseName, operationId, formData.file, dto, onUploadProgress),
            refreshRevisionsConfigurationWhenDone
        );
    };

    const refreshRevisionsConfigurationWhenDone = (operation: JQueryPromise<SmugglerResult>) => {
        const db = activeDatabaseTracker.default.database();
        if (!db || db.hasRevisionsConfiguration()) {
            return;
        }

        operation.done(async () => {
            try {
                const dbInfo = await tasksService.getDatabaseForStudio(databaseName);
                if (dbInfo.HasRevisionsConfiguration) {
                    db.hasRevisionsConfiguration(true);
                    collectionsTracker.default.configureRevisions(db);
                }
            } catch {
                // best-effort refresh
            }
        });
    };

    return {
        startImport,
        ...uploadState,
    };
}
