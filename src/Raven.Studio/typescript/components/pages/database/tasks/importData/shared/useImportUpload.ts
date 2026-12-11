import { useState } from "react";
import { useAppSelector } from "components/store";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import { useServices } from "components/hooks/useServices";
import { useIsMounted } from "components/hooks/useIsMounted";
import messagePublisher from "common/messagePublisher";
import { useStudioTranslation } from "components/hooks/useStudioTranslation";
import { useImportOperationMonitor } from "components/pages/database/tasks/importData/shared/useImportOperationMonitor";

type SmugglerResult = Raven.Client.Documents.Smuggler.SmugglerResult;

type UploadFile = (operationId: number, onUploadProgress: (percent: number) => void) => Promise<unknown>;

const UPLOAD_COMPLETE_HIDE_DELAY_MS = 700;

export function useImportUpload() {
    const t = useStudioTranslation("importData");
    const databaseName = useAppSelector(databaseSelectors.activeDatabaseName);
    const { tasksService } = useServices();
    const isMounted = useIsMounted();

    const [uploadPercent, setUploadPercent] = useState<number | null>(null);
    const {
        operationState,
        isResultModalOpen,
        closeResultModal,
        monitorOperation,
        abortOperation,
        isAbortRequested,
        markEndedWhenNoProgress,
    } = useImportOperationMonitor();

    const handleUploadProgress = (percent: number) => {
        if (!isMounted()) {
            return;
        }
        setUploadPercent(Math.round(percent));
        // the request stays open until the server-side import finishes
        if (percent === 100) {
            setTimeout(() => {
                if (isMounted()) {
                    setUploadPercent(null);
                }
            }, UPLOAD_COMPLETE_HIDE_DELAY_MS);
        }
    };

    const upload = async (
        uploadFile: UploadFile,
        onOperationStarted?: (operation: JQueryPromise<SmugglerResult>) => void
    ) => {
        let operationId: number;
        try {
            operationId = await tasksService.getNextOperationId(databaseName);
        } catch (error) {
            messagePublisher.reportError(t("nextTaskIdError"), error?.responseText ?? String(error), error?.statusText);
            return;
        }

        const operation = monitorOperation(databaseName, operationId);
        setUploadPercent(0);
        onOperationStarted?.(operation);

        try {
            await uploadFile(operationId, handleUploadProgress);
        } catch (error) {
            if (!isAbortRequested()) {
                messagePublisher.reportError(t("uploadFailed"), error?.responseText, error?.statusText);
            }
            // when the upload fails before the server registers progress, monitorOperation never settles
            markEndedWhenNoProgress();
        } finally {
            if (isMounted()) {
                setUploadPercent(null);
            }
        }
    };

    return {
        upload,
        uploadPercent,
        isUploading: uploadPercent != null,
        operationState,
        isResultModalOpen,
        closeResultModal,
        abortOperation,
    };
}
