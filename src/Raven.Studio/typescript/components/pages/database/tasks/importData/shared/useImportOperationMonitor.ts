import { useRef, useState } from "react";
import { useIsMounted } from "components/hooks/useIsMounted";
import useBoolean from "components/hooks/useBoolean";
import { useServices } from "components/hooks/useServices";
import notificationCenter from "common/notifications/notificationCenter";
import messagePublisher from "common/messagePublisher";
import { useStudioTranslation } from "components/hooks/useStudioTranslation";

type SmugglerResult = Raven.Client.Documents.Smuggler.SmugglerResult;
type OperationStatus = Raven.Client.Documents.Operations.OperationStatus;
type OperationExceptionResult = Raven.Client.Documents.Operations.OperationExceptionResult;

export interface OperationState {
    progress: SmugglerResult | null;
    error: OperationExceptionResult | null;
    status: OperationStatus;
    startTime: Date;
    endTime: Date | null;
}

interface MonitoredOperation {
    databaseName: string;
    operationId: number;
    isAbortRequested: boolean;
}

export function useImportOperationMonitor() {
    const t = useStudioTranslation("common");
    const { databasesService } = useServices();
    const [operationState, setOperationState] = useState<OperationState | null>(null);
    const { value: isResultModalOpen, setTrue: openResultModal, setFalse: closeResultModal } = useBoolean(false);
    const monitoredOperation = useRef<MonitoredOperation | null>(null);
    const isMounted = useIsMounted();

    const updateState = (operation: MonitoredOperation, update: (state: OperationState) => OperationState) => {
        if (isMounted() && operation === monitoredOperation.current) {
            setOperationState((prev) => (prev ? update(prev) : prev));
        }
    };

    const monitorOperation = (databaseName: string, operationId: number): JQueryPromise<SmugglerResult> => {
        const operation: MonitoredOperation = { databaseName, operationId, isAbortRequested: false };
        monitoredOperation.current = operation;
        setOperationState({
            progress: null,
            error: null,
            status: "InProgress",
            startTime: new Date(),
            endTime: null,
        });
        openResultModal();

        return notificationCenter.instance
            .monitorOperation<SmugglerResult>(databaseName, operationId, (progress) =>
                updateState(operation, (state) => ({ ...state, progress }))
            )
            .done((result: SmugglerResult) =>
                updateState(operation, (state) => ({
                    ...state,
                    progress: result,
                    status: "Completed",
                    endTime: new Date(),
                }))
            )
            .fail((error: OperationExceptionResult) =>
                updateState(operation, (state) => ({
                    ...state,
                    error,
                    status: operation.isAbortRequested ? "Canceled" : "Faulted",
                    endTime: new Date(),
                }))
            );
    };

    const abortOperation = async (): Promise<boolean> => {
        const operation = monitoredOperation.current;
        if (!operation) {
            return false;
        }

        operation.isAbortRequested = true;
        try {
            await databasesService.killOperation(operation.databaseName, operation.operationId);
            return true;
        } catch {
            operation.isAbortRequested = false;
            messagePublisher.reportError(t("abortFailed"));
            return false;
        }
    };

    const isAbortRequested = () => monitoredOperation.current?.isAbortRequested ?? false;

    const markEndedWhenNoProgress = () => {
        const operation = monitoredOperation.current;
        updateState(operation, (state) =>
            state.status === "InProgress" && !state.progress
                ? { ...state, status: operation.isAbortRequested ? "Canceled" : "Faulted", endTime: new Date() }
                : state
        );
    };

    return {
        operationState,
        isResultModalOpen,
        closeResultModal,
        monitorOperation,
        abortOperation,
        isAbortRequested,
        markEndedWhenNoProgress,
    };
}
