import { useRef, useState } from "react";
import { useIsMounted } from "components/hooks/useIsMounted";
import useBoolean from "components/hooks/useBoolean";
import { useServices } from "components/hooks/useServices";
import notificationCenter from "common/notifications/notificationCenter";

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
    const { databasesService } = useServices();
    const [operationState, setOperationState] = useState<OperationState | null>(null);
    const { value: isResultModalOpen, setTrue: openResultModal, setFalse: closeResultModal } = useBoolean(false);
    const monitoredOperation = useRef<MonitoredOperation | null>(null);
    const isMounted = useIsMounted();

    const updateState = (update: (state: OperationState) => OperationState) => {
        if (isMounted()) {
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
                updateState((state) => ({ ...state, progress }))
            )
            .done((result: SmugglerResult) =>
                updateState((state) => ({ ...state, progress: result, status: "Completed", endTime: new Date() }))
            )
            .fail((error: OperationExceptionResult) =>
                updateState((state) => ({
                    ...state,
                    error,
                    status: operation.isAbortRequested ? "Canceled" : "Faulted",
                    endTime: new Date(),
                }))
            );
    };

    const abortOperation = async () => {
        const operation = monitoredOperation.current;
        if (!operation) {
            return;
        }

        operation.isAbortRequested = true;
        try {
            await databasesService.killOperation(operation.databaseName, operation.operationId);
        } catch {
            operation.isAbortRequested = false;
        }
    };

    const markFaultedWhenNoProgress = () =>
        updateState((state) =>
            state.status === "InProgress" && !state.progress
                ? { ...state, status: "Faulted", endTime: new Date() }
                : state
        );

    return {
        operationState,
        isResultModalOpen,
        closeResultModal,
        monitorOperation,
        abortOperation,
        markFaultedWhenNoProgress,
    };
}
