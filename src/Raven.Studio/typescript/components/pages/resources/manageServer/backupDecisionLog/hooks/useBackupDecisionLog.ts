import { useEffect, useReducer, useState } from "react";
import messagePublisher from "common/messagePublisher";
import { useServices } from "components/hooks/useServices";
import { BackupDecisionFilters } from "components/pages/resources/manageServer/backupDecisionLog/backupDecisionLogTypes";
import { toDecisionLogQuery } from "components/pages/resources/manageServer/backupDecisionLog/backupDecisionLogUtils";
import {
    backupDecisionLogInitialState,
    backupDecisionLogReducer,
    BACKUP_DECISION_LOG_TAKE,
} from "components/pages/resources/manageServer/backupDecisionLog/backupDecisionLogReducer";

export const BACKUP_DECISION_LOG_LOAD_ERROR = "Unable to load the backup decision log";

export function useBackupDecisionLog(filters: BackupDecisionFilters) {
    const { manageServerService } = useServices();
    const query = toDecisionLogQuery(filters, BACKUP_DECISION_LOG_TAKE);
    const [state, dispatch] = useReducer(backupDecisionLogReducer, backupDecisionLogInitialState);
    const [connectionId, setConnectionId] = useState(0);

    useEffect(() => {
        let isDisposed = false;
        dispatch({ type: "Connecting" });

        const client = manageServerService.watchBackupDecisionLog(
            query,
            (message) => {
                if (isDisposed) {
                    return;
                }
                if (message.Type === "Error") {
                    isDisposed = true;
                    client.dispose();
                    messagePublisher.reportError(BACKUP_DECISION_LOG_LOAD_ERROR, message.Exception);
                    dispatch({ type: "ServerErrorReceived" });
                    return;
                }
                const { Type, ...details } = message;
                dispatch(Type === "Snapshot" ? { type: "SnapshotLoaded", details } : { type: "UpdateLoaded", details });
            },
            () => {
                if (!isDisposed) {
                    dispatch({ type: "ConnectionFailed", failedAt: new Date() });
                }
            }
        );

        return () => {
            isDisposed = true;
            client?.dispose();
        };
    }, [manageServerService, query, connectionId]);

    return {
        details: state.details,
        isLoading: state.status === "loading",
        isError: state.status === "error",
        disconnectedAt: state.disconnectedAt,
        reconnect: () => setConnectionId((x) => x + 1),
    };
}
