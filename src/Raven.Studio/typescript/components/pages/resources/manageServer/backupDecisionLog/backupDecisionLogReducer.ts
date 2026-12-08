import { BackupDecisionLogDetails } from "./backupDecisionLogTypes";
import { mergeDecisionLogEntries } from "./backupDecisionLogUtils";

export const BACKUP_DECISION_LOG_TAKE = 512;

interface ActionConnecting {
    type: "Connecting";
}

interface ActionSnapshotLoaded {
    type: "SnapshotLoaded";
    details: BackupDecisionLogDetails;
}

interface ActionUpdateLoaded {
    type: "UpdateLoaded";
    details: BackupDecisionLogDetails;
}

interface ActionConnectionFailed {
    type: "ConnectionFailed";
    failedAt: Date;
}

interface ActionServerErrorReceived {
    type: "ServerErrorReceived";
}

type BackupDecisionLogReducerAction =
    | ActionConnecting
    | ActionSnapshotLoaded
    | ActionUpdateLoaded
    | ActionConnectionFailed
    | ActionServerErrorReceived;

export interface BackupDecisionLogState {
    details: BackupDecisionLogDetails | null;
    status: "loading" | "success" | "reconnecting" | "error";
    disconnectedAt: Date | null;
}

export const backupDecisionLogInitialState: BackupDecisionLogState = {
    details: null,
    status: "loading",
    disconnectedAt: null,
};

export function backupDecisionLogReducer(
    state: BackupDecisionLogState,
    action: BackupDecisionLogReducerAction
): BackupDecisionLogState {
    switch (action.type) {
        case "Connecting":
            return { ...state, status: "loading" };
        case "SnapshotLoaded":
            return { details: action.details, status: "success", disconnectedAt: null };
        case "UpdateLoaded":
            return {
                ...state,
                details: {
                    ...action.details,
                    Databases: state.details.Databases,
                    Tasks: state.details.Tasks,
                    Entries: mergeDecisionLogEntries(
                        state.details.Entries,
                        action.details.Entries,
                        BACKUP_DECISION_LOG_TAKE
                    ),
                },
            };
        case "ConnectionFailed":
            switch (state.status) {
                case "success":
                    return { ...state, status: "reconnecting", disconnectedAt: action.failedAt };
                case "reconnecting":
                    return state;
                default:
                    return { ...state, status: "error" };
            }
        case "ServerErrorReceived":
            return { ...state, status: "error" };
    }
}
