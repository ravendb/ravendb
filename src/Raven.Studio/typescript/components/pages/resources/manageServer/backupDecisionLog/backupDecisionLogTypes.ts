export type BackupDecisionCategory = Raven.Server.ServerWide.Backups.BackupDecisionCategory;
export type BackupDecisionLogEntry = Raven.Server.ServerWide.Backups.BackupDecisionLogEntry;
export type BackupDecisionLogTask = Raven.Server.ServerWide.Backups.BackupDecisionLogTask;
export type BackupDecisionLogSummary = Raven.Server.ServerWide.Backups.BackupDecisionLogSummary;
export type BackupDecisionOutcome = Raven.Server.ServerWide.Backups.BackupDecisionLogSummary.Outcome;
export type BackupDecisionLogDetails = Raven.Server.ServerWide.Backups.BackupDecisionLogDetails;

export interface BackupDecisionLogDetailsMessage extends BackupDecisionLogDetails {
    Type: "Snapshot" | "Update";
}

export interface BackupDecisionLogErrorMessage {
    Type: "Error";
    Exception: string;
}

export type BackupDecisionLogMessage = BackupDecisionLogDetailsMessage | BackupDecisionLogErrorMessage;

export interface BackupDecisionFilters {
    reason: string;
    events: BackupDecisionCategory[];
    databases: string[];
    taskIds: string[];
    dateFrom: Date | null;
    dateTo: Date | null;
}

export const emptyBackupDecisionFilters: BackupDecisionFilters = {
    reason: "",
    events: [],
    databases: [],
    taskIds: [],
    dateFrom: null,
    dateTo: null,
};
