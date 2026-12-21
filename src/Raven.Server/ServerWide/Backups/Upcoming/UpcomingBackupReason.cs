namespace Raven.Server.ServerWide.Backups.Upcoming;

public enum UpcomingBackupReason
{
    ConcurrentBackupsLimit,
    PreviousBackupStillRunning,
    ServerHeld,
    DelayedByUser,
    RunsLongerThanUsual,
    DatabaseIdle,
    BackupTaskDisabled,
    AllDestinationsDisabled,
    DatabaseDisabled,
    RestoreInProgress,
    TasksDisabledByMarker
}
