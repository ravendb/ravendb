namespace Raven.Server.ServerWide.Backups.Upcoming;

public enum UpcomingBackupStatus
{
    OnTime,
    WillLikelyWait,
    Delayed,
    Running,
    WillLikelyBeSkipped,
    WontRun
}
