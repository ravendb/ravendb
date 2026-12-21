namespace Raven.Server.ServerWide.Backups;

internal readonly record struct BackupDurationEstimate(long? DurationInMs, int FromRunsCount);
