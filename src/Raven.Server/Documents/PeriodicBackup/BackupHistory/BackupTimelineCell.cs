using System;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

internal readonly record struct BackupTimelineCell(string TaskName, DateTime FirstRunAt, DateTime LastRunAt, string Status, BackupRunType RunType, long? DurationInMs);
