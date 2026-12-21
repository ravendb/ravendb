using System;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

internal readonly record struct BackupDuration(BackupKind BackupKind, DateTime CreatedAt, long DurationInMs);
