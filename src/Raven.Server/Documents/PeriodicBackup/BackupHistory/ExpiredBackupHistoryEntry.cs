using System;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public readonly record struct ExpiredBackupHistoryEntry(string DatabaseName, long TaskId, long CreatedAtTicks, DateTime CutoffTime);
