using System;
using Raven.Server.ServerWide.Context;
using Sparrow.Logging;

namespace Raven.Server.ServerWide.Backups.Policies.Database;

public interface IDatabaseBackupPolicy
{
    string Name { get; }

    LogLevel LogLevel { get; }

    bool CanDoBackup(ClusterOperationContext context, ServerStore serverStore, DatabaseBackupState backupState, DateTime now, out string reason, out BackupDecisionCategory category);
}
