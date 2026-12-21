using System;
using Raven.Client.ServerWide;
using Raven.Server.ServerWide.Context;

namespace Raven.Server.ServerWide.Backups.Policies.Database;

public class DatabaseStatePolicy : IDatabaseBackupPolicy
{
    public static readonly DatabaseStatePolicy Instance = new();

    private DatabaseStatePolicy()
    {
    }

    public string Name => "DatabaseState";

    public bool CanDoBackup(ClusterOperationContext context, ServerStore serverStore, DatabaseBackupState backupState, DateTime now, out string reason, out BackupDecisionCategory category)
    {
        category = BackupDecisionCategory.Waiting;

        using (var rawRecord = serverStore.Cluster.ReadRawDatabaseRecord(context, backupState.OriginalDatabaseName))
            return GetBlockingState(rawRecord, out reason) == BlockingState.None;
    }

    internal static BlockingState GetBlockingState(RawDatabaseRecord rawRecord, out string reason)
    {
        reason = null;

        if (rawRecord == null)
            return BlockingState.None;

        if (rawRecord.IsDisabled)
        {
            reason = "The database is disabled.";
            return BlockingState.DatabaseDisabled;
        }

        if (rawRecord.DatabaseState == DatabaseStateStatus.RestoreInProgress)
        {
            reason = "The database is being restored.";
            return BlockingState.RestoreInProgress;
        }

        return BlockingState.None;
    }

    internal enum BlockingState
    {
        None,
        DatabaseDisabled,
        RestoreInProgress
    }
}
