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
        {
            var blockingState = GetBlockingState(rawRecord);
            switch (blockingState)
            {
                case BlockingState.None:
                    break;

                case BlockingState.DatabaseDisabled:
                    reason = "The database is disabled.";
                    return false;

                case BlockingState.RestoreInProgress:
                    reason = "The database is being restored.";
                    return false;

                default:
                    throw new ArgumentOutOfRangeException(nameof(blockingState), blockingState,
                        $"Unknown database blocking state '{blockingState}' of {backupState}");
            }
        }

        reason = null;
        return true;
    }

    internal static BlockingState GetBlockingState(RawDatabaseRecord rawRecord)
    {
        if (rawRecord == null)
            return BlockingState.None;

        if (rawRecord.IsDisabled)
            return BlockingState.DatabaseDisabled;

        if (rawRecord.DatabaseState == DatabaseStateStatus.RestoreInProgress)
            return BlockingState.RestoreInProgress;

        return BlockingState.None;
    }

    internal enum BlockingState
    {
        None,
        DatabaseDisabled,
        RestoreInProgress
    }
}
