using System;
using Raven.Client.Documents.Operations.Backups;
using Raven.Server.ServerWide.Context;

namespace Raven.Server.ServerWide.Backups.Policies.Database;

public class BackupDisabledPolicy : IDatabaseBackupPolicy
{
    public static readonly BackupDisabledPolicy Instance = new();

    private BackupDisabledPolicy()
    {
    }

    public string Name => "BackupDisabled";

    public bool CanDoBackup(ClusterOperationContext context, ServerStore serverStore, DatabaseBackupState backupState, DateTime now, out string reason, out BackupDecisionCategory category)
    {
        return IsDisabled(backupState.Configuration, out reason, out category) == false;
    }

    internal static bool IsDisabled(PeriodicBackupConfiguration configuration, out string reason, out BackupDecisionCategory category)
    {
        category = BackupDecisionCategory.Waiting;

        var disabledState = GetDisabledState(configuration);
        switch (disabledState)
        {
            case DisabledState.None:
                reason = null;
                return false;

            case DisabledState.TaskDisabled:
                reason = "The task is disabled.";
                return true;

            case DisabledState.AllDestinationsDisabled:
                reason = "All destinations of the task are disabled.";
                category = BackupDecisionCategory.HeldBack;
                return true;

            default:
                throw new ArgumentOutOfRangeException(nameof(disabledState), disabledState, $"Unknown disabled state '{disabledState}' of the backup task '{configuration.Name}'");
        }
    }

    internal static DisabledState GetDisabledState(PeriodicBackupConfiguration configuration)
    {
        if (configuration.Disabled)
            return DisabledState.TaskDisabled;

        if (configuration.HasBackup() == false)
            return DisabledState.AllDestinationsDisabled;

        return DisabledState.None;
    }

    internal enum DisabledState
    {
        None,
        TaskDisabled,
        AllDestinationsDisabled
    }
}
