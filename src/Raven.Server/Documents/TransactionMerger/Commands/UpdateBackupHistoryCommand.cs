using System.Collections.Generic;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;

namespace Raven.Server.Documents.TransactionMerger.Commands;

public sealed class UpdateBackupHistoryCommand : MergedTransactionCommand<ClusterOperationContext, ClusterTransaction>
{
    private readonly IReadOnlyList<BackupHistoryUpdate> _updates;

    public UpdateBackupHistoryCommand(IReadOnlyList<BackupHistoryUpdate> updates)
    {
        _updates = updates;
    }

    protected override long ExecuteCmd(ClusterOperationContext context)
    {
        var storedUpdates = 0;

        foreach (var update in _updates)
        {
            if (ClusterStateMachine.DatabaseExists(context, update.DatabaseName) == false)
                continue;

            BackupHistoryStorage.StoreBackupHistoryEntry(context, update.DatabaseName, update.TaskId, update.Entry);

            if (update.Result != null && update.Entry.Status != BackupRunStatus.Skipped)
                BackupHistoryStorage.StoreBackupResultDetails(context, update.DatabaseName, update.TaskId, update.Entry, update.Result);

            storedUpdates++;
        }

        return storedUpdates;
    }

    public override IReplayableCommandDto<ClusterOperationContext, ClusterTransaction, UpdateBackupHistoryCommand> ToDto(ClusterOperationContext context) =>
        new UpdateBackupHistoryCommandDto(_updates);

    private sealed record UpdateBackupHistoryCommandDto(IReadOnlyList<BackupHistoryUpdate> Updates)
        : IReplayableCommandDto<ClusterOperationContext, ClusterTransaction, UpdateBackupHistoryCommand>
    {
        public UpdateBackupHistoryCommand ToCommand(ClusterOperationContext context, DocumentDatabase database) =>
            new(Updates);
    }
}
