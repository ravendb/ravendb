using System.Collections.Generic;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.ServerWide.Context;

namespace Raven.Server.Documents.TransactionMerger.Commands;

public sealed class DeleteExpiredBackupHistoryCommand : MergedTransactionCommand<ClusterOperationContext, ClusterTransaction>
{
    private readonly IReadOnlyList<ExpiredBackupHistoryEntry> _expiredEntries;

    public DeleteExpiredBackupHistoryCommand(IReadOnlyList<ExpiredBackupHistoryEntry> expiredEntries)
    {
        _expiredEntries = expiredEntries;
    }

    public int DeletedEntries { get; private set; }

    protected override long ExecuteCmd(ClusterOperationContext context)
    {
        DeletedEntries = BackupHistoryStorage.DeleteExpiredEntries(context, _expiredEntries);
        return DeletedEntries;
    }

    public override IReplayableCommandDto<ClusterOperationContext, ClusterTransaction, DeleteExpiredBackupHistoryCommand> ToDto(ClusterOperationContext context) =>
        new DeleteExpiredBackupHistoryCommandDto(_expiredEntries);

    private sealed record DeleteExpiredBackupHistoryCommandDto(IReadOnlyList<ExpiredBackupHistoryEntry> ExpiredEntries)
        : IReplayableCommandDto<ClusterOperationContext, ClusterTransaction, DeleteExpiredBackupHistoryCommand>
    {
        public DeleteExpiredBackupHistoryCommand ToCommand(ClusterOperationContext context, DocumentDatabase database) =>
            new(ExpiredEntries);
    }
}
