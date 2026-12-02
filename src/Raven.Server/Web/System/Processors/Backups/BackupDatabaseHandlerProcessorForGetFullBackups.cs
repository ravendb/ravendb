using System;
using System.Linq;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.ServerWide.Context;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetFullBackups : AbstractBackupHistoryHandlerProcessor
{
    public BackupDatabaseHandlerProcessorForGetFullBackups([NotNull] RequestHandler requestHandler, [NotNull] BackupHistoryRequest request) : base(requestHandler, request ?? throw new ArgumentNullException(nameof(request)))
    {
    }

    protected override bool ShardNumberRequired => false;

    protected override async ValueTask HandleCurrentNodeAsync()
    {
        using (ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            var groups = (RequestedGroups ?? []).Where(group => IsRequestedDatabase(group.DatabaseName)).ToList();

            using (context.OpenReadTransaction())
                BackupHistoryStorage.CompleteGroups(context, groups);

            var fullBackups = new BackupHistory { Groups = groups.Where(group => group.FullBackupInHistory).ToList() };

            await WriteResultAsync(context, nameof(BackupHistory), fullBackups.ToJson());
        }
    }
}
