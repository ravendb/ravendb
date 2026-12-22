using System.Collections.Generic;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Json;
using Raven.Server.ServerWide.Context;

using static Raven.Server.Web.System.Processors.Backups.BackupActivityRequestHelper;

namespace Raven.Server.Web.System.Processors.Backups;

internal abstract class AbstractBackupHistoryListHandlerProcessor : AbstractBackupHistoryHandlerProcessor
{
    private BackupHistoryRequest _request;

    protected AbstractBackupHistoryListHandlerProcessor([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override async ValueTask ExecuteAsync()
    {
        _request = await ReadRequestAsync(RequestHandler, JsonDeserializationServer.BackupHistoryRequest);

        await base.ExecuteAsync();
    }

    protected override string[] RequestedDatabaseNames => _request.Databases;

    protected override async ValueTask HandleCurrentNodeAsync()
    {
        var shardNumber = GetOptionalShardNumber(RequestHandler);
        var query = GetQuery(shardNumber);

        using (ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            BackupHistory backupHistory;
            List<string> nonExistingDatabases;
            using (context.OpenReadTransaction())
            using (var databaseRecords = ReadDatabaseRecords(context, DatabaseNames ?? GetDatabaseNamesWithHistory(context), shardNumber))
            {
                backupHistory = query.MatchesNode(ServerStore.NodeTag)
                    ? BackupHistoryStorage.GetBackupHistory(context, databaseRecords, allDatabases: IsAllDatabases, query)
                    : new BackupHistory();

                nonExistingDatabases = databaseRecords.NonExistingDatabases;
            }

            await JoinOtherNodesAsync(backupHistory, query, nonExistingDatabases);

            backupHistory.SortAndPage(query);

            await WriteResultAsync(context, nameof(BackupHistory), backupHistory.ToJson());
        }
    }

    protected abstract Task JoinOtherNodesAsync(BackupHistory backupHistory, BackupHistoryQuery query, List<string> nonExistingDatabases);
}
