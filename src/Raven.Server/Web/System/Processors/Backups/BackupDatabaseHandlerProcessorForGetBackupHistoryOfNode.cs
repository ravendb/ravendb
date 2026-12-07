using System;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Json;
using Raven.Server.ServerWide.Context;
using Sparrow.Json.Parsing;

using static Raven.Server.Web.System.Processors.Backups.BackupHistoryRequestHelper;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetBackupHistoryOfNode : AbstractBackupHistoryHandlerProcessor
{
    private BackupHistoryRequest _request;

    public BackupDatabaseHandlerProcessorForGetBackupHistoryOfNode([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override async ValueTask ExecuteAsync()
    {
        _request = await ReadRequestAsync(RequestHandler, JsonDeserializationServer.BackupHistoryRequest);

        await base.ExecuteAsync();
    }

    protected override string[] RequestedDatabaseNames => _request.Databases;

    protected override Func<DynamicJsonValue> GetRequestBodyForNode() => _request.ToJson;

    protected override async ValueTask HandleCurrentNodeAsync()
    {
        var shardNumber = GetOptionalShardNumber(RequestHandler);
        var query = GetQuery(shardNumber);

        using (ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            BackupHistory backupHistory;
            using (context.OpenReadTransaction())
            using (var databaseRecords = ReadDatabaseRecords(context, shardNumber))
            {
                backupHistory = query.MatchesNode(ServerStore.NodeTag)
                    ? BackupHistoryStorage.GetBackupHistory(context, databaseRecords, allDatabases: IsAllDatabases, query, groups: null)
                    : new BackupHistory();
            }

            backupHistory.SortAndPage(query, keepGroupsWithoutFullBackup: true);

            await WriteResultAsync(context, nameof(BackupHistory), backupHistory.ToJson());
        }
    }
}
