using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Json;
using Raven.Server.ServerWide.Context;
using Sparrow.Json.Parsing;

using static Raven.Server.Web.System.Processors.Backups.BackupHistoryRequestHelper;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetBackupHistoryGroups : AbstractBackupHistoryHandlerProcessor
{
    private BackupHistoryGroupsRequest _request;

    public BackupDatabaseHandlerProcessorForGetBackupHistoryGroups([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override async ValueTask ExecuteAsync()
    {
        _request = await ReadRequestAsync(RequestHandler, JsonDeserializationServer.BackupHistoryGroupsRequest);

        await base.ExecuteAsync();
    }

    protected override List<string> RequestedDatabaseNames => _request.Groups.Select(group => group.DatabaseName).Distinct(StringComparer.OrdinalIgnoreCase).ToList();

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
                backupHistory = BackupHistoryStorage.GetBackupHistory(context, databaseRecords, allDatabases: false, query, _request.Groups);

            backupHistory.SortAndPage(query, keepGroupsWithoutFullBackup: true);

            await WriteResultAsync(context, nameof(BackupHistory), backupHistory.ToJson());
        }
    }
}
