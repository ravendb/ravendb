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

internal sealed class BackupDatabaseHandlerProcessorForGetBackupHistory : AbstractBackupHistoryHandlerProcessor
{
    private const string NodePath = "/admin/periodic-backup/history/node";

    private BackupHistoryRequest _request;

    public BackupDatabaseHandlerProcessorForGetBackupHistory([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override async ValueTask ExecuteAsync()
    {
        _request = await ReadRequestAsync(RequestHandler, JsonDeserializationServer.BackupHistoryRequest);

        await base.ExecuteAsync();
    }

    protected override string[] RequestedDatabaseNames => _request.Databases;

    protected override Func<DynamicJsonValue> GetRequestBodyForNode() =>
        () => new BackupHistoryRequest { Databases = DatabaseNamesForNodes }.ToJson();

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
                    ? BackupHistoryStorage.GetBackupHistory(context, databaseRecords, allDatabases: IsAllDatabases, query)
                    : new BackupHistory();

                backupHistory.NonExistingDatabases.AddRange(databaseRecords.NonExistingDatabases);
            }

            await JoinOtherNodesHistoryAsync(backupHistory, query, GetOtherNodeTags().Where(query.MatchesNode).ToList());

            backupHistory.SortAndPage(query);

            await WriteResultAsync(context, nameof(BackupHistory), backupHistory.ToJson());
        }
    }

    private async Task JoinOtherNodesHistoryAsync(BackupHistory backupHistory, BackupHistoryQuery query, List<string> nodeTags)
    {
        if (nodeTags.Count == 0)
            return;

        var pageSize = (int)Math.Min((long)query.Start + query.PageSize, int.MaxValue);

        var pathAndQuery = GetPathAndQueryForNode(RequestHandler, NodePath, (RequestHandler.StartParameter, "0"), (RequestHandler.PageSizeParameter, pageSize.ToString()));

        foreach (var (nodeTag, otherNodeHistory, error) in await GetFromNodesAsync(nodeTags, pathAndQuery, GetRequestBodyForNode(), nameof(BackupHistory),
                     JsonDeserializationServer.BackupHistory))
        {
            if (otherNodeHistory == null)
            {
                backupHistory.UnreachableNodes.Add(new BackupHistoryUnreachableNode { NodeTag = nodeTag, Error = error });
                continue;
            }

            backupHistory.Join(otherNodeHistory);
        }
    }
}
