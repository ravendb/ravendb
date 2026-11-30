using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Json;
using Raven.Server.ServerWide.Context;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetBackupHistory : AbstractBackupHistoryHandlerProcessor
{
    public BackupDatabaseHandlerProcessorForGetBackupHistory([NotNull] RequestHandler requestHandler, [NotNull] BackupHistoryRequest request) : base(requestHandler, request ?? throw new ArgumentNullException(nameof(request)))
    {
    }

    protected override bool ShardNumberRequired => false;

    protected override async ValueTask HandleCurrentNodeAsync()
    {
        var shardNumber = GetOptionalShardNumber();
        var query = GetQuery(shardNumber);

        using (ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            BackupHistory backupHistory;
            using (context.OpenReadTransaction())
            using (var databaseRecords = ReadDatabaseRecords(context, shardNumber))
                backupHistory = BackupHistoryStorage.GetBackupHistory(context, databaseRecords, query);

            var answeredNodeTags = IsNodeRequest() ? [] : await JoinOtherNodesHistoryAsync(backupHistory, query);
            var sortNeedsFullBackups = query.SortBy is BackupHistorySortBy.Node or BackupHistorySortBy.Duration;

            if (answeredNodeTags.Count > 0)
            {
                using (context.OpenReadTransaction())
                    BackupHistoryStorage.CompleteGroups(context, backupHistory.Groups.Where(group => group.FullBackupInHistory == false));

                if (sortNeedsFullBackups)
                    await CompleteFullBackupsFromOtherNodesAsync(backupHistory, answeredNodeTags);
            }

            backupHistory.SortAndPage(query);

            if (answeredNodeTags.Count > 0 && sortNeedsFullBackups == false)
                await CompleteFullBackupsFromOtherNodesAsync(backupHistory, answeredNodeTags);

            await WriteResultAsync(context, nameof(BackupHistory), backupHistory.ToJson());
        }
    }

    private async Task<List<string>> JoinOtherNodesHistoryAsync(BackupHistory backupHistory, BackupHistoryQuery query)
    {
        var answeredNodeTags = new List<string>();
        var otherNodeTags = GetOtherNodeTags();

        if (otherNodeTags.Count == 0)
            return answeredNodeTags;

        var pageSize = query.GroupBy == BackupHistoryGroupBy.None
            ? (int)Math.Min((long)query.Start + query.PageSize, int.MaxValue)
            : int.MaxValue;

        var pathAndQuery = GetNodeOnlyPathAndQuery((RequestHandler.StartParameter, "0"), (RequestHandler.PageSizeParameter, pageSize.ToString()));

        foreach (var (nodeTag, otherNodeHistory, error) in await GetFromNodesAsync(otherNodeTags, pathAndQuery, GetRequestBody(), nameof(BackupHistory),
                     JsonDeserializationServer.BackupHistory))
        {
            if (otherNodeHistory == null)
            {
                backupHistory.UnreachableNodes.Add(new BackupHistoryUnreachableNode { NodeTag = nodeTag, Error = error });
                continue;
            }

            backupHistory.Join(otherNodeHistory);
            answeredNodeTags.Add(nodeTag);
        }

        return answeredNodeTags;
    }

    private async Task CompleteFullBackupsFromOtherNodesAsync(BackupHistory backupHistory, List<string> nodeTags)
    {
        var groupsWithoutFullBackup = backupHistory.Groups.Where(group => group.FullBackupInHistory == false && group.FullBackup.CreatedAt != DateTime.MinValue).ToList();
        if (groupsWithoutFullBackup.Count == 0)
            return;

        var groupsByKey = groupsWithoutFullBackup.ToDictionary(group => group.Key);
        var request = new BackupHistory
        {
            Groups = groupsWithoutFullBackup
                .Select(group => new BackupGroup { DatabaseName = group.DatabaseName, TaskId = group.TaskId, ShardNumber = group.ShardNumber, FullBackup = group.FullBackup })
                .ToList()
        };
        foreach (var (nodeTag, fullBackups, error) in await GetFromNodesAsync(nodeTags, $"{RequestHandler.HttpContext.Request.Path}/full-backups", request.ToJson, nameof(BackupHistory),
                     JsonDeserializationServer.BackupHistory))
        {
            if (fullBackups == null)
            {
                backupHistory.UnreachableNodes.Add(new BackupHistoryUnreachableNode
                {
                    NodeTag = nodeTag,
                    Error = $"The node answered, but couldn't send the full backups of {groupsWithoutFullBackup.Count} groups: {error}"
                });
                continue;
            }

            foreach (var found in fullBackups.Groups)
            {
                if (groupsByKey.TryGetValue(found.Key, out var group) && group.FullBackupInHistory == false)
                    group.SetFullBackup(found.FullBackup);
            }
        }
    }
}
