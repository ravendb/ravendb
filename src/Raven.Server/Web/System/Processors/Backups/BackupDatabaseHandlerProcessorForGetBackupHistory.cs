using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Json;
using Raven.Server.ServerWide.Context;
using Sparrow.Json.Parsing;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetBackupHistory : AbstractBackupHistoryHandlerProcessor
{
    private const string FullBackupsPath = "/admin/periodic-backup/history/full-backups";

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
                backupHistory = BackupHistoryStorage.GetBackupHistory(context, databaseRecords, allDatabases: IsAllDatabases, query, RequestedGroups);

            var sortNeedsFullBackups = query.GroupBy != BackupHistoryGroupBy.None && query.SortBy is BackupHistorySortBy.Node or BackupHistorySortBy.Duration or BackupHistorySortBy.TaskName;
            var (answeredNodeTags, nodeTagsWithResultsNotReturned) = IsNodeRequest() ? ([], []) : await JoinOtherNodesHistoryAsync(backupHistory, query, sortNeedsFullBackups);

            if (answeredNodeTags.Count > 0)
            {
                using (context.OpenReadTransaction())
                    BackupHistoryStorage.CompleteGroups(context, backupHistory.Groups.Where(group => group.FullBackupInHistory == false));

                if (sortNeedsFullBackups)
                    await CompleteFullBackupsFromOtherNodesAsync(backupHistory, answeredNodeTags);
                else if (nodeTagsWithResultsNotReturned.Count > 0)
                    await JoinGroupsNotReturnedByOtherNodesAsync(backupHistory, nodeTagsWithResultsNotReturned);
            }

            backupHistory.SortAndPage(query, keepGroupsWithoutFullBackup: IsNodeRequest());

            if (answeredNodeTags.Count > 0 && sortNeedsFullBackups == false)
                await CompleteFullBackupsFromOtherNodesAsync(backupHistory, answeredNodeTags);

            await WriteResultAsync(context, nameof(BackupHistory), backupHistory.ToJson());
        }
    }

    private async Task<(List<string> AnsweredNodeTags, List<string> NodeTagsWithResultsNotReturned)> JoinOtherNodesHistoryAsync(BackupHistory backupHistory,
        BackupHistoryQuery query, bool sortNeedsFullBackups)
    {
        var answeredNodeTags = new List<string>();
        var nodeTagsWithResultsNotReturned = new List<string>();
        var otherNodeTags = GetOtherNodeTags();

        if (otherNodeTags.Count == 0)
            return (answeredNodeTags, nodeTagsWithResultsNotReturned);

        var pageSize = sortNeedsFullBackups && query.CountTotal
            ? int.MaxValue
            : (int)Math.Min((long)query.Start + query.PageSize, int.MaxValue);

        var pathAndQuery = GetNodeOnlyPathAndQuery((RequestHandler.StartParameter, "0"), (RequestHandler.PageSizeParameter, pageSize.ToString()));

        foreach (var (nodeTag, otherNodeHistory, error) in await GetFromNodesAsync(otherNodeTags, pathAndQuery, GetRequestBody(RequestedGroups, databaseNames: null), nameof(BackupHistory),
                     JsonDeserializationServer.BackupHistory))
        {
            if (otherNodeHistory == null)
            {
                backupHistory.AddUnreachableNode(nodeTag, error);
                continue;
            }

            if (otherNodeHistory.TotalResults > otherNodeHistory.Groups.Count + otherNodeHistory.Runs.Count)
                nodeTagsWithResultsNotReturned.Add(nodeTag);

            backupHistory.Join(otherNodeHistory);
            answeredNodeTags.Add(nodeTag);
        }

        return (answeredNodeTags, nodeTagsWithResultsNotReturned);
    }

    private async Task JoinGroupsNotReturnedByOtherNodesAsync(BackupHistory backupHistory, List<string> nodeTags)
    {
        var groupsWithoutFullBackup = GetGroupsWithoutFullBackup(backupHistory);
        if (groupsWithoutFullBackup.Count == 0)
            return;

        var pathAndQuery = GetNodeOnlyPathAndQuery((RequestHandler.StartParameter, "0"), (RequestHandler.PageSizeParameter, int.MaxValue.ToString()));

        foreach (var (nodeTag, otherNodeHistory, error) in await GetFromNodesAsync(nodeTags, pathAndQuery, GetGroupsRequestBody(groupsWithoutFullBackup),
                     nameof(BackupHistory), JsonDeserializationServer.BackupHistory))
        {
            if (otherNodeHistory == null)
            {
                backupHistory.AddUnreachableNode(nodeTag,
                    $"The node answered, but couldn't send its part of {groupsWithoutFullBackup.Count} groups, so the total may count some of them twice: {error}");
                continue;
            }

            backupHistory.JoinGroupsNotReturned(otherNodeHistory);
        }
    }

    private async Task CompleteFullBackupsFromOtherNodesAsync(BackupHistory backupHistory, List<string> nodeTags)
    {
        var groupsWithoutFullBackup = GetGroupsWithoutFullBackup(backupHistory);
        if (groupsWithoutFullBackup.Count == 0)
            return;

        var groupsByKey = groupsWithoutFullBackup.ToDictionary(group => group.Key);
        foreach (var (nodeTag, fullBackups, error) in await GetFromNodesAsync(nodeTags, FullBackupsPath, GetGroupsRequestBody(groupsWithoutFullBackup), nameof(BackupHistory),
                     JsonDeserializationServer.BackupHistory))
        {
            if (fullBackups == null)
            {
                backupHistory.AddUnreachableNode(nodeTag, $"The node answered, but couldn't send the full backups of {groupsWithoutFullBackup.Count} groups: {error}");
                continue;
            }

            foreach (var found in fullBackups.Groups)
            {
                if (groupsByKey.TryGetValue(found.Key, out var group) && group.FullBackupInHistory == false)
                    group.SetFullBackup(found.FullBackup);
            }
        }
    }

    private static List<BackupGroup> GetGroupsWithoutFullBackup(BackupHistory backupHistory) =>
        backupHistory.Groups.Where(group => group.FullBackupInHistory == false && group.FullBackup.CreatedAt != DateTime.MinValue).ToList();

    private Func<DynamicJsonValue> GetGroupsRequestBody(List<BackupGroup> groups) =>
        GetRequestBody(
            groups.Select(group => new BackupGroup { DatabaseName = group.DatabaseName, TaskId = group.TaskId, ShardNumber = group.ShardNumber, FullBackup = group.FullBackup }).ToList(),
            groups.Select(group => group.DatabaseName).Distinct(StringComparer.OrdinalIgnoreCase).ToList());
}
