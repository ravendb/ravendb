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
    private const string GroupsPath = "/admin/periodic-backup/history/groups";

    private const string FullBackupsPath = "/admin/periodic-backup/history/full-backups";

    private BackupHistoryRequest _request;

    public BackupDatabaseHandlerProcessorForGetBackupHistory([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    public override async ValueTask ExecuteAsync()
    {
        _request = await ReadRequestAsync(RequestHandler, JsonDeserializationServer.BackupHistoryRequest);

        await base.ExecuteAsync();
    }

    protected override List<string> RequestedDatabaseNames => _request.Databases;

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
                    ? BackupHistoryStorage.GetBackupHistory(context, databaseRecords, allDatabases: IsAllDatabases, query, groups: null)
                    : new BackupHistory();
            }

            var otherNodeTags = IsNodeRequest() ? [] : GetOtherNodeTags();
            var sortNeedsFullBackups = query.GroupBy != BackupHistoryGroupBy.None && query.SortBy is BackupHistorySortBy.Node or BackupHistorySortBy.Duration or BackupHistorySortBy.TaskName;
            var (answeredNodeTags, nodeTagsWithResultsNotReturned) =
                await JoinOtherNodesHistoryAsync(backupHistory, query, sortNeedsFullBackups, otherNodeTags.Where(query.MatchesNode).ToList());
            var fullBackupNodeTags = answeredNodeTags.Concat(otherNodeTags.Where(nodeTag => query.MatchesNode(nodeTag) == false)).ToList();

            if (answeredNodeTags.Count > 0)
            {
                using (context.OpenReadTransaction())
                    BackupHistoryStorage.CompleteGroups(context, backupHistory.Groups.Where(group => group.FullBackupInHistory == false));

                if (sortNeedsFullBackups == false && nodeTagsWithResultsNotReturned.Count > 0)
                    await JoinGroupsNotReturnedByOtherNodesAsync(backupHistory, nodeTagsWithResultsNotReturned);
            }

            if (sortNeedsFullBackups)
                await CompleteFullBackupsFromOtherNodesAsync(backupHistory, fullBackupNodeTags);

            backupHistory.SortAndPage(query, keepGroupsWithoutFullBackup: IsNodeRequest());

            if (sortNeedsFullBackups == false)
                await CompleteFullBackupsFromOtherNodesAsync(backupHistory, fullBackupNodeTags);

            await WriteResultAsync(context, nameof(BackupHistory), backupHistory.ToJson());
        }
    }

    private async Task<(List<string> AnsweredNodeTags, List<string> NodeTagsWithResultsNotReturned)> JoinOtherNodesHistoryAsync(BackupHistory backupHistory,
        BackupHistoryQuery query, bool sortNeedsFullBackups, List<string> nodeTags)
    {
        var answeredNodeTags = new List<string>();
        var nodeTagsWithResultsNotReturned = new List<string>();

        if (nodeTags.Count == 0)
            return (answeredNodeTags, nodeTagsWithResultsNotReturned);

        var pageSize = sortNeedsFullBackups && query.CountTotal
            ? int.MaxValue
            : (int)Math.Min((long)query.Start + query.PageSize, int.MaxValue);

        var pathAndQuery = GetPathAndQueryForNode(RequestHandler, HttpContext.Request.Path, (RequestHandler.StartParameter, "0"), (RequestHandler.PageSizeParameter, pageSize.ToString()));

        foreach (var (nodeTag, otherNodeHistory, error) in await GetFromNodesAsync(nodeTags, pathAndQuery, GetRequestBodyForNode(), nameof(BackupHistory),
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

        var pathAndQuery = GetPathAndQueryForNode(RequestHandler, GroupsPath, (RequestHandler.StartParameter, "0"), (RequestHandler.PageSizeParameter, int.MaxValue.ToString()));
        var groupKeys = groupsWithoutFullBackup.Select(BackupGroupKey.From).ToList();

        foreach (var (nodeTag, otherNodeHistory, error) in await GetFromNodesAsync(nodeTags, pathAndQuery, () => new BackupHistoryGroupsRequest { Groups = groupKeys }.ToJson(),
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
        if (nodeTags.Count == 0)
            return;

        var groupsWithoutFullBackup = GetGroupsWithoutFullBackup(backupHistory);
        if (groupsWithoutFullBackup.Count == 0)
            return;

        var groupsByKey = groupsWithoutFullBackup.ToDictionary(group => group.Key);
        var groupKeys = groupsWithoutFullBackup.Select(BackupGroupKey.From).ToList();

        foreach (var (nodeTag, fullBackups, error) in await GetFromNodesAsync(nodeTags, FullBackupsPath, () => new BackupHistoryGroupsRequest { Groups = groupKeys }.ToJson(),
                     nameof(BackupHistoryFullBackups), JsonDeserializationServer.BackupHistoryFullBackups))
        {
            if (fullBackups == null)
            {
                backupHistory.AddUnreachableNode(nodeTag, $"The node couldn't send the full backups of {groupsWithoutFullBackup.Count} groups: {error}");
                continue;
            }

            foreach (var found in fullBackups.FullBackups)
            {
                if (groupsByKey.TryGetValue(found.Group.Key, out var group) && group.FullBackupInHistory == false)
                    group.SetFullBackup(found.FullBackup);
            }
        }
    }

    private static List<BackupGroup> GetGroupsWithoutFullBackup(BackupHistory backupHistory) =>
        backupHistory.Groups.Where(group => group.FullBackupInHistory == false && group.FullBackup.CreatedAt != DateTime.MinValue).ToList();
}
