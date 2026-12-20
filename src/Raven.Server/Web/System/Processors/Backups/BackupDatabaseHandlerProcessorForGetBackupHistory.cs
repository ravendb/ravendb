using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Json;
using Sparrow.Json.Parsing;

using static Raven.Server.Web.System.Processors.Backups.BackupHistoryRequestHelper;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetBackupHistory : AbstractBackupHistoryListHandlerProcessor
{
    private const string NodePath = "/admin/periodic-backup/history/node";

    public BackupDatabaseHandlerProcessorForGetBackupHistory([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    protected override DynamicJsonValue CreateRequestBodyForNode() =>
        new BackupHistoryRequest { Databases = DatabaseNamesForNodes }.ToJson();

    protected override async Task JoinOtherNodesAsync(BackupHistory backupHistory, BackupHistoryQuery query, List<string> nonExistingDatabases)
    {
        backupHistory.NonExistingDatabases.AddRange(nonExistingDatabases);

        var nodeTags = GetOtherNodeTags().Where(query.MatchesNode).ToList();
        if (nodeTags.Count == 0)
            return;

        var pageSize = (int)Math.Min((long)query.Start + query.PageSize, int.MaxValue);

        var pathAndQuery = GetPathAndQueryForNode(RequestHandler, NodePath, (RequestHandler.StartParameter, "0"), (RequestHandler.PageSizeParameter, pageSize.ToString()));

        foreach (var (nodeTag, otherNodeHistory, error) in await GetFromNodesAsync(nodeTags, pathAndQuery, nameof(BackupHistory),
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
