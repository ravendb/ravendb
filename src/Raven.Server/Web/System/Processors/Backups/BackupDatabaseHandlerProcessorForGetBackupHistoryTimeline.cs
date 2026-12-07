using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Json;

using static Raven.Server.Web.System.Processors.Backups.BackupHistoryRequestHelper;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetBackupHistoryTimeline : AbstractBackupHistoryTimelineHandlerProcessor
{
    private const string NodePath = "/admin/periodic-backup/history/timeline/node";

    public BackupDatabaseHandlerProcessorForGetBackupHistoryTimeline([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    protected override async Task JoinOtherNodesAsync(BackupHistoryTimeline timeline)
    {
        var otherNodeTags = GetOtherNodeTags();
        if (otherNodeTags.Count > 0)
        {
            foreach (var (nodeTag, otherNodeTimeline, error) in await GetFromNodesAsync(otherNodeTags, GetPathAndQueryForNode(RequestHandler, NodePath), GetRequestBodyForNode(),
                         nameof(BackupHistoryTimeline), JsonDeserializationServer.BackupHistoryTimeline))
            {
                if (otherNodeTimeline == null)
                {
                    timeline.UnreachableNodes.Add(new BackupHistoryUnreachableNode { NodeTag = nodeTag, Error = error });
                    continue;
                }

                timeline.Join(otherNodeTimeline);
            }
        }

        if (timeline.RetentionPeriodInDays == 0)
            timeline.RetentionPeriodInDays = ToDays(ServerRetentionPeriod);
    }
}
