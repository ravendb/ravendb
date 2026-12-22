using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Json;

using static Raven.Server.Web.System.Processors.Backups.BackupActivityRequestHelper;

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
            var otherNodesTimelines = await GetFromNodesAsync(otherNodeTags, GetPathAndQueryForNode(RequestHandler, NodePath), nameof(BackupHistoryTimeline),
                JsonDeserializationServer.BackupHistoryTimeline);

            JoinNodeResults(otherNodesTimelines, timeline.UnreachableNodes, timeline.Join);
        }

        if (timeline.RetentionPeriodInDays == 0)
            timeline.RetentionPeriodInDays = ToDays(ServerRetentionPeriod);
    }
}
