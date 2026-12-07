using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetBackupHistoryTimelineOfNode : AbstractBackupHistoryTimelineHandlerProcessor
{
    public BackupDatabaseHandlerProcessorForGetBackupHistoryTimelineOfNode([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    protected override Task JoinOtherNodesAsync(BackupHistoryTimeline timeline) => Task.CompletedTask;
}
