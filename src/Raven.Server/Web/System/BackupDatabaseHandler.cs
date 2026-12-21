using System.Threading.Tasks;
using Raven.Server.Documents.Commands.OngoingTasks;
using Raven.Server.Routing;
using Raven.Server.ServerWide.Context;
using Raven.Server.Web.System.Processors.Backups;
using Sparrow.Json;

namespace Raven.Server.Web.System
{
    public sealed class BackupDatabaseHandler : ServerRequestHandler
    {
        [RavenAction("/periodic-backup", "GET", AuthorizationStatus.ValidUser, EndpointType.Read)]
        public async Task GetPeriodicBackup()
        {
            using (var processor = new BackupDatabaseHandlerProcessorForGetPeriodicBackup(this))
                await processor.ExecuteAsync();
        }

        [RavenAction("/periodic-backup/status", "GET", AuthorizationStatus.ValidUser, EndpointType.Read)]
        public async Task GetPeriodicBackupStatus()
        {
            using (var processor = new BackupDatabaseHandlerProcessorForGetPeriodicBackupStatus(this))
                await processor.ExecuteAsync();
        }

        [RavenAction("/periodic-backup/result", "GET", AuthorizationStatus.ValidUser, EndpointType.Read)]
        public async Task GetBackupResult()
        {
            using (var processor = new BackupDatabaseHandlerProcessorForGetBackupResult(this))
                await processor.ExecuteAsync();
        }

        [RavenAction("/periodic-backup/history", "POST", AuthorizationStatus.ValidUser, EndpointType.Read)]
        public async Task GetBackupHistory()
        {
            using (var processor = new BackupDatabaseHandlerProcessorForGetBackupHistory(this))
                await processor.ExecuteAsync();
        }

        [RavenAction("/periodic-backup/history/timeline", "POST", AuthorizationStatus.ValidUser, EndpointType.Read)]
        public async Task GetBackupHistoryTimeline()
        {
            using (var processor = new BackupDatabaseHandlerProcessorForGetBackupHistoryTimeline(this))
                await processor.ExecuteAsync();
        }

        [RavenAction("/admin/periodic-backup/history/node", "POST", AuthorizationStatus.ClusterAdmin)]
        public async Task GetBackupHistoryOfNode()
        {
            using (var processor = new BackupDatabaseHandlerProcessorForGetBackupHistoryOfNode(this))
                await processor.ExecuteAsync();
        }

        [RavenAction("/admin/periodic-backup/history/timeline/node", "POST", AuthorizationStatus.ClusterAdmin)]
        public async Task GetBackupHistoryTimelineOfNode()
        {
            using (var processor = new BackupDatabaseHandlerProcessorForGetBackupHistoryTimelineOfNode(this))
                await processor.ExecuteAsync();
        }

        [RavenAction("/periodic-backup/upcoming", "POST", AuthorizationStatus.ValidUser, EndpointType.Read)]
        public async Task GetUpcomingBackups()
        {
            using (var processor = new BackupDatabaseHandlerProcessorForGetUpcomingBackups(this))
                await processor.ExecuteAsync();
        }

        [RavenAction("/periodic-backup/upcoming/timeline", "POST", AuthorizationStatus.ValidUser, EndpointType.Read)]
        public async Task GetUpcomingBackupsTimeline()
        {
            using (var processor = new BackupDatabaseHandlerProcessorForGetUpcomingBackupsTimeline(this))
                await processor.ExecuteAsync();
        }

        [RavenAction("/admin/periodic-backup/upcoming/node", "POST", AuthorizationStatus.ClusterAdmin)]
        public async Task GetUpcomingBackupsOfNode()
        {
            using (var processor = new BackupDatabaseHandlerProcessorForGetUpcomingBackupsOfNode(this))
                await processor.ExecuteAsync();
        }

        [RavenAction("/admin/periodic-backup/upcoming/timeline/node", "POST", AuthorizationStatus.ClusterAdmin)]
        public async Task GetUpcomingBackupsTimelineOfNode()
        {
            using (var processor = new BackupDatabaseHandlerProcessorForGetUpcomingBackupsTimelineOfNode(this))
                await processor.ExecuteAsync();
        }

        [RavenAction("/admin/debug/periodic-backup/timers", "GET", AuthorizationStatus.Operator)]
        public async Task GetAllPeriodicBackupsSchedule()
        {
            using (ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (context.OpenReadTransaction())
            await using (var writer = new AsyncBlittableJsonTextWriter(context, ResponseBodyStream()))
            {
                var result = new GetPeriodicBackupScheduleCommand.PeriodicBackupScheduleResponse();

                foreach (var databaseName in ServerStore.ServerBackupRunner.BackupsPerDatabasePerTaskId.Keys)
                    result.Timers.AddRange(ServerStore.ServerBackupRunner.GetPeriodicBackupsInformationFor(databaseName));

                result.Count = result.Timers.Count;

                var json = result.ToJson();

                context.Write(writer, json);
            }
        }

        [RavenAction("/admin/periodic-backup/decision-log/watch", "GET", AuthorizationStatus.Operator)]
        public async Task WatchBackupDecisionLog()
        {
            using (var processor = new BackupDatabaseHandlerProcessorForWatchDecisionLog(this))
                await processor.ExecuteAsync();
        }
    }
}
