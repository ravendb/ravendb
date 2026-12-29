using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Microsoft.AspNetCore.Http.Features.Authentication;
using Raven.Client.Documents.Operations.Backups;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Json;
using Raven.Server.NotificationCenter;
using Raven.Server.NotificationCenter.Notifications;
using Raven.Server.NotificationCenter.Notifications.Details;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Sparrow.Json;
using Sparrow.Logging;

namespace Raven.Server.Documents.Handlers.Processors.OngoingTasks
{
    internal abstract class AbstractOngoingTasksHandlerProcessorForBackupDatabaseOnce<TRequestHandler, TOperationContext> : AbstractDatabaseHandlerProcessor<TRequestHandler, TOperationContext>
        where TOperationContext : JsonOperationContext
        where TRequestHandler : AbstractDatabaseRequestHandler<TOperationContext>
    {
        protected AbstractOngoingTasksHandlerProcessorForBackupDatabaseOnce([NotNull] TRequestHandler requestHandler) : base(requestHandler)
        {
        }

        private static int _oneTimeBackupCounter;

        protected abstract void ScheduleBackup(BackupConfiguration backupConfiguration, long operationId, string backupName, Stopwatch sw, DateTime startTime, OperationCancelToken token);

        protected abstract long GetNextOperationId();

        protected abstract AbstractNotificationCenter GetNotificationCenter();

        protected string OriginalDatabaseName => ShardHelper.ToDatabaseName(RequestHandler.DatabaseName);

        protected virtual void AssertBackup(BackupConfiguration configuration)
        {
            var authConnection = HttpContext.Features.Get<IHttpAuthenticationFeature>() as RavenServer.AuthenticateConnection;

            BackupConfigurationHelper.AssertOneTimeBackup(configuration, ServerStore, authConnection);
        }

        public override async ValueTask ExecuteAsync()
        {
            using (ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            {
                var json = await context.ReadForMemoryAsync(RequestHandler.RequestBodyStream(), "database-backup");
                var backupConfiguration = JsonDeserializationServer.BackupConfiguration(json);
                var backupName = $"One Time Backup #{Interlocked.Increment(ref _oneTimeBackupCounter)}";
                var operationId = RequestHandler.GetLongQueryString("operationId", required: false) ?? GetNextOperationId();
                var startTime = RequestHandler.GetDateTimeQueryString("startTime", required: false) ?? DateTime.UtcNow;

                ServerStore.ServerBackupRunner.CheckServerHealthBeforeBackup(backupName);

                AssertBackup(backupConfiguration);

                var sw = Stopwatch.StartNew();
                ServerStore.ServerBackupRunner.ConcurrentBackups.TakePlace(OriginalDatabaseName, backupName, Logger);

                if (Logger.IsInfoEnabled)
                    Logger.Info($"Starting backup task '{backupName}' of database '{RequestHandler.DatabaseName}'");

                var scheduled = false;
                try
                {
                    var cancelToken = RequestHandler.CreateBackgroundOperationToken();
                    ScheduleBackup(backupConfiguration, operationId, backupName, sw, startTime, cancelToken);
                    scheduled = true;

                    await using (var writer = new AsyncBlittableJsonTextWriter(context, RequestHandler.ResponseBodyStream()))
                    {
                        writer.WriteOperationIdAndNodeTag(context, operationId, ServerStore.NodeTag);
                    }

                    if (RavenLogManager.Instance.IsAuditEnabled)
                    {
                        var target = $"'{Web.RequestHandler.BackupDatabaseOnceTag}' with operation ID: '{operationId}'";

                        var configurationJson = backupConfiguration.ToAuditJson();
                        if (configurationJson != null)
                            target += $" Configuration: {context.ReadObject(configurationJson, Web.RequestHandler.BackupDatabaseOnceTag)}";

                        RequestHandler.LogAuditForDatabase(RequestHandler.DatabaseName, action: "BACKUP", target);
                    }
                }
                catch (Exception e)
                {
                    if (scheduled == false)
                        ServerStore.ServerBackupRunner.ConcurrentBackups.FinishBackup(OriginalDatabaseName, backupName, backupStatus: null, sw.Elapsed, Logger);

                    var message = $"Failed to run backup: '{backupName}'";

                    if (Logger.IsErrorEnabled)
                        Logger.Error(message, e);

                    GetNotificationCenter().Add(AlertRaised.Create(
                        RequestHandler.DatabaseName,
                        message,
                        null,
                        AlertReason.PeriodicBackup,
                        NotificationSeverity.Error,
                        details: new ExceptionDetails(e)));

                    throw;
                }
            }
        }
    }
}
