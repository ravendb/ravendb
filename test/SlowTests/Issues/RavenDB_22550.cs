using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Server.Config;
using Raven.Server.NotificationCenter.Notifications;
using Raven.Tests.Core.Utils.Entities;
using Sparrow.Server;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Issues
{
    public class RavenDB_22550 : ClusterTestBase
    {
        public RavenDB_22550(ITestOutputHelper output) : base(output)
        {
        }

        // The local restore already lists only the top level of the backup location, so a restore pointed at the parent
        // of the backup folder fails fast. The cloud restores (S3, Azure, Google Cloud) are expected to behave the same:
        // see restore_from_parent_of_backup_folder_should_fail in RestoreFromS3, RestoreFromAzure and RestoreFromGoogleCloud.
        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task LocalRestoreFromParentOfBackupFolderShouldFail()
        {
            var backupPath = NewDataPath(suffix: "BackupFolder");

            using (var store = GetDocumentStore())
            {
                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "oren" }, "users/1");
                    await session.SaveChangesAsync();
                }

                var config = Backup.CreateBackupConfiguration(backupPath);
                await Backup.UpdateConfigAndRunBackupAsync(Server, config, store);

                var restoreConfiguration = new RestoreBackupConfiguration
                {
                    DatabaseName = $"restored_database-{Guid.NewGuid()}",
                    BackupLocation = backupPath,
                    DisableOngoingTasks = true
                };

                var operation = await store.Maintenance.Server.SendAsync(new RestoreBackupOperation(restoreConfiguration));
                var e = await Assert.ThrowsAnyAsync<Exception>(() => operation.WaitForCompletionAsync(TimeSpan.FromSeconds(60)));
                Assert.Contains("No files to restore", e.Message);
            }
        }

        // The customer couldn't stop the restore "even by restarting". A restore that a server restart interrupts must not
        // leave the database record in RestoreInProgress: nothing resumes the restore after the restart, so the database
        // would stay unusable for good.
        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task RestoreInterruptedByServerRestartShouldNotLeaveDatabaseInRestoreInProgress()
        {
            var backupPath = NewDataPath(suffix: "BackupFolder");
            var server = GetNewServer(new ServerCreationOptions { RunInMemory = false });

            using (var store = GetDocumentStore(new Options { Server = server, RunInMemory = false }))
            {
                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "oren" }, "users/1");
                    await session.SaveChangesAsync();
                }

                var backupOperation = await store.Maintenance.SendAsync(new BackupOperation(new BackupConfiguration
                {
                    BackupType = BackupType.Backup,
                    LocalSettings = new LocalSettings { FolderPath = backupPath }
                }));
                var backupResult = (BackupResult)await backupOperation.WaitForCompletionAsync(TimeSpan.FromSeconds(30));

                // pause the restore right after its database record is saved in the RestoreInProgress state,
                // and let it go on only once the server is shutting down
                var restoreIsInProgress = new AsyncManualResetEvent();
                var serverShutdown = server.ServerStore.ServerShutdown;
                server.ServerStore.ForTestingPurposesOnly().RestoreDatabaseAfterSavingDatabaseRecord += () =>
                {
                    restoreIsInProgress.Set();
                    serverShutdown.WaitHandle.WaitOne();
                };

                var databaseName = $"restored_database-{Guid.NewGuid()}";
                await store.Maintenance.Server.SendAsync(new RestoreBackupOperation(new RestoreBackupConfiguration
                {
                    DatabaseName = databaseName,
                    BackupLocation = Path.Combine(backupPath, backupResult.LocalBackup.BackupDirectory)
                }));

                Assert.True(await restoreIsInProgress.WaitAsync(TimeSpan.FromSeconds(30)), "The restore didn't reach the point where its database record is saved");

                var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(databaseName));
                Assert.Equal(DatabaseStateStatus.RestoreInProgress, record.DatabaseState);

                // restart the server in the middle of the restore
                var (dataDirectory, url, _) = await DisposeServerAndWaitForFinishOfDisposalAsync(server);
                server = GetNewServer(new ServerCreationOptions
                {
                    DeletePrevious = false,
                    RunInMemory = false,
                    DataDirectory = dataDirectory,
                    CustomSettings = new Dictionary<string, string> { [RavenConfiguration.GetKey(x => x.Core.ServerUrls)] = url }
                });

                // the server deletes the database of the interrupted restore in the background, after it starts
                var deleted = await WaitForValueAsync(async () =>
                    await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(databaseName)) == null, true, timeout: 30_000);

                record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(databaseName));
                Assert.True(deleted,
                    $"After the restart, the database '{databaseName}' is still in the {record?.DatabaseState} state, but no restore is running anymore");

                // the alert is raised right after the delete, under an id of its own, so it doesn't replace the alert of another restore
                var alertId = AlertRaised.GetKey(AlertType.RestoreError, databaseName);
                var alertRaised = await WaitForValueAsync(() =>
                {
                    using (server.ServerStore.NotificationCenter.Storage.Read(alertId, out var alert))
                    using (alert)
                        return Task.FromResult(alert != null);
                }, true, timeout: 10_000);
                Assert.True(alertRaised, $"The alert '{alertId}' about the interrupted restore wasn't raised");
            }
        }
    }
}
