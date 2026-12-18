using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Conventions;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Server;
using Raven.Server.Config;
using Raven.Server.Documents.PeriodicBackup.Restore;
using Raven.Server.NotificationCenter.Notifications;
using Raven.Server.ServerWide.Context;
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
                var alertRaised = await WaitForValueAsync(() => Task.FromResult(HasStoredNotification(server, alertId)), true, timeout: 10_000);
                Assert.True(alertRaised, $"The alert '{alertId}' about the interrupted restore wasn't raised");

                // a database that wasn't being restored is left alone
                record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
                Assert.NotNull(record);
                Assert.Equal(DatabaseStateStatus.Normal, record.DatabaseState);

                using (var session = store.OpenAsyncSession())
                {
                    var user = await session.LoadAsync<User>("users/1");
                    Assert.Equal("oren", user?.Name);
                }
            }
        }

        // On startup a node deletes only the interrupted restores it ran itself. A restore that is running on another node
        // is in the RestoreInProgress state too, and must not be deleted when some other node of the cluster starts.
        [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Cluster)]
        public async Task StartupShouldNotDeleteRestoreRunningOnAnotherNode()
        {
            var backupPath = NewDataPath(suffix: "BackupFolder");
            var (nodes, leader) = await CreateRaftCluster(2);
            var restoringNode = nodes[0];
            var otherNode = nodes[1];

            using (var store = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 1 }))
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

                // pause the restore right after its database record is saved in the RestoreInProgress state
                var restoreIsInProgress = new AsyncManualResetEvent();
                using (var releaseRestore = new ManualResetEventSlim())
                {
                    var serverShutdown = restoringNode.ServerStore.ServerShutdown;
                    restoringNode.ServerStore.ForTestingPurposesOnly().RestoreDatabaseAfterSavingDatabaseRecord += () =>
                    {
                        restoreIsInProgress.Set();
                        WaitHandle.WaitAny(new[] { releaseRestore.WaitHandle, serverShutdown.WaitHandle });
                    };

                    // the restore runs on the node that gets the request
                    using (var restoringNodeStore = new DocumentStore
                    {
                        Urls = new[] { restoringNode.WebUrl },
                        Conventions = new DocumentConventions { DisableTopologyUpdates = true }
                    }.Initialize())
                    {
                        var databaseName = $"restored_database-{Guid.NewGuid()}";
                        var restoreOperation = await restoringNodeStore.Maintenance.Server.SendAsync(new RestoreBackupOperation(new RestoreBackupConfiguration
                        {
                            DatabaseName = databaseName,
                            BackupLocation = Path.Combine(backupPath, backupResult.LocalBackup.BackupDirectory)
                        }));

                        Assert.True(await restoreIsInProgress.WaitAsync(TimeSpan.FromSeconds(30)), "The restore didn't reach the point where its database record is saved");

                        var stateOnOtherNode = await WaitForValueAsync(() => Task.FromResult(GetDatabaseState(otherNode, databaseName)),
                            DatabaseStateStatus.RestoreInProgress, timeout: 10_000);
                        Assert.Equal(DatabaseStateStatus.RestoreInProgress, stateOnOtherNode);

                        // what the other node runs when it starts
                        await RestoreUtils.DeleteDatabasesOfInterruptedRestoresAsync(otherNode.ServerStore);

                        Assert.Equal(DatabaseStateStatus.RestoreInProgress, GetDatabaseState(otherNode, databaseName));
                        Assert.False(HasStoredNotification(otherNode, AlertRaised.GetKey(AlertType.RestoreError, databaseName)),
                            "The other node raised an interrupted restore alert for a restore that is still running");

                        // the restore can still finish
                        releaseRestore.Set();
                        await restoreOperation.WaitForCompletionAsync(TimeSpan.FromSeconds(60));

                        var record = await restoringNodeStore.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(databaseName));
                        Assert.Equal(DatabaseStateStatus.Normal, record.DatabaseState);
                    }
                }
            }
        }

        private static DatabaseStateStatus? GetDatabaseState(RavenServer server, string databaseName)
        {
            using (server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (context.OpenReadTransaction())
            using (var rawRecord = server.ServerStore.Cluster.ReadRawDatabaseRecord(context, databaseName))
            {
                return rawRecord?.DatabaseState;
            }
        }

        private static bool HasStoredNotification(RavenServer server, string id)
        {
            using (server.ServerStore.NotificationCenter.Storage.Read(id, out var notification))
            using (notification)
            {
                return notification != null;
            }
        }
    }
}
