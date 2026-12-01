using System;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.ServerWide.Operations;
using Raven.Tests.Core.Utils.Entities;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Issues
{
    public class RavenDB_22550 : RavenTestBase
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
    }
}
