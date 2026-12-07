using System;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents.Operations.Attachments;
using Raven.Client.Documents.Operations.Backups;
using Raven.Server.Config;
using Raven.Server.Documents.PeriodicBackup.Restore;
using Raven.Server.Json;
using Raven.Tests.Core.Utils.Entities;
using Sparrow.Backups;
using Sparrow.Json;
using Tests.Infrastructure;
using Voron.Impl.Backup;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_28320(ITestOutputHelper output) : RavenTestBase(output)
{
    [RavenMultiplatformFact(RavenTestCategory.BackupExportImport, RavenPlatform.Windows | RavenPlatform.Linux)]
    public async Task SnapshotOfDataFileWithHolesStoresPhysicalSizeSmallerThanAllocated()
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore(new Options
        {
            RunInMemory = false,
            ModifyDatabaseRecord = record =>
            {
                record.Settings[RavenConfiguration.GetKey(x => x.Storage.PunchSparseRegionsOnIdleOnly)] = "false";
                record.Settings[RavenConfiguration.GetKey(x => x.Storage.TimeToSyncAfterFlush)] = "1";
            }
        });

        using (var session = store.OpenAsyncSession())
        {
            await session.StoreAsync(new User { Name = "maciej" }, "users/1");
            await session.SaveChangesAsync();
        }

        var attachment = new byte[32 * 1024 * 1024];
        new Random(28320).NextBytes(attachment);
        using (var stream = new MemoryStream(attachment))
            await store.Operations.SendAsync(new PutAttachmentOperation("users/1", "file", stream));

        await store.Operations.SendAsync(new DeleteAttachmentOperation("users/1", "file"));

        var environment = (await GetDatabase(store.Database)).DocumentsStorage.Environment;
        await WaitForValueAsync(() =>
        {
            environment.ForceSyncDataFile();
            var sizeReport = environment.GenerateSizeReport(includeTempBuffers: false);
            return sizeReport.DataFilePhysicalSizeInBytes < sizeReport.DataFileAllocatedSizeInBytes;
        }, true);

        var config = Backup.CreateBackupConfiguration(backupPath, backupType: BackupType.Snapshot);
        config.SnapshotSettings = new SnapshotSettings { CompressionAlgorithm = SnapshotBackupCompressionAlgorithm.Deflate };
        await Backup.UpdateConfigAndRunBackupAsync(Server, config, store);

        var backupLocation = Directory.GetDirectories(backupPath).First();

        using (var zip = ZipFile.OpenRead(Directory.GetFiles(backupLocation).Single()))
        using (var context = JsonOperationContext.ShortTermSingleUse())
        await using (var entry = zip.GetEntry(RestoreSettings.SettingsFileName).Open())
        await using (var stream = FullBackup.GetDecompressionStream(entry))
        {
            var json = await context.ReadForMemoryAsync(stream, "read database settings");
            var snapshotSize = JsonDeserializationServer.RestoreSettings(json).SnapshotSize;

            Assert.InRange(snapshotSize.DocumentsPhysicalSizeInBytes, 1, snapshotSize.DocumentsAllocatedSizeInBytes - 1);
        }

        var restoredDatabaseName = GetDatabaseName();
        using (Backup.RestoreDatabase(store, new RestoreBackupConfiguration { BackupLocation = backupLocation, DatabaseName = restoredDatabaseName }))
        using (var session = store.OpenAsyncSession(restoredDatabaseName))
            Assert.NotNull(await session.LoadAsync<User>("users/1"));
    }
}
