using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Attachments;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.ServerWide;
using Raven.Server.Config;
using Raven.Server.Documents.PeriodicBackup.Restore;
using Raven.Server.Json;
using Raven.Tests.Core.Utils.Entities;
using Sparrow.Backups;
using Sparrow.Json;
using Tests.Infrastructure;
using Voron;
using Voron.Data.Tables;
using Voron.Impl.Backup;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_28320(ITestOutputHelper output) : RavenTestBase(output)
{
    private static readonly List<StorageEnvironmentWithType.StorageEnvironmentType> DocumentsAndIndexes = [StorageEnvironmentWithType.StorageEnvironmentType.Documents, StorageEnvironmentWithType.StorageEnvironmentType.Index];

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

    [RavenTheory(RavenTestCategory.BackupExportImport | RavenTestCategory.Compression)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SnapshotSizeCoversDataFilesAndJournalsCopiedToSnapshot(bool excludeIndexes)
    {
        var backupPath = NewDataPath(suffix: "BackupFolder");
        using var store = GetDocumentStore(new Options
        {
            RunInMemory = false,
            ModifyDatabaseRecord = record =>
            {
                record.DocumentsCompression = new DocumentsCompressionConfiguration(compressRevisions: false, "Users");
                record.Settings[RavenConfiguration.GetKey(x => x.Storage.TimeToSyncAfterFlush)] = "1";
            }
        });

        await store.Maintenance.SendAsync(new PutIndexesOperation(new IndexDefinition
        {
            Name = "Users",
            Maps = { "from u in docs.Users select new { u.Name, u.LastName }" }
        }));

        var database = await GetDatabase(store.Database);
        foreach (var environment in database.GetAllStoragesEnvironment())
            environment.Environment.Options.ManualSyncing = true;

        var count = 0;
        await AssertWaitForValueAsync(async () =>
        {
            await using (var bulk = store.BulkInsert())
            {
                for (var i = 0; i < 500; i++)
                    await bulk.StoreAsync(new User { Name = Guid.NewGuid() + new string('a', 200), LastName = Guid.NewGuid().ToString() }, "users/" + ++count);
            }

            Indexes.WaitForIndexing(store);
            return database.GetAllStoragesEnvironment(DocumentsAndIndexes).All(x => x.Environment.Journal.Applicator.JournalsToDeleteCount > 0);
        }, true, timeout: 60_000, interval: 0);

        var config = Backup.CreateBackupConfiguration(backupPath, backupType: BackupType.Snapshot);
        config.SnapshotSettings = new SnapshotSettings { CompressionAlgorithm = SnapshotBackupCompressionAlgorithm.Deflate, ExcludeIndexes = excludeIndexes };
        await Backup.UpdateConfigAndRunBackupAsync(Server, config, store);

        var backupLocation = Directory.GetDirectories(backupPath).First();

        using (var zip = ZipFile.OpenRead(Directory.GetFiles(backupLocation).Single()))
        using (var context = JsonOperationContext.ShortTermSingleUse())
        await using (var entry = zip.GetEntry(RestoreSettings.SettingsFileName).Open())
        await using (var stream = FullBackup.GetDecompressionStream(entry))
        {
            var json = await context.ReadForMemoryAsync(stream, "read database settings");
            var snapshotSize = JsonDeserializationServer.RestoreSettings(json).SnapshotSize;

            var voronFiles = zip.Entries
                .Where(x => x.Name == global::Voron.Global.Constants.DatabaseFilename || x.Name.EndsWith(".journal") || x.Name.EndsWith(TableValueCompressor.CompressionRecoveryExtension))
                .ToLookup(x => x.FullName.StartsWith(Raven.Client.Constants.Documents.PeriodicBackup.Folders.Indexes), x => x.Length);

            Assert.InRange(voronFiles[false].Sum(), 1, snapshotSize.DocumentsAllocatedSizeInBytes);

            if (excludeIndexes)
            {
                Assert.Empty(voronFiles[true]);
                Assert.Equal(0, snapshotSize.IndexesAllocatedSizeInBytes);
                Assert.Equal(0, snapshotSize.IndexesPhysicalSizeInBytes);
            }
            else
            {
                Assert.InRange(voronFiles[true].Sum(), 1, snapshotSize.IndexesAllocatedSizeInBytes);
            }
        }

        foreach (var skipIndexes in new[] { false, true })
        {
            var restoredDatabaseName = GetDatabaseName();
            using (Backup.RestoreDatabase(store, new RestoreBackupConfiguration { BackupLocation = backupLocation, DatabaseName = restoredDatabaseName, SkipIndexes = skipIndexes }))
            using (var session = store.OpenAsyncSession(restoredDatabaseName))
                Assert.NotNull(await session.LoadAsync<User>("users/1"));
        }
    }
}
