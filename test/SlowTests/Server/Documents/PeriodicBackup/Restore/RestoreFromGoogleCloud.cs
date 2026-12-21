using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Exceptions;
using Raven.Client.ServerWide.Operations;
using Raven.Server.Documents;
using Raven.Server.Documents.PeriodicBackup.GoogleCloud;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Raven.Tests.Core.Utils.Entities;
using Tests.Infrastructure;
using Tests.Infrastructure.Entities;
using Xunit;

namespace SlowTests.Server.Documents.PeriodicBackup.Restore
{
    public class RestoreFromGoogleCloud : CloudBackupTestBase
    {
        public RestoreFromGoogleCloud(ITestOutputHelper output) : base(output)
        {
        }

        private readonly string _cloudPathPrefix = $"{nameof(RestoreFromGoogleCloud)}-{Guid.NewGuid()}";

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public void restore_google_cloud_settings_tests()
        {
            using (var store = GetDocumentStore(new Options
            {
                ModifyDatabaseName = s => $"{s}_2"
            }))
            {
                var databaseName = $"restored_database-{Guid.NewGuid()}";
                var restoreConfiguration = new RestoreFromGoogleCloudConfiguration
                {
                    DatabaseName = databaseName
                };

                var restoreBackupTask = new RestoreBackupOperation(restoreConfiguration);

                var e = Assert.Throws<RavenException>(() => store.Maintenance.Server.Send(restoreBackupTask));
                Assert.Contains("Google Cloud Bucket name cannot be null or empty", e.InnerException.Message);

                restoreConfiguration.Settings.BucketName = "test";
                restoreBackupTask = new RestoreBackupOperation(restoreConfiguration);
                e = Assert.Throws<RavenException>(() => store.Maintenance.Server.Send(restoreBackupTask));
                Assert.Contains("Google Credentials JSON cannot be null or empty", e.InnerException.Message);

                restoreConfiguration.Settings.GoogleCredentialsJson = "test";
                restoreBackupTask = new RestoreBackupOperation(restoreConfiguration);
                e = Assert.Throws<RavenException>(() => store.Maintenance.Server.Send(restoreBackupTask));
                Assert.Contains("Wrong format for Google Credentials.", e.InnerException.Message);
            }
        }

        [GoogleCloudRetryTheory, Trait("Category", "Smuggler")]
        [InlineData(BackupUploadMode.Default)]
        [InlineData(BackupUploadMode.DirectUpload)]
        public Task can_backup_and_restore(BackupUploadMode backupUploadMode) => can_backup_and_restore_internal(backupUploadMode, oneTimeBackup: false);

        [GoogleCloudRetryTheory, Trait("Category", "Smuggler")]
        [InlineData(BackupUploadMode.Default)]
        [InlineData(BackupUploadMode.DirectUpload)]
        public Task can_onetime_backup_and_restore(BackupUploadMode backupUploadMode) => can_backup_and_restore_internal(backupUploadMode, oneTimeBackup: true);

        // the database name is part of the object names
        [GoogleCloudRetryTheory, Trait("Category", "Smuggler")]
        [InlineData(BackupUploadMode.Default)]
        [InlineData(BackupUploadMode.DirectUpload)]
        public Task can_backup_and_restore_no_ascii(BackupUploadMode backupUploadMode) => can_backup_and_restore_internal(backupUploadMode, oneTimeBackup: false, dbName: "żżżרייבן");

        private async Task can_backup_and_restore_internal(BackupUploadMode backupUploadMode, bool oneTimeBackup, string dbName = null)
        {
            var options = dbName == null ? null : new Options { ModifyDatabaseName = s => s + dbName };

            await using (CleanupAsync())
            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "oren" }, "users/1");
                    session.CountersFor("users/1").Increment("likes", 100);
                    await session.SaveChangesAsync();
                }

                var googleCloudSettings = GetGoogleCloudSettings();
                long backupTaskId = 0;
                BackupResult backupResult;

                if (oneTimeBackup == false)
                {
                    var config = Backup.CreateBackupConfiguration(googleCloudSettings: googleCloudSettings, backupUploadMode: backupUploadMode);
                    backupTaskId = await Backup.UpdateConfigAndRunBackupAsync(Server, config, store);
                    var id = await Backup.GetBackupOperationIdAsync(store, backupTaskId);
                    backupResult = (await store.Maintenance.SendAsync(new GetOperationStateOperation(id))).Result as BackupResult;
                    Assert.NotNull(backupResult);
                    Assert.True(backupResult.Counters.Processed);
                    Assert.Equal(1, backupResult.Counters.ReadCount);
                }

                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "ayende" }, "users/2");
                    session.CountersFor("users/2").Increment("downloads", 200);

                    await session.SaveChangesAsync();
                }

                string backupFolderName;
                if (oneTimeBackup)
                {
                    var backupConfiguration = new BackupConfiguration
                    {
                        BackupType = BackupType.Backup,
                        BackupUploadMode = backupUploadMode,
                        GoogleCloudSettings = googleCloudSettings
                    };

                    var operation = await store.Maintenance.SendAsync(new BackupOperation(backupConfiguration));
                    backupResult = (BackupResult)await operation.WaitForCompletionAsync(TimeSpan.FromMinutes(1));
                    Assert.True(backupResult != null && backupResult.Counters.Processed, "backupResult != null && backupResult.Counters.Processed");
                    Assert.Equal(2, backupResult.Counters.ReadCount);

                    backupFolderName = backupResult.LocalBackup.BackupDirectory;
                }
                else
                {
                    var lastEtag = store.Maintenance.Send(new GetStatisticsOperation()).LastDocEtag;
                    var status = await Backup.RunBackupAndReturnStatusAsync(Server, backupTaskId, store, isFullBackup: false, expectedEtag: lastEtag);
                    AssertUploadedToGoogleCloud(status.UploadToGoogleCloud, backupUploadMode);

                    backupFolderName = status.FolderName;
                }

                // restore the database with a different name
                var databaseName = $"restored_database-{Guid.NewGuid()}";

                var subfolderGoogleCloudSettings = GetGoogleCloudSettings(backupFolderName);

                var restoreFromGoogleCloudConfiguration = new RestoreFromGoogleCloudConfiguration
                {
                    DatabaseName = databaseName,
                    Settings = subfolderGoogleCloudSettings,
                    DisableOngoingTasks = true
                };

                using (Backup.RestoreDatabaseFromCloud(store, restoreFromGoogleCloudConfiguration, TimeSpan.FromSeconds(30)))
                {
                    using (var session = store.OpenAsyncSession(databaseName))
                    {
                        var users = await session.LoadAsync<User>(new[] { "users/1", "users/2" });
                        Assert.True(users.Any(x => x.Value.Name == "oren"));
                        Assert.True(users.Any(x => x.Value.Name == "ayende"));

                        var val = await session.CountersFor("users/1").GetAsync("likes");
                        Assert.Equal(100, val);
                        val = await session.CountersFor("users/2").GetAsync("downloads");
                        Assert.Equal(200, val);
                    }

                    var originalDatabase = await Server.ServerStore.DatabasesLandlord.TryGetOrCreateResourceStore(store.Database);
                    var restoredDatabase = await Server.ServerStore.DatabasesLandlord.TryGetOrCreateResourceStore(databaseName);
                    using (restoredDatabase.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext ctx))
                    using (ctx.OpenReadTransaction())
                    {
                        var databaseChangeVector = DocumentsStorage.GetDatabaseChangeVector(ctx);
                        Assert.DoesNotContain(originalDatabase.DbBase64Id, databaseChangeVector);
                        Assert.Contains($"A:10-{restoredDatabase.DbBase64Id}", databaseChangeVector);
                    }
                }
            }
        }

        [GoogleCloudRetryTheory, Trait("Category", "Smuggler")]
        [InlineData(BackupUploadMode.Default)]
        [InlineData(BackupUploadMode.DirectUpload)]
        public async Task can_backup_and_restore_snapshot(BackupUploadMode backupUploadMode)
        {
            await using (CleanupAsync())
            using (var store = GetDocumentStore())
            {
                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "oren" }, "users/1");
                    await session.SaveChangesAsync();
                }

                using (var session = store.OpenAsyncSession())
                {
                    await session
                        .Query<User>()
                        .Where(x => x.Name == "oren")
                        .ToListAsync(); // create an index to backup

                    await session
                        .Query<Order>()
                        .Where(x => x.Freight > 20)
                        .ToListAsync(); // create an index to backup

                    session.CountersFor("users/1").Increment("likes", 100); //create a counter to backup
                    await session.SaveChangesAsync();
                }

                var googleCloudSettings = GetGoogleCloudSettings();
                var config = Backup.CreateBackupConfiguration(backupType: BackupType.Snapshot, googleCloudSettings: googleCloudSettings, backupUploadMode: backupUploadMode);
                var backupTaskId = await Backup.UpdateConfigAndRunBackupAsync(Server, config, store);

                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "ayende" }, "users/2");
                    await session.StoreAsync(new User { Name = "ayende" }, "users/3");

                    session.CountersFor("users/2").Increment("downloads", 200);

                    await session.SaveChangesAsync();
                }

                var lastEtag = store.Maintenance.Send(new GetStatisticsOperation()).LastDocEtag;
                var status = await Backup.RunBackupAndReturnStatusAsync(Server, backupTaskId, store, isFullBackup: false, expectedEtag: lastEtag);
                AssertUploadedToGoogleCloud(status.UploadToGoogleCloud, backupUploadMode);

                // restore the database with a different name
                string databaseName = $"restored_database_snapshot-{Guid.NewGuid()}";

                var subfolderGoogleCloudSettings = GetGoogleCloudSettings(status.FolderName);

                var restoreFromGoogleCloudConfiguration = new RestoreFromGoogleCloudConfiguration
                {
                    DatabaseName = databaseName,
                    Settings = subfolderGoogleCloudSettings
                };

                using (Backup.RestoreDatabaseFromCloud(store, restoreFromGoogleCloudConfiguration, TimeSpan.FromSeconds(300)))
                {
                    using (var session = store.OpenAsyncSession(databaseName))
                    {
                        var users = await session.LoadAsync<User>(new[] { "users/1", "users/2" });
                        Assert.NotNull(users["users/1"]);
                        Assert.NotNull(users["users/2"]);
                        Assert.True(users.Any(x => x.Value.Name == "oren"));
                        Assert.True(users.Any(x => x.Value.Name == "ayende"));

                        var val = await session.CountersFor("users/1").GetAsync("likes");
                        Assert.Equal(100, val);
                        val = await session.CountersFor("users/2").GetAsync("downloads");
                        Assert.Equal(200, val);
                    }

                    var stats = await store.Maintenance.SendAsync(new GetStatisticsOperation());
                    Assert.Equal(2, stats.CountOfIndexes);

                    var originalDatabase = await Server.ServerStore.DatabasesLandlord.TryGetOrCreateResourceStore(store.Database);
                    var restoredDatabase = await Server.ServerStore.DatabasesLandlord.TryGetOrCreateResourceStore(databaseName);
                    using (restoredDatabase.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext ctx))
                    using (ctx.OpenReadTransaction())
                    {
                        var databaseChangeVector = DocumentsStorage.GetDatabaseChangeVector(ctx);
                        Assert.Contains($"A:4-{originalDatabase.DbBase64Id}", databaseChangeVector);
                        Assert.Contains($"A:12-{restoredDatabase.DbBase64Id}", databaseChangeVector);
                    }
                }
            }
        }

        // a direct upload streams the backup to Google Cloud, so nothing of it may be written to the disk. the default upload mode
        // writes the backup file to the temp folder first, which also shows that the watcher sees such writes
        [GoogleCloudRetryTheory, Trait("Category", "Smuggler")]
        [InlineData(BackupType.Backup)]
        [InlineData(BackupType.Snapshot)]
        public async Task direct_upload_does_not_write_the_backup_to_disk(BackupType backupType)
        {
            await using (CleanupAsync())
            using (var store = GetDocumentStore())
            {
                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "oren" }, "users/1");
                    session.CountersFor("users/1").Increment("likes", 100);
                    await session.SaveChangesAsync();
                }

                var database = await GetDatabase(store.Database);
                BackupUtils.GetBackupTempPath(database.Configuration, "unused", out var tempBasePath);

                var writtenWithDefaultUpload = await RunBackupAndGetBackupFilesWrittenToDiskAsync(BackupUploadMode.Default);
                Assert.NotEmpty(writtenWithDefaultUpload);

                var writtenWithDirectUpload = await RunBackupAndGetBackupFilesWrittenToDiskAsync(BackupUploadMode.DirectUpload);
                Assert.Empty(writtenWithDirectUpload);

                async Task<List<string>> RunBackupAndGetBackupFilesWrittenToDiskAsync(BackupUploadMode backupUploadMode)
                {
                    var written = new ConcurrentQueue<string>();

                    using (WatchFileWrites(tempBasePath.FullPath, includeSubdirectories: true, written))
                    using (WatchFileWrites(Path.GetTempPath(), includeSubdirectories: false, written))
                    {
                        var config = Backup.CreateBackupConfiguration(backupType: backupType, googleCloudSettings: GetGoogleCloudSettings(), backupUploadMode: backupUploadMode);
                        var backupTaskId = await Backup.UpdateConfigAndRunBackupAsync(Server, config, store);

                        var status = (await store.Maintenance.SendAsync(new GetPeriodicBackupStatusOperation(backupTaskId))).Status;
                        AssertUploadedToGoogleCloud(status.UploadToGoogleCloud, backupUploadMode);

                        // let the watchers deliver the last events
                        await Task.Delay(TimeSpan.FromSeconds(1));
                    }

                    return written.Where(IsBackupFile).Distinct().ToList();
                }
            }

            static bool IsBackupFile(string path)
            {
                var name = Path.GetFileName(path);
                return name.Contains(".ravendb-", StringComparison.OrdinalIgnoreCase) || name.EndsWith(".in-progress", StringComparison.OrdinalIgnoreCase);
            }
        }

        private static FileSystemWatcher WatchFileWrites(string path, bool includeSubdirectories, ConcurrentQueue<string> written)
        {
            Directory.CreateDirectory(path);

            var watcher = new FileSystemWatcher(path)
            {
                IncludeSubdirectories = includeSubdirectories,
                NotifyFilter = NotifyFilters.FileName | NotifyFilters.Size | NotifyFilters.LastWrite,
                InternalBufferSize = 64 * 1024
            };

            watcher.Created += (_, e) => written.Enqueue(e.FullPath);
            watcher.Changed += (_, e) => written.Enqueue(e.FullPath);
            watcher.Renamed += (_, e) => written.Enqueue(e.FullPath);
            watcher.EnableRaisingEvents = true;

            return watcher;
        }

        private static void AssertUploadedToGoogleCloud(UploadToGoogleCloud uploadStatus, BackupUploadMode backupUploadMode)
        {
            Assert.NotNull(uploadStatus);
            Assert.False(uploadStatus.Skipped, "the backup should have been uploaded to Google Cloud");

            if (backupUploadMode != BackupUploadMode.DirectUpload)
                return;

            // the direct upload stream sets the final state once the object was created
            Assert.Equal(UploadState.Done, uploadStatus.UploadProgress.UploadState);
            Assert.True(uploadStatus.UploadProgress.UploadedInBytes > 0, "nothing was uploaded");
            Assert.Equal(uploadStatus.UploadProgress.TotalInBytes, uploadStatus.UploadProgress.UploadedInBytes);
        }

        // the encrypted backup is written through the encrypting stream, which disposes the direct upload stream asynchronously
        [GoogleCloudRetryTheory, Trait("Category", "Smuggler")]
        [InlineData(BackupUploadMode.Default)]
        [InlineData(BackupUploadMode.DirectUpload)]
        public async Task incremental_and_full_backup_encrypted_db_and_restore_to_encrypted_DB_with_database_key(BackupUploadMode backupUploadMode)
        {
            var result = await Encryption.EncryptedServerAsync();

            await using (CleanupAsync())
            using (var store = GetDocumentStore(new Options
            {
                AdminCertificate = result.Certificates.ServerCertificateForCommunication.Value,
                ClientCertificate = result.Certificates.ServerCertificateForCommunication.Value,
                ModifyDatabaseName = _ => result.DatabaseName,
                ModifyDatabaseRecord = record => record.Encrypted = true,
                Path = NewDataPath()
            }))
            {
                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "oren" }, "users/1");
                    await session.SaveChangesAsync();
                }

                var config = Backup.CreateBackupConfiguration(googleCloudSettings: GetGoogleCloudSettings(), fullBackupFrequency: null, incrementalBackupFrequency: "0 */6 * * *",
                    backupEncryptionSettings: new BackupEncryptionSettings
                    {
                        EncryptionMode = EncryptionMode.UseDatabaseKey
                    }, backupUploadMode: backupUploadMode);
                var backupTaskId = await Backup.UpdateConfigAndRunBackupAsync(Server, config, store);

                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "ayende" }, "users/2");
                    await session.StoreAsync(new User { Name = "ayende" }, "users/3");
                    session.CountersFor("users/2").Increment("downloads", 200);
                    await session.SaveChangesAsync();
                }

                var lastEtag = store.Maintenance.Send(new GetStatisticsOperation()).LastDocEtag;
                var status = await Backup.RunBackupAndReturnStatusAsync(Server, backupTaskId, store, isFullBackup: false, expectedEtag: lastEtag);
                AssertUploadedToGoogleCloud(status.UploadToGoogleCloud, backupUploadMode);

                var databaseName = $"restored_database-{Guid.NewGuid()}";

                using (Backup.RestoreDatabaseFromCloud(store, new RestoreFromGoogleCloudConfiguration
                {
                    Settings = GetGoogleCloudSettings(status.FolderName),
                    DatabaseName = databaseName,
                    BackupEncryptionSettings = new BackupEncryptionSettings
                    {
                        Key = result.Key,
                        EncryptionMode = EncryptionMode.UseProvidedKey
                    }
                }))
                {
                    using (var session = store.OpenAsyncSession(databaseName))
                    {
                        Assert.NotNull(await session.LoadAsync<User>("users/1"));
                        Assert.NotNull(await session.LoadAsync<User>("users/2"));
                        Assert.NotNull(await session.LoadAsync<User>("users/3"));
                        Assert.Equal(200, await session.CountersFor("users/2").GetAsync("downloads"));
                    }
                }
            }
        }

        [GoogleCloudRetryTheory, Trait("Category", "Smuggler")]
        [InlineData(BackupUploadMode.Default)]
        [InlineData(BackupUploadMode.DirectUpload)]
        public async Task snapshot_encrypted_db_and_restore_to_encrypted_DB(BackupUploadMode backupUploadMode)
        {
            var result = await Encryption.EncryptedServerAsync();

            await using (CleanupAsync())
            using (var store = GetDocumentStore(new Options
            {
                AdminCertificate = result.Certificates.ServerCertificateForCommunication.Value,
                ClientCertificate = result.Certificates.ServerCertificateForCommunication.Value,
                ModifyDatabaseName = _ => result.DatabaseName,
                ModifyDatabaseRecord = record => record.Encrypted = true
            }))
            {
                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "oren" }, "users/1");
                    await session.SaveChangesAsync();
                }

                var config = Backup.CreateBackupConfiguration(backupType: BackupType.Snapshot, googleCloudSettings: GetGoogleCloudSettings(), backupUploadMode: backupUploadMode);
                var backupTaskId = await Backup.UpdateConfigAndRunBackupAsync(Server, config, store);
                var status = (await store.Maintenance.SendAsync(new GetPeriodicBackupStatusOperation(backupTaskId))).Status;
                AssertUploadedToGoogleCloud(status.UploadToGoogleCloud, backupUploadMode);

                var databaseName = $"restored_database_snapshot-{Guid.NewGuid()}";

                using (Backup.RestoreDatabaseFromCloud(store, new RestoreFromGoogleCloudConfiguration
                {
                    Settings = GetGoogleCloudSettings(status.FolderName),
                    DatabaseName = databaseName,
                    EncryptionKey = result.Key,
                    BackupEncryptionSettings = new BackupEncryptionSettings
                    {
                        EncryptionMode = EncryptionMode.UseDatabaseKey
                    }
                }, TimeSpan.FromMinutes(5)))
                {
                    using (var session = store.OpenAsyncSession(databaseName))
                    {
                        Assert.NotNull(await session.LoadAsync<User>("users/1"));
                    }
                }
            }
        }

        private GoogleCloudSettings GetGoogleCloudSettings(string subPath = null)
        {
            var testSettings = GoogleCloudRetryFactAttribute.GoogleCloudSettings;

            if (testSettings == null)
                return null;

            var remoteFolderName = string.IsNullOrEmpty(subPath)
                ? _cloudPathPrefix
                : $"{_cloudPathPrefix}/{subPath}";

            return new GoogleCloudSettings
            {
                BucketName = testSettings.BucketName,
                GoogleCredentialsJson = testSettings.GoogleCredentialsJson,
                RemoteFolderName = remoteFolderName
            };
        }

        private sealed class AsyncCleanup(Func<Task> cleanup) : IAsyncDisposable
        {
            public async ValueTask DisposeAsync() => await cleanup();
        }

        private IAsyncDisposable CleanupAsync()
        {
            return new AsyncCleanup(async () =>
            {
                var settings = GetGoogleCloudSettings();
                if (settings == null)
                    return;

                try
                {
                    using (var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5)))
                    using (var client = new RavenGoogleCloudClient(settings, DefaultConfiguration, cancellationToken: cts.Token))
                    {
                        var cloudObjects = await client.ListObjectsAsync(settings.RemoteFolderName);

                        foreach (var cloudObject in cloudObjects)
                        {
                            try
                            {
                                await client.DeleteObjectAsync(cloudObject.Name);
                            }
                            catch (Exception)
                            {
                                // ignored
                            }
                        }
                    }
                }
                catch (Exception)
                {
                    // ignored
                }
            });
        }
    }
}
