using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Smuggler;
using Raven.Client.Exceptions;
using Raven.Client.Util;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.PeriodicBackup.Aws;
using Raven.Server.Documents.PeriodicBackup.GoogleCloud;
using Raven.Server.Documents.PeriodicBackup.Retention;
using Raven.Tests.Core.Utils.Entities;
using SlowTests.Server.Documents.PeriodicBackup.Restore;
using Tests.Infrastructure;
using Voron.Util.Settings;
using Xunit;

namespace SlowTests.Server.Documents.PeriodicBackup
{
    public class Retention : RestoreFromS3TestBase
    {
        public Retention(ITestOutputHelper output) : base(output)
        {
        }

        private static readonly SemaphoreSlim Locker = new SemaphoreSlim(1, 1);

        public static async ValueTask<IDisposable> SkipMinimumBackupAgeToKeepValidationAsync()
        {
            await Locker.WaitAsync();

            Debug.Assert(BackupConfigurationHelper.SkipMinimumBackupAgeToKeepValidation == false);
            BackupConfigurationHelper.SkipMinimumBackupAgeToKeepValidation = true;

            return new DisposableAction(() =>
            {
                BackupConfigurationHelper.SkipMinimumBackupAgeToKeepValidation = false;
                Locker.Release();
            });
        }

        [RavenTheory(RavenTestCategory.BackupExportImport)]
        [InlineData(7, 3, false)]
        [InlineData(10, 3, true)]
        [InlineData(7, 3, false, "/E/G/O/R/../../../..")]
        public async Task can_delete_backups_by_date(int backupAgeInSeconds, int numberOfBackupsToCreate, bool checkIncremental, string suffix = null)
        {
            using (await SkipMinimumBackupAgeToKeepValidationAsync())
            {
                var backupPath = NewDataPath(suffix: "BackupFolder");

                if (suffix != null)
                {
                    backupPath += suffix;
                }

                await CanDeleteBackupsByDate(backupAgeInSeconds, numberOfBackupsToCreate,
                    (configuration, _) =>
                    {
                        configuration.LocalSettings = new LocalSettings
                        {
                            FolderPath = backupPath
                        };
                    },
                    _ =>
                    {
                        backupPath = PathUtil.ToFullPath(backupPath);
                        var directories = Directory.GetDirectories(backupPath)
                            .Where(x => Directory.GetFiles(x).Any(BackupUtils.IsFullBackupOrSnapshot));

                        return Task.FromResult(directories.Count());
                    }, timeout: 15000, checkIncremental);
            }
        }

        [AmazonS3RetryTheory]
        [InlineData(7, 3, false)]
        [InlineData(10, 3, true)]
        public async Task can_delete_backups_by_date_s3(int backupAgeInSeconds, int numberOfBackupsToCreate, bool checkIncremental)
        {
            using (await SkipMinimumBackupAgeToKeepValidationAsync())
            {
                var settings = GetS3Settings();

                await CanDeleteBackupsByDate(backupAgeInSeconds, numberOfBackupsToCreate,
                    (configuration, databaseName) =>
                    {
                        configuration.S3Settings = settings;
                    },
                    async databaseName =>
                    {
                        using (var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5)))
                        using (var client = new RavenAwsS3Client(settings, DefaultConfiguration, cancellationToken: cts.Token))
                        {
                            var folders = await client.ListObjectsAsync($"{client.RemoteFolderName}/", "/", listFolders: true);
                            return folders.FileInfoDetails.Count;
                        }
                    }, timeout: 120000, checkIncremental);
            }
        }

        [AzureRetryTheory, Trait("Category", "Smuggler")]
        [InlineData(7, 3, false)]
        [InlineData(10, 3, true)]
        public async Task can_delete_backups_by_date_azure(int backupAgeInSeconds, int numberOfBackupsToCreate, bool checkIncremental)
        {
            using (await SkipMinimumBackupAgeToKeepValidationAsync())
            using (var holder = new Azure.AzureClientHolder(AzureRetryFactAttribute.AzureSettings))
            {
                await CanDeleteBackupsByDate(backupAgeInSeconds, numberOfBackupsToCreate,
                        (configuration, databaseName) =>
                        {
                            configuration.AzureSettings = holder.Settings;
                        },
                        async databaseName =>
                        {

                            var folders = await holder.Client.ListBlobsAsync($"{holder.Client.RemoteFolderName}/", delimiter: "/", listFolders: true);
                            return folders.List.Count();
                        }, timeout: 120000, checkIncremental);
            }
        }

        [GoogleCloudRetryTheory, Trait("Category", "Smuggler")]
        [InlineData(7, 3, false, BackupUploadMode.Default)]
        [InlineData(10, 3, true, BackupUploadMode.Default)]
        [InlineData(7, 3, false, BackupUploadMode.DirectUpload)]
        [InlineData(10, 3, true, BackupUploadMode.DirectUpload)]
        public async Task can_delete_backups_by_date_google_cloud(int backupAgeInSeconds, int numberOfBackupsToCreate, bool checkIncremental, BackupUploadMode backupUploadMode)
        {
            var testSettings = GoogleCloudRetryFactAttribute.GoogleCloudSettings;
            var settings = new GoogleCloudSettings
            {
                BucketName = testSettings.BucketName,
                GoogleCredentialsJson = testSettings.GoogleCredentialsJson,
                RemoteFolderName = $"{nameof(Retention)}-{Guid.NewGuid()}"
            };

            using (await SkipMinimumBackupAgeToKeepValidationAsync())
            {
                try
                {
                    await CanDeleteBackupsByDate(backupAgeInSeconds, numberOfBackupsToCreate,
                        (configuration, databaseName) =>
                        {
                            configuration.GoogleCloudSettings = settings;
                            configuration.BackupUploadMode = backupUploadMode;
                        },
                        databaseName =>
                        {
                            using (var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5)))
                            using (var client = new RavenGoogleCloudClient(settings, DefaultConfiguration, cancellationToken: cts.Token))
                            {
                                var folders = client.ListObjectsPage($"{settings.RemoteFolderName}/", "/");
                                return Task.FromResult(folders.Folders.Count);
                            }
                        }, timeout: 120000, checkIncremental);
                }
                finally
                {
                    await DeleteGoogleCloudFolderAsync(settings);
                }
            }
        }

        [GoogleCloudRetryFact]
        public async Task google_cloud_retention_deletes_backup_folders_with_folder_placeholder()
        {
            const string databaseName = "db1";

            var testSettings = GoogleCloudRetryFactAttribute.GoogleCloudSettings;
            var settings = new GoogleCloudSettings
            {
                BucketName = testSettings.BucketName,
                GoogleCredentialsJson = testSettings.GoogleCredentialsJson,
                RemoteFolderName = $"{nameof(Retention)}-{Guid.NewGuid()}"
            };

            var now = DateTime.Now;
            string BackupFolder(DateTime backupTime) =>
                $"{settings.RemoteFolderName}/{backupTime.ToString(BackupTask.DateTimeFormat, CultureInfo.InvariantCulture)}.ravendb-{databaseName}-A-backup/";
            string FullBackupFile(string folder, DateTime backupTime) =>
                $"{folder}{backupTime.ToString(BackupTask.DateTimeFormat, CultureInfo.InvariantCulture)}{Raven.Client.Constants.Documents.PeriodicBackup.FullBackupExtension}";

            // a folder created in the Cloud Console gets a zero-byte placeholder object named "{folder}/"
            var oldWithPlaceholderTime = now.AddDays(-3);
            var oldWithPlaceholder = BackupFolder(oldWithPlaceholderTime);
            var oldTime = now.AddDays(-2);
            var old = BackupFolder(oldTime);
            var fresh = BackupFolder(now);

            try
            {
                using (var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5)))
                using (var client = new RavenGoogleCloudClient(settings, DefaultConfiguration, cancellationToken: cts.Token))
                {
                    foreach (var key in new[]
                             {
                                 oldWithPlaceholder,
                                 FullBackupFile(oldWithPlaceholder, oldWithPlaceholderTime),
                                 FullBackupFile(old, oldTime),
                                 FullBackupFile(fresh, now)
                             })
                    {
                        await client.UploadObjectAsync(key, new MemoryStream(Encoding.UTF8.GetBytes(key.EndsWith('/') ? string.Empty : "backup")));
                    }

                    var messages = new List<string>();
                    var runner = new GoogleCloudRetentionPolicyRunner(new RetentionPolicyBaseParameters
                    {
                        RetentionPolicy = new RetentionPolicy { MinimumBackupAgeToKeep = TimeSpan.FromDays(1) },
                        DatabaseName = databaseName,
                        IsFullBackup = true,
                        OnProgress = messages.Add,
                        CancellationToken = cts.Token
                    }, client);

                    runner.Execute();

                    Assert.Contains("Deleted 2 backups", string.Join(Environment.NewLine, messages));

                    var remaining = client.ListObjectsPage($"{settings.RemoteFolderName}/", "/");
                    Assert.Equal(new[] { fresh }, remaining.Folders);

                    var leftInOldFolders = await client.ListObjectsAsync(oldWithPlaceholder);
                    Assert.Empty(leftInOldFolders);
                }
            }
            finally
            {
                await DeleteGoogleCloudFolderAsync(settings);
            }
        }

        private async Task DeleteGoogleCloudFolderAsync(GoogleCloudSettings settings)
        {
            try
            {
                using (var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5)))
                using (var client = new RavenGoogleCloudClient(settings, DefaultConfiguration, cancellationToken: cts.Token))
                {
                    var cloudObjects = await client.ListObjectsAsync($"{settings.RemoteFolderName}/");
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
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task configuration_validation()
        {
            await Locker.WaitAsync();

            try
            {
                Assert.False(BackupConfigurationHelper.SkipMinimumBackupAgeToKeepValidation);

                using (var store = GetDocumentStore())
                {
                    var config = Backup.CreateBackupConfiguration(incrementalBackupFrequency: "30 3 L * ?", retentionPolicy: new RetentionPolicy
                    {
                        MinimumBackupAgeToKeep = TimeSpan.FromDays(-5)
                    });
                    var error = await Assert.ThrowsAsync<RavenException>(() => store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config)));
                    Assert.True(error.Message.Contains($"{nameof(RetentionPolicy.MinimumBackupAgeToKeep)} must be positive"));

                    config.RetentionPolicy.MinimumBackupAgeToKeep = TimeSpan.FromHours(12);
                    error = await Assert.ThrowsAsync<RavenException>(() => store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config)));
                    Assert.True(error.Message.Contains($"{nameof(RetentionPolicy.MinimumBackupAgeToKeep)} must be bigger than one day"));
                }
            }
            finally
            {
                Locker.Release();
            }
        }

        private async Task CanDeleteBackupsByDate(
            int backupAgeInSeconds,
            int numberOfBackupsToCreate,
            Action<PeriodicBackupConfiguration, string> modifyConfiguration,
            Func<string, Task<int>> getDirectoriesCount,
            int timeout, bool checkIncremental = false)
        {
            var minimumBackupAgeToKeep = TimeSpan.FromSeconds(backupAgeInSeconds);

            using (var store = GetDocumentStore())
            {
                var config = Backup.CreateBackupConfiguration(incrementalBackupFrequency: "30 3 L * ?", retentionPolicy: new RetentionPolicy
                {
                    MinimumBackupAgeToKeep = minimumBackupAgeToKeep
                });
                modifyConfiguration(config, store.Database);

                var backupTaskId = (await store.Maintenance.SendAsync(new UpdatePeriodicBackupOperation(config))).TaskId;

                var userId = "";
                for (var i = 0; i < numberOfBackupsToCreate; i++)
                {

                    using (var session = store.OpenAsyncSession())
                    {
                        var user = new User { Name = "Grisha" };
                        await session.StoreAsync(user);
                        userId = user.Id;
                        await session.SaveChangesAsync();
                    }

                    // create full backup
                    var etagForFullBackup = store.Maintenance.Send(new GetStatisticsOperation()).LastDocEtag;
                    await Backup.RunBackupAndReturnStatusAsync(Server, backupTaskId, store, isFullBackup: true, expectedEtag: etagForFullBackup, timeout: timeout);

                    using (var session = store.OpenAsyncSession())
                    {
                        var user = await session.LoadAsync<User>(userId);
                        user.Age = 33;
                        await session.SaveChangesAsync();
                    }

                    // create incremental backup
                    var etagForIncBackup = store.Maintenance.Send(new GetStatisticsOperation()).LastDocEtag;
                    Assert.NotEqual(etagForFullBackup, etagForIncBackup);
                    await Backup.RunBackupAndReturnStatusAsync(Server, backupTaskId, store, isFullBackup: false, expectedEtag: etagForIncBackup, timeout: timeout);
                }

                await Task.Delay(minimumBackupAgeToKeep + TimeSpan.FromSeconds(3));

                if (checkIncremental)
                {
                    using (var session = store.OpenAsyncSession())
                    {
                        var user = await session.LoadAsync<User>(userId);
                        user.Name = "Egor";
                        user.Age = 322;
                        await session.SaveChangesAsync();
                    }

                    // create incremental backup with retention policy
                    var etagForIncBackup = store.Maintenance.Send(new GetStatisticsOperation()).LastDocEtag;
                    await Backup.RunBackupAndReturnStatusAsync(Server, backupTaskId, store, isFullBackup: false, expectedEtag: etagForIncBackup, timeout: timeout);
                }

                var sp1 = Stopwatch.StartNew();
                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "Grisha" });
                    await session.SaveChangesAsync();
                }
                sp1.Stop();
                var sp2 = Stopwatch.StartNew();
                var etag = store.Maintenance.Send(new GetStatisticsOperation()).LastDocEtag;
                sp2.Stop();
                var sp3 = Stopwatch.StartNew();
                var status = await Backup.RunBackupAndReturnStatusAsync(Server, backupTaskId, store, isFullBackup: true, expectedEtag: etag, timeout: timeout);
                sp3.Stop();

                var expectedNumberOfDirectories = checkIncremental ? 2 : 1;
                var gracePeriod = config.LocalSettings == null
                    ? (int)TimeSpan.FromSeconds(30).TotalMilliseconds
                    : 0;

                var directoriesCount = await WaitForValueAsync(async () => await getDirectoriesCount(store.Database),
                    expectedVal: expectedNumberOfDirectories,
                    timeout: gracePeriod,
                    interval: (int)TimeSpan.FromSeconds(1).TotalMilliseconds);

                Assert.True(expectedNumberOfDirectories == directoriesCount,
                    $"ExpectedNumberOfDirectories: {expectedNumberOfDirectories}, ActualNumberOfDirectories: {directoriesCount}, SaveChanges() duration: {sp1.Elapsed}, GetStatisticsOperation duration: {sp2.Elapsed}, RunBackupAndReturnStatusAsync duration: {sp3.Elapsed}," +
                    $" Backup duration: {status.DurationInMs}, LocalRetentionDurationInMs: {status.LocalRetentionDurationInMs}");

                if (PeriodicBackupConfiguration.CanBackupUsing(config.LocalSettings))
                    Assert.NotNull(status.LocalRetentionDurationInMs);
            }
        }
    }
}
