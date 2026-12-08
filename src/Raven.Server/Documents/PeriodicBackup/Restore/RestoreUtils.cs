using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Smuggler;
using Raven.Client.ServerWide;
using Raven.Server.Config;
using Raven.Server.Config.Settings;
using Raven.Server.Documents.Operations;
using Raven.Server.Documents.PeriodicBackup.Restore.Sharding;
using Raven.Server.NotificationCenter.Notifications;
using Raven.Server.NotificationCenter.Notifications.Details;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Sparrow;
using Sparrow.Logging;
using Sparrow.Json;
using Sparrow.Server.Exceptions;
using Sparrow.Server.Utils;
using Sparrow.Utils;
using BackupUtils = Raven.Server.Utils.BackupUtils;
using RaftIdGenerator = Raven.Client.Util.RaftIdGenerator;
using System.Diagnostics;
using Sparrow.Json.Parsing;
using Voron.Impl.Backup;

namespace Raven.Server.Documents.PeriodicBackup.Restore
{
    public static class RestoreUtils
    {
        private static readonly Logger Logger = LoggingSource.Instance.GetLogger("Server", nameof(RestoreUtils));

        /// <summary>
        /// RavenDB-22550: a restore runs only in memory, so after a restart nothing resumes it. If a restart interrupted a restore,
        /// its database is left in the RestoreInProgress state and can't be loaded or restored again until someone deletes it.
        /// On startup we delete such databases on the node that ran the restore, and raise an alert that says so.
        /// </summary>
        public static async Task DeleteDatabasesOfInterruptedRestoresAsync(ServerStore serverStore)
        {
            var databaseNames = new List<string>();

            using (serverStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (context.OpenReadTransaction())
            {
                foreach (var databaseName in serverStore.Cluster.GetDatabaseNames(context))
                {
                    using (var rawRecord = serverStore.Cluster.ReadRawDatabaseRecord(context, databaseName))
                    {
                        if (rawRecord == null || rawRecord.DatabaseState != DatabaseStateStatus.RestoreInProgress)
                            continue;

                        // TODO RavenDB-22550: a sharded restore doesn't record which node runs its orchestration, so we can't tell who owns it
                        if (rawRecord.IsSharded)
                            continue;

                        // a restore puts only the node that runs it in the topology
                        var members = rawRecord.Topology?.Members;
                        if (members == null || members.Count != 1 || members[0] != serverStore.NodeTag)
                            continue;

                        databaseNames.Add(databaseName);
                    }
                }
            }

            foreach (var databaseName in databaseNames)
            {
                if (serverStore.ServerShutdown.IsCancellationRequested)
                    return;

                // a new restore of the same database could have started since the startup
                if (IsRestoreRunning(serverStore, databaseName))
                    continue;

                try
                {
                    var (index, _) = await serverStore.DeleteDatabaseAsync(databaseName, hardDelete: true, fromNodes: null, RaftIdGenerator.NewId());
                    await serverStore.Cluster.WaitForIndexNotification(index, TimeSpan.FromSeconds(60));

                    if (Logger.IsOperationsEnabled)
                        Logger.Operations($"Deleted database '{databaseName}', because a server restart interrupted its restore");

                    serverStore.NotificationCenter.Add(AlertRaised.Create(
                        databaseName,
                        "Interrupted restore",
                        $"The restore of database '{databaseName}' was interrupted by a server restart. " +
                        "The partially restored database was deleted, you can start the restore again.",
                        AlertType.RestoreError,
                        NotificationSeverity.Warning,
                        key: databaseName));
                }
                catch (Exception e)
                {
                    if (serverStore.ServerShutdown.IsCancellationRequested)
                        return;

                    if (Logger.IsOperationsEnabled)
                        Logger.Operations($"Failed to delete database '{databaseName}' after a server restart interrupted its restore", e);

                    serverStore.NotificationCenter.Add(AlertRaised.Create(
                        databaseName,
                        "Interrupted restore",
                        $"The restore of database '{databaseName}' was interrupted by a server restart, and the partially restored database couldn't be deleted. " +
                        "Delete it manually before you start the restore again.",
                        AlertType.RestoreError,
                        NotificationSeverity.Error,
                        key: databaseName,
                        details: new ExceptionDetails(e)));
                }
            }
        }

        private static bool IsRestoreRunning(ServerStore serverStore, string databaseName)
        {
            foreach (var operation in serverStore.Operations.GetActive())
            {
                if (operation.Description.TaskType == OperationType.DatabaseRestore &&
                    databaseName.Equals(operation.DatabaseName, StringComparison.OrdinalIgnoreCase) &&
                    operation.IsCompleted() == false)
                    return true;
            }

            return false;
        }

        public static RestoreBackupConfigurationBase GetRestoreConfigurationAndSource(ServerStore serverStore, BlittableJsonReaderObject restoreConfiguration, out IRestoreSource restoreSource, out DynamicJsonValue configurationJsonForAudit, out RestoreType restoreType, OperationCancelToken token)
        {
            RestoreBackupConfigurationBase configuration;
            restoreType = default;
            if (restoreConfiguration.TryGet("Type", out string typeAsString))
            {
                if (Enum.TryParse(typeAsString, out restoreType) == false)
                    throw new ArgumentException($"{typeAsString} is unknown backup type.");
            }

            switch (restoreType)
            {
                case RestoreType.Local:
                    var localConfiguration = JsonDeserializationCluster.RestoreBackupConfiguration(restoreConfiguration);
                    configurationJsonForAudit = localConfiguration.ToAuditJson();
                    configuration = localConfiguration;
                    restoreSource = new RestoreFromLocal(localConfiguration);
                    break;

                case RestoreType.S3:
                    var s3Configuration = JsonDeserializationCluster.RestoreS3BackupConfiguration(restoreConfiguration);
                    configurationJsonForAudit = s3Configuration.ToAuditJson();
                    configuration = s3Configuration;
                    restoreSource = new RestoreFromS3(serverStore, s3Configuration, token.Token);
                    break;

                case RestoreType.Azure:
                    var azureConfiguration = JsonDeserializationCluster.RestoreAzureBackupConfiguration(restoreConfiguration);
                    configurationJsonForAudit = azureConfiguration.ToAuditJson();
                    configuration = azureConfiguration;
                    restoreSource = new RestoreFromAzure(serverStore, azureConfiguration, token.Token);
                    break;

                case RestoreType.GoogleCloud:
                    var googleCloudConfiguration = JsonDeserializationCluster.RestoreGoogleCloudBackupConfiguration(restoreConfiguration);
                    configurationJsonForAudit = googleCloudConfiguration.ToAuditJson();
                    configuration = googleCloudConfiguration;
                    restoreSource = new RestoreFromGoogleCloud(serverStore, googleCloudConfiguration, token.Token);
                    break;

                default:
                    throw new InvalidOperationException($"No matching backup type was found for {restoreType}");
            }

            return configuration;
        }

        public static async Task<AbstractRestoreBackupTask> CreateBackupTaskAsync(ServerStore serverStore, RestoreBackupConfigurationBase configuration,
            IRestoreSource restoreSource, long operationId, OperationCancelToken token)
        {
            if (configuration.ShardRestoreSettings?.Shards.Count > 0)
                return new ShardedRestoreOrchestrationTask(serverStore, configuration, operationId, token);

            var singleShardRestore = ShardHelper.IsShardName(configuration.DatabaseName);

            var filesToRestore = await GetOrderedFilesToRestoreAsync(restoreSource, configuration);
            var firstFile = filesToRestore[0];
            var extension = Path.GetExtension(firstFile);

            if (extension is Constants.Documents.PeriodicBackup.SnapshotExtension or
                Constants.Documents.PeriodicBackup.EncryptedSnapshotExtension)
            {
                if (singleShardRestore)
                    throw new InvalidOperationException($"Cannot perform a snapshot restore on sharded database '{configuration.DatabaseName}'");

                return new RestoreSnapshotTask(serverStore, configuration, restoreSource, firstFile, extension, filesToRestore, token);
            }

            if (singleShardRestore)
                return new SingleShardRestoreBackupTask(serverStore, configuration, filesToRestore, restoreSource, token);

            return new RestoreBackupTask(serverStore, configuration, restoreSource, filesToRestore, token);
        }

        public static async Task<Stream> CopyRemoteStreamLocallyAsync(Stream stream, Size size, RavenConfiguration configuration, Action<string> onProgress, CancellationToken cancellationToken)
        {
            if (stream.CanSeek)
                return stream;

            // This is meant to be used by ZipArchive, which will copy the data locally because is *must* be seekable.
            // To avoid reading everything to memory, we copy to a local file instead. Note that this also ensure that we
            // can process files > 2GB in size. https://github.com/dotnet/runtime/issues/59027
            var filePath = BackupUtils.GetBackupTempPath(configuration, $"{Guid.NewGuid()}.snapshot-restore", out PathSetting basePath).FullPath;
            IOExtensions.CreateDirectory(basePath.FullPath);

            var file = SafeFileStream.Create(filePath, FileMode.Create, FileAccess.ReadWrite, FileShare.Read,
                32 * 1024, FileOptions.DeleteOnClose);

            try
            {
                AssertFreeSpace(size, basePath.FullPath);

                var sw = Stopwatch.StartNew();
                var swForProgress = Stopwatch.StartNew();
                long totalRead = 0;

                onProgress?.Invoke($"Copying ZipArchive locally, size: {size}");

                await stream.CopyToAsync(file, readCount =>
                {
                    totalRead += readCount;
                    if (swForProgress.ElapsedMilliseconds > 5000)
                    {
                        swForProgress.Restart();
                        onProgress?.Invoke($"Copied: {new Size(totalRead, SizeUnit.Bytes)}/{size}");
                    }
                }, cancellationToken);

                onProgress?.Invoke($"Copied ZipArchive locally, took: {sw.Elapsed}");

                file.Seek(0, SeekOrigin.Begin);

                return file;
            }
            catch
            {
                try
                {
                    await file.DisposeAsync();
                }
                catch
                {
                    // nothing we can do
                }
                finally
                {
                    PosixFile.DeleteOnClose(filePath);
                }

                throw;
            }
        }

        private static async Task<List<string>> GetOrderedFilesToRestoreAsync(IRestoreSource restoreSource, RestoreBackupConfigurationBase configuration)
        {
            var files = await restoreSource.GetFilesForRestore();

            var orderedFiles = files
                .Where(RestorePointsBase.IsBackupOrSnapshot)
                .OrderBackups()
                .ToList();

            if (orderedFiles.Any() == false)
                throw new ArgumentException($"No files to restore from the backup location, path: {restoreSource.GetBackupLocation()}");

            if (string.IsNullOrWhiteSpace(configuration.LastFileNameToRestore))
                return orderedFiles;

            var filesToRestore = new List<string>();

            foreach (var file in orderedFiles)
            {
                filesToRestore.Add(file);
                if (file.Equals(configuration.LastFileNameToRestore, StringComparison.OrdinalIgnoreCase))
                    break;
            }

            return filesToRestore;
        }

        private static void AssertFreeSpace(Size size, string basePath)
        {
            var spaceInfo = DiskUtils.GetDiskSpaceInfo(basePath);
            if (spaceInfo == null)
                return;

            // + we need to download the snapshot
            // + we need to unzip the snapshot
            // + leave 1GB of free space
            var freeSpaceNeeded = 2 * size + new Size(1, SizeUnit.Gigabytes);

            if (freeSpaceNeeded > spaceInfo.TotalFreeSpace)
                throw new DiskFullException($"There is not enough space on '{basePath}', we need at least {freeSpaceNeeded} in order to successfully copy the snapshot backup file locally. Currently available space is {spaceInfo.TotalFreeSpace}.");
        }
    }
}
