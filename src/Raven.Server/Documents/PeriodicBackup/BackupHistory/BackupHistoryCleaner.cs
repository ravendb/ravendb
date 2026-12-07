using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.ServerWide;
using Raven.Server.Background;
using Raven.Server.Config;
using Raven.Server.Config.Settings;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.Logging;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Sparrow.Logging;
using Sparrow.Utils;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryCleaner : BackgroundWorkBase
{
    private const int MaxEntriesToDeletePerCommand = 1024;

    private readonly ServerStore _serverStore;

    public BackupHistoryCleaner(ServerStore serverStore)
        : base(nameof(BackupHistoryCleaner), RavenLogManager.Instance.GetLoggerForServer<BackupHistoryCleaner>(), serverStore.ServerShutdown)
    {
        _serverStore = serverStore;
    }

    protected override async Task DoWork()
    {
        await WaitOrThrowOperationCanceled(_serverStore.Configuration.Backup.BackupHistoryCleanupInterval.AsTimeSpan);

        try
        {
            await CleanupAsync(DateTime.UtcNow);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            if (Logger.IsWarnEnabled)
                Logger.Warn("Failed to remove the expired backup history.", e);
        }
    }

    internal long DeleteDatabaseHistory(string databaseName)
    {
        var databasesToClean = new Queue<DatabaseToClean>();

        using (_serverStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        using (context.OpenReadTransaction())
            databasesToClean.Enqueue(new DatabaseToClean(databaseName, DateTime.MaxValue,
                BackupHistoryStorage.GetTasksToClean(context, databaseName, DateTime.MaxValue, tasksToKeepNewestFullBackup: [])));

        return AsyncHelpers.RunSync(() => DeleteExpiredEntriesAsync(databasesToClean, CancellationToken.None));
    }

    internal Task<long> CleanupAsync(DateTime utcNow) =>
        DeleteExpiredEntriesAsync(GetDatabasesToClean(utcNow), CancellationToken);

    private async Task<long> DeleteExpiredEntriesAsync(Queue<DatabaseToClean> databasesToClean, CancellationToken token)
    {
        var maxEntriesToDelete = _forTestingPurposes?.MaxEntriesToDeletePerCommand ?? MaxEntriesToDeletePerCommand;
        var deleted = 0L;

        while (true)
        {
            token.ThrowIfCancellationRequested();

            var expiredEntries = TakeNextExpiredEntries(databasesToClean, maxEntriesToDelete);
            if (expiredEntries.Count == 0)
                return deleted;

            var command = new DeleteExpiredBackupHistoryCommand(expiredEntries);
            await _serverStore.Engine.TxMerger.Enqueue(command);
            deleted += command.DeletedEntries;

            if (Logger.IsDebugEnabled)
                Logger.Debug($"Removed {command.DeletedEntries} expired backup history entries of '{string.Join("', '", expiredEntries.Select(entry => entry.DatabaseName).Distinct())}'.");
        }
    }

    private List<ExpiredBackupHistoryEntry> TakeNextExpiredEntries(Queue<DatabaseToClean> databasesToClean, int maxEntries)
    {
        var expiredEntries = new List<ExpiredBackupHistoryEntry>();

        using (_serverStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        using (context.OpenReadTransaction())
        {
            while (databasesToClean.TryPeek(out var database))
            {
                while (database.TasksToClean.TryPeek(out var task))
                {
                    BackupHistoryStorage.CollectExpiredEntries(context, database.DatabaseName, task.TaskId, database.CutoffTime, task.KeptFullBackupTicks, maxEntries, expiredEntries);
                    if (expiredEntries.Count == maxEntries)
                        return expiredEntries;

                    database.TasksToClean.Dequeue();
                }

                databasesToClean.Dequeue();
            }
        }

        return expiredEntries;
    }

    private Queue<DatabaseToClean> GetDatabasesToClean(DateTime utcNow)
    {
        var databasesToClean = new Queue<DatabaseToClean>();

        using (_serverStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        using (context.OpenReadTransaction())
        {
            foreach (var databaseName in BackupHistoryStorage.GetDatabaseNames(context))
            {
                try
                {
                    using (var databaseRecord = _serverStore.Cluster.ReadRawDatabaseRecord(context, ShardHelper.ToDatabaseName(databaseName)))
                    {
                        var topology = GetTopology(databaseName, databaseRecord);
                        var cutoffTime = topology == null ? DateTime.MaxValue : GetCutoffTime(utcNow, GetRetentionPeriod(_serverStore, databaseRecord));

                        var tasksToKeepNewestFullBackup = topology?.RelevantFor(_serverStore.NodeTag) == true
                            ? databaseRecord.PeriodicBackupsTaskIds.ToHashSet()
                            : [];

                        databasesToClean.Enqueue(new DatabaseToClean(databaseName, cutoffTime,
                            BackupHistoryStorage.GetTasksToClean(context, databaseName, cutoffTime, tasksToKeepNewestFullBackup)));
                    }
                }
                catch (Exception e)
                {
                    if (Logger.IsWarnEnabled)
                        Logger.Warn($"Failed to read the backup history retention period of '{databaseName}', its expired backup history is not removed.", e);
                }
            }
        }

        return databasesToClean;
    }

    private static DateTime GetCutoffTime(DateTime utcNow, TimeSpan retentionPeriod) =>
        retentionPeriod < utcNow - DateTime.MinValue ? utcNow - retentionPeriod : DateTime.MinValue;

    private static DatabaseTopology GetTopology(string databaseName, RawDatabaseRecord databaseRecord)
    {
        if (databaseRecord == null)
            return null;

        if (ShardHelper.TryGetShardNumberAndDatabaseName(databaseName, out _, out var shardNumber) == false)
            return databaseRecord.Topology;

        return databaseRecord.IsSharded && databaseRecord.Sharding.Shards.TryGetValue(shardNumber, out var shardTopology) ? shardTopology : null;
    }

    internal static TimeSpan GetRetentionPeriod(ServerStore serverStore, RawDatabaseRecord databaseRecord) =>
        ((TimeSetting)RavenConfiguration.GetValue(x => x.Backup.BackupHistoryRetentionPeriod, serverStore.Configuration, databaseRecord.Settings)).AsTimeSpan;

    private readonly record struct DatabaseToClean(string DatabaseName, DateTime CutoffTime, Queue<(long TaskId, long? KeptFullBackupTicks)> TasksToClean);

    private TestingStuff _forTestingPurposes;

    internal TestingStuff ForTestingPurposesOnly() => _forTestingPurposes ??= new TestingStuff();

    internal sealed class TestingStuff
    {
        internal int? MaxEntriesToDeletePerCommand { get; set; }
    }
}
