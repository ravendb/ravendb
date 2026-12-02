using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.Json;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Sparrow.Json;
using Sparrow.Server;
using Sparrow.Server.Logging;
using Sparrow.Utils;
using Voron;
using Voron.Data.Tables;
using Voron.Impl;
using Bits = Sparrow.Binary.Bits;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public class BackupHistoryStorage
{
    private const string JsonDocumentId = "backup-history-entry";

    private static readonly TableSchema BackupHistoryTableSchema = new();
    private static readonly TableSchema BackupResultDetailsTableSchema = new();

    private static readonly Slice ByGroupSlice;

    static BackupHistoryStorage()
    {
        using (StorageEnvironment.GetStaticContext(out var ctx))
            Slice.From(ctx, "ByGroup", out ByGroupSlice);

        BackupHistoryTableSchema.DefineKey(new TableSchema.IndexDef
        {
            StartIndex = (int)BackupHistorySchema.BackupHistoryColumns.PrimaryKey,
            Count = 1
        });

        BackupHistoryTableSchema.DefineIndex(new TableSchema.IndexDef
        {
            Name = ByGroupSlice,
            StartIndex = (int)BackupHistorySchema.BackupHistoryColumns.GroupKey,
            Count = 1
        });

        BackupResultDetailsTableSchema.DefineKey(new TableSchema.IndexDef
        {
            StartIndex = (int)BackupResultDetailsSchema.BackupResultDetailsColumns.PrimaryKey,
            Count = 1
        });
    }

    public void Initialize(StorageEnvironment environment, TransactionContextPool contextPool)
    {
        using (contextPool.AllocateOperationContext(out TransactionOperationContext context))
        using (var tx = environment.WriteTransaction(context.PersistentContext))
        {
            BackupHistoryTableSchema.Create(tx, BackupHistorySchema.TableName, 16);
            BackupResultDetailsTableSchema.Create(tx, BackupResultDetailsSchema.TableName, 16);
            tx.Commit();
        }
    }

    public static unsafe void StoreBackupHistoryEntry<T>(TransactionOperationContext<T> context, string databaseName, long taskId, BackupHistoryEntry entry) where T : RavenTransaction
    {
        var table = context.Transaction.InnerTransaction.OpenTable(BackupHistoryTableSchema, BackupHistorySchema.TableName);

        using (BackupHistorySchema.GetPrimaryKey(context.Allocator, databaseName, taskId, entry.CreatedAt.Ticks, out var primaryKeySlice))
        using (BackupHistorySchema.GetGroupKey(context.Allocator, databaseName, taskId, entry.GetFullBackupTicks(), entry.BackupKind, out var groupKeySlice))
        using (table.Allocate(out TableValueBuilder tvb))
        using (var json = context.ReadObject(entry.ToJson(), JsonDocumentId, BlittableJsonDocumentBuilder.UsageMode.ToDisk))
        {
            tvb.Add(primaryKeySlice);
            tvb.Add(groupKeySlice);
            tvb.Add(json.BasePointer, json.Size);

            table.Set(tvb);
        }
    }

    public static unsafe void StoreBackupResultDetails<T>(TransactionOperationContext<T> context, string databaseName, long taskId, BackupHistoryEntry entry, BackupResult result) where T : RavenTransaction
    {
        var table = context.Transaction.InnerTransaction.OpenTable(BackupResultDetailsTableSchema, BackupResultDetailsSchema.TableName);

        using (BackupHistorySchema.GetPrimaryKey(context.Allocator, databaseName, taskId, entry.CreatedAt.Ticks, out var primaryKeySlice))
        using (var json = context.ReadObject(result.ToJson(), JsonDocumentId, BlittableJsonDocumentBuilder.UsageMode.ToDisk))
        using (table.Allocate(out TableValueBuilder tvb))
        {
            tvb.Add(primaryKeySlice);
            tvb.Add(json.BasePointer, json.Size);

            table.Set(tvb);
        }
    }

    public static unsafe BlittableJsonReaderObject GetBackupResult(TransactionOperationContext context, string databaseName, long taskId, long createdAtTicks)
    {
        var table = context.Transaction.InnerTransaction.OpenTable(BackupResultDetailsTableSchema, BackupResultDetailsSchema.TableName);

        using (BackupHistorySchema.GetPrimaryKey(context.Allocator, databaseName, taskId, createdAtTicks, out var primaryKeySlice))
        {
            if (table.ReadByKey(primaryKeySlice, out var tvr) == false)
                return null;

            var jsonPointer = tvr.Read((int)BackupResultDetailsSchema.BackupResultDetailsColumns.Data, out var size);
            return new BlittableJsonReaderObject(jsonPointer, size, context);
        }
    }

    public static bool TryFindBackupEntry(TransactionOperationContext context, string databaseName, long taskId, long createdAtTicks, out BackupHistoryEntry entry)
    {
        var table = context.Transaction.InnerTransaction.OpenTable(BackupHistoryTableSchema, BackupHistorySchema.TableName);

        using (BackupHistorySchema.GetPrimaryKey(context.Allocator, databaseName, taskId, createdAtTicks, out var primaryKeySlice))
        {
            if (table.ReadByKey(primaryKeySlice, out var reader))
            {
                entry = GetBackupEntry(context, reader);
                return true;
            }
        }

        var millisecondStartTicks = createdAtTicks - createdAtTicks % TimeSpan.TicksPerMillisecond;

        using (BackupHistorySchema.GetTaskKeyPrefix(context.Allocator, databaseName, taskId, out var taskPrefixSlice))
        using (BackupHistorySchema.GetPrimaryKey(context.Allocator, databaseName, taskId, millisecondStartTicks - 1, out var startAfterSlice))
        {
            foreach (var (key, value) in table.SeekByPrimaryKeyPrefix(taskPrefixSlice, startAfterSlice, skip: 0))
            {
                if (IsInMillisecond(BackupHistorySchema.ReadValue(key, positionFromEnd: 0), millisecondStartTicks) == false)
                    break;

                entry = GetBackupEntry(context, value.Reader);
                return true;
            }
        }

        entry = null;
        return false;
    }

    private static long FindFullBackupTicks(TransactionOperationContext context, Table table, string databaseName, long taskId, long fullBackupTicks)
    {
        var index = BackupHistoryTableSchema.Indexes[ByGroupSlice];

        using (BackupHistorySchema.GetGroupKeyPrefix(context.Allocator, databaseName, taskId, fullBackupTicks, out var fullBackupPrefixSlice))
        {
            if (table.SeekOneForwardFromPrefix(index, fullBackupPrefixSlice) != null)
                return fullBackupTicks;
        }

        var millisecondStartTicks = fullBackupTicks - fullBackupTicks % TimeSpan.TicksPerMillisecond;

        using (BackupHistorySchema.GetTaskKeyPrefix(context.Allocator, databaseName, taskId, out var taskPrefixSlice))
        using (BackupHistorySchema.GetGroupKeyPrefix(context.Allocator, databaseName, taskId, millisecondStartTicks, out var startSlice))
        {
            foreach (var result in table.SeekForwardFromPrefix(index, startSlice, taskPrefixSlice, skip: 0))
            {
                var storedTicks = BackupHistorySchema.ReadValue(result.Key, positionFromEnd: 1);
                return IsInMillisecond(storedTicks, millisecondStartTicks) ? storedTicks : fullBackupTicks;
            }
        }

        return fullBackupTicks;
    }

    private static bool IsInMillisecond(long ticks, long millisecondStartTicks) =>
        ticks < millisecondStartTicks + TimeSpan.TicksPerMillisecond;

    internal static void UpdateBackupHistory(string databaseName, ServerStore serverStore, long taskId, BackupHistoryEntry entry, BackupResult backupResult,
        Action<IOperationProgress> onProgress, RavenLogger logger, OperationCancelToken operationCancelToken)
    {
        try
        {
            AsyncHelpers.RunSync(() => UpdateBackupHistoryAsync(serverStore, [new BackupHistoryUpdate(databaseName, taskId, entry, backupResult)], backupResult, onProgress, operationCancelToken));
        }
        catch (Exception e)
        {
            var message = $"Failed to update the backup history of task {taskId} of database '{databaseName}'";
            backupResult?.AddError($"{message}{Environment.NewLine}{e}");
            onProgress?.Invoke(backupResult?.Progress);

            if (logger.IsErrorEnabled)
                logger.Error(message, e);
        }
    }

    internal static Task UpdateBackupHistoryAsync(ServerStore serverStore, IReadOnlyList<BackupHistoryUpdate> updates, BackupResult backupResult = default,
        Action<IOperationProgress> onProgress = default, OperationCancelToken operationCancelToken = default)
    {
        return BackupHelper.RunWithRetriesAsync(maxRetries: 10, async () =>
            {
                serverStore.DatabaseInfoCache.BackupHistoryStorage._forTestingPurposes?.BeforeBackupHistoryUpdate?.Invoke();
                await serverStore.Engine.TxMerger.Enqueue(new UpdateBackupHistoryCommand(updates));
                return default;
            },
            infoMessage: "Updating the backup history",
            errorMessage: "Failed to update the backup history",
            backupResult, onProgress, operationCancelToken);
    }

    internal static int DeleteExpiredEntries(ClusterOperationContext context, string databaseName, DateTime cutoffTime, HashSet<long> tasksToKeepNewestFullBackup, int maxEntriesToDelete)
    {
        var historyTable = context.Transaction.InnerTransaction.OpenTable(BackupHistoryTableSchema, BackupHistorySchema.TableName);
        var detailsTable = context.Transaction.InnerTransaction.OpenTable(BackupResultDetailsTableSchema, BackupResultDetailsSchema.TableName);

        var expiredEntries = GetExpiredEntries(context, historyTable, databaseName, cutoffTime, tasksToKeepNewestFullBackup, maxEntriesToDelete);

        foreach (var (taskId, createdAtTicks) in expiredEntries)
        {
            using (BackupHistorySchema.GetPrimaryKey(context.Allocator, databaseName, taskId, createdAtTicks, out var primaryKeySlice))
            {
                historyTable.DeleteByKey(primaryKeySlice);
                detailsTable.DeleteByKey(primaryKeySlice);
            }
        }

        return expiredEntries.Count;
    }

    internal static bool HasExpiredEntries(TransactionOperationContext context, string databaseName, DateTime cutoffTime, HashSet<long> tasksToKeepNewestFullBackup)
    {
        var table = context.Transaction.InnerTransaction.OpenTable(BackupHistoryTableSchema, BackupHistorySchema.TableName);

        return GetExpiredEntries(context, table, databaseName, cutoffTime, tasksToKeepNewestFullBackup, maxEntries: 1).Count > 0;
    }

    private static List<(long TaskId, long CreatedAtTicks)> GetExpiredEntries<T>(TransactionOperationContext<T> context, Table table, string databaseName, DateTime cutoffTime,
        HashSet<long> tasksToKeepNewestFullBackup, int maxEntries) where T : RavenTransaction
    {
        var expiredEntries = new List<(long TaskId, long CreatedAtTicks)>();
        foreach (var taskId in GetTaskIds(context.Allocator, table, databaseName))
        {
            if (HasEntryOlderThan(context.Allocator, table, databaseName, taskId, cutoffTime.Ticks) == false)
                continue;

            var keptFullBackupTicks = tasksToKeepNewestFullBackup.Contains(taskId)
                ? GetNewestSuccessfulFullBackupTicks(context, table, databaseName, taskId)
                : null;

            CollectExpiredEntries(context.Allocator, table, databaseName, taskId, cutoffTime.Ticks, keptFullBackupTicks, maxEntries, expiredEntries);
            if (expiredEntries.Count == maxEntries)
                break;
        }

        return expiredEntries;
    }

    private static bool HasEntryOlderThan(ByteStringContext allocator, Table table, string databaseName, long taskId, long cutoffTicks)
    {
        using (BackupHistorySchema.GetTaskKeyPrefix(allocator, databaseName, taskId, out var taskPrefixSlice))
        {
            foreach (var (key, _) in table.SeekByPrimaryKeyPrefix(taskPrefixSlice, Slices.Empty, skip: 0))
                return BackupHistorySchema.ReadValue(key, positionFromEnd: 0) < cutoffTicks;
        }

        return false;
    }

    internal static unsafe List<string> GetDatabaseNames(TransactionOperationContext context)
    {
        var table = context.Transaction.InnerTransaction.OpenTable(BackupHistoryTableSchema, BackupHistorySchema.TableName);
        var databaseNames = new List<string>();

        var startAfter = Slices.Empty;
        using (BackupHistorySchema.GetBackupsPrefix(context.Allocator, out var backupsPrefixSlice))
        {
            while (true)
            {
                string databaseName = null;
                foreach (var (key, _) in table.SeekByPrimaryKeyPrefix(backupsPrefixSlice, startAfter, skip: 0))
                {
                    databaseName = BackupHistorySchema.ReadDatabaseName(key);
                    break;
                }

                if (databaseName == null)
                    return databaseNames;

                databaseNames.Add(databaseName);

                using (BackupHistorySchema.GetDatabaseKeyPrefix(context.Allocator, databaseName, out var databasePrefixSlice))
                {
                    databasePrefixSlice.Content.Ptr[databasePrefixSlice.Size - 1]++;
                    startAfter = databasePrefixSlice.Clone(context.Allocator);
                }
            }
        }
    }

    public static BackupHistory GetBackupHistory(TransactionOperationContext context, IEnumerable<RawDatabaseRecord> databaseRecords, BackupHistoryQuery query,
        List<BackupGroup> groups)
    {
        var backupHistory = new BackupHistory();
        var table = OpenHistoryTable(context);
        var fullBackupTicksOfGroups = groups?.ToLookup(group => (group.DatabaseName, group.TaskId, group.ShardNumber), group => group.FullBackup.CreatedAt.Ticks);

        foreach (var (databaseRecord, source) in GetHistorySources(databaseRecords, query.ShardNumber))
        {
            foreach (var task in GetTasks(context, table, databaseRecord, source, query.TaskId))
            {
                if (task.CurrentName != null && query.MatchesTaskName(task.CurrentName) == false)
                    continue;

                if (fullBackupTicksOfGroups != null && fullBackupTicksOfGroups.Contains((task.DatabaseName, task.TaskId, task.ShardNumber)) == false)
                    continue;

                foreach (var entry in ReadEntries(context, table, source.DatabaseName, task, query, fullBackupTicksOfGroups))
                {
                    var taskName = task.GetTaskName(entry);
                    if (query.IsInTimeRange(entry) == false || query.Matches(entry, taskName) == false)
                        continue;

                    if (query.GroupBy == BackupHistoryGroupBy.None)
                        backupHistory.Runs.Add(new BackupHistoryRun(entry, task, taskName));
                    else
                        backupHistory.Add(entry, task, taskName);
                }
            }
        }

        CompleteGroups(context, backupHistory.Groups);

        return backupHistory;
    }

    private static IEnumerable<BackupHistoryEntry> ReadEntries(TransactionOperationContext context, Table table, string databaseName, BackupHistoryTask task, BackupHistoryQuery query,
        ILookup<(string DatabaseName, long TaskId, int? ShardNumber), long> fullBackupTicksOfGroups)
    {
        if (query.FullBackupTicks.HasValue)
            return ReadGroupEntries(context, table, databaseName, task.TaskId, FindFullBackupTicks(context, table, databaseName, task.TaskId, query.FullBackupTicks.Value));

        if (fullBackupTicksOfGroups != null)
        {
            return fullBackupTicksOfGroups[(task.DatabaseName, task.TaskId, task.ShardNumber)].Distinct()
                .SelectMany(fullBackupTicks => ReadGroupEntries(context, table, databaseName, task.TaskId, fullBackupTicks));
        }

        return ReadTaskEntries(context, table, databaseName, task.TaskId, query.From, query.To);
    }

    internal static BackupHistoryTimeline GetBackupHistoryTimeline(TransactionOperationContext context, IEnumerable<RawDatabaseRecord> databaseRecords,
        Func<string, bool> isRequestedDatabase, BackupHistoryQuery query, BackupTimelineBuckets buckets)
    {
        var timeline = new BackupHistoryTimeline();
        var table = OpenHistoryTable(context);

        foreach (var (databaseRecord, source) in GetHistorySources(databaseRecords, shardNumber: null))
        {
            foreach (var task in GetTasks(context, table, databaseRecord, source, taskId: null))
            {
                var isRequestedTask = isRequestedDatabase(task.DatabaseName) && query.MatchesTask(task.TaskId, task.ShardNumber);

                foreach (var runBeforeRange in ReadRunsBefore(context, table, source.DatabaseName, task, buckets.From))
                {
                    var taskNameBeforeRange = task.GetTaskName(runBeforeRange);
                    timeline.AddRun(runBeforeRange, task.DatabaseName, taskNameBeforeRange, isRequestedTask && query.Matches(runBeforeRange, taskNameBeforeRange), buckets);
                }

                foreach (var entry in ReadTaskEntries(context, table, source.DatabaseName, task.TaskId, buckets.From, buckets.To))
                {
                    var taskName = task.GetTaskName(entry);
                    if (isRequestedTask && query.MatchesTaskName(taskName))
                        timeline.Counts.Add(entry, query);

                    var isMatching = isRequestedTask && query.Matches(entry, taskName);
                    if (isMatching)
                        timeline.AddCell(entry, task, taskName, buckets);

                    timeline.AddRun(entry, task.DatabaseName, taskName, isMatching, buckets);
                }
            }
        }

        timeline.AddOverlaps(buckets);

        return timeline;
    }

    private static Table OpenHistoryTable(TransactionOperationContext context) =>
        context.Transaction.InnerTransaction.OpenTable(BackupHistoryTableSchema, BackupHistorySchema.TableName);

    private static IEnumerable<BackupHistoryTask> GetTasks(TransactionOperationContext context, Table table, RawDatabaseRecord databaseRecord, HistorySource source,
        long? taskId)
    {
        var taskIds = taskId.HasValue
            ? [taskId.Value]
            : GetTaskIds(context.Allocator, table, source.DatabaseName);

        return taskIds.Select(taskId => BackupHistoryTask.Create(databaseRecord.DatabaseName, taskId, source.ShardNumber,
            databaseRecord.PeriodicBackups.FirstOrDefault(configuration => configuration.TaskId == taskId)));
    }

    public static void CompleteGroups(TransactionOperationContext context, IEnumerable<BackupGroup> groups)
    {
        var table = context.Transaction.InnerTransaction.OpenTable(BackupHistoryTableSchema, BackupHistorySchema.TableName);

        foreach (var group in groups)
            CompleteGroup(context, table, group);
    }

    private static void CompleteGroup(TransactionOperationContext context, Table table, BackupGroup group)
    {
        if (group.FullBackupInHistory)
            return;

        var sourceDatabaseName = group.ShardNumber.HasValue ? ShardHelper.ToShardName(group.DatabaseName, group.ShardNumber.Value) : group.DatabaseName;

        using (BackupHistorySchema.GetGroupKey(context.Allocator, sourceDatabaseName, group.TaskId, group.FullBackup.CreatedAt.Ticks, BackupKind.Full, out var fullBackupKeySlice))
        {
            var fullBackup = table.SeekOneForwardFromPrefix(BackupHistoryTableSchema.Indexes[ByGroupSlice], fullBackupKeySlice);
            if (fullBackup != null)
                group.SetFullBackup(GetBackupEntry(context, fullBackup.Reader));
        }
    }

    private static IEnumerable<(RawDatabaseRecord DatabaseRecord, HistorySource Source)> GetHistorySources(IEnumerable<RawDatabaseRecord> databaseRecords, int? shardNumber) =>
        databaseRecords.SelectMany(databaseRecord => GetHistorySources(databaseRecord, shardNumber).Select(source => (databaseRecord, source)));

    private static IEnumerable<HistorySource> GetHistorySources(RawDatabaseRecord databaseRecord, int? shardNumber)
    {
        if (databaseRecord.IsSharded == false)
            return [new HistorySource(databaseRecord.DatabaseName, ShardNumber: null)];

        IEnumerable<int> shardNumbers = shardNumber.HasValue ? [shardNumber.Value] : databaseRecord.Sharding.Shards.Keys;
        return shardNumbers.Select(shard => new HistorySource(ShardHelper.ToShardName(databaseRecord.DatabaseName, shard), shard));
    }

    private readonly record struct HistorySource(string DatabaseName, int? ShardNumber);

    private static IEnumerable<BackupHistoryEntry> ReadTaskEntries(TransactionOperationContext context, Table table, string databaseName, long taskId, DateTime? from, DateTime? to)
    {
        var startAfterTicks = Math.Max((from?.Ticks ?? 0) - 1, 0);

        using (BackupHistorySchema.GetTaskKeyPrefix(context.Allocator, databaseName, taskId, out var taskPrefixSlice))
        using (BackupHistorySchema.GetPrimaryKey(context.Allocator, databaseName, taskId, startAfterTicks, out var startAfterSlice))
        {
            foreach (var (key, result) in table.SeekByPrimaryKeyPrefix(taskPrefixSlice, startAfterSlice, skip: 0))
            {
                if (to.HasValue && BackupHistorySchema.ReadValue(key, positionFromEnd: 0) > to.Value.Ticks)
                    yield break;

                yield return GetBackupEntry(context, result.Reader);
            }
        }
    }

    private static BackupHistoryEntry ReadLastEntryBefore(TransactionOperationContext context, Table table, string databaseName, long taskId, DateTime before)
    {
        if (before.Ticks == 0)
            return null;

        using (BackupHistorySchema.GetTaskKeyPrefix(context.Allocator, databaseName, taskId, out var taskPrefixSlice))
        using (BackupHistorySchema.GetPrimaryKey(context.Allocator, databaseName, taskId, before.Ticks - 1, out var lastSlice))
        {
            return table.SeekOneBackwardByPrimaryKeyPrefix(taskPrefixSlice, lastSlice, out var reader)
                ? GetBackupEntry(context, reader)
                : null;
        }
    }

    private static IEnumerable<BackupHistoryEntry> ReadRunsBefore(TransactionOperationContext context, Table table, string databaseName, BackupHistoryTask task, DateTime before)
    {
        if (task.IsOneTimeBackup)
            return ReadTaskEntries(context, table, databaseName, task.TaskId, from: null, to: before.AddTicks(-1));

        var lastRun = ReadLastEntryBefore(context, table, databaseName, task.TaskId, before);
        return lastRun == null ? [] : [lastRun];
    }

    private static IEnumerable<BackupHistoryEntry> ReadGroupEntries(TransactionOperationContext context, Table table, string databaseName, long taskId, long fullBackupTicks)
    {
        using (BackupHistorySchema.GetGroupKeyPrefix(context.Allocator, databaseName, taskId, fullBackupTicks, out var groupPrefixSlice))
        {
            foreach (var result in table.SeekForwardFromPrefix(BackupHistoryTableSchema.Indexes[ByGroupSlice], groupPrefixSlice, groupPrefixSlice, skip: 0))
                yield return GetBackupEntry(context, result.Result.Reader);
        }
    }

    private static List<long> GetTaskIds(ByteStringContext allocator, Table table, string databaseName)
    {
        var taskIds = new List<long>();

        using (BackupHistorySchema.GetDatabaseKeyPrefix(allocator, databaseName, out var databasePrefixSlice))
        {
            var fromTaskId = 0L;
            while (TryGetNextTaskId(allocator, table, databasePrefixSlice, databaseName, fromTaskId, out var taskId))
            {
                taskIds.Add(taskId);
                fromTaskId = taskId + 1;
            }
        }

        return taskIds;
    }

    private static bool TryGetNextTaskId(ByteStringContext allocator, Table table, Slice databasePrefixSlice, string databaseName, long fromTaskId, out long taskId)
    {
        using (BackupHistorySchema.GetTaskKeyPrefix(allocator, databaseName, fromTaskId, out var fromTaskSlice))
        {
            foreach (var (key, _) in table.SeekByPrimaryKeyPrefix(databasePrefixSlice, fromTaskSlice, skip: 0))
            {
                taskId = BackupHistorySchema.ReadValue(key, positionFromEnd: 1);
                return true;
            }
        }

        taskId = default;
        return false;
    }

    private static void CollectExpiredEntries(ByteStringContext allocator, Table table, string databaseName, long taskId, long cutoffTicks, long? keptFullBackupTicks,
        int maxEntriesToDelete, List<(long TaskId, long CreatedAtTicks)> expiredEntries)
    {
        using (BackupHistorySchema.GetTaskKeyPrefix(allocator, databaseName, taskId, out var taskPrefixSlice))
        {
            foreach (var (key, _) in table.SeekByPrimaryKeyPrefix(taskPrefixSlice, Slices.Empty, skip: 0))
            {
                var createdAtTicks = BackupHistorySchema.ReadValue(key, positionFromEnd: 0);
                if (createdAtTicks >= cutoffTicks)
                    return;

                if (createdAtTicks == keptFullBackupTicks)
                    continue;

                expiredEntries.Add((taskId, createdAtTicks));
                if (expiredEntries.Count == maxEntriesToDelete)
                    return;
            }
        }
    }

    private static unsafe long? GetNewestSuccessfulFullBackupTicks<T>(TransactionOperationContext<T> context, Table table, string databaseName, long taskId) where T : RavenTransaction
    {
        var index = BackupHistoryTableSchema.Indexes[ByGroupSlice];

        using (BackupHistorySchema.GetTaskKeyPrefix(context.Allocator, databaseName, taskId, out var taskPrefixSlice))
        {
            var fullBackupTicks = long.MaxValue;
            var backupKind = BackupKind.Full;

            while (true)
            {
                Table.TableValueHolder result;
                using (BackupHistorySchema.GetGroupKey(context.Allocator, databaseName, taskId, fullBackupTicks, backupKind, out var lastSlice))
                    result = table.SeekOneBackwardFrom(index, taskPrefixSlice, lastSlice);

                if (result == null)
                    return null;

                var groupKeyPtr = result.Reader.Read((int)BackupHistorySchema.BackupHistoryColumns.GroupKey, out var groupKeySize);
                using (Slice.External(context.Allocator, groupKeyPtr, groupKeySize, out var groupKeySlice))
                {
                    fullBackupTicks = BackupHistorySchema.ReadValue(groupKeySlice, positionFromEnd: 1);

                    if ((BackupKind)BackupHistorySchema.ReadValue(groupKeySlice, positionFromEnd: 0) == BackupKind.Incremental)
                    {
                        backupKind = BackupKind.Full;
                        continue;
                    }
                }

                using (var json = new BlittableJsonReaderObject(result.Reader.Read((int)BackupHistorySchema.BackupHistoryColumns.Data, out var size), size, context))
                {
                    if (json.TryGet(nameof(BackupHistoryEntry.Status), out string status) && status == nameof(BackupRunStatus.Completed))
                        return fullBackupTicks;
                }

                backupKind = BackupKind.None;
            }
        }
    }

    private static unsafe BackupHistoryEntry GetBackupEntry(TransactionOperationContext context, TableValueReader result)
    {
        var ptr = result.Read((int)BackupHistorySchema.BackupHistoryColumns.Data, out var size);
        var json = new BlittableJsonReaderObject(ptr, size, context);
        Transaction.DebugDisposeReaderAfterTransaction(context.Transaction.InnerTransaction, json);
        return JsonDeserializationServer.BackupHistoryEntry(json);
    }

    private static long GetBackupHistoryEntriesNumber(TransactionOperationContext context)
    {
        using var tx = context.OpenReadTransaction();
        var table = tx.InnerTransaction.OpenTable(BackupHistoryTableSchema, BackupHistorySchema.TableName);

        return table.NumberOfEntries;
    }

    private static long GetBackupResultDetailsNumber(TransactionOperationContext context)
    {
        using var tx = context.OpenReadTransaction();
        var table = tx.InnerTransaction.OpenTable(BackupResultDetailsTableSchema, BackupResultDetailsSchema.TableName);

        return table.NumberOfEntries;
    }

    private static class BackupHistorySchema
    {
        public const string TableName = "BackupHistoryTable";
        private const string BackupsPrefix = "backups/";
        private const byte Separator = (byte)'/';

        public enum BackupHistoryColumns
        {
            PrimaryKey = 0,
            GroupKey = 1,
            Data = 2
        }

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetBackupsPrefix(ByteStringContext allocator, out Slice keySlice) =>
            Slice.From(allocator, BackupsPrefix, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetDatabaseKeyPrefix(ByteStringContext allocator, string databaseName, out Slice keySlice) =>
            GetKey(allocator, databaseName, [], endsWithSeparator: true, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetTaskKeyPrefix(ByteStringContext allocator, string databaseName, long taskId, out Slice keySlice) =>
            GetKey(allocator, databaseName, [taskId], endsWithSeparator: false, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetPrimaryKey(ByteStringContext allocator, string databaseName, long taskId, long createdAtTicks, out Slice keySlice) =>
            GetKey(allocator, databaseName, [taskId, createdAtTicks], endsWithSeparator: false, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetGroupKeyPrefix(ByteStringContext allocator, string databaseName, long taskId, long fullBackupTicks, out Slice keySlice) =>
            GetKey(allocator, databaseName, [taskId, fullBackupTicks], endsWithSeparator: false, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetGroupKey(ByteStringContext allocator, string databaseName, long taskId, long fullBackupTicks, BackupKind backupKind, out Slice keySlice) =>
            GetKey(allocator, databaseName, [taskId, fullBackupTicks, (long)backupKind], endsWithSeparator: false, out keySlice);

        public static unsafe long ReadValue(Slice key, int positionFromEnd) =>
            Bits.SwapBytes(*(long*)(key.Content.Ptr + key.Size - (positionFromEnd + 1) * (sizeof(long) + 1) + 1));

        public static unsafe string ReadDatabaseName(Slice key)
        {
            var nameStart = key.Content.Ptr + BackupsPrefix.Length;
            var nameLength = 0;
            while (nameStart[nameLength] != Separator)
                nameLength++;

            return Encoding.UTF8.GetString(nameStart, nameLength);
        }

        private static unsafe ByteStringContext<ByteStringMemoryCache>.InternalScope GetKey(ByteStringContext allocator, string databaseName, ReadOnlySpan<long> values, bool endsWithSeparator,
            out Slice keySlice)
        {
            var name = databaseName.ToLowerInvariant();
            var nameLength = Encoding.UTF8.GetByteCount(name);
            var totalLength = BackupsPrefix.Length + nameLength + values.Length * (1 + sizeof(long)) + (endsWithSeparator ? 1 : 0);

            var scope = allocator.Allocate(totalLength, out var buffer);
            var pos = buffer.Ptr;

            foreach (var ch in BackupsPrefix)
                *pos++ = (byte)ch;

            pos += Encoding.UTF8.GetBytes(name, new Span<byte>(pos, nameLength));

            foreach (var value in values)
            {
                *pos++ = Separator;
                *(long*)pos = Bits.SwapBytes(value);
                pos += sizeof(long);
            }

            if (endsWithSeparator)
                *pos = Separator;

            keySlice = new Slice(buffer);
            return scope;
        }
    }

    private static class BackupResultDetailsSchema
    {
        public const string TableName = "BackupResultDetailsTable";

        public enum BackupResultDetailsColumns
        {
            PrimaryKey = 0,
            Data = 1
        }
    }

    internal TestingStuff _forTestingPurposes;

    internal TestingStuff ForTestingPurposesOnly()
    {
        if (_forTestingPurposes != null)
            return _forTestingPurposes;

        return _forTestingPurposes = new TestingStuff();
    }

    internal class TestingStuff
    {
        internal Action BeforeBackupHistoryUpdate { get; set; }
        internal long BackupHistoryEntriesNumber(TransactionOperationContext context) => GetBackupHistoryEntriesNumber(context);
        internal long BackupResultDetailsNumber(TransactionOperationContext context) => GetBackupResultDetailsNumber(context);
    }
}
