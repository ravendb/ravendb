using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.ServerWide;
using Raven.Server.Documents.Replication.Senders;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.Rachis;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Backups.Policies.Database;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Sparrow.Json;
using Sparrow.Server;
using Sparrow.Server.Logging;
using Sparrow.Utils;
using Voron;
using Voron.Data.Tables;
using Bits = Sparrow.Binary.Bits;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public class BackupHistoryStorage
{
    private static readonly TableSchema BackupHistoryTableSchema = new();
    private static readonly TableSchema BackupResultDetailsTableSchema = new();

    private static readonly Slice ByGroupSlice;
    private static readonly Slice ByTimeSlice;
    private static readonly Slice ByGroupInAllDatabasesSlice;
    private static readonly Slice ByTimeInAllDatabasesSlice;
    private static readonly Slice ByTaskNameSlice;
    private static readonly Slice ByDurationSlice;

    static BackupHistoryStorage()
    {
        using (StorageEnvironment.GetStaticContext(out var ctx))
        {
            Slice.From(ctx, "ByGroup", ByteStringType.Immutable, out ByGroupSlice);
            Slice.From(ctx, "ByTime", ByteStringType.Immutable, out ByTimeSlice);
            Slice.From(ctx, "ByGroupInAllDatabases", ByteStringType.Immutable, out ByGroupInAllDatabasesSlice);
            Slice.From(ctx, "ByTimeInAllDatabases", ByteStringType.Immutable, out ByTimeInAllDatabasesSlice);
            Slice.From(ctx, "ByTaskName", ByteStringType.Immutable, out ByTaskNameSlice);
            Slice.From(ctx, "ByDuration", ByteStringType.Immutable, out ByDurationSlice);
        }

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

        BackupHistoryTableSchema.DefineIndex(new TableSchema.IndexDef
        {
            Name = ByTimeSlice,
            StartIndex = (int)BackupHistorySchema.BackupHistoryColumns.TimeKey,
            Count = 1
        });

        BackupHistoryTableSchema.DefineIndex(new TableSchema.IndexDef
        {
            Name = ByGroupInAllDatabasesSlice,
            StartIndex = (int)BackupHistorySchema.BackupHistoryColumns.AllDatabasesGroupKey,
            Count = 1
        });

        BackupHistoryTableSchema.DefineIndex(new TableSchema.IndexDef
        {
            Name = ByTimeInAllDatabasesSlice,
            StartIndex = (int)BackupHistorySchema.BackupHistoryColumns.AllDatabasesTimeKey,
            Count = 1
        });

        BackupHistoryTableSchema.DefineIndex(new TableSchema.IndexDef
        {
            Name = ByTaskNameSlice,
            StartIndex = (int)BackupHistorySchema.BackupHistoryColumns.TaskNameKey,
            Count = 1
        });

        BackupHistoryTableSchema.DefineIndex(new TableSchema.IndexDef
        {
            Name = ByDurationSlice,
            StartIndex = (int)BackupHistorySchema.BackupHistoryColumns.DurationKey,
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

    public static void StoreBackupHistoryEntry(ClusterOperationContext context, string databaseName, long taskId, BackupHistoryEntry entry)
    {
        var table = context.Transaction.InnerTransaction.OpenTable(BackupHistoryTableSchema, BackupHistorySchema.TableName);

        if (entry.Status != BackupRunStatus.Skipped)
        {
            SetBackupHistoryEntry(context, table, databaseName, taskId, entry, lastSkippedAtTicks: BackupHistorySchema.NoValue, skippedCount: BackupHistorySchema.NoValue);
            return;
        }

        var newestEntry = TryReadLastEntryBefore(context.Allocator, table, databaseName, taskId, long.MaxValue, out var newestEntryReader) ? GetBackupEntry(newestEntryReader) : null;
        if (newestEntry == null || entry.CanJoinSkipSeries(newestEntry) == false)
        {
            SetBackupHistoryEntry(context, table, databaseName, taskId, entry, lastSkippedAtTicks: entry.CreatedAt.Ticks, skippedCount: 1);
            return;
        }

        if (entry.CreatedAt <= newestEntry.LastSkippedAt)
            return;

        SetBackupHistoryEntry(context, table, databaseName, taskId, newestEntry, lastSkippedAtTicks: entry.CreatedAt.Ticks, skippedCount: newestEntry.SkippedCount.Value + 1);
    }

    private static void SetBackupHistoryEntry(ClusterOperationContext context, Table table, string databaseName, long taskId, BackupHistoryEntry entry, long lastSkippedAtTicks,
        long skippedCount)
    {
        using (BackupHistorySchema.GetPrimaryKey(context.Allocator, databaseName, taskId, entry.CreatedAt.Ticks, out var primaryKeySlice))
        using (BackupHistorySchema.GetGroupKey(context.Allocator, databaseName, entry.GetFullBackupTicks(), taskId, entry.BackupKind, out var groupKeySlice))
        using (BackupHistorySchema.GetTimeKey(context.Allocator, databaseName, entry.CreatedAt.Ticks, taskId, out var timeKeySlice))
        using (BackupHistorySchema.GetAllDatabasesTimeKey(context.Allocator, databaseName, entry.CreatedAt.Ticks, taskId, out var allDatabasesTimeKeySlice))
        using (BackupHistorySchema.GetAllDatabasesGroupKey(context.Allocator, databaseName, entry.GetFullBackupTicks(), taskId, entry.BackupKind, out var allDatabasesGroupKeySlice))
        using (BackupHistorySchema.GetTaskNameKey(context.Allocator, databaseName, entry.BackupKind, entry.TaskName, entry.CreatedAt.Ticks, taskId, out var taskNameKeySlice))
        using (BackupHistorySchema.GetDurationKey(context.Allocator, databaseName, entry.BackupKind, entry.DurationInMs.Value, entry.CreatedAt.Ticks, taskId, out var durationKeySlice))
        using (Slice.From(context.Allocator, entry.NodeTag, out var nodeTagSlice))
        using (Slice.From(context.Allocator, entry.TaskName ?? string.Empty, out var taskNameSlice))
        using (Slice.From(context.Allocator, entry.Error ?? string.Empty, out var errorSlice))
        using (table.Allocate(out TableValueBuilder tvb))
        {
            tvb.Add(primaryKeySlice);
            tvb.Add(groupKeySlice);
            tvb.Add(timeKeySlice);
            tvb.Add(allDatabasesTimeKeySlice);
            tvb.Add(allDatabasesGroupKeySlice);
            tvb.Add(taskNameKeySlice);
            tvb.Add(durationKeySlice);
            tvb.Add((long)entry.Status.Value);
            tvb.Add((long)entry.Trigger.Value);
            tvb.Add((long)entry.BackupKind);
            tvb.Add((long)entry.BackupType);
            tvb.Add(nodeTagSlice);
            tvb.Add(entry.DurationInMs.Value);
            tvb.Add(taskNameSlice);
            tvb.Add(entry.CreatedAt.Ticks);
            tvb.Add(entry.LastFullBackup?.Ticks ?? BackupHistorySchema.NoValue);
            tvb.Add(errorSlice);
            tvb.Add(lastSkippedAtTicks);
            tvb.Add(skippedCount);

            table.Set(tvb);
        }
    }

    public static unsafe void StoreBackupResultDetails(ClusterOperationContext context, string databaseName, long taskId, BackupHistoryEntry entry, BackupResult result)
    {
        var table = context.Transaction.InnerTransaction.OpenTable(BackupResultDetailsTableSchema, BackupResultDetailsSchema.TableName);

        using (BackupHistorySchema.GetPrimaryKey(context.Allocator, databaseName, taskId, entry.CreatedAt.Ticks, out var primaryKeySlice))
        using (var json = context.ReadObject(result.ToJson(), "backup-history/result-details", BlittableJsonDocumentBuilder.UsageMode.ToDisk))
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
        var table = OpenHistoryTable(context);

        using (BackupHistorySchema.GetPrimaryKey(context.Allocator, databaseName, taskId, createdAtTicks, out var primaryKeySlice))
        {
            if (table.ReadByKey(primaryKeySlice, out var reader))
            {
                entry = GetBackupEntry(reader);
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

                entry = GetBackupEntry(value.Reader);
                return true;
            }
        }

        entry = null;
        return false;
    }

    private static long FindFullBackupTicks(TransactionOperationContext context, Table table, string databaseName, long taskId, long fullBackupTicks)
    {
        var index = BackupHistoryTableSchema.Indexes[ByGroupSlice];

        using (BackupHistorySchema.GetGroupKeyPrefix(context.Allocator, databaseName, fullBackupTicks, taskId, out var fullBackupPrefixSlice))
        {
            if (table.SeekOneForwardFromPrefix(index, fullBackupPrefixSlice) != null)
                return fullBackupTicks;
        }

        var millisecondStartTicks = fullBackupTicks - fullBackupTicks % TimeSpan.TicksPerMillisecond;

        using (BackupHistorySchema.GetDatabaseKeyPrefix(context.Allocator, databaseName, out var databasePrefixSlice))
        using (BackupHistorySchema.GetTicksKeyPrefix(context.Allocator, databaseName, millisecondStartTicks, out var startSlice))
        {
            foreach (var result in table.SeekForwardFromPrefix(index, startSlice, databasePrefixSlice, skip: 0))
            {
                var storedTicks = BackupHistorySchema.ReadValue(result.Key, positionFromEnd: 2);
                if (IsInMillisecond(storedTicks, millisecondStartTicks) == false)
                    break;

                if (BackupHistorySchema.ReadValue(result.Key, positionFromEnd: 1) == taskId)
                    return storedTicks;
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

    internal static int DeleteExpiredEntries(ClusterOperationContext context, IReadOnlyList<ExpiredBackupHistoryEntry> expiredEntries)
    {
        var historyTable = context.Transaction.InnerTransaction.OpenTable(BackupHistoryTableSchema, BackupHistorySchema.TableName);
        var detailsTable = context.Transaction.InnerTransaction.OpenTable(BackupResultDetailsTableSchema, BackupResultDetailsSchema.TableName);

        var deletedEntries = 0;
        foreach (var expiredEntry in expiredEntries)
        {
            using (BackupHistorySchema.GetPrimaryKey(context.Allocator, expiredEntry.DatabaseName, expiredEntry.TaskId, expiredEntry.CreatedAtTicks, out var primaryKeySlice))
            {
                if (historyTable.ReadByKey(primaryKeySlice, out var reader) == false || HasSkippedRunSince(reader, expiredEntry.CutoffTime.Ticks))
                    continue;

                historyTable.Delete(reader.Id);
                detailsTable.DeleteByKey(primaryKeySlice);
                deletedEntries++;
            }
        }

        return deletedEntries;
    }

    internal static void DeleteDatabaseHistory(ClusterOperationContext context, DatabaseRecord record)
    {
        using (record.Sharding != null
                   ? BackupHistorySchema.GetShardsKeyPrefix(context.Allocator, record.DatabaseName, out var databasePrefixSlice)
                   : BackupHistorySchema.GetDatabaseKeyPrefix(context.Allocator, record.DatabaseName, out databasePrefixSlice))
        {
            context.Transaction.InnerTransaction.OpenTable(BackupHistoryTableSchema, BackupHistorySchema.TableName).DeleteByPrimaryKeyPrefix(databasePrefixSlice);
            context.Transaction.InnerTransaction.OpenTable(BackupResultDetailsTableSchema, BackupResultDetailsSchema.TableName).DeleteByPrimaryKeyPrefix(databasePrefixSlice);
        }
    }

    internal static Queue<(long TaskId, long? KeptFullBackupTicks)> GetTasksToClean(TransactionOperationContext context, string databaseName, DateTime cutoffTime,
        HashSet<long> tasksToKeepNewestFullBackup)
    {
        var table = OpenHistoryTable(context);

        var taskIds = GetTaskIds(context.Allocator, table, databaseName).Where(taskId => HasEntryOlderThan(context.Allocator, table, databaseName, taskId, cutoffTime.Ticks)).ToList();
        var keptFullBackupTicksByTask = GetNewestSuccessfulFullBackupTicks(context.Allocator, table, databaseName, taskIds.Where(tasksToKeepNewestFullBackup.Contains).ToHashSet());

        var tasksToClean = new Queue<(long TaskId, long? KeptFullBackupTicks)>();
        foreach (var taskId in taskIds)
            tasksToClean.Enqueue((taskId, keptFullBackupTicksByTask.TryGetValue(taskId, out var fullBackupTicks) ? fullBackupTicks : null));

        return tasksToClean;
    }

    private static bool HasEntryOlderThan(ByteStringContext allocator, Table table, string databaseName, long taskId, long cutoffTicks)
    {
        using (BackupHistorySchema.GetTaskKeyPrefix(allocator, databaseName, taskId, out var taskPrefixSlice))
            return table.SeekOnePrimaryKeyPrefix(taskPrefixSlice, out var oldestEntry) && ReadCreatedAt(oldestEntry).Ticks < cutoffTicks;
    }

    internal static unsafe List<string> GetDatabaseNames(TransactionOperationContext context)
    {
        var table = OpenHistoryTable(context);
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

    public static BackupHistory GetBackupHistory(TransactionOperationContext context, IEnumerable<RawDatabaseRecord> databaseRecords, bool allDatabases, BackupHistoryQuery query)
    {
        if (CanReadOnlyThePage(context, query))
            return GetBackupHistoryPage(context, databaseRecords, allDatabases, query);

        var backupHistory = new BackupHistory();
        var table = OpenHistoryTable(context);

        foreach (var (databaseRecord, source) in GetHistorySources(databaseRecords, query.ShardNumber))
        {
            foreach (var task in GetTasks(context, table, databaseRecord, source, query.TaskId))
            {
                foreach (var reader in ReadEntries(context, table, source.DatabaseName, task, query))
                    TryAdd(backupHistory, reader, task, query);
            }
        }

        CompleteGroups(context, backupHistory.Groups);

        return backupHistory;
    }

    private static bool CanReadOnlyThePage(TransactionOperationContext context, BackupHistoryQuery query) =>
        query.FullBackupTicks.HasValue == false &&
        (query.SortBy != BackupHistorySortBy.Node || RachisConsensus.ReadPreviousNodeTag(context) == null);

    private static BackupHistory GetBackupHistoryPage(TransactionOperationContext context, IEnumerable<RawDatabaseRecord> databaseRecords, bool allDatabases, BackupHistoryQuery query)
    {
        var backupHistory = new BackupHistory();
        var table = OpenHistoryTable(context);
        var limit = (long)query.Start + query.PageSize;
        var fromTicks = query.From?.Ticks ?? 0;
        var toTicks = query.To?.Ticks ?? long.MaxValue;
        var sources = GetHistorySources(databaseRecords, query.ShardNumber).Select(source => new PageSource(source.DatabaseRecord, source.Source)).ToList();
        var descendingByDate = query.SortBy == BackupHistorySortBy.Node || query.Descending;
        var groupsStartedBeforeRange = new List<GroupStartedBeforeRangeRow>();

        if (query.SortNeedsFullBackups)
        {
            AddGroupsSortedByFullBackup(context, table, sources, query, limit, fromTicks, toTicks, groupsStartedBeforeRange, backupHistory);
        }
        else if (query.SortBy is BackupHistorySortBy.TaskName or BackupHistorySortBy.Duration)
        {
            var skipSeriesStartedBeforeRange = query.CanMatchSkipSeriesStartedBeforeFrom ? ReadSkipSeriesStartedBeforeRangeBySortValue(context, table, sources, query) : [];
            var sourcesWithRunsInRange = sources.Where(source => HasRunsCreatedInRange(context, table, source.Source.DatabaseName, fromTicks, toTicks));
            var runs = ReadBySortValue(context, table, sourcesWithRunsInRange, [BackupKind.Full, BackupKind.Incremental], skipSeriesStartedBeforeRange, query, fromTicks, toTicks)
                .Select(run => new RunRow(run.CreatedAtTicks, run.TaskId, run.Source, run.Reader.Value));

            AddRunsOfPage(runs, query, limit, backupHistory);
        }
        else if (query.SortBy == BackupHistorySortBy.Database)
        {
            var sourcesByDatabase = sources.GroupBy(source => source.DatabaseRecord.DatabaseName, StringComparer.OrdinalIgnoreCase);
            var pageIsFull = false;

            foreach (var sourcesOfDatabase in BackupHistory.OrderBy(sourcesByDatabase, database => database.Key, StringComparer.OrdinalIgnoreCase, query.Descending))
            {
                foreach (var source in sourcesOfDatabase)
                {
                    if (pageIsFull)
                        groupsStartedBeforeRange.AddRange(ReadGroupsStartedBeforeRange(context, table, source, query));
                    else
                        AddPageOfSource(context, table, source, query, descending: true, limit, fromTicks, toTicks, groupsStartedBeforeRange, backupHistory);
                }

                if (pageIsFull || backupHistory.Groups.Count + backupHistory.Runs.Count < limit)
                    continue;

                if (query.ShouldCountTotal == false)
                    break;

                pageIsFull = true;
            }
        }
        else if (allDatabases)
        {
            var sourcesByName = sources.ToDictionary(source => source.Source.DatabaseName, StringComparer.OrdinalIgnoreCase);

            if (query.GroupBy == BackupHistoryGroupBy.None)
            {
                var runsInRange = ReadRunsOfAllDatabases(context, table, sourcesByName, descendingByDate, fromTicks, toTicks);
                AddRunsOfPage(WithSkipSeriesStartedBeforeRange(context, table, sources, runsInRange, descendingByDate, query), query, limit, backupHistory);
            }
            else
            {
                AddGroupsOfPageWithGroupsStartedBeforeRange(context, table, sources, ReadGroupsOfAllDatabases(context, table, sourcesByName, descendingByDate, fromTicks, toTicks),
                    descendingByDate, query, limit, groupsStartedBeforeRange, backupHistory);
            }
        }
        else if (query.GroupBy == BackupHistoryGroupBy.None)
        {
            var runsOfDatabases = sources.Select(source => ReadRunsOfDatabase(context, table, source, descendingByDate, fromTicks, toTicks));
            var runsInRange = MergeByTicks(runsOfDatabases, run => run.CreatedAtTicks, descendingByDate);
            AddRunsOfPage(WithSkipSeriesStartedBeforeRange(context, table, sources, runsInRange, descendingByDate, query), query, limit, backupHistory);
        }
        else
        {
            var groupsOfDatabases = sources.Select(source => ReadGroupsOfDatabase(context, table, source, descendingByDate, fromTicks, toTicks));
            AddGroupsOfPageWithGroupsStartedBeforeRange(context, table, sources, MergeByTicks(groupsOfDatabases, group => group.FullBackupTicks, descendingByDate), descendingByDate,
                query, limit, groupsStartedBeforeRange, backupHistory);
        }

        if (query.ShouldCountTotal)
        {
            foreach (var source in sources)
                AddGroupsNotOnThePage(context, table, source, query, fromTicks, toTicks, backupHistory);

            AddGroupsStartedBeforeRangeNotOnThePage(context, table, groupsStartedBeforeRange, query, backupHistory);
        }

        CompleteGroups(context, backupHistory.Groups);

        return backupHistory;
    }

    private static void AddPageOfSource(TransactionOperationContext context, Table table, PageSource source, BackupHistoryQuery query, bool descending, long limit, long fromTicks,
        long toTicks, List<GroupStartedBeforeRangeRow> groupsStartedBeforeRange, BackupHistory backupHistory)
    {
        if (query.GroupBy == BackupHistoryGroupBy.None)
        {
            var runsInRange = ReadRunsOfDatabase(context, table, source, descending, fromTicks, toTicks);
            AddRunsOfPage(WithSkipSeriesStartedBeforeRange(context, table, [source], runsInRange, descending, query), query, limit, backupHistory);
            return;
        }

        AddGroupsOfPageWithGroupsStartedBeforeRange(context, table, [source], ReadGroupsOfDatabase(context, table, source, descending, fromTicks, toTicks), descending, query, limit,
            groupsStartedBeforeRange, backupHistory);
    }

    private static void AddGroupsNotOnThePage(TransactionOperationContext context, Table table, PageSource source, BackupHistoryQuery query, long fromTicks, long toTicks,
        BackupHistory backupHistory)
    {
        foreach (var group in ReadGroupsInRange(context, table, source, descending: false, fromTicks, toTicks))
        {
            if (TryGetTask(source, query, group.TaskId, out var task) == false || backupHistory.HasGroup(task, group.FullBackupTicks))
                continue;

            if (group.HasFullBackup || HasRunOfGroupUntilRangeEnd(context, table, source.Source.DatabaseName, group.TaskId, group.FullBackupTicks, query))
                backupHistory.AddGroupNotLoaded(task, group.FullBackupTicks);
        }
    }

    private static bool HasRunOfGroupUntilRangeEnd(TransactionOperationContext context, Table table, string databaseName, long taskId, long fullBackupTicks,
        BackupHistoryQuery query) =>
        ReadTaskEntries(context, table, databaseName, taskId, from: new DateTime(fullBackupTicks, DateTimeKind.Utc), query.To)
            .Any(reader => ReadFullBackupTicks(reader) == fullBackupTicks);

    private static void AddGroupsStartedBeforeRangeNotOnThePage(TransactionOperationContext context, Table table, List<GroupStartedBeforeRangeRow> groupsStartedBeforeRange,
        BackupHistoryQuery query, BackupHistory backupHistory)
    {
        foreach (var group in groupsStartedBeforeRange)
        {
            if (backupHistory.HasGroup(group.Task, group.FullBackupTicks))
                continue;

            if (group.ContainsFirstRunInRange)
                backupHistory.AddGroupNotLoaded(group.Task, group.FullBackupTicks);
            else
                TryAddGroup(context, table, group.Source.Source.DatabaseName, group.Task, group.FullBackupTicks, query, backupHistory);
        }
    }

    private static void AddGroupsSortedByFullBackup(TransactionOperationContext context, Table table, List<PageSource> sources, BackupHistoryQuery query, long limit, long fromTicks,
        long toTicks, List<GroupStartedBeforeRangeRow> groupsStartedBeforeRange, BackupHistory backupHistory)
    {
        var groupsInRange = new List<GroupInRangeRow>();
        foreach (var source in sources)
        {
            groupsStartedBeforeRange.AddRange(ReadGroupsStartedBeforeRange(context, table, source, query));
            groupsInRange.AddRange(ReadGroupsInRange(context, table, source, descending: false, fromTicks, toTicks));
        }

        var groupsWithoutFullBackup = groupsInRange
            .Where(group => group.HasFullBackup == false && TryGetTask(group.Source, query, group.TaskId, out _))
            .Select(group => new GroupRow(group.FullBackupTicks, group.TaskId, group.Source))
            .ToList();
        var fullBackupsStartedBeforeRange = new List<RunRow>();

        foreach (var group in groupsStartedBeforeRange)
        {
            if (TryReadFullBackup(context.Allocator, table, group.Source.Source.DatabaseName, group.Task.TaskId, group.FullBackupTicks, out var fullBackup))
                fullBackupsStartedBeforeRange.Add(new RunRow(group.FullBackupTicks, group.Task.TaskId, group.Source, fullBackup));
            else
                groupsWithoutFullBackup.Add(new GroupRow(group.FullBackupTicks, group.Task.TaskId, group.Source));
        }

        if (query.SortBy == BackupHistorySortBy.Node)
        {
            AddGroupsSortedByNode(context, table, groupsInRange, fullBackupsStartedBeforeRange, groupsWithoutFullBackup, query, limit, backupHistory);
            return;
        }

        var groupsNotReadFromTheSortIndex = BackupHistory.ThenByTask(
            GetFullBackupsSortValues(context, fullBackupsStartedBeforeRange, query)
                .Concat(GetGroupsWithoutFullBackupSortValues(context, table, groupsWithoutFullBackup, query))
                .OrderBy(row => (row.SortValue, row.CreatedAtTicks), GetSortValueOrder(query)),
            row => row.Source.DatabaseRecord.DatabaseName, row => row.TaskId, row => row.Source.Source.ShardNumber);
        var sourcesWithFullBackupInRange = groupsInRange.Where(group => group.HasFullBackup).Select(group => group.Source).Distinct();
        var groups = ReadBySortValue(context, table, sourcesWithFullBackupInRange, [BackupKind.Full], groupsNotReadFromTheSortIndex, query, fromTicks, toTicks)
            .Select(group => new GroupRow(group.CreatedAtTicks, group.TaskId, group.Source));

        AddGroupsOfPage(context, table, groups, query, limit, backupHistory);
    }

    private static void AddGroupsSortedByNode(TransactionOperationContext context, Table table, List<GroupInRangeRow> groupsInRange, List<RunRow> fullBackupsStartedBeforeRange,
        List<GroupRow> groupsWithoutFullBackup, BackupHistoryQuery query, long limit, BackupHistory backupHistory)
    {
        var groupsWithFullBackup = groupsInRange
            .Where(group => group.HasFullBackup)
            .OrderByDescending(group => group.FullBackupTicks)
            .Select(group => new GroupRow(group.FullBackupTicks, group.TaskId, group.Source))
            .Concat(OrderGroupsByFullBackupTicks(fullBackupsStartedBeforeRange.Select(fullBackup => new GroupRow(fullBackup.CreatedAtTicks, fullBackup.TaskId, fullBackup.Source)),
                descending: true));
        var groupsWithoutFullBackupInPageOrder = OrderGroupsByFullBackupTicks(groupsWithoutFullBackup, descending: true);

        AddGroupsOfPage(context, table,
            query.Descending ? groupsWithFullBackup.Concat(groupsWithoutFullBackupInPageOrder) : groupsWithoutFullBackupInPageOrder.Concat(groupsWithFullBackup),
            query, limit, backupHistory);
    }

    private static IEnumerable<SortedRunRow> ReadBySortValue(TransactionOperationContext context,
        Table table, IEnumerable<PageSource> sources, BackupKind[] backupKinds,
        IEnumerable<SortedRunRow> rowsNotReadFromTheSortIndex, BackupHistoryQuery query,
        long fromTicks, long toTicks)
    {
        var indexName = GetSortValueIndex(query).IndexName;
        var order = GetSortValueOrder(query);
        var readRows = query.GroupBy == BackupHistoryGroupBy.None;

        var rowsOfCursors = sources.SelectMany(source =>
            backupKinds.Select(backupKind => ReadSourceBySortValue(context, table, indexName, source, backupKind, query.Descending, fromTicks, toTicks, readRows)));

        rowsOfCursors = rowsOfCursors.Append(rowsNotReadFromTheSortIndex);

        var cursors = new List<IEnumerator<SortedRunRow>>();
        var cursorsByNextRow = new PriorityQueue<IEnumerator<SortedRunRow>, (byte[], long)>(order);

        try
        {
            foreach (var rows in rowsOfCursors)
            {
                var cursor = rows.GetEnumerator();
                cursors.Add(cursor);

                if (cursor.MoveNext())
                    cursorsByNextRow.Enqueue(cursor, (cursor.Current.SortValue, cursor.Current.CreatedAtTicks));
            }

            while (cursorsByNextRow.TryDequeue(out var cursor, out _))
            {
                yield return cursor.Current;

                if (cursor.MoveNext())
                    cursorsByNextRow.Enqueue(cursor, (cursor.Current.SortValue, cursor.Current.CreatedAtTicks));
            }
        }
        finally
        {
            foreach (var cursor in cursors)
                cursor.Dispose();
        }
    }

    private static (Slice IndexName, BackupHistorySchema.BackupHistoryColumns SortKeyColumn) GetSortValueIndex(BackupHistoryQuery query) =>
        query.SortBy == BackupHistorySortBy.TaskName
            ? (ByTaskNameSlice, BackupHistorySchema.BackupHistoryColumns.TaskNameKey)
            : (ByDurationSlice, BackupHistorySchema.BackupHistoryColumns.DurationKey);

    private static IComparer<(byte[] SortValue, long CreatedAtTicks)> GetSortValueOrder(BackupHistoryQuery query) =>
        Comparer<(byte[] SortValue, long CreatedAtTicks)>.Create((x, y) =>
        {
            var bySortValue = BackupHistory.SortValueComparer.Compare(x.SortValue, y.SortValue);
            if (bySortValue != 0)
                return query.Descending ? -bySortValue : bySortValue;

            return y.CreatedAtTicks.CompareTo(x.CreatedAtTicks);
        });

    private static IEnumerable<SortedRunRow> ReadSkipSeriesStartedBeforeRangeBySortValue(
        TransactionOperationContext context, Table table, List<PageSource> sources, BackupHistoryQuery query) =>
        sources
            .SelectMany(source => ReadSkipSeriesStartedBeforeRangeOfSourceBySortValue(context, table, source, GetSortValueIndex(query).SortKeyColumn, query))
            .OrderBy(series => (series.SortValue, series.CreatedAtTicks), GetSortValueOrder(query));

    private static IEnumerable<SortedRunRow> ReadSkipSeriesStartedBeforeRangeOfSourceBySortValue(TransactionOperationContext context, Table table, PageSource source,
        BackupHistorySchema.BackupHistoryColumns sortKeyColumn, BackupHistoryQuery query)
    {
        var backupKindPrefixSize = GetBackupKindPrefixSize(context, source, BackupKind.Incremental);

        foreach (var series in ReadSkipSeriesStartedBeforeRange(context, table, source, query))
            yield return new SortedRunRow(ReadSortValue(context, series.Reader, sortKeyColumn, backupKindPrefixSize), series.CreatedAtTicks, series.TaskId, series.Source, series.Reader);
    }

    private static IEnumerable<SortedRunRow> GetFullBackupsSortValues(TransactionOperationContext context, IEnumerable<RunRow> fullBackups, BackupHistoryQuery query)
    {
        var sortKeyColumn = GetSortValueIndex(query).SortKeyColumn;

        return fullBackups
            .GroupBy(fullBackup => fullBackup.Source)
            .SelectMany(fullBackupsOfSource =>
            {
                var backupKindPrefixSize = GetBackupKindPrefixSize(context, fullBackupsOfSource.Key, BackupKind.Full);
                return fullBackupsOfSource.Select(fullBackup => new SortedRunRow(ReadSortValue(context, fullBackup.Reader, sortKeyColumn, backupKindPrefixSize),
                    fullBackup.CreatedAtTicks, fullBackup.TaskId, fullBackup.Source, Reader: null));
            });
    }

    private static IEnumerable<SortedRunRow> GetGroupsWithoutFullBackupSortValues(TransactionOperationContext context, Table table, IEnumerable<GroupRow> groups,
        BackupHistoryQuery query)
    {
        if (query.SortBy == BackupHistorySortBy.Duration)
        {
            foreach (var group in groups)
                yield return new SortedRunRow(SortValue: [], group.FullBackupTicks, group.TaskId, group.Source, Reader: null);

            yield break;
        }

        var sortKeyColumn = GetSortValueIndex(query).SortKeyColumn;

        foreach (var groupsOfSource in groups.GroupBy(group => group.Source))
        {
            var backupKindPrefixSize = GetBackupKindPrefixSize(context, groupsOfSource.Key, BackupKind.Incremental);

            foreach (var group in groupsOfSource)
            {
                foreach (var reader in ReadGroupEntries(context, table, group.Source.Source.DatabaseName, group.TaskId, group.FullBackupTicks))
                {
                    if (TryGetMatchingEntry(reader, query, out _) == false)
                        continue;

                    yield return new SortedRunRow(ReadSortValue(context, reader, sortKeyColumn, backupKindPrefixSize), group.FullBackupTicks, group.TaskId, group.Source, Reader: null);
                    break;
                }
            }
        }
    }

    private static int GetBackupKindPrefixSize(TransactionOperationContext context, PageSource source, BackupKind backupKind)
    {
        using (BackupHistorySchema.GetSortValuePrefix(context.Allocator, source.Source.DatabaseName, backupKind, [], out var backupKindPrefixSlice))
            return backupKindPrefixSlice.Size;
    }

    private static unsafe byte[] ReadSortValue(TransactionOperationContext context, TableValueReader reader, BackupHistorySchema.BackupHistoryColumns sortKeyColumn,
        int backupKindPrefixSize)
    {
        var sortKey = reader.Read((int)sortKeyColumn, out var sortKeySize);

        using (Slice.External(context.Allocator, sortKey, sortKeySize, out var sortKeySlice))
            return BackupHistorySchema.ReadSortValue(sortKeySlice, backupKindPrefixSize);
    }

    private static IEnumerable<SortedRunRow> ReadSourceBySortValue(
        TransactionOperationContext context, Table table, Slice indexName, PageSource source, BackupKind backupKind, bool descending, long fromTicks, long toTicks,
        bool readRows)
    {
        var index = BackupHistoryTableSchema.Indexes[indexName];
        var databaseName = source.Source.DatabaseName;

        using (BackupHistorySchema.GetSortValuePrefix(context.Allocator, databaseName, backupKind, [], out var backupKindPrefixSlice))
        {
            var sortValue = descending
                ? FindPreviousSortValue(context, table, index, databaseName, backupKind, backupKindPrefixSlice, before: [byte.MaxValue])
                : FindNextSortValue(table, index, backupKindPrefixSlice, backupKindPrefixSlice);

            while (sortValue != null)
            {
                using (BackupHistorySchema.GetSortValuePrefix(context.Allocator, databaseName, backupKind, sortValue, out var sortValuePrefixSlice))
                using (BackupHistorySchema.GetLastKeyOfSortValue(context.Allocator, databaseName, backupKind, sortValue, toTicks, out var lastSlice))
                {
                    var runs = readRows
                        ? table.SeekBackwardFrom(index, sortValuePrefixSlice, lastSlice, skip: 0).Select(result => (result.Key, Reader: (TableValueReader?)result.Result.Reader))
                        : SeekKeys(table, index, sortValuePrefixSlice, lastSlice, descending: true).Select(key => (Key: key, Reader: (TableValueReader?)null));

                    foreach (var (key, reader) in runs)
                    {
                        var createdAtTicks = BackupHistorySchema.ReadValue(key, positionFromEnd: 1);
                        if (createdAtTicks < fromTicks)
                            break;

                        yield return new SortedRunRow(sortValue, createdAtTicks, BackupHistorySchema.ReadValue(key, positionFromEnd: 0), source, reader);
                    }
                }

                if (descending)
                {
                    sortValue = FindPreviousSortValue(context, table, index, databaseName, backupKind, backupKindPrefixSlice, before: sortValue);
                    continue;
                }

                using (BackupHistorySchema.GetLastKeyOfSortValue(context.Allocator, databaseName, backupKind, sortValue, long.MaxValue, out var afterSortValueSlice))
                    sortValue = FindNextSortValue(table, index, backupKindPrefixSlice, afterSortValueSlice);
            }
        }
    }

    private static byte[] FindNextSortValue(Table table, TableSchema.IndexDef index, Slice backupKindPrefixSlice, Slice startSlice)
    {
        foreach (var key in SeekKeys(table, index, backupKindPrefixSlice, startSlice, descending: false))
            return BackupHistorySchema.ReadSortValue(key, backupKindPrefixSlice.Size);

        return null;
    }

    private static byte[] FindPreviousSortValue(TransactionOperationContext context, Table table, TableSchema.IndexDef index, string databaseName, BackupKind backupKind,
        Slice backupKindPrefixSlice, byte[] before)
    {
        using (BackupHistorySchema.GetSortValuePrefix(context.Allocator, databaseName, backupKind, before, out var lastSlice))
        {
            foreach (var key in SeekKeys(table, index, backupKindPrefixSlice, lastSlice, descending: true))
                return BackupHistorySchema.ReadSortValue(key, backupKindPrefixSlice.Size);
        }

        return null;
    }

    private static IEnumerable<T> MergeByTicks<T>(IEnumerable<IEnumerable<T>> sequences, Func<T, long> getTicks, bool descending)
    {
        var comparer = Comparer<T>.Create((x, y) => descending ? getTicks(y).CompareTo(getTicks(x)) : getTicks(x).CompareTo(getTicks(y)));

        using (var merged = new MergedEnumerator<T>(comparer))
        {
            foreach (var sequence in sequences)
                merged.AddEnumerator(sequence.GetEnumerator());

            while (merged.MoveNext())
                yield return merged.Current;
        }
    }

    private static IEnumerable<RunRow> ReadRunsOfDatabase(TransactionOperationContext context, Table table, PageSource source, bool descending, long fromTicks, long toTicks)
    {
        foreach (var result in SeekRunsByTicks(context.Allocator, table, source.Source.DatabaseName, descending, fromTicks, toTicks))
        {
            var createdAtTicks = BackupHistorySchema.ReadValue(result.Key, positionFromEnd: 1);
            if (IsBeyondRange(createdAtTicks, descending, fromTicks, toTicks))
                yield break;

            yield return new RunRow(createdAtTicks, BackupHistorySchema.ReadValue(result.Key, positionFromEnd: 0), source, result.Result.Reader);
        }
    }

    private static IEnumerable<RunRow> ReadRunsOfAllDatabases(TransactionOperationContext context, Table table,
        Dictionary<string, PageSource> sourcesByName, bool descending, long fromTicks, long toTicks)
    {
        foreach (var result in SeekRunsByTicksInAllDatabases(context, table, descending, fromTicks, toTicks))
        {
            var createdAtTicks = BackupHistorySchema.ReadLeadingValue(result.Key);
            if (IsBeyondRange(createdAtTicks, descending, fromTicks, toTicks))
                yield break;

            yield return new RunRow(createdAtTicks, BackupHistorySchema.ReadValue(result.Key, positionFromEnd: 0),
                sourcesByName.GetValueOrDefault(BackupHistorySchema.ReadDatabaseNameAfterLeadingValue(result.Key)), result.Result.Reader);
        }
    }

    private static IEnumerable<GroupRow> ReadGroupsOfDatabase(TransactionOperationContext context, Table table, PageSource source,
        bool descending, long fromTicks, long toTicks) =>
        ReadGroupsInRange(context, table, source, descending, fromTicks, toTicks).Select(group => new GroupRow(group.FullBackupTicks, group.TaskId, group.Source));

    private static IEnumerable<GroupRow> ReadGroupsOfAllDatabases(TransactionOperationContext context, Table table,
        Dictionary<string, PageSource> sourcesByName, bool descending, long fromTicks, long toTicks)
    {
        GroupRow? lastGroup = null;

        foreach (var key in SeekGroupKeysByTicksInAllDatabases(context, table, descending, fromTicks, toTicks))
        {
            var fullBackupTicks = BackupHistorySchema.ReadLeadingValue(key);
            if (IsBeyondRange(fullBackupTicks, descending, fromTicks, toTicks))
                yield break;

            var group = new GroupRow(fullBackupTicks, BackupHistorySchema.ReadValue(key, positionFromEnd: 1),
                sourcesByName.GetValueOrDefault(BackupHistorySchema.ReadDatabaseNameAfterLeadingValue(key)));
            if (group == lastGroup)
                continue;

            lastGroup = group;

            yield return group;
        }
    }

    private static IEnumerable<GroupInRangeRow> ReadGroupsInRange(TransactionOperationContext context, Table table, PageSource source, bool descending, long fromTicks,
        long toTicks)
    {
        GroupInRangeRow? group = null;

        foreach (var key in SeekKeysByTicks(context.Allocator, table, ByGroupSlice, source.Source.DatabaseName, descending, fromTicks, toTicks))
        {
            var fullBackupTicks = BackupHistorySchema.ReadValue(key, positionFromEnd: 2);
            if (IsBeyondRange(fullBackupTicks, descending, fromTicks, toTicks))
                break;

            var taskId = BackupHistorySchema.ReadValue(key, positionFromEnd: 1);
            var isFullBackup = (BackupKind)BackupHistorySchema.ReadValue(key, positionFromEnd: 0) == BackupKind.Full;

            if (group != null && group.Value.FullBackupTicks == fullBackupTicks && group.Value.TaskId == taskId)
            {
                group = group.Value with { HasFullBackup = group.Value.HasFullBackup || isFullBackup };
                continue;
            }

            if (group != null)
                yield return group.Value;

            group = new GroupInRangeRow(fullBackupTicks, taskId, source, isFullBackup);
        }

        if (group != null)
            yield return group.Value;
    }

    private static bool HasRunsCreatedInRange(TransactionOperationContext context, Table table, string databaseName, long fromTicks, long toTicks)
    {
        foreach (var key in SeekKeysByTicks(context.Allocator, table, ByTimeSlice, databaseName, descending: false, fromTicks, toTicks))
            return IsBeyondRange(BackupHistorySchema.ReadValue(key, positionFromEnd: 1), descending: false, fromTicks, toTicks) == false;

        return false;
    }

    private static IEnumerable<Slice> SeekKeysByTicks(ByteStringContext allocator, Table table, Slice indexName, string databaseName, bool descending, long fromTicks,
        long toTicks)
    {
        var index = BackupHistoryTableSchema.Indexes[indexName];

        using (BackupHistorySchema.GetDatabaseKeyPrefix(allocator, databaseName, out var databasePrefixSlice))
        using (BackupHistorySchema.GetTicksSeekKey(allocator, databaseName, descending, fromTicks, toTicks, out var seekSlice))
        {
            foreach (var key in SeekKeys(table, index, databasePrefixSlice, seekSlice, descending))
                yield return key;
        }
    }

    private static IEnumerable<Slice> SeekGroupKeysByTicksInAllDatabases(TransactionOperationContext context, Table table, bool descending, long fromTicks,
        long toTicks)
    {
        var index = BackupHistoryTableSchema.Indexes[ByGroupInAllDatabasesSlice];

        using (BackupHistorySchema.GetBackupsPrefix(context.Allocator, out var backupsPrefixSlice))
        using (BackupHistorySchema.GetAllDatabasesTicksSeekKey(context.Allocator, descending, fromTicks, toTicks, out var seekSlice))
        {
            foreach (var key in SeekKeys(table, index, backupsPrefixSlice, seekSlice, descending))
                yield return key;
        }
    }

    private static IEnumerable<Slice> SeekKeys(Table table, TableSchema.IndexDef index, Slice prefixSlice, Slice seekSlice, bool descending)
    {
        using (var it = table.GetTree(index).Iterate(prefetch: false))
        {
            if (descending)
            {
                if (it.SeekBackward(seekSlice) == false)
                    yield break;

                it.SetRequiredPrefix(prefixSlice);
                if (SliceComparer.StartWith(it.CurrentKey, it.RequiredPrefix) == false && it.MovePrev() == false)
                    yield break;
            }
            else
            {
                it.SetRequiredPrefix(prefixSlice);
                if (it.Seek(seekSlice) == false)
                    yield break;
            }

            do
            {
                yield return it.CurrentKey;
            } while (descending ? it.MovePrev() : it.MoveNext());
        }
    }

    private static void AddRunsOfPage(IEnumerable<RunRow> runs, BackupHistoryQuery query, long limit, BackupHistory backupHistory)
    {
        var addedRuns = 0L;
        var lastAddedTicks = 0L;

        foreach (var (createdAtTicks, taskId, source, reader) in runs)
        {
            if (addedRuns >= limit && createdAtTicks != lastAddedTicks)
                break;

            if (source == null || TryGetTask(source, query, taskId, out var task) == false)
                continue;

            if (TryAdd(backupHistory, reader, task, query) == false)
                continue;

            addedRuns++;
            lastAddedTicks = createdAtTicks;
        }
    }

    private static void AddGroupsOfPage(TransactionOperationContext context, Table table, IEnumerable<GroupRow> groups,
        BackupHistoryQuery query, long limit, BackupHistory backupHistory)
    {
        var addedGroups = 0L;
        var lastAddedTicks = 0L;

        foreach (var group in groups)
        {
            if (addedGroups >= limit && (group.FullBackupTicks != lastAddedTicks || StartedBeforeRange(group.FullBackupTicks, query)))
                break;

            if (group.Source == null || TryGetTask(group.Source, query, group.TaskId, out var task) == false)
                continue;

            if (TryAddGroup(context, table, group.Source.Source.DatabaseName, task, group.FullBackupTicks, query, backupHistory) == false)
                continue;

            addedGroups++;
            lastAddedTicks = group.FullBackupTicks;
        }
    }

    private static void AddGroupsOfPageWithGroupsStartedBeforeRange(TransactionOperationContext context, Table table, IEnumerable<PageSource> sources,
        IEnumerable<GroupRow> groupsInRange, bool descending, BackupHistoryQuery query, long limit,
        List<GroupStartedBeforeRangeRow> groupsStartedBeforeRange, BackupHistory backupHistory)
    {
        var groupsOfSourcesStartedBeforeRange = sources.SelectMany(source => ReadGroupsStartedBeforeRange(context, table, source, query)).ToList();
        groupsStartedBeforeRange.AddRange(groupsOfSourcesStartedBeforeRange);

        var groupsStartedBeforeRangeInPageOrder =
            OrderGroupsByFullBackupTicks(groupsOfSourcesStartedBeforeRange.Select(group => new GroupRow(group.FullBackupTicks, group.Task.TaskId, group.Source)), descending);

        AddGroupsOfPage(context, table, descending ? groupsInRange.Concat(groupsStartedBeforeRangeInPageOrder) : groupsStartedBeforeRangeInPageOrder.Concat(groupsInRange),
            query, limit, backupHistory);
    }

    private static IEnumerable<GroupRow> OrderGroupsByFullBackupTicks(IEnumerable<GroupRow> groups, bool descending) =>
        BackupHistory.ThenByTask(BackupHistory.OrderBy(groups, group => group.FullBackupTicks, Comparer<long>.Default, descending),
            group => group.Source.DatabaseRecord.DatabaseName, group => group.TaskId, group => group.Source.Source.ShardNumber);

    private static IEnumerable<GroupStartedBeforeRangeRow> ReadGroupsStartedBeforeRange(TransactionOperationContext context, Table table, PageSource source, BackupHistoryQuery query)
    {
        if (query.From.HasValue == false)
            yield break;

        foreach (var taskId in GetTaskIds(context.Allocator, table, source.Source.DatabaseName))
        {
            if (TryGetTask(source, query, taskId, out var task) == false)
                continue;

            var firstEntryInRange = ReadTaskEntriesOverlappingRange(context, table, source.Source.DatabaseName, taskId, query).Select(GetBackupEntry).FirstOrDefault();
            if (firstEntryInRange == null)
                continue;

            var groupOfFirstEntryTicks = firstEntryInRange.GetFullBackupTicks();
            var fullBackupTicks = Math.Min(groupOfFirstEntryTicks, firstEntryInRange.LastFullBackup?.Ticks ?? long.MaxValue);
            if (StartedBeforeRange(fullBackupTicks, query) == false)
                continue;

            yield return new GroupStartedBeforeRangeRow(fullBackupTicks, task, source, ContainsFirstRunInRange: fullBackupTicks == groupOfFirstEntryTicks);
        }
    }

    private static bool TryAddGroup(TransactionOperationContext context, Table table, string databaseName, BackupHistoryTask task, long fullBackupTicks, BackupHistoryQuery query,
        BackupHistory backupHistory)
    {
        var added = false;
        foreach (var reader in ReadGroupEntries(context, table, databaseName, task.TaskId, fullBackupTicks))
            added |= TryAdd(backupHistory, reader, task, query);

        return added;
    }

    private static bool IsBeyondRange(long ticks, bool descending, long fromTicks, long toTicks) =>
        descending ? ticks < fromTicks : ticks > toTicks;

    private static bool StartedBeforeRange(long fullBackupTicks, BackupHistoryQuery query) =>
        fullBackupTicks < query.From?.Ticks;

    private static IEnumerable<Table.SeekResult> SeekRunsByTicks(ByteStringContext allocator, Table table, string databaseName, bool descending,
        long fromTicks, long toTicks)
    {
        var index = BackupHistoryTableSchema.Indexes[ByTimeSlice];

        using (BackupHistorySchema.GetDatabaseKeyPrefix(allocator, databaseName, out var databasePrefixSlice))
        using (BackupHistorySchema.GetTicksSeekKey(allocator, databaseName, descending, fromTicks, toTicks, out var seekSlice))
        {
            var results = descending
                ? table.SeekBackwardFrom(index, databasePrefixSlice, seekSlice, skip: 0)
                : table.SeekForwardFromPrefix(index, seekSlice, databasePrefixSlice, skip: 0);

            foreach (var result in results)
                yield return result;
        }
    }

    private static IEnumerable<Table.SeekResult> SeekRunsByTicksInAllDatabases(TransactionOperationContext context, Table table, bool descending, long fromTicks,
        long toTicks)
    {
        var index = BackupHistoryTableSchema.Indexes[ByTimeInAllDatabasesSlice];

        using (BackupHistorySchema.GetBackupsPrefix(context.Allocator, out var backupsPrefixSlice))
        using (BackupHistorySchema.GetAllDatabasesTicksSeekKey(context.Allocator, descending, fromTicks, toTicks, out var seekSlice))
        {
            var results = descending
                ? table.SeekBackwardFrom(index, backupsPrefixSlice, seekSlice, skip: 0)
                : table.SeekForwardFromPrefix(index, seekSlice, backupsPrefixSlice, skip: 0);

            foreach (var result in results)
                yield return result;
        }
    }

    private static bool TryGetTask(PageSource source, BackupHistoryQuery query, long taskId, out BackupHistoryTask task)
    {
        if (source.Tasks.TryGetValue(taskId, out var requestedTask) == false)
        {
            if (query.MatchesTask(taskId, source.Source.ShardNumber))
                requestedTask = CreateTask(source.DatabaseRecord, source.Source, taskId);

            source.Tasks.Add(taskId, requestedTask);
        }

        task = requestedTask.GetValueOrDefault();
        return requestedTask.HasValue;
    }

    private sealed class PageSource(RawDatabaseRecord databaseRecord, HistorySource source)
    {
        public RawDatabaseRecord DatabaseRecord { get; } = databaseRecord;
        public HistorySource Source { get; } = source;
        public Dictionary<long, BackupHistoryTask?> Tasks { get; } = [];
    }

    private readonly record struct RunRow(long CreatedAtTicks, long TaskId, PageSource Source, TableValueReader Reader);

    private readonly record struct SortedRunRow(byte[] SortValue, long CreatedAtTicks, long TaskId, PageSource Source, TableValueReader? Reader);

    private readonly record struct GroupRow(long FullBackupTicks, long TaskId, PageSource Source);

    private readonly record struct GroupInRangeRow(long FullBackupTicks, long TaskId, PageSource Source, bool HasFullBackup);

    private readonly record struct GroupStartedBeforeRangeRow(long FullBackupTicks, BackupHistoryTask Task, PageSource Source, bool ContainsFirstRunInRange);

    private static bool TryAdd(BackupHistory backupHistory, TableValueReader reader, BackupHistoryTask task, BackupHistoryQuery query)
    {
        if (TryGetMatchingEntry(reader, query, out var entry) == false)
            return false;

        if (query.GroupBy == BackupHistoryGroupBy.None)
            backupHistory.Runs.Add(new BackupHistoryRun(entry, task));
        else
            backupHistory.Add(entry, task);

        return true;
    }

    private static bool TryGetMatchingEntry(TableValueReader reader, BackupHistoryQuery query, out BackupHistoryEntry entry)
    {
        entry = null;

        var runType = BackupHistoryEntry.GetRunType((BackupKind)reader.ReadLong((int)BackupHistorySchema.BackupHistoryColumns.BackupKind),
            (BackupType)reader.ReadLong((int)BackupHistorySchema.BackupHistoryColumns.BackupType));

        if (query.IsInTimeRange(ReadCreatedAt(reader), ReadLastSkippedAt(reader)) == false || query.MatchesValues(ReadTrigger(reader), runType, ReadStatus(reader)) == false)
            return false;

        entry = GetBackupEntry(reader);
        if (query.Matches(entry))
            return true;

        entry = null;
        return false;
    }

    private static IEnumerable<TableValueReader> ReadEntries(TransactionOperationContext context, Table table, string databaseName, BackupHistoryTask task, BackupHistoryQuery query)
    {
        if (query.FullBackupTicks.HasValue)
            return ReadGroupEntries(context, table, databaseName, task.TaskId, FindFullBackupTicks(context, table, databaseName, task.TaskId, query.FullBackupTicks.Value));

        return ReadTaskEntriesOverlappingRange(context, table, databaseName, task.TaskId, query);
    }

    internal static BackupHistoryTimeline GetBackupHistoryTimeline(TransactionOperationContext context, IEnumerable<RawDatabaseRecord> databaseRecords,
        Func<string, bool> isRequestedDatabase, string currentNodeTag, BackupHistoryQuery query, BackupTimelineBuckets buckets)
    {
        var timeline = new BackupHistoryTimeline();
        var table = OpenHistoryTable(context);
        var tasksReadOnlyForOverlaps = new List<(HistorySource Source, BackupHistoryTask Task)>();

        foreach (var (databaseRecord, source) in GetHistorySources(databaseRecords, shardNumber: null))
        {
            foreach (var task in GetTasks(context, table, databaseRecord, source, taskId: null))
            {
                if (isRequestedDatabase(task.DatabaseName) == false || query.MatchesTask(task.TaskId, task.ShardNumber) == false)
                {
                    tasksReadOnlyForOverlaps.Add((source, task));
                    continue;
                }

                if (TryReadLastEntry(context.Allocator, table, source.DatabaseName, task.TaskId, out var lastRunReader) == false)
                    continue;

                var lastRun = GetBackupEntry(lastRunReader);
                var configuration = FindPeriodicBackup(databaseRecord, task.TaskId);
                var backupType = configuration?.BackupType ?? lastRun.BackupType;

                var entriesOverlappingRange = ReadTaskEntries(context, table, source.DatabaseName, task.TaskId, buckets.From, buckets.To).Select(GetBackupEntry);

                foreach (var runBeforeRange in ReadRunsBefore(context, table, source.DatabaseName, task, buckets.From).Select(GetBackupEntry))
                {
                    if (runBeforeRange.LastSkippedAt >= buckets.From)
                    {
                        entriesOverlappingRange = entriesOverlappingRange.Prepend(runBeforeRange);
                        continue;
                    }

                    timeline.AddRun(runBeforeRange, task, query.Matches(runBeforeRange), buckets);
                }

                foreach (var entry in entriesOverlappingRange)
                {
                    if (query.MatchesTaskName(entry.TaskName))
                        timeline.Counts.Add(entry, query);

                    var isMatching = query.Matches(entry);
                    if (isMatching)
                        timeline.AddCell(entry, task, backupType, buckets);

                    timeline.AddRun(entry, task, isMatching, buckets);
                }

                AddRowIfMatching(timeline, query, lastRun.NodeTag, task, configuration?.Name ?? lastRun.TaskName, backupType);
            }

            if (isRequestedDatabase(databaseRecord.DatabaseName))
                AddRowsOfTasksAssignedToNode(context, timeline, databaseRecord, source, currentNodeTag, query);
        }

        timeline.CollectMatchingSpans();

        foreach (var (source, task) in tasksReadOnlyForOverlaps)
        {
            var runs = ReadRunsBefore(context, table, source.DatabaseName, task, buckets.From)
                .Concat(ReadTaskEntries(context, table, source.DatabaseName, task.TaskId, buckets.From, buckets.To));

            foreach (var reader in runs)
            {
                if (timeline.MayOverlapMatchingRun(ReadCreatedAt(reader).Ticks, ReadDurationInMs(reader)))
                    timeline.AddRunIfOverlapsMatchingRun(GetBackupEntry(reader), task, buckets);
            }
        }

        timeline.AddOverlaps(buckets);

        return timeline;
    }

    private static void AddRowsOfTasksAssignedToNode(TransactionOperationContext context, BackupHistoryTimeline timeline, RawDatabaseRecord databaseRecord, HistorySource source,
        string nodeTag, BackupHistoryQuery query)
    {
        foreach (var configuration in databaseRecord.PeriodicBackups)
        {
            if (query.MatchesTask(configuration.TaskId, source.ShardNumber) == false ||
                BackupDisabledPolicy.IsDisabled(configuration, out _, out _) ||
                BackupUtils.GetResponsibleNodeTag(context, source.DatabaseName, configuration.TaskId) != nodeTag)
                continue;

            AddRowIfMatching(timeline, query, nodeTag, CreateTask(databaseRecord, source, configuration.TaskId), configuration.Name, configuration.BackupType);
        }
    }

    private static void AddRowIfMatching(BackupHistoryTimeline timeline, BackupHistoryQuery query, string nodeTag, BackupHistoryTask task, string taskName,
        BackupType? backupType)
    {
        if (query.MatchesNode(nodeTag) && query.MatchesTaskName(taskName))
            timeline.AddRowIfMissing(nodeTag, task, taskName, backupType);
    }

    private static Table OpenHistoryTable(TransactionOperationContext context) =>
        context.Transaction.InnerTransaction.OpenTable(BackupHistoryTableSchema, BackupHistorySchema.TableName);

    private static IEnumerable<BackupHistoryTask> GetTasks(TransactionOperationContext context, Table table, RawDatabaseRecord databaseRecord, HistorySource source,
        long? taskId)
    {
        var taskIds = taskId.HasValue
            ? [taskId.Value]
            : GetTaskIds(context.Allocator, table, source.DatabaseName);

        return taskIds.Select(taskId => CreateTask(databaseRecord, source, taskId));
    }

    private static BackupHistoryTask CreateTask(RawDatabaseRecord databaseRecord, HistorySource source, long taskId) =>
        BackupHistoryTask.Create(databaseRecord.DatabaseName, taskId, source.ShardNumber, FindPeriodicBackup(databaseRecord, taskId));

    private static PeriodicBackupConfiguration FindPeriodicBackup(RawDatabaseRecord databaseRecord, long taskId) =>
        databaseRecord.PeriodicBackups.FirstOrDefault(configuration => configuration.TaskId == taskId);

    private static void CompleteGroups(TransactionOperationContext context, IEnumerable<BackupGroup> groups)
    {
        var table = OpenHistoryTable(context);

        foreach (var group in groups)
            CompleteGroup(context, table, group);
    }

    private static void CompleteGroup(TransactionOperationContext context, Table table, BackupGroup group)
    {
        if (group.FullBackupInHistory)
            return;

        var fullBackup = ReadFullBackup(context, table, group.DatabaseName, group.TaskId, group.ShardNumber, group.FullBackup.CreatedAt.Ticks);
        if (fullBackup != null)
            group.SetFullBackup(fullBackup);
    }

    private static BackupHistoryEntry ReadFullBackup(TransactionOperationContext context, Table table, string databaseName, long taskId, int? shardNumber, long fullBackupTicks)
    {
        var sourceDatabaseName = shardNumber.HasValue ? ShardHelper.ToShardName(databaseName, shardNumber.Value) : databaseName;

        return TryReadFullBackup(context.Allocator, table, sourceDatabaseName, taskId, fullBackupTicks, out var fullBackup) ? GetBackupEntry(fullBackup) : null;
    }

    private static bool TryReadFullBackup(ByteStringContext allocator, Table table, string databaseName, long taskId, long fullBackupTicks, out TableValueReader fullBackup)
    {
        using (BackupHistorySchema.GetGroupKey(allocator, databaseName, fullBackupTicks, taskId, BackupKind.Full, out var fullBackupKeySlice))
        {
            var result = table.SeekOneForwardFromPrefix(BackupHistoryTableSchema.Indexes[ByGroupSlice], fullBackupKeySlice);
            fullBackup = result?.Reader ?? default;
            return result != null;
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

    private static IEnumerable<TableValueReader> ReadTaskEntries(TransactionOperationContext context, Table table, string databaseName, long taskId, DateTime? from, DateTime? to)
    {
        var startAfterTicks = Math.Max((from?.Ticks ?? 0) - 1, 0);

        using (BackupHistorySchema.GetTaskKeyPrefix(context.Allocator, databaseName, taskId, out var taskPrefixSlice))
        using (BackupHistorySchema.GetPrimaryKey(context.Allocator, databaseName, taskId, startAfterTicks, out var startAfterSlice))
        {
            foreach (var (key, result) in table.SeekByPrimaryKeyPrefix(taskPrefixSlice, startAfterSlice, skip: 0))
            {
                if (to.HasValue && BackupHistorySchema.ReadValue(key, positionFromEnd: 0) > to.Value.Ticks)
                    yield break;

                yield return result.Reader;
            }
        }
    }

    private static bool TryReadLastEntry(ByteStringContext allocator, Table table, string databaseName, long taskId, out TableValueReader reader) =>
        TryReadLastEntryBefore(allocator, table, databaseName, taskId, long.MaxValue, out reader);

    private static bool TryReadLastEntryBefore(ByteStringContext allocator, Table table, string databaseName, long taskId, long beforeTicks, out TableValueReader reader)
    {
        reader = default;
        if (beforeTicks == 0)
            return false;

        using (BackupHistorySchema.GetTaskKeyPrefix(allocator, databaseName, taskId, out var taskPrefixSlice))
        using (BackupHistorySchema.GetPrimaryKey(allocator, databaseName, taskId, beforeTicks - 1, out var lastSlice))
            return table.SeekOneBackwardByPrimaryKeyPrefix(taskPrefixSlice, lastSlice, out reader);
    }

    private static IEnumerable<TableValueReader> ReadTaskEntriesOverlappingRange(TransactionOperationContext context, Table table, string databaseName, long taskId,
        BackupHistoryQuery query)
    {
        var entriesInRange = ReadTaskEntries(context, table, databaseName, taskId, query.From, query.To);

        return query.CanMatchSkipSeriesStartedBeforeFrom && TryReadSkipSeriesStartedBeforeRange(context.Allocator, table, databaseName, taskId, query.From.Value.Ticks, out var series)
            ? entriesInRange.Prepend(series)
            : entriesInRange;
    }

    private static bool TryReadSkipSeriesStartedBeforeRange(ByteStringContext allocator, Table table, string databaseName, long taskId, long fromTicks, out TableValueReader series) =>
        TryReadLastEntryBefore(allocator, table, databaseName, taskId, fromTicks, out series) &&
        HasSkippedRunSince(series, fromTicks);

    private static IEnumerable<RunRow> ReadSkipSeriesStartedBeforeRange(TransactionOperationContext context, Table table, PageSource source, BackupHistoryQuery query)
    {
        var taskIds = query.TaskId.HasValue
            ? [query.TaskId.Value]
            : GetTaskIds(context.Allocator, table, source.Source.DatabaseName);

        foreach (var taskId in taskIds)
        {
            if (TryReadSkipSeriesStartedBeforeRange(context.Allocator, table, source.Source.DatabaseName, taskId, query.From.Value.Ticks, out var series))
                yield return new RunRow(ReadCreatedAt(series).Ticks, taskId, source, series);
        }
    }

    private static IEnumerable<RunRow> WithSkipSeriesStartedBeforeRange(TransactionOperationContext context, Table table, IEnumerable<PageSource> sources,
        IEnumerable<RunRow> runsInRange, bool descending, BackupHistoryQuery query)
    {
        if (query.CanMatchSkipSeriesStartedBeforeFrom == false)
            return runsInRange;

        var seriesStartedBeforeRange = BackupHistory.OrderBy(sources.SelectMany(source => ReadSkipSeriesStartedBeforeRange(context, table, source, query)),
            series => series.CreatedAtTicks, Comparer<long>.Default, descending);

        return descending ? runsInRange.Concat(seriesStartedBeforeRange) : seriesStartedBeforeRange.Concat(runsInRange);
    }

    private static IEnumerable<TableValueReader> ReadRunsBefore(TransactionOperationContext context, Table table, string databaseName, BackupHistoryTask task, DateTime before)
    {
        if (task.IsOneTimeBackup)
            return ReadTaskEntries(context, table, databaseName, task.TaskId, from: null, to: before.AddTicks(-1));

        return TryReadLastEntryBefore(context.Allocator, table, databaseName, task.TaskId, before.Ticks, out var lastRun) ? [lastRun] : [];
    }

    private static IEnumerable<TableValueReader> ReadGroupEntries(TransactionOperationContext context, Table table, string databaseName, long taskId, long fullBackupTicks)
    {
        using (BackupHistorySchema.GetGroupKeyPrefix(context.Allocator, databaseName, fullBackupTicks, taskId, out var groupPrefixSlice))
        {
            foreach (var result in table.SeekForwardFromPrefix(BackupHistoryTableSchema.Indexes[ByGroupSlice], groupPrefixSlice, groupPrefixSlice, skip: 0))
                yield return result.Result.Reader;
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

    internal static void CollectExpiredEntries(TransactionOperationContext context, string databaseName, long taskId, DateTime cutoffTime, long? keptFullBackupTicks,
        int maxEntriesToDelete, List<ExpiredBackupHistoryEntry> expiredEntries)
    {
        var table = OpenHistoryTable(context);

        using (BackupHistorySchema.GetTaskKeyPrefix(context.Allocator, databaseName, taskId, out var taskPrefixSlice))
        {
            foreach (var (key, value) in table.SeekByPrimaryKeyPrefix(taskPrefixSlice, Slices.Empty, skip: 0))
            {
                var createdAtTicks = BackupHistorySchema.ReadValue(key, positionFromEnd: 0);
                if (createdAtTicks >= cutoffTime.Ticks)
                    return;

                if (createdAtTicks == keptFullBackupTicks || HasSkippedRunSince(value.Reader, cutoffTime.Ticks))
                    continue;

                expiredEntries.Add(new ExpiredBackupHistoryEntry(databaseName, taskId, createdAtTicks, cutoffTime));
                if (expiredEntries.Count == maxEntriesToDelete)
                    return;
            }
        }
    }

    private static bool HasSkippedRunSince(TableValueReader reader, long ticks) =>
        reader.ReadLong((int)BackupHistorySchema.BackupHistoryColumns.LastSkippedAt) >= ticks;

    private static Dictionary<long, long> GetNewestSuccessfulFullBackupTicks(ByteStringContext allocator, Table table, string databaseName, HashSet<long> taskIds)
    {
        var fullBackupTicksByTask = new Dictionary<long, long>();
        if (taskIds.Count == 0)
            return fullBackupTicksByTask;

        foreach (var key in SeekKeysByTicks(allocator, table, ByGroupSlice, databaseName, descending: true, fromTicks: 0, toTicks: long.MaxValue))
        {
            if ((BackupKind)BackupHistorySchema.ReadValue(key, positionFromEnd: 0) != BackupKind.Full)
                continue;

            var taskId = BackupHistorySchema.ReadValue(key, positionFromEnd: 1);
            if (taskIds.Contains(taskId) == false || fullBackupTicksByTask.ContainsKey(taskId))
                continue;

            var fullBackupTicks = BackupHistorySchema.ReadValue(key, positionFromEnd: 2);
            if (TryReadFullBackup(allocator, table, databaseName, taskId, fullBackupTicks, out var fullBackup) == false || ReadStatus(fullBackup) != BackupRunStatus.Completed)
                continue;

            fullBackupTicksByTask.Add(taskId, fullBackupTicks);
            if (fullBackupTicksByTask.Count == taskIds.Count)
                break;
        }

        return fullBackupTicksByTask;
    }

    private static BackupHistoryEntry GetBackupEntry(TableValueReader result)
    {
        var lastFullBackupTicks = result.ReadLong((int)BackupHistorySchema.BackupHistoryColumns.LastFullBackup);
        var skippedCount = result.ReadLong((int)BackupHistorySchema.BackupHistoryColumns.SkippedCount);

        return new BackupHistoryEntry
        {
            CreatedAt = ReadCreatedAt(result),
            DurationInMs = ReadDurationInMs(result),
            Error = ReadString(result, BackupHistorySchema.BackupHistoryColumns.Error),
            BackupType = (BackupType)result.ReadLong((int)BackupHistorySchema.BackupHistoryColumns.BackupType),
            BackupKind = (BackupKind)result.ReadLong((int)BackupHistorySchema.BackupHistoryColumns.BackupKind),
            NodeTag = ReadString(result, BackupHistorySchema.BackupHistoryColumns.NodeTag),
            LastFullBackup = lastFullBackupTicks == BackupHistorySchema.NoValue ? null : new DateTime(lastFullBackupTicks, DateTimeKind.Utc),
            TaskName = ReadString(result, BackupHistorySchema.BackupHistoryColumns.TaskName),
            Trigger = ReadTrigger(result),
            Status = ReadStatus(result),
            LastSkippedAt = ReadLastSkippedAt(result),
            SkippedCount = skippedCount == BackupHistorySchema.NoValue ? null : skippedCount
        };
    }

    private static DateTime ReadCreatedAt(TableValueReader result) =>
        new(result.ReadLong((int)BackupHistorySchema.BackupHistoryColumns.CreatedAt), DateTimeKind.Utc);

    private static long ReadFullBackupTicks(TableValueReader result) =>
        BackupHistoryEntry.GetFullBackupTicks((BackupKind)result.ReadLong((int)BackupHistorySchema.BackupHistoryColumns.BackupKind), ReadCreatedAt(result).Ticks,
            result.ReadLong((int)BackupHistorySchema.BackupHistoryColumns.LastFullBackup));

    private static long ReadDurationInMs(TableValueReader result) =>
        result.ReadLong((int)BackupHistorySchema.BackupHistoryColumns.DurationInMs);

    private static DateTime? ReadLastSkippedAt(TableValueReader result)
    {
        var lastSkippedAtTicks = result.ReadLong((int)BackupHistorySchema.BackupHistoryColumns.LastSkippedAt);
        return lastSkippedAtTicks == BackupHistorySchema.NoValue ? null : new DateTime(lastSkippedAtTicks, DateTimeKind.Utc);
    }

    private static BackupTrigger ReadTrigger(TableValueReader result) =>
        (BackupTrigger)result.ReadLong((int)BackupHistorySchema.BackupHistoryColumns.Trigger);

    private static BackupRunStatus ReadStatus(TableValueReader result) =>
        (BackupRunStatus)result.ReadLong((int)BackupHistorySchema.BackupHistoryColumns.Status);

    private static unsafe string ReadString(TableValueReader result, BackupHistorySchema.BackupHistoryColumns column)
    {
        var ptr = result.Read((int)column, out var size);
        return size == 0 ? null : Encoding.UTF8.GetString(ptr, size);
    }

    private static class BackupHistorySchema
    {
        public const string TableName = "BackupHistoryTable";
        private const string BackupsPrefix = "backups/";
        private const byte Separator = (byte)'/';
        private const byte TaskNameEnd = 0;

        public enum BackupHistoryColumns
        {
            PrimaryKey = 0,
            GroupKey = 1,
            TimeKey = 2,
            AllDatabasesTimeKey = 3,
            AllDatabasesGroupKey = 4,
            TaskNameKey = 5,
            DurationKey = 6,
            Status = 7,
            Trigger = 8,
            BackupKind = 9,
            BackupType = 10,
            NodeTag = 11,
            DurationInMs = 12,
            TaskName = 13,
            CreatedAt = 14,
            LastFullBackup = 15,
            Error = 16,
            LastSkippedAt = 17,
            SkippedCount = 18
        }

        public const long NoValue = -1;

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetBackupsPrefix(ByteStringContext allocator, out Slice keySlice) =>
            Slice.From(allocator, BackupsPrefix, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetDatabaseKeyPrefix(ByteStringContext allocator, string databaseName, out Slice keySlice) =>
            GetKey(allocator, leadingValue: null, databaseName, [], endsWithSeparator: true, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetShardsKeyPrefix(ByteStringContext allocator, string databaseName, out Slice keySlice) =>
            GetKey(allocator, leadingValue: null, $"{databaseName}$", [], endsWithSeparator: false, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetTaskKeyPrefix(ByteStringContext allocator, string databaseName, long taskId, out Slice keySlice) =>
            GetKey(allocator, leadingValue: null, databaseName, [taskId], endsWithSeparator: false, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetPrimaryKey(ByteStringContext allocator, string databaseName, long taskId, long createdAtTicks, out Slice keySlice) =>
            GetKey(allocator, leadingValue: null, databaseName, [taskId, createdAtTicks], endsWithSeparator: false, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetTicksKeyPrefix(ByteStringContext allocator, string databaseName, long ticks, out Slice keySlice) =>
            GetKey(allocator, leadingValue: null, databaseName, [ticks], endsWithSeparator: false, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetTicksSeekKey(ByteStringContext allocator, string databaseName, bool descending, long fromTicks,
            long toTicks, out Slice keySlice) =>
            descending
                ? GetKey(allocator, leadingValue: null, databaseName, [toTicks, long.MaxValue], endsWithSeparator: false, out keySlice)
                : GetTicksKeyPrefix(allocator, databaseName, fromTicks, out keySlice);

        public static unsafe ByteStringContext<ByteStringMemoryCache>.InternalScope GetAllDatabasesTicksSeekKey(ByteStringContext allocator, bool descending, long fromTicks,
            long toTicks, out Slice keySlice)
        {
            var scope = allocator.Allocate(BackupsPrefix.Length + sizeof(long) + (descending ? 1 : 0), out var buffer);
            var pos = WriteBackupsPrefix(buffer.Ptr);

            *(long*)pos = Bits.SwapBytes(descending ? toTicks : fromTicks);

            if (descending)
                pos[sizeof(long)] = byte.MaxValue;

            keySlice = new Slice(buffer);
            return scope;
        }

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetGroupKeyPrefix(ByteStringContext allocator, string databaseName, long fullBackupTicks, long taskId, out Slice keySlice) =>
            GetKey(allocator, leadingValue: null, databaseName, [fullBackupTicks, taskId], endsWithSeparator: false, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetGroupKey(ByteStringContext allocator, string databaseName, long fullBackupTicks, long taskId, BackupKind backupKind, out Slice keySlice) =>
            GetKey(allocator, leadingValue: null, databaseName, [fullBackupTicks, taskId, (long)backupKind], endsWithSeparator: false, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetTimeKey(ByteStringContext allocator, string databaseName, long createdAtTicks, long taskId, out Slice keySlice) =>
            GetKey(allocator, leadingValue: null, databaseName, [createdAtTicks, taskId], endsWithSeparator: false, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetAllDatabasesTimeKey(ByteStringContext allocator, string databaseName, long createdAtTicks, long taskId,
            out Slice keySlice) =>
            GetKey(allocator, createdAtTicks, databaseName, [taskId], endsWithSeparator: false, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetAllDatabasesGroupKey(ByteStringContext allocator, string databaseName, long fullBackupTicks, long taskId,
            BackupKind backupKind, out Slice keySlice) =>
            GetKey(allocator, fullBackupTicks, databaseName, [taskId, (long)backupKind], endsWithSeparator: false, out keySlice);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetTaskNameKey(ByteStringContext allocator, string databaseName, BackupKind backupKind, string taskName,
            long createdAtTicks, long taskId, out Slice keySlice) =>
            GetKey(allocator, leadingValue: null, databaseName, [(long)backupKind], endsWithSeparator: true, out keySlice,
                sortValue: [.. BackupHistory.GetTaskNameSortValue(taskName), TaskNameEnd], valuesAfterSortValue: [createdAtTicks, taskId]);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetDurationKey(ByteStringContext allocator, string databaseName, BackupKind backupKind, long durationInMs,
            long createdAtTicks, long taskId, out Slice keySlice)
        {
            Span<byte> sortValue = stackalloc byte[sizeof(long)];
            BinaryPrimitives.WriteInt64BigEndian(sortValue, durationInMs);

            return GetKey(allocator, leadingValue: null, databaseName, [(long)backupKind], endsWithSeparator: true, out keySlice, sortValue,
                valuesAfterSortValue: [createdAtTicks, taskId]);
        }

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetSortValuePrefix(ByteStringContext allocator, string databaseName, BackupKind backupKind, byte[] sortValue,
            out Slice keySlice) =>
            GetKey(allocator, leadingValue: null, databaseName, [(long)backupKind], endsWithSeparator: true, out keySlice, sortValue);

        public static ByteStringContext<ByteStringMemoryCache>.InternalScope GetLastKeyOfSortValue(ByteStringContext allocator, string databaseName, BackupKind backupKind,
            byte[] sortValue, long ticks, out Slice keySlice) =>
            GetKey(allocator, leadingValue: null, databaseName, [(long)backupKind], endsWithSeparator: true, out keySlice, sortValue, valuesAfterSortValue: [ticks, long.MaxValue]);

        public static unsafe byte[] ReadSortValue(Slice key, int sortValueStartPosition) =>
            new ReadOnlySpan<byte>(key.Content.Ptr + sortValueStartPosition, key.Size - sortValueStartPosition - 2 * (sizeof(long) + 1)).ToArray();

        public static unsafe long ReadLeadingValue(Slice key) =>
            Bits.SwapBytes(*(long*)(key.Content.Ptr + BackupsPrefix.Length));

        public static unsafe long ReadValue(Slice key, int positionFromEnd) =>
            Bits.SwapBytes(*(long*)(key.Content.Ptr + key.Size - (positionFromEnd + 1) * (sizeof(long) + 1) + 1));

        public static string ReadDatabaseName(Slice key) =>
            ReadDatabaseName(key, BackupsPrefix.Length);

        public static string ReadDatabaseNameAfterLeadingValue(Slice key) =>
            ReadDatabaseName(key, BackupsPrefix.Length + sizeof(long) + 1);

        private static unsafe string ReadDatabaseName(Slice key, int nameStartPosition)
        {
            var nameStart = key.Content.Ptr + nameStartPosition;
            var nameLength = 0;
            while (nameStart[nameLength] != Separator)
                nameLength++;

            return Encoding.UTF8.GetString(nameStart, nameLength);
        }

        private static unsafe ByteStringContext<ByteStringMemoryCache>.InternalScope GetKey(ByteStringContext allocator, long? leadingValue, string databaseName, ReadOnlySpan<long> values,
            bool endsWithSeparator, out Slice keySlice, ReadOnlySpan<byte> sortValue = default, ReadOnlySpan<long> valuesAfterSortValue = default)
        {
            var name = databaseName.ToLowerInvariant();
            var nameLength = Encoding.UTF8.GetByteCount(name);
            var leadingValueLength = leadingValue.HasValue ? sizeof(long) + 1 : 0;
            var totalLength = BackupsPrefix.Length + leadingValueLength + nameLength + values.Length * (1 + sizeof(long)) + (endsWithSeparator ? 1 : 0) + sortValue.Length +
                              valuesAfterSortValue.Length * (1 + sizeof(long));

            var scope = allocator.Allocate(totalLength, out var buffer);
            var pos = WriteBackupsPrefix(buffer.Ptr);

            if (leadingValue.HasValue)
            {
                *(long*)pos = Bits.SwapBytes(leadingValue.Value);
                pos += sizeof(long);
                *pos++ = Separator;
            }

            pos += Encoding.UTF8.GetBytes(name, new Span<byte>(pos, nameLength));
            pos = WriteValues(pos, values);

            if (endsWithSeparator)
                *pos++ = Separator;

            sortValue.CopyTo(new Span<byte>(pos, sortValue.Length));
            WriteValues(pos + sortValue.Length, valuesAfterSortValue);

            keySlice = new Slice(buffer);
            return scope;
        }

        private static unsafe byte* WriteValues(byte* pos, ReadOnlySpan<long> values)
        {
            foreach (var value in values)
            {
                *pos++ = Separator;
                *(long*)pos = Bits.SwapBytes(value);
                pos += sizeof(long);
            }

            return pos;
        }

        private static unsafe byte* WriteBackupsPrefix(byte* pos)
        {
            foreach (var ch in BackupsPrefix)
                *pos++ = (byte)ch;

            return pos;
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

    internal sealed class TestingStuff
    {
        internal Action BeforeBackupHistoryUpdate { get; set; }

        internal long BackupHistoryEntriesNumber(TransactionOperationContext context)
        {
            using (context.OpenReadTransaction())
                return OpenHistoryTable(context).NumberOfEntries;
        }

        internal long BackupResultDetailsNumber(TransactionOperationContext context)
        {
            using (context.OpenReadTransaction())
                return context.Transaction.InnerTransaction.OpenTable(BackupResultDetailsTableSchema, BackupResultDetailsSchema.TableName).NumberOfEntries;
        }
    }
}
