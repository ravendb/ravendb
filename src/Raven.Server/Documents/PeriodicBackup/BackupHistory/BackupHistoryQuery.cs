using System;
using System.Collections.Generic;
using Raven.Client.Documents.Operations.Backups;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryQuery
{
    public int? ShardNumber { get; init; }
    public long? TaskId { get; init; }
    public long? FullBackupTicks { get; init; }
    public DateTime? From { get; init; }
    public DateTime? To { get; init; }
    public string TaskName { get; init; }
    public HashSet<BackupTrigger> Triggers { get; init; } = [];
    public HashSet<BackupRunType> RunTypes { get; init; } = [];
    public HashSet<string> NodeTags { get; init; } = new(StringComparer.OrdinalIgnoreCase);
    public HashSet<BackupRunStatus> Statuses { get; init; } = [];
    public int Start { get; init; }
    public int PageSize { get; init; } = int.MaxValue;
    public BackupHistorySortBy SortBy { get; init; }
    public bool Descending { get; init; } = true;
    public BackupHistoryGroupBy GroupBy { get; init; }
    public bool CountTotal { get; init; } = true;

    internal bool SortNeedsFullBackups => GroupBy != BackupHistoryGroupBy.None && SortBy is BackupHistorySortBy.Node or BackupHistorySortBy.Duration or BackupHistorySortBy.TaskName;

    internal bool ShouldCountTotal => CountTotal && (FullBackupTicks.HasValue || (GroupBy != BackupHistoryGroupBy.None && HasFilters == false));

    internal bool HasFilters =>
        string.IsNullOrEmpty(TaskName) == false || Triggers.Count > 0 || RunTypes.Count > 0 || NodeTags.Count > 0 || Statuses.Count > 0;

    internal bool CanMatchSkipSeriesStartedBeforeFrom =>
        From.HasValue && MatchesRunType(BackupRunType.Incremental) && MatchesStatus(BackupRunStatus.Skipped);

    internal bool MatchesTaskName(string taskName) => MatchesTaskName(TaskName, taskName);

    internal static bool MatchesTaskName(string taskNameFilter, string taskName) =>
        string.IsNullOrEmpty(taskNameFilter) || (taskName?.Contains(taskNameFilter, StringComparison.OrdinalIgnoreCase) ?? false);

    internal bool IsInTimeRange(DateTime createdAt, DateTime? lastSkippedAt) =>
        (From.HasValue == false || (lastSkippedAt ?? createdAt) >= From.Value) && (To.HasValue == false || createdAt <= To.Value);

    internal bool Matches(BackupHistoryEntry entry) => MatchesTaskName(entry.TaskName) && MatchesValues(entry);

    internal bool MatchesTask(long taskId, int? shardNumber) =>
        (TaskId.HasValue == false || TaskId.Value == taskId) && (ShardNumber.HasValue == false || shardNumber.HasValue == false || ShardNumber == shardNumber);

    internal bool MatchesValues(BackupHistoryEntry entry) =>
        MatchesValues(entry.Trigger.Value, entry.GetRunType(), entry.Status.Value) && MatchesNode(entry.NodeTag);

    internal bool MatchesValues(BackupTrigger trigger, BackupRunType runType, BackupRunStatus status) =>
        MatchesTrigger(trigger) && MatchesRunType(runType) && MatchesStatus(status);

    internal bool MatchesTrigger(BackupTrigger trigger) =>
        Triggers.Count == 0 || Triggers.Contains(trigger);

    internal bool MatchesRunType(BackupRunType runType) =>
        RunTypes.Count == 0 || RunTypes.Contains(runType);

    internal bool MatchesNode(string nodeTag) =>
        NodeTags.Count == 0 || NodeTags.Contains(nodeTag);

    internal bool MatchesStatus(BackupRunStatus status) =>
        Statuses.Count == 0 || Statuses.Contains(status);
}
