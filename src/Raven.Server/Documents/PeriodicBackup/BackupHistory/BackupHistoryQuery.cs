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

    internal bool MatchesTaskName(string taskName) =>
        string.IsNullOrEmpty(TaskName) || (taskName?.Contains(TaskName, StringComparison.OrdinalIgnoreCase) ?? false);

    internal bool IsInTimeRange(BackupHistoryEntry entry) =>
        (From.HasValue == false || entry.CreatedAt >= From.Value) && (To.HasValue == false || entry.CreatedAt <= To.Value);

    internal bool Matches(BackupHistoryEntry entry, string taskName) => MatchesTaskName(taskName) && MatchesValues(entry);

    internal bool MatchesTask(long taskId, int? shardNumber) =>
        (TaskId.HasValue == false || TaskId.Value == taskId) && (ShardNumber.HasValue == false || shardNumber.HasValue == false || ShardNumber == shardNumber);

    internal bool MatchesValues(BackupHistoryEntry entry) =>
        MatchesTrigger(entry) && MatchesRunType(entry) && MatchesNode(entry.NodeTag) && MatchesStatus(entry);

    internal bool MatchesTrigger(BackupHistoryEntry entry) =>
        Triggers.Count == 0 || (entry.Trigger.HasValue && Triggers.Contains(entry.Trigger.Value));

    internal bool MatchesRunType(BackupHistoryEntry entry) =>
        RunTypes.Count == 0 || RunTypes.Contains(entry.GetRunType());

    internal bool MatchesNode(string nodeTag) =>
        NodeTags.Count == 0 || (nodeTag != null && NodeTags.Contains(nodeTag));

    internal bool MatchesStatus(BackupHistoryEntry entry) =>
        Statuses.Count == 0 || Statuses.Contains(entry.Status.Value);
}
