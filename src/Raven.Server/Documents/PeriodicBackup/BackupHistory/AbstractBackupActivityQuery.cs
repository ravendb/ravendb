using System;
using System.Collections.Generic;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public abstract record AbstractBackupActivityQuery<TStatus> where TStatus : struct, Enum
{
    public string TaskName { get; init; }
    public HashSet<BackupRunType> RunTypes { get; init; } = [];
    public HashSet<string> NodeTags { get; init; } = new(StringComparer.OrdinalIgnoreCase);
    public HashSet<TStatus> Statuses { get; init; } = [];
    public int Start { get; init; }
    public int PageSize { get; init; } = int.MaxValue;
    public BackupActivitySortBy SortBy { get; init; }
    public bool Descending { get; init; }

    internal bool MatchesTaskName(string taskName) =>
        string.IsNullOrEmpty(TaskName) || (taskName?.Contains(TaskName, StringComparison.OrdinalIgnoreCase) ?? false);

    internal bool MatchesRunType(BackupRunType runType) =>
        RunTypes.Count == 0 || RunTypes.Contains(runType);

    internal bool MatchesNode(string nodeTag) =>
        NodeTags.Count == 0 || NodeTags.Contains(nodeTag);

    internal bool MatchesStatus(TStatus status) =>
        Statuses.Count == 0 || Statuses.Contains(status);
}
