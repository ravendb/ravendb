using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Util;
using Raven.Server.ServerWide.Context;
using Sparrow.Logging;
using Sparrow.Server.Logging;
using Sparrow.Server.Utils;

namespace Raven.Server.ServerWide.Backups;

public sealed class BackupDecisionTracker
{
    public const int MaxDecisionLogSize = 1024;

    internal const string CancelReasonDisabled = "disabled";
    internal const string CancelReasonTaskDeleted = "task-deleted";
    internal const string CancelReasonDelay = "delay";
    internal const string CancelReasonUnloaded = "unloaded";
    internal const string CancelReasonUser = "user";

    private readonly ServerBackupRunner _runner;

    private readonly ServerStore _serverStore;

    private readonly RavenLogger _logger;

    private readonly BackupDecisionLog _serverDecisionLog = new(MaxDecisionLogSize);

    private readonly object _decisionEtagLock = new();

    private long _lastDecisionId;

    private long _lastDecisionEtag;

    private TaskCompletionSource<object> _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private BackupDecisionLogSummary _scheduleSummary;

    private int _watchers;

    private long _summaryVersion;

    private long _refreshGeneration;

    private long _appliedRefreshGeneration;

    private Type _loggedRefreshError;

    private DateTime _runnerStartTime;

    private DateTime? _serverHeldUntil;

    internal BackupDecisionTracker(ServerBackupRunner runner, ServerStore serverStore, RavenLogger logger)
    {
        _runner = runner;
        _serverStore = serverStore;
        _logger = logger;
    }

    internal void Start()
    {
        _runnerStartTime = DateTime.UtcNow;
        _runner.ConcurrentBackups.RunningBackupsChanged += _ => OnSummaryChanged();
    }

    internal static string GetCancelReasonText(string cancelReason)
    {
        return cancelReason switch
        {
            CancelReasonDisabled => "The task was disabled while its backup was running.",
            CancelReasonTaskDeleted => "The task or its database was deleted, or the database was removed from this node, while its backup was starting or running.",
            CancelReasonDelay => "The backup was delayed.",
            CancelReasonUnloaded => "The database or the server shut down while the backup was running.",
            _ => "The backup was stopped by a user or through the API."
        };
    }

    internal BackupDecision AddServerDecision(BackupDecisionCategory category, string detail, string reason, DateTime now, DateTime? heldUntil, LogLevel logLevel)
    {
        BackupDecision decision;
        bool isNewDecision;

        lock (_decisionEtagLock)
        {
            _serverHeldUntil = heldUntil;
            decision = _serverDecisionLog.Add(category, detail, reason, now, NextDecisionId, NextDecisionEtag, out _);
            isNewDecision = decision.Count == 1;
        }

        if (isNewDecision == false)
            return decision;

        if (_logger.IsEnabled(logLevel))
            _logger.Log(logLevel, $"Server backup decision: {category}, detail: '{detail}', reason: '{reason}'.");

        return decision;
    }

    internal void AddDecision(DatabaseBackupState backupState, BackupDecisionLog decisionLog, BackupDecisionCategory category, string detail, string reason, DateTime now, LogLevel logLevel)
    {
        bool isNewDecision;

        lock (_decisionEtagLock)
        {
            var decision = decisionLog.Add(category, detail, reason, now, NextDecisionId, NextDecisionEtag, out var outcomesChanged);
            isNewDecision = decision.Count == 1;

            if (outcomesChanged)
                OnSummaryChanged();
        }

        if (isNewDecision == false)
            return;

        if (backupState.Logger.IsEnabled(logLevel))
            backupState.Logger.Log(logLevel, $"Backup decision for {backupState}: {category}, detail: '{detail}', reason: '{reason}'.");
    }

    private long NextDecisionId()
    {
        return ++_lastDecisionId;
    }

    private long NextDecisionEtag()
    {
        _lastDecisionEtag++;
        TaskExecutor.CompleteAndReplace(ref _changed);

        return _lastDecisionEtag;
    }

    internal long SummaryVersion
    {
        get
        {
            lock (_decisionEtagLock)
                return _summaryVersion;
        }
    }

    internal Task WaitForChangeAsync(long etag, long summaryVersion)
    {
        lock (_decisionEtagLock)
        {
            if (_lastDecisionEtag > etag || _summaryVersion > summaryVersion)
                return Task.CompletedTask;

            return _changed.Task;
        }
    }

    internal IDisposable StartWatching()
    {
        if (Interlocked.Increment(ref _watchers) == 1)
        {
            lock (_decisionEtagLock)
            {
                _scheduleSummary = null;
                _loggedRefreshError = null;
            }
        }

        RefreshSummary();

        return new DisposableAction(() => Interlocked.Decrement(ref _watchers));
    }

    internal void RefreshSummary()
    {
        if (Volatile.Read(ref _watchers) == 0)
            return;

        try
        {
            var generation = Interlocked.Increment(ref _refreshGeneration);
            var scheduleSummary = GetScheduleSummary(DateTime.UtcNow);

            lock (_decisionEtagLock)
            {
                if (TryStoreScheduleSummary(generation, scheduleSummary) == false)
                    return;

                _summaryVersion++;
                TaskExecutor.CompleteAndReplace(ref _changed);
            }
        }
        catch (Exception e)
        {
            LogRefreshFailure("Failed to refresh the backup decision log summary.", e);
        }
    }

    private static void AddTaskOutcomes(BackupDecisionLogSummary.OutcomeSummary total, DatabaseBackupState backupState, BackupDecisionLog.OutcomeSnapshot outcomes, BackupDecisionCategory category)
    {
        if (outcomes.Count == 0)
            return;

        total.Count += outcomes.Count;

        if (total.Latest == null || outcomes.LastTime > total.Latest.Time)
        {
            total.Latest = new BackupDecisionLogSummary.Outcome
            {
                Database = backupState.OriginalDatabaseName,
                TaskId = backupState.Configuration.TaskId,
                TaskName = backupState.Configuration.Name,
                Time = outcomes.LastTime,
                Error = category == BackupDecisionCategory.Failed ? outcomes.Reason : null
            };
        }
    }

    internal void MarkSummaryOutdated()
    {
        if (Volatile.Read(ref _watchers) == 0)
            return;

        Interlocked.Increment(ref _refreshGeneration);
        OnSummaryChanged();
    }

    private bool TryStoreScheduleSummary(long generation, BackupDecisionLogSummary scheduleSummary)
    {
        if (generation < _appliedRefreshGeneration)
            return false;

        _appliedRefreshGeneration = generation;
        _scheduleSummary = scheduleSummary;
        _loggedRefreshError = null;
        return true;
    }

    private void LogRefreshFailure(string message, Exception e)
    {
        if (_logger.IsWarnEnabled == false)
            return;

        var error = e.GetType();
        if (Interlocked.Exchange(ref _loggedRefreshError, error) != error)
            _logger.Warn(message, e);
    }

    private void OnSummaryChanged()
    {
        lock (_decisionEtagLock)
        {
            _summaryVersion++;
            TaskExecutor.CompleteAndReplace(ref _changed);
        }
    }

    internal BackupDecisionLogDetails GetDecisionLogDetails(BackupDecisionLogFilter filter, long? afterEtag, long afterId = 0)
    {
        var nodeTag = _serverStore.NodeTag;
        var now = DateTime.UtcNow;

        var details = new BackupDecisionLogDetails
        {
            NodeTag = nodeTag,
            RunnerStartTime = _runnerStartTime,
            Summary = GetSummary(now)
        };

        lock (_decisionEtagLock)
        {
            details.LastEtag = _lastDecisionEtag;
            details.LastId = _lastDecisionId;
        }

        var includeFilterOptions = afterEtag == null;
        var take = afterEtag == null ? filter.Take : int.MaxValue;
        var matches = new List<BackupDecisionLogEntry>();
        var databases = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var tasks = new Dictionary<(string Database, long TaskId), BackupDecisionLogTask>();

        _runner._forTestingPurposes?.BeforeReadingDecisionLogs?.Invoke();

        var serverDecisions = _serverDecisionLog.GetMatchingDecisions(afterEtag, details.LastEtag, afterId, details.LastId, filter, take, out var totalResults);
        foreach (var decision in serverDecisions)
            matches.Add(BackupDecisionLogEntry.Create(decision, nodeTag));

        foreach (var (_, backupStates) in _runner.BackupsPerDatabasePerTaskId)
        {
            foreach (var (taskId, backupState) in backupStates)
            {
                if (includeFilterOptions)
                {
                    databases.Add(backupState.OriginalDatabaseName);
                    tasks.TryAdd((backupState.OriginalDatabaseName, taskId), new BackupDecisionLogTask
                    {
                        Database = backupState.OriginalDatabaseName,
                        TaskId = taskId,
                        TaskName = backupState.Configuration.Name
                    });
                }

                backupState.GetOutcomes(out var failed, out var completed);
                AddTaskOutcomes(details.Summary.Failed, backupState, failed, BackupDecisionCategory.Failed);
                AddTaskOutcomes(details.Summary.Completed, backupState, completed, BackupDecisionCategory.Completed);

                if (filter.MatchesTask(backupState.OriginalDatabaseName, taskId) == false)
                    continue;

                var taskDecisions = backupState.GetMatchingDecisions(afterEtag, details.LastEtag, afterId, details.LastId, filter, take, out var taskMatches);
                foreach (var decision in taskDecisions)
                    matches.Add(BackupDecisionLogEntry.Create(decision, nodeTag, backupState));

                totalResults += taskMatches;
            }
        }

        details.TotalResults = totalResults;
        details.Entries = matches
            .OrderByDescending(x => x.LastTime)
            .ThenByDescending(x => x.Id)
            .Take(take)
            .ToList();
        details.Databases = includeFilterOptions ? databases.OrderBy(x => x, StringComparer.OrdinalIgnoreCase).ToList() : null;
        details.Tasks = includeFilterOptions ? tasks.Values.OrderBy(x => x.Database, StringComparer.OrdinalIgnoreCase).ThenBy(x => x.TaskId).ToList() : null;

        return details;
    }

    private BackupDecisionLogSummary GetSummary(DateTime now)
    {
        var scheduleSummary = Volatile.Read(ref _watchers) > 0 ? GetWatchedScheduleSummary(now) : GetScheduleSummary(now);
        var counter = _runner.ConcurrentBackups;

        var summary = new BackupDecisionLogSummary
        {
            WaitingForSchedule = scheduleSummary.WaitingForSchedule,
            HeldBack = scheduleSummary.HeldBack,
            ServerBlock = scheduleSummary.ServerBlock,
            DisabledTasks = scheduleSummary.DisabledTasks,
            TasksOnOtherNodes = scheduleSummary.TasksOnOtherNodes
        };

        summary.Running.DatabasesBackingUp = counter.CurrentNumberOfRunningBackups;
        summary.Running.Max = counter.MaxNumberOfConcurrentBackups;
        summary.Running.WaitingForSlot = scheduleSummary.Running.WaitingForSlot;

        return summary;
    }

    private BackupDecisionLogSummary GetWatchedScheduleSummary(DateTime now)
    {
        var generation = Interlocked.Read(ref _refreshGeneration);
        BackupDecisionLogSummary cachedScheduleSummary;

        lock (_decisionEtagLock)
        {
            cachedScheduleSummary = _scheduleSummary;
            if (cachedScheduleSummary != null && _appliedRefreshGeneration == generation)
                return cachedScheduleSummary;
        }

        BackupDecisionLogSummary scheduleSummary;
        try
        {
            scheduleSummary = GetScheduleSummary(now);
        }
        catch (Exception e) when (cachedScheduleSummary != null)
        {
            LogRefreshFailure("Failed to refresh the backup decision log summary, showing the previous summary.", e);
            return cachedScheduleSummary;
        }

        lock (_decisionEtagLock)
            TryStoreScheduleSummary(generation, scheduleSummary);

        return scheduleSummary;
    }

    private BackupDecisionLogSummary GetScheduleSummary(DateTime now)
    {
        var summary = new BackupDecisionLogSummary();

        var activeWindow = _serverStore.Configuration.Backup.BackupRunnerFrequency.AsTimeSpan * 2;

        BackupDecision serverDecision;
        DateTime? serverHeldUntil;
        lock (_decisionEtagLock)
        {
            _serverDecisionLog.TryGetLatest(out serverDecision);
            serverHeldUntil = _serverHeldUntil;
        }

        if (serverDecision is { Category: BackupDecisionCategory.HeldBack } &&
            (now - serverDecision.LastTime <= activeWindow || now < serverHeldUntil))
        {
            summary.ServerBlock = new BackupDecisionLogSummary.ServerBlockSummary
            {
                Detail = serverDecision.Detail,
                Reason = serverDecision.Reason,
                Since = serverDecision.FirstTime,
                Until = serverHeldUntil
            };
        }

        using (_serverStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (context.OpenReadTransaction())
        foreach (var (_, backupStates) in _runner.BackupsPerDatabasePerTaskId)
        {
            foreach (var (_, backupState) in backupStates)
            {
                if (backupState.Running)
                    continue;

                if (backupState.Stale)
                {
                    switch (_runner.GetTaskStatus(backupState.Configuration, backupState.DatabaseName, out _, context))
                    {
                        case ServerBackupRunner.TaskStatus.Disabled:
                            summary.DisabledTasks++;
                            break;

                        case ServerBackupRunner.TaskStatus.ActiveByOtherNode:
                            summary.TasksOnOtherNodes++;
                            break;

                        case ServerBackupRunner.TaskStatus.MissingResponsibleNode:
                            if (backupState.TryGetLatestDecision(out var decision) && decision.Category == BackupDecisionCategory.HeldBack)
                                AddHeldBackTask(summary.HeldBack, backupState, decision.Detail, decision.Reason, decision.FirstTime);
                            break;
                    }

                    continue;
                }

                if (backupState.TryGetLatestDecision(out var latest) && now - latest.LastTime <= activeWindow)
                {
                    if (latest.Category == BackupDecisionCategory.HeldBack)
                    {
                        AddHeldBackTask(summary.HeldBack, backupState, latest.Detail, latest.Reason, latest.FirstTime);
                        continue;
                    }

                    if (latest.Category == BackupDecisionCategory.Waiting && latest.Detail == ServerBackupRunner.ConcurrentBackupDetail)
                    {
                        summary.Running.WaitingForSlot++;
                        continue;
                    }
                }

                var nextBackup = backupState.NextBackup;
                if (nextBackup == null || nextBackup.DateTime <= now)
                {
                    if (summary.ServerBlock != null)
                        AddHeldBackTask(summary.HeldBack, backupState, summary.ServerBlock.Detail, summary.ServerBlock.Reason, nextBackup?.DateTime ?? summary.ServerBlock.Since);

                    continue;
                }

                if (_runner.IsActiveOnThisNode(context, backupState) == false)
                    continue;

                summary.WaitingForSchedule.Count++;

                if (summary.WaitingForSchedule.NextBackupUtc == null || nextBackup.DateTime < summary.WaitingForSchedule.NextBackupUtc)
                {
                    summary.WaitingForSchedule.NextBackupUtc = nextBackup.DateTime;
                    summary.WaitingForSchedule.NextBackupDatabase = backupState.OriginalDatabaseName;
                    summary.WaitingForSchedule.NextBackupTaskName = backupState.Configuration.Name;
                }
            }
        }

        return summary;
    }

    private static void AddHeldBackTask(BackupDecisionLogSummary.HeldBackSummary heldBack, DatabaseBackupState backupState, string detail, string reason, DateTime since)
    {
        heldBack.Count++;

        if (heldBack.Longest != null && since >= heldBack.Longest.Since)
            return;

        heldBack.Longest = new BackupDecisionLogSummary.HeldBackTask
        {
            Database = backupState.OriginalDatabaseName,
            TaskId = backupState.Configuration.TaskId,
            TaskName = backupState.Configuration.Name,
            Detail = detail,
            Reason = reason,
            Since = since
        };
    }
}
