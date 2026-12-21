using System;
using System.Collections.Generic;
using System.Threading;
using NCrontab.Advanced;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Utils;
using static Raven.Server.ServerWide.Backups.ServerBackupRunner;

namespace Raven.Server.ServerWide.Backups.Upcoming;

internal sealed class UpcomingBackupsCalculator
{
    internal static readonly TimeSpan MaxTimeWindow = TimeSpan.FromDays(7);

    private readonly UpcomingBackupsInput _input;
    private readonly Action<UpcomingBackupRun, bool> _onRun;
    private readonly SimulatedTask[] _tasks;
    private readonly PriorityQueue<(SimulatedTask Task, EventType Type), DateTime> _events = new();
    private readonly SortedSet<int> _dueQueueIndexes = [];
    private readonly Dictionary<string, HashSet<SimulatedTask>> _dueTasksByDatabaseName = new(StringComparer.OrdinalIgnoreCase);
    private readonly HashSet<SimulatedTask> _dueTasksToCheck = [];
    private readonly HashSet<SimulatedTask> _dueTasksThatMayChange = [];
    private readonly List<SimulatedTask> _dueTasksThatMayChangeInQueueOrder = [];
    private readonly HashSet<SimulatedTask> _requestedTasksWithRunPlannedInWindow = [];
    private readonly List<SimulatedTask> _tasksDelayedPastWindow = [];
    private readonly Dictionary<(string DatabaseName, int? ShardNumber), int> _runningTasksPerDatabaseOrShard = [];
    private readonly Dictionary<string, int> _runningBackupsPerDatabase = [];
    private readonly Dictionary<(string DatabaseName, int? ShardNumber), DateTime> _loadedUntilByDatabaseOrShard = [];
    private readonly Dictionary<(string DatabaseName, int? ShardNumber), List<SimulatedTask>> _tasksByDatabaseOrShard = [];
    private int _queueHeadIndex;

    public UpcomingBackupsCalculator(UpcomingBackupsInput input, Action<UpcomingBackupRun, bool> onRun)
    {
        _input = input ?? throw new ArgumentNullException(nameof(input));
        _onRun = onRun ?? throw new ArgumentNullException(nameof(onRun));
        _tasks = new SimulatedTask[input.TasksInQueueOrder.Count];
    }

    public void Calculate(CancellationToken token)
    {
        for (var queueIndex = 0; queueIndex < _tasks.Length; queueIndex++)
        {
            token.ThrowIfCancellationRequested();

            Add(_input.TasksInQueueOrder[queueIndex], queueIndex);
        }

        var time = _input.Now;
        while (time <= _input.To || _requestedTasksWithRunPlannedInWindow.Count > 0)
        {
            token.ThrowIfCancellationRequested();

            HandleEventsUntil(time);

            if (time >= _input.HeldUntil)
                StartDueRuns(time);
            else
                MarkDueRunsHeld(time);

            var nextEventTime = GetNextEventTime(time);
            if (nextEventTime.HasValue == false)
                break;

            time = nextEventTime.Value;
        }

        _tasksDelayedPastWindow.Sort((x, y) => x.Due.CompareTo(y.Due));
        foreach (var task in _tasksDelayedPastWindow)
        {
            AddDueTask(task);
            StartRefuseOrSkip(task, task.Due);
        }
    }

    private void Add(UpcomingBackupsInput.BackupTaskInput taskInput, int queueIndex)
    {
        var task = new SimulatedTask(taskInput, queueIndex);
        _tasks[queueIndex] = task;

        if (_tasksByDatabaseOrShard.TryGetValue(task.DatabaseOrShard, out var databaseOrShardTasks) == false)
            _tasksByDatabaseOrShard.Add(task.DatabaseOrShard, databaseOrShardTasks = []);

        databaseOrShardTasks.Add(task);

        if (taskInput.Running != null)
            AddRunningBackup(task, taskInput.Running);

        if (taskInput.WontRunReason.HasValue)
        {
            AddWontRunBackups(task, taskInput.WontRunReason.Value);
            return;
        }

        if (taskInput.Running != null || taskInput.NextBackup == null)
            return;

        var nextBackup = taskInput.NextBackup;
        if (nextBackup.OriginalBackupTime.HasValue && nextBackup.DateTime == taskInput.DelayUntil)
        {
            SetDue(task, nextBackup.OriginalBackupTime.Value, nextBackup.DateTime, nextBackup.IsFull, setAt: _input.Now);
            task.Reason = UpcomingBackupReason.DelayedByUser;
            return;
        }

        SetDue(task, nextBackup.DateTime, nextBackup.DateTime, nextBackup.IsFull, setAt: _input.Now);
    }

    private void AddRunningBackup(SimulatedTask task, RunningBackupStart running)
    {
        var duration = task.GetDuration(running.IsFull);
        var expectedEnd = running.StartedAtUtc.AddMilliseconds(duration.DurationInMs ?? 0);
        var fromRunsCount = duration.FromRunsCount;
        UpcomingBackupReason? reason = null;
        if (duration.DurationInMs.HasValue == false || expectedEnd <= _input.Now)
        {
            if (duration.DurationInMs.HasValue)
                reason = UpcomingBackupReason.RunsLongerThanUsual;

            expectedEnd = _input.Now + _input.BackupRunnerFrequency;
            fromRunsCount = 0;
        }

        AddRunIfShown(task, running.BackupTimeUtc, running.StartedAtUtc, running.IsFull, (long)(expectedEnd - running.StartedAtUtc).TotalMilliseconds, fromRunsCount,
            UpcomingBackupStatus.Running, reason);

        task.SetLastBackup(running.IsFull, running.BackupTimeUtc);
        SetRunning(task, expectedEnd);
    }

    private void AddWontRunBackups(SimulatedTask task, UpcomingBackupReason reason)
    {
        var time = _input.Now;

        while (true)
        {
            var nextBackupUtc = GetNextBackupAfter(task, time, out var isFull);
            if (nextBackupUtc.HasValue == false || nextBackupUtc.Value > _input.To)
                return;

            AddRunIfShown(task, nextBackupUtc.Value, nextBackupUtc.Value, isFull || task.IsFullBackupRequired, durationInMs: null, fromRunsCount: 0, UpcomingBackupStatus.WontRun, reason);
            time = nextBackupUtc.Value;
        }
    }

    private void HandleEventsUntil(DateTime time)
    {
        while (_events.TryPeek(out var next, out var eventTime) && eventTime <= time)
        {
            _events.Dequeue();

            var (task, type) = next;
            if (type == EventType.Due)
            {
                AddDueTask(task);
                continue;
            }

            GiveBackPlace(task.Input.OriginalDatabaseName);

            var runningTasks = _runningTasksPerDatabaseOrShard[task.DatabaseOrShard] - 1;
            if (runningTasks == 0)
            {
                _runningTasksPerDatabaseOrShard.Remove(task.DatabaseOrShard);
                _loadedUntilByDatabaseOrShard[task.DatabaseOrShard] = eventTime + task.Input.MaxIdleTime;
            }
            else
            {
                _runningTasksPerDatabaseOrShard[task.DatabaseOrShard] = runningTasks;
            }

            if (task.Input.NextBackup == null)
                continue;

            var isOverdue = ScheduleNextRun(task, eventTime);
            if (isOverdue)
                task.Reason = UpcomingBackupReason.PreviousBackupStillRunning;
        }
    }

    private void StartDueRuns(DateTime time)
    {
        if (_dueQueueIndexes.Count == 0)
            return;

        while (_runningBackupsPerDatabase.Count < _input.MaxConcurrentBackups && TryGetNextDueTask(out var task))
            StartRefuseOrSkip(task, time);

        foreach (var task in GetDueTasksThatMayChange())
        {
            if (IsSkippedWhileIdle(task, time))
            {
                SkipWhileIdle(task, time);
                continue;
            }

            var hasPlace = _runningBackupsPerDatabase.ContainsKey(task.Input.OriginalDatabaseName);
            if (task.Input.AreOngoingTasksDisabledByMarker)
            {
                RefuseByMarker(task, time, loadsDatabase: hasPlace);
                continue;
            }

            if (hasPlace)
            {
                Start(task, time);
                continue;
            }

            task.Reason = UpcomingBackupReason.ConcurrentBackupsLimit;

            if (MaySkipWhileIdle(task) == false)
                _dueTasksToCheck.Remove(task);
        }

        if (TryGetNextDueTask(out var firstRefused))
            _queueHeadIndex = firstRefused.QueueIndex;
    }

    private void StartRefuseOrSkip(SimulatedTask task, DateTime time)
    {
        if (IsSkippedWhileIdle(task, time))
            SkipWhileIdle(task, time);
        else if (task.Input.AreOngoingTasksDisabledByMarker)
            RefuseByMarker(task, time, loadsDatabase: true);
        else
            Start(task, time);
    }

    private List<SimulatedTask> GetDueTasksThatMayChange()
    {
        _dueTasksThatMayChange.Clear();
        _dueTasksThatMayChange.UnionWith(_dueTasksToCheck);

        foreach (var databaseName in _runningBackupsPerDatabase.Keys)
        {
            if (_dueTasksByDatabaseName.TryGetValue(databaseName, out var databaseTasks))
                _dueTasksThatMayChange.UnionWith(databaseTasks);
        }

        _dueTasksThatMayChangeInQueueOrder.Clear();
        _dueTasksThatMayChangeInQueueOrder.AddRange(_dueTasksThatMayChange);
        _dueTasksThatMayChangeInQueueOrder.Sort((x, y) => GetQueuePosition(x).CompareTo(GetQueuePosition(y)));
        return _dueTasksThatMayChangeInQueueOrder;
    }

    private bool TryGetNextDueTask(out SimulatedTask task)
    {
        return TryGetFirstTask(_dueQueueIndexes.GetViewBetween(_queueHeadIndex, _tasks.Length - 1), out task) ||
               TryGetFirstTask(_dueQueueIndexes.GetViewBetween(0, _queueHeadIndex), out task);
    }

    private bool TryGetFirstTask(SortedSet<int> queueIndexes, out SimulatedTask task)
    {
        foreach (var queueIndex in queueIndexes)
        {
            task = _tasks[queueIndex];
            return true;
        }

        task = null;
        return false;
    }

    private void AddDueTask(SimulatedTask task)
    {
        _dueQueueIndexes.Add(task.QueueIndex);

        if (_dueTasksByDatabaseName.TryGetValue(task.Input.OriginalDatabaseName, out var databaseTasks) == false)
            _dueTasksByDatabaseName.Add(task.Input.OriginalDatabaseName, databaseTasks = []);

        databaseTasks.Add(task);
        _dueTasksToCheck.Add(task);
    }

    private void RemoveDueTask(SimulatedTask task)
    {
        _dueQueueIndexes.Remove(task.QueueIndex);
        _dueTasksByDatabaseName[task.Input.OriginalDatabaseName].Remove(task);
        _dueTasksToCheck.Remove(task);
        _requestedTasksWithRunPlannedInWindow.Remove(task);
    }

    private void MarkDueRunsHeld(DateTime time)
    {
        foreach (var task in GetDueTasksThatMayChange())
        {
            if (task.Input.AreOngoingTasksDisabledByMarker && MaySkipWhileIdle(task) == false)
                RefuseByMarker(task, time, loadsDatabase: false);
            else
                task.Reason = UpcomingBackupReason.ServerHeld;
        }
    }

    private int GetQueuePosition(SimulatedTask task) => (task.QueueIndex - _queueHeadIndex + _tasks.Length) % _tasks.Length;

    private static bool MaySkipWhileIdle(SimulatedTask task) => task.DueIsFull == false && task.Input.IdleSince.HasValue && task.HasChangesSinceLastBackup == false;

    private bool IsSkippedWhileIdle(SimulatedTask task, DateTime time)
    {
        if (MaySkipWhileIdle(task) == false)
            return false;

        if (_loadedUntilByDatabaseOrShard.TryGetValue(task.DatabaseOrShard, out var loadedUntil) == false)
            return true;

        return time >= loadedUntil && IsKeptLoadedForBackup(task.DatabaseOrShard, unloadTime: loadedUntil) == false;
    }

    private bool IsKeptLoadedForBackup((string DatabaseName, int? ShardNumber) databaseOrShard, DateTime unloadTime)
    {
        if (_input.KeepIdleDatabaseLoadedBeforeBackup <= TimeSpan.Zero)
            return false;

        foreach (var task in _tasksByDatabaseOrShard[databaseOrShard])
        {
            if (task.DueSetAt < unloadTime && (task.DueIsFull || task.HasChangesSinceLastBackup) &&
                task.Due - unloadTime <= _input.KeepIdleDatabaseLoadedBeforeBackup)
                return true;
        }

        return false;
    }

    private void Start(SimulatedTask task, DateTime time)
    {
        RemoveDueTask(task);

        var isFull = task.DueIsFull;
        var duration = task.GetDuration(isFull);

        var reason = time > task.Scheduled ? task.Reason : null;
        var status = reason switch
        {
            null => UpcomingBackupStatus.OnTime,
            UpcomingBackupReason.DelayedByUser => UpcomingBackupStatus.Delayed,
            _ => UpcomingBackupStatus.WillLikelyWait
        };

        AddRunIfShown(task, task.Scheduled, time, isFull, duration.DurationInMs, duration.FromRunsCount, status, reason);

        task.SetLastBackup(isFull, BackupUtils.GetBackupStartTime(time, task.Due, _input.BackupRunnerFrequency));
        task.Reason = null;
        task.HasChangesSinceLastBackup = false;
        SetRunning(task, time.AddMilliseconds(duration.DurationInMs ?? 0));
    }

    private void RefuseByMarker(SimulatedTask task, DateTime time, bool loadsDatabase)
    {
        RemoveDueTask(task);

        AddRunIfShown(task, task.Scheduled, time, task.DueIsFull, durationInMs: null, fromRunsCount: 0, UpcomingBackupStatus.WontRun,
            UpcomingBackupReason.TasksDisabledByMarker);

        task.Reason = null;

        if (loadsDatabase && _runningTasksPerDatabaseOrShard.ContainsKey(task.DatabaseOrShard) == false)
            _loadedUntilByDatabaseOrShard[task.DatabaseOrShard] = time + task.Input.MaxIdleTime;

        var nextBackupUtc = GetNextBackupAfter(task, time, out var isFull);
        if (nextBackupUtc.HasValue)
            SetDue(task, nextBackupUtc.Value, nextBackupUtc.Value, isFull, setAt: time);
    }

    private void SkipWhileIdle(SimulatedTask task, DateTime time)
    {
        RemoveDueTask(task);

        AddRunIfShown(task, task.Scheduled, time, isFull: false, durationInMs: null, fromRunsCount: 0, UpcomingBackupStatus.WillLikelyBeSkipped, UpcomingBackupReason.DatabaseIdle);

        task.SetLastBackup(isFull: false, task.Due);

        var isOverdue = ScheduleNextRun(task, time);
        if (isOverdue == false)
            task.Reason = null;
    }

    private void AddRunIfShown(SimulatedTask task, DateTime scheduledStart, DateTime estimatedStart, bool isFull, long? durationInMs, int fromRunsCount,
        UpcomingBackupStatus status, UpcomingBackupReason? reason)
    {
        if (task.Input.IsRequested == false && task.Input.CountsForOverlaps == false)
            return;

        if (scheduledStart > _input.To)
            return;

        if (estimatedStart.AddMilliseconds(durationInMs ?? 0) < _input.From)
            return;

        _onRun(new UpcomingBackupRun
        {
            DatabaseName = task.Input.OriginalDatabaseName,
            ShardNumber = task.Input.ShardNumber,
            NodeTag = _input.NodeTag,
            TaskId = task.Input.Configuration.TaskId,
            TaskName = task.Input.Configuration.Name,
            BackupKind = isFull ? BackupKind.Full : BackupKind.Incremental,
            BackupType = task.Input.Configuration.BackupType,
            ScheduledStart = scheduledStart,
            EstimatedStart = estimatedStart,
            EstimatedDurationInMs = durationInMs,
            EstimatedFromRunsCount = fromRunsCount,
            Status = status,
            Reason = reason,
            ReasonDetails = reason == UpcomingBackupReason.ServerHeld ? _input.HeldReason : null,
            IdleSince = reason == UpcomingBackupReason.DatabaseIdle ? task.Input.IdleSince : null,
            Destinations = task.Destinations
        }, task.Input.IsRequested);
    }

    private static DateTime? GetNextBackupAfter(SimulatedTask task, DateTime time, out bool isFull) =>
        task.GetNextBackupUtc(lastFullBackupUtc: time, lastIncrementalBackupUtc: time, out isFull);

    private static DateTime? GetNextBackupAfterRun(SimulatedTask task, DateTime end, out bool isFull)
    {
        var (lastFullBackupUtc, lastIncrementalBackupUtc) = BackupUtils.GetLastBackupTimes(task.Input.Configuration, task.LastFullBackup, task.LastIncrementalBackup, end);
        return task.GetNextBackupUtc(lastFullBackupUtc, lastIncrementalBackupUtc, out isFull);
    }

    private bool ScheduleNextRun(SimulatedTask task, DateTime end)
    {
        var nextBackupUtc = GetNextBackupAfterRun(task, end, out var isFull);
        if (nextBackupUtc.HasValue == false)
            return false;

        if (nextBackupUtc.Value >= end)
        {
            SetDue(task, nextBackupUtc.Value, nextBackupUtc.Value, isFull, setAt: end);
            return false;
        }

        SetDue(task, nextBackupUtc.Value, end, isFull, setAt: end);
        return true;
    }

    private void SetDue(SimulatedTask task, DateTime scheduled, DateTime due, bool isFull, DateTime setAt)
    {
        task.Scheduled = scheduled;
        task.Due = due;
        task.DueSetAt = setAt;
        task.DueIsFull = isFull || task.IsFullBackupRequired;

        if (scheduled > _input.To)
        {
            if (setAt > _input.Now + MaxTimeWindow)
                return;
        }
        else if (due > _input.To && due > setAt)
        {
            _tasksDelayedPastWindow.Add(task);
            return;
        }
        else
        {
            KeepSimulatingUntilStarted(task);
        }

        _events.Enqueue((task, EventType.Due), due);
    }

    private void KeepSimulatingUntilStarted(SimulatedTask task)
    {
        if (task.Input.IsRequested)
            _requestedTasksWithRunPlannedInWindow.Add(task);
    }

    private void SetRunning(SimulatedTask task, DateTime runningUntil)
    {
        _runningTasksPerDatabaseOrShard[task.DatabaseOrShard] = _runningTasksPerDatabaseOrShard.GetValueOrDefault(task.DatabaseOrShard) + 1;
        _loadedUntilByDatabaseOrShard[task.DatabaseOrShard] = DateTime.MaxValue;
        TakePlace(task.Input.OriginalDatabaseName);
        _events.Enqueue((task, EventType.End), runningUntil);

        if (task.Input.NextBackup != null && GetNextBackupAfterRun(task, runningUntil, out _) <= _input.To)
            KeepSimulatingUntilStarted(task);
    }

    private DateTime? GetNextEventTime(DateTime time)
    {
        DateTime? next = _events.TryPeek(out _, out var eventTime) ? eventTime : null;

        if (_input.HeldUntil > time && (next.HasValue == false || _input.HeldUntil < next.Value))
            next = _input.HeldUntil;

        return next;
    }

    private void TakePlace(string databaseName)
    {
        _runningBackupsPerDatabase[databaseName] = _runningBackupsPerDatabase.GetValueOrDefault(databaseName) + 1;
    }

    private void GiveBackPlace(string databaseName)
    {
        var runningBackups = _runningBackupsPerDatabase[databaseName] - 1;
        if (runningBackups == 0)
            _runningBackupsPerDatabase.Remove(databaseName);
        else
            _runningBackupsPerDatabase[databaseName] = runningBackups;
    }

    private enum EventType
    {
        Due,
        End
    }

    private sealed class SimulatedTask
    {
        private readonly BackupSchedule _fullBackupSchedule;
        private readonly BackupSchedule _incrementalBackupSchedule;
        private List<string> _destinations;

        public SimulatedTask(UpcomingBackupsInput.BackupTaskInput input, int queueIndex)
        {
            Input = input;
            QueueIndex = queueIndex;
            DatabaseOrShard = (input.OriginalDatabaseName, input.ShardNumber);
            _fullBackupSchedule = new BackupSchedule(input.Configuration.FullBackupFrequency);
            _incrementalBackupSchedule = new BackupSchedule(input.Configuration.IncrementalBackupFrequency);
            LastFullBackup = input.LastFullBackup;
            LastIncrementalBackup = input.LastIncrementalBackup;
            IsFullBackupRequired = input.IsFullBackupRequired;
            HasChangesSinceLastBackup = input.HasChangesSinceLastBackup;
        }

        public UpcomingBackupsInput.BackupTaskInput Input { get; }
        public int QueueIndex { get; }
        public (string DatabaseName, int? ShardNumber) DatabaseOrShard { get; }
        public List<string> Destinations => _destinations ??= Input.Configuration.GetFullBackupDestinations();
        public DateTime? LastFullBackup { get; private set; }
        public DateTime? LastIncrementalBackup { get; private set; }
        public bool IsFullBackupRequired { get; private set; }
        public DateTime Scheduled { get; set; }
        public DateTime Due { get; set; }
        public DateTime DueSetAt { get; set; }
        public bool DueIsFull { get; set; }
        public bool HasChangesSinceLastBackup { get; set; }
        public UpcomingBackupReason? Reason { get; set; }

        public BackupDurationEstimate GetDuration(bool isFull) => isFull ? Input.FullBackupDurationEstimate : Input.IncrementalBackupDurationEstimate;

        public DateTime? GetNextBackupUtc(DateTime lastFullBackupUtc, DateTime lastIncrementalBackupUtc, out bool isFull)
        {
            var nextFullBackup = _fullBackupSchedule.GetNextOccurrence(lastFullBackupUtc);
            var nextIncrementalBackup = _incrementalBackupSchedule.GetNextOccurrence(lastIncrementalBackupUtc);
            if (nextFullBackup == null && nextIncrementalBackup == null)
            {
                isFull = false;
                return null;
            }

            var nextBackup = BackupUtils.GetNextBackupDateTime(nextFullBackup, nextIncrementalBackup, delayUntil: null);
            isFull = nextBackup == nextFullBackup;
            return nextBackup.ToUniversalTime();
        }

        public void SetLastBackup(bool isFull, DateTime time)
        {
            if (isFull == false)
            {
                LastIncrementalBackup = time;
                return;
            }

            LastFullBackup = time;
            IsFullBackupRequired = false;
        }
    }

    private sealed class BackupSchedule
    {
        private readonly CrontabSchedule _frequency;
        private DateTime _calculatedFrom;
        private DateTime? _nextOccurrence;

        public BackupSchedule(string backupFrequency)
        {
            _frequency = ParseFrequency(backupFrequency);
        }

        public DateTime? GetNextOccurrence(DateTime lastBackupUtc)
        {
            if (_frequency == null)
                return null;

            var lastBackup = lastBackupUtc.ToLocalTime();
            if (_nextOccurrence.HasValue == false || lastBackup < _calculatedFrom || lastBackup >= _nextOccurrence.Value)
            {
                _calculatedFrom = lastBackup;
                _nextOccurrence = _frequency.GetNextOccurrence(lastBackup);
            }

            return _nextOccurrence;
        }

        private static CrontabSchedule ParseFrequency(string backupFrequency)
        {
            if (string.IsNullOrWhiteSpace(backupFrequency))
                return null;

            try
            {
                return CrontabSchedule.Parse(backupFrequency);
            }
            catch
            {
                return null;
            }
        }
    }
}
