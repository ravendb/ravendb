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
    private readonly UpcomingBackupsInput _input;
    private readonly Action<UpcomingBackupRun, bool> _onRun;
    private readonly int _queueLength;
    private readonly SimulatedTask[] _tasks;
    private readonly PriorityQueue<(SimulatedTask Task, EventType Type), DateTime> _events = new();
    private readonly SortedSet<int> _dueQueueIndexes = [];
    private readonly Dictionary<string, HashSet<SimulatedTask>> _dueTasksByDatabaseName = new(StringComparer.OrdinalIgnoreCase);
    private readonly HashSet<SimulatedTask> _dueTasksToCheck = [];
    private readonly HashSet<SimulatedTask> _dueTasksThatMayChange = [];
    private readonly List<SimulatedTask> _dueTasksThatMayChangeInQueueOrder = [];
    private readonly Dictionary<(string DatabaseName, int? ShardNumber), int> _runningTasksPerDatabaseOrShard = [];
    private readonly Dictionary<string, int> _runningBackupsPerDatabase = [];
    private readonly Dictionary<(string DatabaseName, int? ShardNumber), DateTime> _loadedUntilByDatabaseOrShard = [];
    private readonly Dictionary<(string DatabaseName, int? ShardNumber), List<SimulatedTask>> _tasksByDatabaseOrShard = [];
    private int _queueHeadIndex;

    public UpcomingBackupsCalculator(UpcomingBackupsInput input, Action<UpcomingBackupRun, bool> onRun)
    {
        _input = input ?? throw new ArgumentNullException(nameof(input));
        _onRun = onRun ?? throw new ArgumentNullException(nameof(onRun));
        _queueLength = input.TasksInQueueOrder.Count;
        _tasks = new SimulatedTask[_queueLength];
    }

    public void Calculate(CancellationToken token)
    {
        for (var queueIndex = 0; queueIndex < _queueLength; queueIndex++)
        {
            token.ThrowIfCancellationRequested();

            Add(_input.TasksInQueueOrder[queueIndex], queueIndex);
        }

        var time = _input.Now;
        while (time <= _input.To)
        {
            token.ThrowIfCancellationRequested();

            HandleEventsUntil(time);

            if (_input.HeldUntil.HasValue == false || time >= _input.HeldUntil.Value)
                StartDueRuns(time);
            else
                MarkDueRunsHeld();

            var nextEventTime = GetNextEventTime(time);
            if (nextEventTime.HasValue == false)
                break;

            time = nextEventTime.Value;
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

        if (taskInput.Running != null || taskInput.IsResponsible == false || taskInput.NextBackup == null)
            return;

        var nextBackup = taskInput.NextBackup;
        if (nextBackup.OriginalBackupTime.HasValue && nextBackup.DateTime == taskInput.DelayUntil)
        {
            SetDue(task, nextBackup.OriginalBackupTime.Value, nextBackup.DateTime, nextBackup.IsFull);
            task.Reason = UpcomingBackupReason.DelayedByUser;
            return;
        }

        SetDue(task, nextBackup.DateTime, nextBackup.DateTime, nextBackup.IsFull);
    }

    private void AddRunningBackup(SimulatedTask task, RunningBackupStart running)
    {
        var duration = task.GetDuration(running.IsFull);
        var expectedEnd = running.StartedAtUtc.AddMilliseconds(duration.DurationInMs ?? 0);
        var fromRunsCount = duration.FromRunsCount;
        if (duration.DurationInMs.HasValue == false || expectedEnd <= _input.Now)
        {
            expectedEnd = _input.Now + _input.BackupRunnerFrequency;
            fromRunsCount = 0;
        }

        AddRunIfShown(task, running.BackupTimeUtc, running.StartedAtUtc, running.IsFull, (long)(expectedEnd - running.StartedAtUtc).TotalMilliseconds, fromRunsCount,
            UpcomingBackupStatus.Running, reason: null);

        task.SetLastBackup(running.IsFull, running.BackupTimeUtc);
        SetRunning(task, expectedEnd);
    }

    private void AddWontRunBackups(SimulatedTask task, UpcomingBackupReason reason)
    {
        var time = _input.Now;

        while (true)
        {
            var nextBackupUtc = BackupUtils.GetNextBackupOccurrenceUtc(task.FullBackupFrequency, task.IncrementalBackupFrequency, lastFullBackupUtc: time, lastIncrementalBackupUtc: time, out var isFull);
            if (nextBackupUtc.HasValue == false || nextBackupUtc.Value > _input.To)
                return;

            AddRunIfShown(task, nextBackupUtc.Value, nextBackupUtc.Value, isFull, durationInMs: null, fromRunsCount: 0, UpcomingBackupStatus.WontRun, reason);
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

            if (task.Input.IsResponsible == false)
                continue;

            var isOverdue = ScheduleNextRun(task, eventTime);
            if (isOverdue && task.Reason == null)
                task.Reason = UpcomingBackupReason.PreviousBackupStillRunning;
        }
    }

    private void StartDueRuns(DateTime time)
    {
        if (_dueQueueIndexes.Count == 0)
            return;

        var position = 0;
        while (_runningBackupsPerDatabase.Count < _input.MaxConcurrentBackups && TryGetNextDueTask(position, out var task))
        {
            position = GetQueuePosition(task) + 1;

            if (IsSkippedWhileIdle(task, time))
                SkipWhileIdle(task, time);
            else
                Start(task, time);
        }

        foreach (var task in GetDueTasksThatMayChange())
        {
            if (IsSkippedWhileIdle(task, time))
            {
                SkipWhileIdle(task, time);
                continue;
            }

            if (_runningBackupsPerDatabase.ContainsKey(task.Input.OriginalDatabaseName))
            {
                Start(task, time);
                continue;
            }

            task.Reason = UpcomingBackupReason.ConcurrentBackupsLimit;

            if (MaySkipWhileIdle(task) == false)
                _dueTasksToCheck.Remove(task);
        }

        if (TryGetNextDueTask(fromPosition: 0, out var firstRefused))
            _queueHeadIndex = firstRefused.QueueIndex;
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

    private bool TryGetNextDueTask(int fromPosition, out SimulatedTask task)
    {
        var fromQueueIndex = _queueHeadIndex + fromPosition;
        if (fromQueueIndex < _queueLength && TryGetFirstTask(_dueQueueIndexes.GetViewBetween(fromQueueIndex, _queueLength - 1), out task))
            return true;

        var wrappedFromQueueIndex = Math.Max(fromQueueIndex - _queueLength, 0);
        if (wrappedFromQueueIndex < _queueHeadIndex && TryGetFirstTask(_dueQueueIndexes.GetViewBetween(wrappedFromQueueIndex, _queueHeadIndex - 1), out task))
            return true;

        task = null;
        return false;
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

        if (task.Reason != UpcomingBackupReason.ConcurrentBackupsLimit || MaySkipWhileIdle(task))
            _dueTasksToCheck.Add(task);
    }

    private void RemoveDueTask(SimulatedTask task)
    {
        _dueQueueIndexes.Remove(task.QueueIndex);
        _dueTasksByDatabaseName[task.Input.OriginalDatabaseName].Remove(task);
        _dueTasksToCheck.Remove(task);
    }

    private void MarkDueRunsHeld()
    {
        foreach (var queueIndex in _dueQueueIndexes)
            _tasks[queueIndex].Reason = UpcomingBackupReason.ServerHeld;
    }

    private int GetQueuePosition(SimulatedTask task) => (task.QueueIndex - _queueHeadIndex + _queueLength) % _queueLength;

    private static bool MaySkipWhileIdle(SimulatedTask task) => task.DueIsFull == false && task.Input.IsDatabaseIdle && task.HasChangesSinceLastBackup == false;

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
            if (task.IsWaitingToRun && (task.DueIsFull || task.HasChangesSinceLastBackup) && task.Due - unloadTime <= _input.KeepIdleDatabaseLoadedBeforeBackup)
                return true;
        }

        return false;
    }

    private void Start(SimulatedTask task, DateTime time)
    {
        RemoveDueTask(task);

        if (task.Input.AreOngoingTasksDisabledByMarker)
        {
            RefuseByMarker(task, time);
            return;
        }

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
        task.IsWaitingToRun = false;
        task.HasChangesSinceLastBackup = false;
        SetRunning(task, time.AddMilliseconds(duration.DurationInMs ?? 0));
    }

    private void RefuseByMarker(SimulatedTask task, DateTime time)
    {
        AddRunIfShown(task, task.Scheduled, task.Scheduled, task.DueIsFull, durationInMs: null, fromRunsCount: 0, UpcomingBackupStatus.WontRun,
            UpcomingBackupReason.TasksDisabledByMarker);

        task.Reason = null;
        task.IsWaitingToRun = false;

        if (_runningTasksPerDatabaseOrShard.ContainsKey(task.DatabaseOrShard) == false)
            _loadedUntilByDatabaseOrShard[task.DatabaseOrShard] = time + task.Input.MaxIdleTime;

        var nextBackupUtc = BackupUtils.GetNextBackupOccurrenceUtc(task.FullBackupFrequency, task.IncrementalBackupFrequency, lastFullBackupUtc: time, lastIncrementalBackupUtc: time, out var isFull);
        if (nextBackupUtc.HasValue)
            SetDue(task, nextBackupUtc.Value, nextBackupUtc.Value, isFull);
    }

    private void SkipWhileIdle(SimulatedTask task, DateTime time)
    {
        RemoveDueTask(task);

        AddRunIfShown(task, task.Scheduled, time, isFull: false, durationInMs: null, fromRunsCount: 0, UpcomingBackupStatus.WillLikelyBeSkipped, UpcomingBackupReason.DatabaseIdle);

        task.SetLastBackup(isFull: false, task.Due);
        task.IsWaitingToRun = false;

        var isOverdue = ScheduleNextRun(task, time);
        if (isOverdue == false)
            task.Reason = null;
    }

    private void AddRunIfShown(SimulatedTask task, DateTime scheduledStart, DateTime estimatedStart, bool isFull, long? durationInMs, int fromRunsCount,
        UpcomingBackupStatus status, UpcomingBackupReason? reason)
    {
        if (task.Input.IsRequested == false && task.Input.CountsForOverlaps == false)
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

    private bool ScheduleNextRun(SimulatedTask task, DateTime end)
    {
        var (lastFullBackupUtc, lastIncrementalBackupUtc) = BackupUtils.GetLastBackupTimes(task.Input.Configuration, task.LastFullBackup, task.LastIncrementalBackup, end);
        var nextBackupUtc = BackupUtils.GetNextBackupOccurrenceUtc(task.FullBackupFrequency, task.IncrementalBackupFrequency, lastFullBackupUtc, lastIncrementalBackupUtc, out var isFull);
        if (nextBackupUtc.HasValue == false)
            return false;

        if (nextBackupUtc.Value >= end)
        {
            SetDue(task, nextBackupUtc.Value, nextBackupUtc.Value, isFull);
            return false;
        }

        SetDue(task, nextBackupUtc.Value, end, isFull);
        return true;
    }

    private void SetDue(SimulatedTask task, DateTime scheduled, DateTime due, bool isFull)
    {
        task.Scheduled = scheduled;
        task.Due = due;
        task.DueIsFull = isFull;
        task.IsWaitingToRun = true;
        _events.Enqueue((task, EventType.Due), due);
    }

    private void SetRunning(SimulatedTask task, DateTime runningUntil)
    {
        _runningTasksPerDatabaseOrShard[task.DatabaseOrShard] = _runningTasksPerDatabaseOrShard.GetValueOrDefault(task.DatabaseOrShard) + 1;
        _loadedUntilByDatabaseOrShard[task.DatabaseOrShard] = DateTime.MaxValue;
        TakePlace(task.Input.OriginalDatabaseName);
        _events.Enqueue((task, EventType.End), runningUntil);
    }

    private DateTime? GetNextEventTime(DateTime time)
    {
        DateTime? next = _events.TryPeek(out _, out var eventTime) ? eventTime : null;

        if (_input.HeldUntil.HasValue && _input.HeldUntil.Value > time && (next.HasValue == false || _input.HeldUntil.Value < next.Value))
            next = _input.HeldUntil.Value;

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
        public SimulatedTask(UpcomingBackupsInput.BackupTaskInput input, int queueIndex)
        {
            Input = input;
            QueueIndex = queueIndex;
            DatabaseOrShard = (input.OriginalDatabaseName, input.ShardNumber);
            Destinations = UpcomingBackupDestination.GetDestinations(input.Configuration);
            FullBackupFrequency = BackupUtils.ParseBackupFrequency(input.Configuration.FullBackupFrequency);
            IncrementalBackupFrequency = BackupUtils.ParseBackupFrequency(input.Configuration.IncrementalBackupFrequency);
            LastFullBackup = input.LastFullBackup;
            LastIncrementalBackup = input.LastIncrementalBackup;
            HasChangesSinceLastBackup = input.HasChangesSinceLastBackup;
        }

        public UpcomingBackupsInput.BackupTaskInput Input { get; }
        public int QueueIndex { get; }
        public (string DatabaseName, int? ShardNumber) DatabaseOrShard { get; }
        public List<UpcomingBackupDestination> Destinations { get; }
        public CrontabSchedule FullBackupFrequency { get; }
        public CrontabSchedule IncrementalBackupFrequency { get; }
        public DateTime? LastFullBackup { get; private set; }
        public DateTime? LastIncrementalBackup { get; private set; }
        public DateTime Scheduled { get; set; }
        public DateTime Due { get; set; }
        public bool DueIsFull { get; set; }
        public bool IsWaitingToRun { get; set; }
        public bool HasChangesSinceLastBackup { get; set; }
        public UpcomingBackupReason? Reason { get; set; }

        public BackupDurationEstimate GetDuration(bool isFull) => isFull ? Input.FullBackupDurationEstimate : Input.IncrementalBackupDurationEstimate;

        public void SetLastBackup(bool isFull, DateTime time)
        {
            if (isFull)
                LastFullBackup = time;
            else
                LastIncrementalBackup = time;
        }
    }
}
