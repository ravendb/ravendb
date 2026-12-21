using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Client.Exceptions.Database;
using Raven.Client.Extensions;
using Raven.Client.Json.Serialization;
using Raven.Client.ServerWide.Operations;
using Raven.Client.Util;
using Raven.Server.Documents;
using Raven.Server.Documents.Operations;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Logging;
using Raven.Server.NotificationCenter.Notifications;
using Raven.Server.NotificationCenter.Notifications.Details;
using Raven.Server.Rachis;
using Raven.Server.ServerWide.Backups.Policies.Database;
using Raven.Server.ServerWide.Backups.Policies.Server;
using Raven.Server.ServerWide.Commands;
using Raven.Server.ServerWide.Commands.PeriodicBackup;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Sparrow.Json;
using Sparrow.Logging;
using Sparrow.Server.Logging;
using Sparrow.Server.Utils;
using Sparrow.Utils;
using static Raven.Server.ServerWide.Backups.BackupDecisionTracker;
using Exception = System.Exception;

namespace Raven.Server.ServerWide.Backups;

public partial class ServerBackupRunner : IDisposable
{

    private readonly ServerStore _serverStore;

    private PoolOfThreads.LongRunningWork _thread;

    private readonly ConcurrentQueue<DatabaseBackupState> _backupQueue = new();

    private readonly ManualResetEventSlim _wakeUp = new(false);

    private static readonly TimeSpan MaxWaitBeforeNextRun = TimeSpan.FromMilliseconds(int.MaxValue);

    internal readonly ConcurrentDictionary<string, ConcurrentDictionary<long, DatabaseBackupState>> BackupsPerDatabasePerTaskId = new(StringComparer.OrdinalIgnoreCase);

    internal const string ConcurrentBackupDetail = "ConcurrentBackup";

    private List<IServerBackupPolicy> _serverBackupPolicies;

    private List<ServerHealthBackupPolicy> _serverHealthPolicies;

    private List<IDatabaseBackupPolicy> _databaseBackupPolicies;

    private List<IDatabaseBackupPolicy> _afterDatabaseLoadPolicies;

    private readonly RavenLogger _logger;

    internal readonly BackupDecisionTracker Decisions;

    public ConcurrentBackupsCounter ConcurrentBackups { get; private set; }

    private readonly ConcurrentDictionary<string, IdleDatabaseSnapshot> _idleDatabases = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, bool> _disableOngoingTasksMarkers = new(StringComparer.OrdinalIgnoreCase);

    private readonly ConcurrentDictionary<string, long> _databasesToTrackAgain = new(StringComparer.OrdinalIgnoreCase);

    public ServerBackupRunner(ServerStore serverStore)
    {
        _serverStore = serverStore;
        _logger = RavenLogManager.Instance.GetLoggerForServer<ServerBackupRunner>();
        Decisions = new BackupDecisionTracker(this, serverStore, _logger);
    }

    public void Initialize()
    {
        ConcurrentBackups = new ConcurrentBackupsCounter(_serverStore);

        Decisions.Start();
        ConcurrentBackups.RunningBackupsChanged += OnRunningBackupsChanged;
        _serverStore.DatabasesLandlord.OnDatabaseLoaded += OnDatabaseLoaded;

        _serverHealthPolicies =
        [
            new ServerCpuCreditsPolicy(),
            new ServerLowMemoryPolicy(),
            new ServerHighDirtyMemoryPolicy()
        ];

        _serverBackupPolicies =
        [
            ServerStartupPolicy.Instance,
            .. _serverHealthPolicies
        ];

        _databaseBackupPolicies =
        [
            BackupRunningPolicy.Instance,
            BackupDisabledPolicy.Instance,
            DatabaseExistsPolicy.Instance,
            BackupShouldRunOnThisNodePolicy.Instance,
            BackupTimePolicy.Instance,
            DatabaseStatePolicy.Instance,
            new NoChangesPolicy(this),
            DatabaseLoadedPolicy.Instance
        ];

        _afterDatabaseLoadPolicies =
        [
            BackupDisabledPolicy.Instance,
            DatabaseExistsPolicy.Instance,
            BackupShouldRunOnThisNodePolicy.Instance,
            DisableOngoingTasksPolicy.Instance
        ];

        _thread = PoolOfThreads.GlobalRavenThreadPool.LongRunning(Run, null, ThreadNames.ForServerBackupRunner());
    }

    private void RegisterNewBackup(DatabaseBackupState backupState)
    {
        if (BackupsPerDatabasePerTaskId.TryGetValue(backupState.DatabaseName, out var backupStates) &&
            backupStates.TryAdd(backupState.Configuration.TaskId, backupState))
            Enqueue(backupState);
    }

    private void Run(object state)
    {
        var waitHandles = new[] { _serverStore.ServerShutdown.WaitHandle, _wakeUp.WaitHandle };
        var isFirstPass = true;
        var waitBeforeNextRun = _serverStore.Configuration.Backup.BackupRunnerFrequency.AsTimeSpan;

        while (_serverStore.ServerShutdown.IsCancellationRequested == false)
        {
            List<DatabaseBackupState> skippedIncrementalBackups = null;

            try
            {
                if (isFirstPass == false)
                {
                    WaitHandle.WaitAny(waitHandles, waitBeforeNextRun < MaxWaitBeforeNextRun ? waitBeforeNextRun : MaxWaitBeforeNextRun);
                    _wakeUp.Reset();

                    if (_serverStore.ServerShutdown.IsCancellationRequested)
                        return;
                }

                isFirstPass = false;
                waitBeforeNextRun = _serverStore.Configuration.Backup.BackupRunnerFrequency.AsTimeSpan;

                _forTestingPurposes?.BeforeRunnerPass?.Invoke();

                TrackFailedDatabasesAgain();

                DatabaseBackupState firstState = null;
                DatabaseBackupState firstRefusedState = null;
                IServerBackupPolicy failedServerPolicy = null;
                var now = _serverStore.Server.Time.GetUtcNow();
                skippedIncrementalBackups = new List<DatabaseBackupState>();

                while (_serverStore.ServerShutdown.IsCancellationRequested == false &&
                       _backupQueue.Count > 0 &&
                       _backupQueue.TryPeek(out var backupState) &&
                       backupState != firstState &&
                       AreAllServerPoliciesCompliant(now, backupState, out failedServerPolicy) &&
                       _backupQueue.TryDequeue(out backupState))
                {
                    backupState.InQueue.Lower();

                    if (backupState.Stale) // cleanup
                        continue;

                    firstState ??= backupState;

                    try
                    {
                        if (AreAllDatabasePoliciesCompliant(backupState, now, out var failedPolicy))
                        {
                            if (TryTakeConcurrentBackupsPlace(backupState, now, afterRefusal: firstRefusedState != null))
                                RunScheduledBackup(backupState, now);
                            else
                                firstRefusedState ??= backupState;
                        }
                        else if (failedPolicy is NoChangesPolicy && TryStartStatusUpdate(backupState))
                            skippedIncrementalBackups.Add(backupState);
                    }
                    catch (Exception e)
                    {
                        if (_logger.IsWarnEnabled)
                            _logger.Warn($"Could not process the scheduled backup of {backupState}.", e);
                    }

                    Enqueue(backupState); // so it will go to the end of the queue which is useful when max number of concurrent backups is set
                }

                MoveToHeadOfQueue(firstRefusedState);

                var statusUpdates = skippedIncrementalBackups;
                skippedIncrementalBackups = null;
                SaveSkippedIncrementalBackups(statusUpdates);

                Decisions.RefreshSummary();

                waitBeforeNextRun = GetWaitBeforeNextRun(failedServerPolicy, concurrentBackupsLimitReached: firstRefusedState != null);
            }
            catch (Exception e)
            {
                if (skippedIncrementalBackups != null)
                {
                    foreach (var backupState in skippedIncrementalBackups)
                        backupState.StatusUpdateInProgress.Lower();
                }

                if (_logger.IsErrorEnabled)
                    _logger.Error($"A pass of the server backup runner failed due to an unexpected error, the runner will check again in {waitBeforeNextRun}.", e);

                _serverStore.NotificationCenter.Add(AlertRaised.Create(
                    null,
                    "Server Backup Runner",
                    $"A pass of the server backup runner failed unexpectedly. The runner will check again in {waitBeforeNextRun}.",
                    AlertReason.PeriodicBackup,
                    NotificationSeverity.Error,
                    key: nameof(ServerBackupRunner),
                    details: new ExceptionDetails(e)));
            }
        }
    }

    private void RunScheduledBackup(DatabaseBackupState backupState, DateTime now)
    {
        var nextBackup = backupState.NextBackup;
        if (nextBackup == null || backupState.Running.Raise() == false)
        {
            ConcurrentBackups.GiveBackPlace(backupState.OriginalDatabaseName);
            return;
        }

        var startTimeInUtc = BackupUtils.GetBackupStartTime(now, nextBackup.DateTime, _serverStore.Configuration.Backup.BackupRunnerFrequency.AsTimeSpan);
        backupState.RunningStart = new RunningBackupStart(now, nextBackup.IsFull, startTimeInUtc);
        backupState.ResetCancelReason();

        _ = Task.Run(async () =>
        {
            DocumentDatabase database;

            try
            {
                var result = _serverStore.DatabasesLandlord.TryGetOrCreateDatabase(backupState.DatabaseName);
                if (result.DatabaseStatus != DatabasesLandlord.DatabaseSearchResult.Status.Database)
                {
                    FinishRunning(backupState, BackupDecisionCategory.Cancelled, CancelReasonTaskDeleted, GetCancelReasonText(CancelReasonTaskDeleted));
                    return;
                }

                database = await result.DatabaseTask;
            }
            catch (Exception e)
            {
                OnDatabaseLoadFailure(backupState, nextBackup.IsFull, startTimeInUtc, e);
                return;
            }

            long operationId;

            try
            {
                if (ReferenceEquals(GetDatabaseStateByTaskId(backupState.DatabaseName, backupState.Configuration.TaskId), backupState) == false)
                {
                    FinishRunning(backupState, BackupDecisionCategory.Cancelled, CancelReasonTaskDeleted, GetCancelReasonText(CancelReasonTaskDeleted));
                    return;
                }

                if (CanStartAfterDatabaseLoad(backupState, out var category, out var detail, out var reason) == false)
                {
                    FinishRunning(backupState, category, detail, reason);
                    return;
                }

                operationId = database.Operations.GetNextOperationId();
            }
            catch (Exception e)
            {
                OnBackupStartFailure(backupState, nextBackup.IsFull, startTimeInUtc, BackupTrigger.Scheduled, e);
                FinishRunning(backupState, BackupDecisionCategory.Failed, detail: null, GetFailureReason(e), reschedule: true);
                return;
            }

            StartBackup(database, backupState, nextBackup.IsFull, startTimeInUtc, operationId, isBackupNow: false);
        });
    }

    private bool StartBackup(DocumentDatabase database, DatabaseBackupState backupState, bool isFullBackup, DateTime startTimeInUtc, long operationId, bool isBackupNow)
    {
        var trigger = isBackupNow ? BackupTrigger.BackupNow : BackupTrigger.Scheduled;

        try
        {
            if (TryGetTestingStuff(backupState.DatabaseName, out var startFailureTestingStuff) && startFailureTestingStuff.SimulateFailedBackupStart)
                throw new InvalidOperationException(nameof(TestingStuffInternal.SimulateFailedBackupStart));

            var localBackupStatus = backupState.BackupStatus = backupState.GetMostUpdatedLocalBackupStatus(inMemoryBackupStatus: backupState.BackupStatus);
            var backupToLocalFolder = BackupConfiguration.CanBackupUsing(backupState.Configuration.LocalSettings);
            if (BackupUtils.IsFullBackupRequired(localBackupStatus, backupState.Configuration))
                isFullBackup = true;

            backupState.StartTimeInUtc = startTimeInUtc;
            backupState.RunningStart = backupState.RunningStart with { IsFull = isFullBackup };

            var backupTypeText = GetBackupTypeText(isFullBackup, backupState.Configuration.BackupType);

            var backupParameters = new BackupParameters
            {
                RetentionPolicy = backupState.Configuration.RetentionPolicy,
                StartTimeUtc = backupState.StartTimeInUtc,
                BackupStatus = backupState.BackupStatus,
                Trigger = trigger,
                IsFullBackup = isFullBackup,
                BackupToLocalFolder = backupToLocalFolder,
                TempBackupPath = BackupUtils.GetBackupTempPath(database.Configuration, "PeriodicBackupTemp", out _),
                OperationId = operationId,
                Name = backupState.Configuration.Name
            };

            var backupTask = BackupUtils.GetBackupTask(database, backupParameters, backupState.Configuration, token: null, backupState.Logger, _forTestingPurposes);

            if (TryPublishRunningBackup(backupState, operationId, backupTask.TaskCancelToken, isBackupNow) == false)
            {
                backupTask.TaskCancelToken.Dispose();

                var cancelReason = BackupDisabledPolicy.IsDisabled(backupState.Configuration, out _, out _) ? CancelReasonDisabled : CancelReasonTaskDeleted;
                FinishRunning(backupState, BackupDecisionCategory.Cancelled, cancelReason, GetCancelReasonText(cancelReason));
                return false;
            }

            var tcs = new TaskCompletionSource<IOperationResult>(TaskCreationOptions.RunContinuationsAsynchronously);

            backupState.AddToDecisionLog(BackupDecisionCategory.Started, detail: null, reason: null, DateTime.UtcNow);

            var task = database.Operations.AddLocalOperation(
                operationId,
                OperationType.DatabaseBackup,
                $"{backupTypeText} Periodic Backup '{backupState.Configuration.Name} ({backupState.Configuration.TaskId})' for database '{backupState.DatabaseName}'.",
                detailedDescription: null,
                taskFactory: onProgress => StartBackupThread(database, backupState, backupTask, tcs, onProgress),
                token: backupTask.TaskCancelToken);

            _ = task.ContinueWith(_ => backupTask.TaskCancelToken.Dispose());

            return true;
        }
        catch (Exception e)
        {
            OnBackupStartFailure(backupState, isFullBackup, startTimeInUtc, trigger, e);
            FinishRunning(backupState, BackupDecisionCategory.Failed, detail: null, GetFailureReason(e), reschedule: true);

            if (isBackupNow)
                throw;

            return false;
        }
    }

    private void OnBackupStartFailure(DatabaseBackupState backupState, bool isFullBackup, DateTime startTimeInUtc, BackupTrigger trigger, Exception e)
    {
        if (_logger.IsErrorEnabled)
            _logger.Error($"Could not start backup for {backupState}.", e);

        try
        {
            backupState.BackupStatus = backupState.GetMostUpdatedLocalBackupStatus(backupState.BackupStatus);
            backupState.BackupStatus.Version++;
            backupState.BackupStatus.Error = new Error { Exception = e.ToString(), At = DateTime.UtcNow };
            backupState.BackupStatus.IsFull = isFullBackup;
            backupState.BackupStatus.NodeTag = _serverStore.NodeTag;
            if (isFullBackup)
                backupState.BackupStatus.LastFullBackupInternal = startTimeInUtc;
            else
                backupState.BackupStatus.LastIncrementalBackupInternal = startTimeInUtc;

            BackupUtils.SaveBackupStatus(backupState.BackupStatus, backupState.DatabaseName, _serverStore, backupState.Logger);

            var historyEntry = BackupHistoryEntry.CreateForInterruptedBackup(backupState.BackupStatus, startTimeInUtc,
                isFullBackup: isFullBackup || backupState.BackupStatus.LastFullBackup == null, durationInMs: 0, _serverStore.NodeTag,
                backupState.Configuration.Name, trigger, error: e.ToString());
            BackupHistoryStorage.UpdateBackupHistory(backupState.DatabaseName, _serverStore, backupState.Configuration.TaskId, historyEntry, backupResult: null, onProgress: null, backupState.Logger, operationCancelToken: null);

            AddDatabaseAlert(backupState.DatabaseName, AlertRaised.Create(
                backupState.DatabaseName,
                $"Failed to start the backup task: '{backupState.Configuration.Name}'",
                "The next backup will be rescheduled",
                AlertReason.PeriodicBackup, NotificationSeverity.Error, key: backupState.DatabaseName, details: new ExceptionDetails(e)));
        }
        catch (Exception reportError)
        {
            if (_logger.IsErrorEnabled)
                _logger.Error($"Failed to report backup start-failure for {backupState}.", reportError);
        }
    }

    private static string GetFailureReason(Exception e)
    {
        var messages = new List<string>();
        for (var current = e; current != null; current = current.InnerException)
        {
            if (messages.Contains(current.Message) == false)
                messages.Add(current.Message);
        }

        return string.Join(" -> ", messages);
    }

    private void FinishRunning(DatabaseBackupState backupState, BackupDecisionCategory category, string detail, string reason, bool reschedule = false, TimeSpan? elapsed = null)
    {
        backupState.AddToDecisionLog(category, detail, reason, DateTime.UtcNow);

        if (TryGetTestingStuff(backupState.DatabaseName, out var value))
        {
            value.HoldBackupFromFinishing?.WaitOne();
        }

        var runningBackupStatus = backupState.RunningBackupStatus;

        if (TryGetBackupStates(backupState.DatabaseName, out var backupStates))
        {
            lock (backupStates)
            {
                try
                {
                    if (backupState.Stale)
                        backupState.NextBackup = null;
                    else if (reschedule || backupState.NextBackup == null)
                        backupState.NextBackup = backupState.GetNextBackupIfActive(backupState.BackupStatus, out _);
                }
                catch (Exception e)
                {
                    backupState.NextBackup = null;
                    TrackAgainOnNextPass(backupState.DatabaseName);

                    if (_logger.IsWarnEnabled)
                        _logger.Warn($"Failed to schedule the next backup for {backupState}, it will be calculated again on the next pass.", e);
                }

                backupState.RunningTask = null;
                backupState.RunningBackupStatus = null;
                backupState.RunningCancel = null;
                backupState.RunningStart = null;
            }
        }

        try
        {
            ConcurrentBackups.FinishBackup(backupState.OriginalDatabaseName, backupState.Configuration.Name, runningBackupStatus, elapsed, backupState.Logger);
        }
        catch (Exception e)
        {
            if (_logger.IsWarnEnabled)
                _logger.Warn($"Failed to give back the concurrent backups place of {backupState}.", e);
        }
        finally
        {
            backupState.Running.Lower();
        }
    }

    public long StartBackupNowTask(DocumentDatabase database, long taskId, bool isFullBackup, long operationId, DateTime? startTimeUtc = null, bool ignoreConcurrencyLimit = false)
    {
        if (TryGetBackupStates(database.Name, out var backupStates) == false || backupStates.TryGetValue(taskId, out var backupState) == false)
            throw new InvalidOperationException($"Backup task id: {taskId} doesn't exist");

        var now = DateTime.UtcNow;

        if (DisableOngoingTasksPolicy.Instance.CanDoBackup(context: null, _serverStore, backupState, now, out var reason, out var category) == false)
        {
            backupState.AddToDecisionLog(category, DisableOngoingTasksPolicy.Instance.Name, reason, now);
            throw new InvalidOperationException($"Backup task is disabled via marker file for database '{database.Name}'.");
        }

        lock (backupStates)
        {
            if (BackupRunningPolicy.Instance.CanDoBackup(context: null, _serverStore, backupState, now, out reason, out category) == false || backupState.Running.Raise() == false)
            {
                var exception = CreateBackupAlreadyRunningException(backupState);
                backupState.AddToDecisionLog(category, BackupRunningPolicy.Instance.Name, reason ?? exception.Message, now);

                if (backupState.Logger.IsWarnEnabled)
                    backupState.Logger.Warn(exception.Message);

                throw exception;
            }
        }

        try
        {
            CheckServerHealthBeforeBackup(backupState.Configuration.Name, backupState);
        }
        catch
        {
            backupState.Running.Lower();
            throw;
        }

        try
        {
            ConcurrentBackups.TakePlace(backupState.OriginalDatabaseName, backupState.Configuration.Name, backupState.Logger, ignoreConcurrencyLimit);
        }
        catch (Exception e)
        {
            if (e is ConcurrentBackupsLimitReachedException)
                backupState.AddToDecisionLog(BackupDecisionCategory.Waiting, ConcurrentBackupDetail, e.Message, now);

            backupState.Running.Lower();
            throw;
        }

        var startedAtUtc = SystemTime.UtcNow;
        var backupTimeUtc = startTimeUtc ?? startedAtUtc;
        backupState.RunningStart = new RunningBackupStart(startedAtUtc, isFullBackup, backupTimeUtc);
        backupState.ResetCancelReason();

        if (StartBackup(database, backupState, isFullBackup, backupTimeUtc, operationId, isBackupNow: true) == false)
            throw new InvalidOperationException($"Backup task id: {taskId} was disabled or removed while its backup was starting");

        return operationId;
    }

    internal void CheckServerHealthBeforeBackup(string backupName, DatabaseBackupState backupState = null)
    {
        foreach (var policy in _serverHealthPolicies)
        {
            if (policy.IsServerUnhealthy(_serverStore) == false)
                continue;

            var message = $"Failed to start Backup Task: '{backupName}'. The task cannot run because {policy.StartFailureReason}.";
            backupState?.AddToDecisionLog(BackupDecisionCategory.HeldBack, policy.Name, message, DateTime.UtcNow);
            throw new BackupDelayException(message);
        }
    }

    private Task<IOperationResult> StartBackupThread(DocumentDatabase database, DatabaseBackupState backupState, BackupTask backupTask, TaskCompletionSource<IOperationResult> tcs, Action<IOperationProgress> onProgress)
    {
        var threadName = $"Backup task {backupState.Configuration.Name} for database '{database.Name}'";

        try
        {
            PoolOfThreads.GlobalRavenThreadPool.LongRunning(_ => RunBackupThread(database, backupState, backupTask, threadName, tcs, onProgress), null, ThreadNames.ForBackupTask(threadName,
                database.Name, backupState.Configuration.Name));
        }
        catch (Exception e)
        {
            FinishRunning(backupState, BackupDecisionCategory.Failed, detail: null, GetFailureReason(e), reschedule: true);
            tcs.TrySetException(e);
        }

        return tcs.Task;
    }

    private void RunBackupThread(DocumentDatabase database, DatabaseBackupState backupState, BackupTask backupTask, string threadName, TaskCompletionSource<IOperationResult> tcs, Action<IOperationProgress> onProgress)
    {
        var runningBackupStatus = new PeriodicBackupStatus
        {
            TaskId = backupState.Configuration.TaskId,
            BackupType = backupState.Configuration.BackupType,
            LastEtag = backupState.BackupStatus.LastEtag,
            LastRaftIndex = backupState.BackupStatus.LastRaftIndex,
            LastFullBackup = backupState.BackupStatus.LastFullBackup,
            LastIncrementalBackup = backupState.BackupStatus.LastIncrementalBackup,
            LastFullBackupInternal = backupState.BackupStatus.LastFullBackupInternal,
            LastIncrementalBackupInternal = backupState.BackupStatus.LastIncrementalBackupInternal,
            IsFull = backupTask._isFullBackup,
            LocalBackup = backupState.BackupStatus.LocalBackup,
            LastOperationId = backupState.BackupStatus.LastOperationId,
            FolderName = backupState.BackupStatus.FolderName,
            LastDatabaseChangeVector = backupState.BackupStatus.LastDatabaseChangeVector
        };

        backupState.RunningBackupStatus = runningBackupStatus;

        try
        {
            ThreadHelper.TrySetThreadPriority(ThreadPriority.BelowNormal, threadName, _logger);
            NativeMemory.EnsureRegistered();

            using (database.PreventFromUnloadingByIdleOperations())
            {
                BackupResult backupResult = backupTask.RunPeriodicBackup(onProgress, backupState, tcs.Task, ref runningBackupStatus);

                backupState.BackupStatus = runningBackupStatus;

                FinishRunning(backupState, BackupDecisionCategory.Completed, detail: null, reason: null, reschedule: true, elapsed: backupResult?.Elapsed);
                tcs.SetResult(backupResult);
            }

            if (RavenLogManager.Instance.IsAuditEnabled)
            {
                using (_serverStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
                {
                    var backupKind = backupTask._isFullBackup ? BackupKind.Full : BackupKind.Incremental;
                    var configurationString = context.ReadObject(backupState.Configuration.ToAuditJson(), nameof(PeriodicBackupConfiguration)).ToString();
                    RavenLogManager.Instance.GetAuditLoggerForDatabase(database.Name).Audit($"BACKUP {backupKind} backup executed automatically as scheduled with configuration: '{configurationString}'");
                }
            }
        }
        catch (Exception e) when (tcs.Task.IsCompleted)
        {
            if (_logger.IsErrorEnabled)
                _logger.Error($"Failed after the backup thread completed: '{backupState.Configuration.Name}'", e);
        }
        catch (Exception e) when (e.ExtractSingleInnerException() is OperationCanceledException oce)
        {
            var inMemoryBackupStatus = GetDatabaseStateByTaskId(backupState.DatabaseName, backupState.Configuration.TaskId);
            if (inMemoryBackupStatus != null)
            {
                runningBackupStatus.DelayUntil = inMemoryBackupStatus.BackupStatus.DelayUntil;
                runningBackupStatus.OriginalBackupTime = inMemoryBackupStatus.BackupStatus.OriginalBackupTime;
            }

            if (_logger.IsInfoEnabled)
                _logger.Info($"Canceled the backup thread: '{backupState.Configuration.Name}'", oce);

            backupState.BackupStatus = runningBackupStatus;

            var cancelReason = GetCancelReason(backupState, database);
            FinishRunning(backupState, BackupDecisionCategory.Cancelled, cancelReason, GetCancelReasonText(cancelReason), reschedule: true);
            tcs.SetCanceled();
        }
        catch (Exception e)
        {
            if (_logger.IsErrorEnabled)
                _logger.Error($"Failed to run the backup thread: '{backupState.Configuration.Name}'", e);

            backupState.BackupStatus = runningBackupStatus;

            FinishRunning(backupState, BackupDecisionCategory.Failed, detail: null, GetFailureReason(e.ExtractSingleInnerException()), reschedule: true);
            tcs.SetException(e);
        }
    }

    public async Task DelayAsync(string databaseName, long operationId, DateTime delayUntil, CancellationToken token)
    {
        if (TryGetBackupStates(databaseName, out var backupStates) == false)
            throw new InvalidOperationException($"Fail to delay backup task with operationId '{operationId}',  the operation with that number isn't registered");

        foreach (var databaseBackupState in backupStates)
        {
            var runningTask = databaseBackupState.Value.RunningTask;
            if (runningTask == null || runningTask.Id != operationId)
                continue;

            var nextBackup = databaseBackupState.Value.CalculateNextBackup(databaseBackupState.Value.BackupStatus, raiseAlerts: false);

            var originalBackupTime = nextBackup != null && delayUntil > nextBackup.DateTime
                ? nextBackup.DateTime
                : databaseBackupState.Value.StartTimeInUtc;

            var command = new DelayBackupCommand(databaseName, RaftIdGenerator.NewId())
            {
                TaskId = databaseBackupState.Key,
                DelayUntil = delayUntil,
                OriginalBackupTime = originalBackupTime
            };

            try
            {
                (long index, _) = await _serverStore.SendToLeaderAsync(command);
                await _serverStore.WaitForCommitIndexChange(RachisConsensus.CommitIndexModification.GreaterOrEqual, index);
            }
            catch (Exception e)
            {
                if (_logger.IsWarnEnabled)
                {
                    var msg =
                        $"Fail to delay backup task with task id '{operationId}' cluster-wide, the task was delayed until '{delayUntil}' UTC only on the current node.";

                    _logger.Warn(msg, e);
                }
            }
            databaseBackupState.Value.BackupStatus.DelayUntil = delayUntil;
            databaseBackupState.Value.BackupStatus.OriginalBackupTime = originalBackupTime;
            databaseBackupState.Value.NextBackup = databaseBackupState.Value.GetNextBackupIfActive(databaseBackupState.Value.BackupStatus, out string _);

            if (TryGetTestingStuff(databaseName, out var testingStuffInternal))
            {
                testingStuffInternal.OnBackupTaskRunHoldBackupExecution?.SetResult(null);
            }

            databaseBackupState.Value.SetCancelReason(CancelReasonDelay);

            var database = await _serverStore.DatabasesLandlord.TryGetOrCreateDatabase(databaseBackupState.Value.DatabaseName).DatabaseTask;
            await database.Operations.KillOperationAsync(operationId, token);

            try
            {
                await runningTask.Task;
            }
            catch
            {
                // task has ended, nothing we can do here
            }

            return;
        }

        throw new InvalidOperationException($"Fail to delay backup task with task id '{operationId}', the operation with that number isn't registered");
    }

    public PeriodicBackupStatus GetMostUpdatedClusterBackupStatus(string databaseName, long taskId)
    {
        PeriodicBackupStatus inMemoryBackupStatus = null;
        var databaseBackupState = GetDatabaseStateByTaskId(databaseName, taskId);
        if (databaseBackupState != null)
        {
            inMemoryBackupStatus = databaseBackupState.BackupStatus;
        }

        if (TryGetTestingStuff(databaseName, out var testingStuffInternal))
        {
            if (testingStuffInternal.BackupStatusFromMemoryOnly)
                return inMemoryBackupStatus;
        }

        using (_serverStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (context.OpenReadTransaction())
        {
            var backupStatus = BackupUtils.GetBackupStatusFromCluster(context, databaseName, taskId);
            return BackupUtils.ComparePeriodicBackupStatus(taskId, backupStatus, inMemoryBackupStatus);
        }
    }

    public Task OnClusterDatabaseChanged(string databaseName, long index, string type, DatabasesLandlord.ClusterDatabaseChangeType changeType, object changeState)
    {
        try
        {
            switch (changeType)
            {
                case DatabasesLandlord.ClusterDatabaseChangeType.RecordChanged:
                case DatabasesLandlord.ClusterDatabaseChangeType.RecordRestored:
                    UpdateBackupTrackingOrRetryLater(databaseName);
                    break;

                case DatabasesLandlord.ClusterDatabaseChangeType.ValueChanged:
                    switch (type)
                    {
                        case nameof(UpdateResponsibleNodeForTasksCommand):
                            UpdateBackupTrackingOrRetryLater(databaseName);
                            break;

                        case nameof(DelayBackupCommand):
                            ApplyDelay(databaseName, (DelayBackupCommand.DelayBackupCommandState)changeState);
                            break;
                    }
                    break;
            }
        }
        catch (Exception e)
        {
            if (_logger.IsWarnEnabled)
                _logger.Warn($"Failed to update the backup tasks of database '{databaseName}' after '{type}' (index {index}).", e);
        }

        return Task.CompletedTask;
    }

    private void ApplyDelay(string databaseName, DelayBackupCommand.DelayBackupCommandState state)
    {
        var databaseBackupState = GetDatabaseStateByTaskId(databaseName, state.TaskId);
        if (databaseBackupState == null)
            return;

        databaseBackupState.BackupStatus ??= new PeriodicBackupStatus { TaskId = state.TaskId };
        databaseBackupState.BackupStatus.DelayUntil = state.DelayUntil;
        databaseBackupState.BackupStatus.OriginalBackupTime = state.OriginalBackupTime;
    }

    private void ApplyDatabaseRecordInternal(ClusterOperationContext context, string databaseName,
        ConcurrentDictionary<long, DatabaseBackupState> backupStates, RawDatabaseRecord databaseRecord)
    {
        var configurations = databaseRecord.PeriodicBackups ?? [];

        var allBackupTaskIds = new List<long>(configurations.Count);
        foreach (var configuration in configurations)
        {
            allBackupTaskIds.Add(configuration.TaskId);
            ApplyBackupConfiguration(context, databaseName, configuration);
        }

        foreach (var deletedBackupTaskId in backupStates.Keys.Except(allBackupTaskIds))
        {
            if (backupStates.TryRemove(deletedBackupTaskId, out var backupState) == false)
                continue;

            backupState.Stale.Raise();
            backupState.CancelRunningBackup(CancelReasonTaskDeleted);
        }
    }

    private void ApplyBackupConfiguration(ClusterOperationContext context, string databaseName, PeriodicBackupConfiguration configuration)
    {
        var existingBackupState = GetDatabaseStateByTaskId(databaseName, configuration.TaskId);
        var alreadyKnownWithoutDestinations = existingBackupState != null && existingBackupState.Configuration.HasBackup() == false;
        var taskState = GetTaskStatus(configuration, databaseName, out var responsibleNodeTag, context);
        if (alreadyKnownWithoutDestinations == false)
        {
            if (configuration.Disabled == false && configuration.HasBackup() == false)
                RaiseAllDestinationsDisabledAlert(databaseName, configuration.TaskId);
            else if (taskState == TaskStatus.ActiveByOtherNode && _logger.IsDebugEnabled)
                _logger.Debug($"Backup job is skipped at {SystemTime.UtcNow}, because it is managed " +
                              $"by '{responsibleNodeTag}' node and not the current node ({_serverStore.NodeTag})");
        }

        if (TryGetTestingStuff(databaseName, out var testingStuffInternal))
        {
            if (testingStuffInternal.SimulateActiveByOtherNodeStatus_UpdateConfigurations)
            {
                taskState = TaskStatus.ActiveByOtherNode;
            }
            else if (testingStuffInternal.SimulateDisableNodeStatus_UpdateConfigurations)
            {
                taskState = TaskStatus.Disabled;
            }
            else if (testingStuffInternal.SimulateActiveByCurrentNode_UpdateConfigurations)
            {
                taskState = TaskStatus.ActiveByCurrentNode;
            }
        }

        var wasStale = existingBackupState != null && existingBackupState.Stale;

        UpdatePeriodicBackup(databaseName, configuration.TaskId, configuration, taskState);

        AddTaskStatusDecision(databaseName, configuration.TaskId, taskState, responsibleNodeTag, wasStale);
    }

    private void AddTaskStatusDecision(string databaseName, long taskId, TaskStatus taskState, string responsibleNodeTag, bool wasStale)
    {
        var backupState = GetDatabaseStateByTaskId(databaseName, taskId);
        if (backupState == null)
            return;

        var now = DateTime.UtcNow;

        switch (taskState)
        {
            case TaskStatus.Disabled:
                BackupDisabledPolicy.IsDisabled(backupState.Configuration, out var reason, out var category);
                AddDecisionIfChanged(backupState, category, BackupDisabledPolicy.Instance.Name, reason, now);
                break;

            case TaskStatus.ActiveByOtherNode:
            case TaskStatus.MissingResponsibleNode:
                BackupShouldRunOnThisNodePolicy.CanRunOnThisNode(taskState, responsibleNodeTag, backupState, out reason, out category);
                AddDecisionIfChanged(backupState, category, BackupShouldRunOnThisNodePolicy.Instance.Name, reason, now);
                break;

            case TaskStatus.ActiveByCurrentNode when wasStale:
                backupState.AddToDecisionLog(BackupDecisionCategory.Waiting, BackupShouldRunOnThisNodePolicy.Instance.Name, $"The task is active on node '{_serverStore.NodeTag}' again.", now);
                break;
        }
    }

    private static void AddDecisionIfChanged(DatabaseBackupState backupState, BackupDecisionCategory category, string detail, string reason, DateTime now)
    {
        if (backupState.TryGetLatestDecision(out var latest) && latest.IsSameAs(category, detail, reason))
            return;

        backupState.AddToDecisionLog(category, detail, reason, now);
    }

    private void UpdatePeriodicBackup(string databaseName, long taskId,
        PeriodicBackupConfiguration newConfiguration,
        TaskStatus taskState)
    {
        Debug.Assert(taskId == newConfiguration.TaskId);

        var existingBackupState = GetDatabaseStateByTaskId(databaseName, taskId);

        if (existingBackupState == null)
        {
            var backupState = new DatabaseBackupState(databaseName, newConfiguration, ShardHelper.IsShardName(databaseName), _serverStore);

            if (taskState == TaskStatus.ActiveByCurrentNode)
                backupState.NextBackup = backupState.CalculateNextBackup(backupState.GetMostUpdatedLocalBackupStatus(backupState.BackupStatus), raiseAlerts: true);
            else if (taskState is TaskStatus.Disabled or TaskStatus.ActiveByOtherNode)
                backupState.Stale.Raise();

            RegisterNewBackup(backupState);
            return;
        }

        var previousConfiguration = existingBackupState.Configuration;
        existingBackupState.Configuration = newConfiguration;

        if (BackupHelper.BackupTypeChanged(previousConfiguration, newConfiguration))
        {
            existingBackupState.BackupStatus = new PeriodicBackupStatus
            {
                TaskId = newConfiguration.TaskId,
                BackupType = newConfiguration.BackupType
            };
            existingBackupState.DurationAverages.Reset(newConfiguration.BackupType);
        }

        switch (taskState)
        {
            case TaskStatus.Disabled:
                existingBackupState.Stale.Raise();
                existingBackupState.NextBackup = null;
                existingBackupState.CancelRunningBackup(CancelReasonDisabled);
                if (_logger.IsDebugEnabled)
                    _logger.Debug($"Backup task '{taskId}' state is '{taskState}', will cancel the backup for it.");

                return;
            case TaskStatus.ActiveByOtherNode:
                existingBackupState.Stale.Raise();
                existingBackupState.NextBackup = null;
                if (_logger.IsDebugEnabled)
                    _logger.Debug($"Backup task '{taskId}' state is '{taskState}', will skip polling for it.");

                return;

            case TaskStatus.MissingResponsibleNode:
                return;

            case TaskStatus.ActiveByCurrentNode:
                if (existingBackupState.Stale)
                {
                    existingBackupState.Stale.Lower();
                    Enqueue(existingBackupState);
                }

                if (existingBackupState.RunningTask != null)
                {
                    if (_logger.IsDebugEnabled)
                        _logger.Debug($"Backup task '{taskId}' state is '{taskState}', and currently are being executed since '{existingBackupState.StartTimeInUtc}'.");
                    return;
                }

                if (previousConfiguration.HasBackupFrequencyChanged(newConfiguration) == false && existingBackupState.NextBackup != null)
                {
                    if (_logger.IsDebugEnabled)
                        _logger.Debug($"Backup task '{taskId}' state is '{taskState}', the task doesn't have frequency changes and has scheduled backup, will continue to execute by the current node '{_serverStore.NodeTag}'.");

                    return;
                }

                if (_logger.IsDebugEnabled)
                    _logger.Debug($"Backup task '{taskId}' state is '{taskState}', the task has frequency changes or doesn't have scheduled backup, recalculating the next backup, which will be executed by the current node '{_serverStore.NodeTag}'.");


                try
                {
                    var localBackupStatus = existingBackupState.GetMostUpdatedLocalBackupStatus(inMemoryBackupStatus: null);
                    existingBackupState.NextBackup = existingBackupState.CalculateNextBackup(localBackupStatus, raiseAlerts: true);
                }
                catch
                {
                    existingBackupState.NextBackup = null;
                    throw;
                }

                return;

            default:
                throw new ArgumentOutOfRangeException(nameof(taskState), taskState, null);
        }
    }

    public TaskStatus GetTaskStatus(PeriodicBackupConfiguration configuration, string databaseName, out string responsibleNodeTag, ClusterOperationContext context = null)
    {
        if (BackupDisabledPolicy.IsDisabled(configuration, out _, out _))
        {
            responsibleNodeTag = null;
            return TaskStatus.Disabled;
        }

        responsibleNodeTag = context == null
            ? BackupUtils.GetResponsibleNodeTag(_serverStore, databaseName, configuration.TaskId)
            : BackupUtils.GetResponsibleNodeTag(context, databaseName, configuration.TaskId);
        if (responsibleNodeTag == null)
        {
            if (TryGetTestingStuff(databaseName, out var testingStuffInternal))
            {
                testingStuffInternal.OnMissingResponsibleNode?.Invoke();
            }

            return TaskStatus.MissingResponsibleNode;
        }

        return responsibleNodeTag == _serverStore.NodeTag ? TaskStatus.ActiveByCurrentNode : TaskStatus.ActiveByOtherNode;
    }

    internal void RaiseAllDestinationsDisabledAlert(string databaseName, long taskId)
    {
        var message = $"All backup destinations are disabled for backup task id: {taskId}";
        AddDatabaseAlert(databaseName, AlertRaised.Create(
            databaseName,
            "Periodic Backup",
            message,
            AlertReason.PeriodicBackup,
            NotificationSeverity.Info,
            key: databaseName));
    }

    private static string GetBackupTypeText(bool isFullBackup, BackupType backupType)
    {
        if (backupType == BackupType.Backup)
        {
            return isFullBackup ? "Full" : "Incremental";
        }

        return isFullBackup ? "Snapshot" : "Incremental Snapshot";
    }

    public string WhoseTaskIsIt(string databaseName, long taskId)
    {
        var databaseBackupState = GetDatabaseStateByTaskId(databaseName, taskId);
        if (databaseBackupState == null)
        {
            throw new InvalidOperationException($"Backup task id: {taskId} doesn't exist");
        }

        if (GetTaskStatus(databaseBackupState.Configuration, databaseBackupState.DatabaseName, out var responsibleNodeTag) == TaskStatus.Disabled)
        {
            throw new InvalidOperationException(databaseBackupState.Configuration.Disabled
                ? $"Backup task id: {taskId} is disabled"
                : $"All backup destinations are disabled for backup task id: {taskId}");
        }

        return responsibleNodeTag;
    }

    public DatabaseBackupState GetDatabaseStateByTaskId(string databaseName, long taskId)
    {
        if (TryGetBackupStates(databaseName, out var backupStates) &&
            backupStates.TryGetValue(taskId, out var databaseBackupState))
        {
            return databaseBackupState;
        }

        return null;
    }

    public List<DatabaseBackupState> GetDatabaseBackups(string databaseName)
    {
        return TryGetBackupStates(databaseName, out var backupStates) ? backupStates.Values.ToList() : [];
    }

    public NextBackup GetNextBackupDetails(long taskId, string databaseName, PeriodicBackupStatus backupStatus, out string tag)
    {
        tag = null;

        var state = GetDatabaseStateByTaskId(databaseName, taskId);
        return state == null ? null : state.GetNextBackupIfActive(backupStatus, out tag);
    }

    public enum TaskStatus
    {
        Disabled,
        ActiveByCurrentNode,
        ActiveByOtherNode,
        MissingResponsibleNode
    }

    public BackupInfo GetBackupInfo(string databaseName)
    {
        using (_serverStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (context.OpenReadTransaction())
        {
            return GetBackupInfo(context, databaseName);
        }
    }

    public BackupInfo GetBackupInfo(ClusterOperationContext context, string databaseName, RawDatabaseRecord record = null)
    {
        List<(PeriodicBackupConfiguration Configuration, PeriodicBackupStatus BackupStatus)> periodicBackups = null;
        if (TryGetBackupStates(databaseName, out var backupStates))
        {
            periodicBackups = backupStates.Values.Select(x => (x.Configuration, x.BackupStatus)).ToList();
        }
        else if (record != null)
        {
            periodicBackups = record.PeriodicBackups
                .Select(x => (x, BackupUtils.GetBackupStatusFromCluster(context, databaseName, x.TaskId)))
                .ToList();
        }

        return BackupUtils.GetBackupInfo(
            new BackupUtils.BackupInfoParameters
            {
                Context = context,
                PeriodicBackups = periodicBackups,
                DatabaseName = databaseName
            }
        );
    }

    private bool AreAllServerPoliciesCompliant(DateTime now, DatabaseBackupState backupState, out IServerBackupPolicy failedPolicy)
    {
        failedPolicy = null;

        foreach (var backupPolicy in _serverBackupPolicies)
        {
            if (backupPolicy.CanDoBackup(_serverStore, now, backupState.OriginalDatabaseName, out string reason, out var category) == false)
            {
                if (_logger.IsDebugEnabled)
                    _logger.Debug(reason);

                Decisions.AddServerDecision(category, backupPolicy.Name, reason, now, backupPolicy.HeldUntil);

                failedPolicy = backupPolicy;
                return false;
            }
        }

        return true;
    }

    private bool TryTakeConcurrentBackupsPlace(DatabaseBackupState backupState, DateTime now, bool afterRefusal)
    {
        // canTakeNewPlace is false after a refusal in this pass, so a free place is kept for the refused task (fairness).
        if (ConcurrentBackups.TryTakePlace(backupState.OriginalDatabaseName, backupState.Configuration.Name, backupState.Logger, canTakeNewPlace: afterRefusal == false, ignoreConcurrencyLimit: false))
            return true;

        var reason = $"The maximum number of concurrent backups ({ConcurrentBackups.MaxNumberOfConcurrentBackups}) is reached.";

        if (afterRefusal == false)
        {
            if (_logger.IsDebugEnabled)
                _logger.Debug(reason);

            Decisions.AddServerDecision(BackupDecisionCategory.Waiting, ConcurrentBackupDetail, reason, now, heldUntil: null);
        }

        backupState.AddToDecisionLog(BackupDecisionCategory.Waiting, ConcurrentBackupDetail, reason, now);

        return false;
    }

    private void MoveToHeadOfQueue(DatabaseBackupState backupState)
    {
        if (backupState == null)
            return;

        var count = _backupQueue.Count;
        while (count-- > 0 &&
               _backupQueue.TryPeek(out var head) &&
               head != backupState &&
               _backupQueue.TryDequeue(out head))
        {
            _backupQueue.Enqueue(head);
        }
    }

    private bool AreAllDatabasePoliciesCompliant(DatabaseBackupState backupState, DateTime now, out IDatabaseBackupPolicy failedPolicy)
    {
        failedPolicy = null;

        if (TryGetTestingStuff(backupState.DatabaseName, out var testingStuffInternal) &&
            testingStuffInternal.SimulateActiveByOtherNodeStatus_Reschedule)
        {
            var reason = $"Cannot start backup {backupState} because SimulateActiveByOtherNodeStatus_Reschedule is set.";
            backupState.AddToDecisionLog(BackupDecisionCategory.Waiting, BackupShouldRunOnThisNodePolicy.Instance.Name, reason, now);
            UpdatePeriodicBackup(backupState.DatabaseName, backupState.Configuration.TaskId, backupState.Configuration, TaskStatus.ActiveByOtherNode);
            return false;
        }

        using (_serverStore.Server.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (context.OpenReadTransaction())
        {
            foreach (var backupPolicy in _databaseBackupPolicies)
            {
                if (backupPolicy.CanDoBackup(context, _serverStore, backupState, now, out string reason, out var category) == false)
                {
                    if (_logger.IsDebugEnabled)
                        _logger.Debug($"{backupState}: {reason}");

                    backupState.AddToDecisionLog(category, backupPolicy.Name, reason, now);

                    // returned so Run can tell NoChangesPolicy apart: an idle database without changes is not woken, only its status is saved
                    failedPolicy = backupPolicy;
                    return false;
                }
            }

            return true;
        }
    }

    public void Dispose()
    {
        var thread = _thread;
        if (thread != null && thread != PoolOfThreads.LongRunningWork.Current)
            thread.Join(int.MaxValue);

        _wakeUp.Dispose();
    }

    private void StopTracking(string trackedName, ConcurrentDictionary<long, DatabaseBackupState> backupStates)
    {
        foreach (var kvp in backupStates.ForceEnumerateInThreadSafeManner())
            kvp.Value.Stale.Raise();

        backupStates.Clear();

        BackupsPerDatabasePerTaskId.TryRemove(new KeyValuePair<string, ConcurrentDictionary<long, DatabaseBackupState>>(trackedName, backupStates));
        _idleDatabases.TryRemove(trackedName, out _);
        _disableOngoingTasksMarkers.TryRemove(trackedName, out _);
    }

    public RunningBackup OnGoingBackup(string databaseName, long taskId)
    {
        var state = GetDatabaseStateByTaskId(databaseName, taskId);
        if (state == null)
            return null;

        var runningTask = state.RunningTask;
        if (state.Running == false || runningTask == null)
            return null;

        return new RunningBackup
        {
            StartTime = state.StartTimeInUtc,
            IsFull = state.RunningBackupStatus?.IsFull ?? false,
            RunningBackupTaskId = runningTask.Id
        };
    }

    internal List<PeriodicBackupInfo> GetPeriodicBackupsInformationFor(string databaseName)
    {
        if (TryGetBackupStates(databaseName, out var backupStates) == false)
            return new List<PeriodicBackupInfo>();

        return backupStates.Values
            .Select(x => new PeriodicBackupInfo
            {
                Database = x.DatabaseName,
                TaskId = x.Configuration.TaskId,
                Name = x.Configuration.Name,
                FullBackupFrequency = x.Configuration.FullBackupFrequency,
                IncrementalBackupFrequency = x.Configuration.IncrementalBackupFrequency,
                NextBackup = x.NextBackup,
                CreatedAt = x.CreatedAt,
            })
            .ToList();
    }

    public void RegisterAllDatabases()
    {
        List<string> databaseNames;
        using (_serverStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (context.OpenReadTransaction())
        {
            databaseNames = _serverStore.Cluster.GetDatabaseNames(context);
        }

        foreach (var databaseName in databaseNames)
        {
            try
            {
                UpdateBackupTrackingOrRetryLater(databaseName);
            }
            catch (Exception e)
            {
                if (_logger.IsWarnEnabled)
                    _logger.Warn($"Failed to register the backup tasks of database '{databaseName}'.", e);
            }
        }
    }

    private void UpdateBackupTrackingOrRetryLater(string databaseName)
    {
        try
        {
            UpdateBackupTracking(databaseName);
        }
        catch
        {
            TrackAgainOnNextPass(databaseName);
            throw;
        }
    }

    private void TrackAgainOnNextPass(string databaseName)
    {
        _databasesToTrackAgain.AddOrUpdate(databaseName, 1, (_, version) => version + 1);
    }

    private void TrackFailedDatabasesAgain()
    {
        foreach (var (databaseName, version) in _databasesToTrackAgain)
        {
            try
            {
                UpdateBackupTracking(databaseName);
                _databasesToTrackAgain.TryRemove(new KeyValuePair<string, long>(databaseName, version));
            }
            catch (Exception e)
            {
                if (_logger.IsWarnEnabled)
                    _logger.Warn($"Failed again to update the backup tasks of database '{databaseName}', will retry on the next pass.", e);
            }
        }
    }

    private void UpdateBackupTracking(string databaseName)
    {
        _forTestingPurposes?.BeforeUpdatingBackupTracking?.Invoke(databaseName);

        var name = ShardHelper.ToDatabaseName(databaseName);
        var trackedDatabases = GetTrackedDatabasesOf(name);

        if (TryGetHostedDatabaseNames(name, out var hostedDatabaseNames) == false)
        {
            foreach (var (trackedName, backupStates) in trackedDatabases)
            {
                _forTestingPurposes?.DatabaseTestingStuffInternals?.TryRemove(trackedName, out _);
                StopTrackingIfNotHosted(trackedName, backupStates);
            }

            return;
        }

        foreach (var hostedName in hostedDatabaseNames)
            ApplyDatabaseRecord(hostedName);

        foreach (var (trackedName, backupStates) in trackedDatabases)
        {
            if (hostedDatabaseNames.Contains(trackedName) == false)
                StopTrackingIfNotHosted(trackedName, backupStates);
        }
    }

    private bool TryGetHostedDatabaseNames(string databaseName, out HashSet<string> hostedDatabaseNames)
    {
        using (_serverStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (context.OpenReadTransaction())
        using (var rawRecord = _serverStore.Cluster.ReadRawDatabaseRecord(context, databaseName))
        {
            if (rawRecord == null)
            {
                hostedDatabaseNames = null;
                return false;
            }

            hostedDatabaseNames = rawRecord.AsShardsOrNormal(_serverStore.NodeTag).Select(record => record.DatabaseName).ToHashSet(StringComparer.OrdinalIgnoreCase);
            return true;
        }
    }

    private void StopTrackingIfNotHosted(string trackedName, ConcurrentDictionary<long, DatabaseBackupState> backupStates)
    {
        lock (backupStates)
        {
            if (IsTracked(trackedName, backupStates) && IsHosted(trackedName) == false)
                StopTracking(trackedName, backupStates);
        }
    }

    private void ApplyDatabaseRecord(string trackedName)
    {
        while (true)
        {
            var backupStates = BackupsPerDatabasePerTaskId.GetOrAdd(trackedName, static _ => new ConcurrentDictionary<long, DatabaseBackupState>());

            lock (backupStates)
            {
                if (IsTracked(trackedName, backupStates) == false)
                    continue;

                using (_serverStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
                using (context.OpenReadTransaction())
                using (var record = _serverStore.Cluster.ReadRawDatabaseRecord(context, trackedName))
                {
                    var isHosted = IsHostedOnThisNode(record);
                    if (isHosted)
                        ApplyDatabaseRecordInternal(context, trackedName, backupStates, record);

                    if (isHosted == false || backupStates.IsEmpty)
                        StopTracking(trackedName, backupStates);

                    return;
                }
            }
        }
    }

    private bool IsTracked(string trackedName, ConcurrentDictionary<long, DatabaseBackupState> backupStates)
    {
        return BackupsPerDatabasePerTaskId.TryGetValue(trackedName, out var current) && ReferenceEquals(current, backupStates);
    }

    private bool IsHosted(string trackedName)
    {
        using (_serverStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (context.OpenReadTransaction())
        using (var record = _serverStore.Cluster.ReadRawDatabaseRecord(context, trackedName))
        {
            return IsHostedOnThisNode(record);
        }
    }

    private bool TryGetBackupStates(string databaseName, out ConcurrentDictionary<long, DatabaseBackupState> backupStates)
    {
        return BackupsPerDatabasePerTaskId.TryGetValue(databaseName, out backupStates);
    }

    private bool IsHostedOnThisNode(RawDatabaseRecord record)
    {
        return record?.Topology != null && record.Topology.RelevantFor(_serverStore.NodeTag);
    }

    private List<(string DatabaseName, ConcurrentDictionary<long, DatabaseBackupState> BackupStates)> GetTrackedDatabasesOf(string databaseName)
    {
        var trackedDatabases = new List<(string, ConcurrentDictionary<long, DatabaseBackupState>)>();

        foreach (var (trackedName, backupStates) in BackupsPerDatabasePerTaskId)
        {
            if (string.Equals(ShardHelper.ToDatabaseName(trackedName), databaseName, StringComparison.OrdinalIgnoreCase))
                trackedDatabases.Add((trackedName, backupStates));
        }

        return trackedDatabases;
    }

    private void Enqueue(DatabaseBackupState backupState)
    {
        if (backupState.InQueue.Raise())
            _backupQueue.Enqueue(backupState);
    }

    private void OnDatabaseLoadFailure(DatabaseBackupState backupState, bool isFullBackup, DateTime startTimeInUtc, Exception exception)
    {
        switch (exception.ExtractSingleInnerException())
        {
            case DatabaseConcurrentLoadTimeoutException:
                FinishRunning(backupState, BackupDecisionCategory.Waiting, DatabaseLoadedPolicy.Instance.Name,
                    "Too many databases are loading at the same time. The backup will be retried on the next run.");
                return;

            case DatabaseDisabledException:
                FinishRunning(backupState, BackupDecisionCategory.Waiting, DatabaseStatePolicy.Instance.Name, "The database is disabled or being deleted on this node.");
                return;

            case DatabaseRestoringException:
                FinishRunning(backupState, BackupDecisionCategory.Waiting, DatabaseStatePolicy.Instance.Name, "The database is being restored.");
                return;

            case DatabaseNotRelevantException:
                FinishRunning(backupState, BackupDecisionCategory.Waiting, DatabaseStatePolicy.Instance.Name, "The database isn't hosted on this node.");
                return;

            case ObjectDisposedException:
            case OperationCanceledException:
                if (_serverStore.ServerShutdown.IsCancellationRequested)
                {
                    FinishRunning(backupState, BackupDecisionCategory.Cancelled, CancelReasonUnloaded, GetCancelReasonText(CancelReasonUnloaded));
                    return;
                }

                break;
        }

        OnBackupStartFailure(backupState, isFullBackup, startTimeInUtc, BackupTrigger.Scheduled, exception);
        FinishRunning(backupState, BackupDecisionCategory.Failed, detail: null, GetFailureReason(exception), reschedule: true);
    }

    internal void OnIdleDatabaseUnloaded(DocumentDatabase database, IdleDatabaseSnapshot idleSnapshot)
    {
        _idleDatabases[database.Name] = idleSnapshot;

        if (BackupsPerDatabasePerTaskId.ContainsKey(database.Name) == false)
            _idleDatabases.TryRemove(database.Name, out _);
    }

    internal void OnIdleDatabaseChangedWhileUnloading(DocumentDatabase database)
    {
        _idleDatabases.TryRemove(database.Name, out _);
    }

    internal bool HasBackupTasks(DocumentDatabase database)
    {
        return TryGetBackupStates(database.Name, out var backupStates) && backupStates.IsEmpty == false;
    }

    internal bool ShouldKeepLoadedForBackup(DocumentDatabase database, long lastEtag, string lastChangeVector)
    {
        if (TryGetBackupStates(database.Name, out var backupStates) == false)
            return false;

        var window = _serverStore.Configuration.Backup.KeepIdleDatabaseLoadedBeforeBackup.AsTimeSpan;
        if (window <= TimeSpan.Zero)
            return false;

        var now = DateTime.UtcNow;
        var serverHeldUntil = GetServerHeldUntil(out _);
        if (serverHeldUntil != null && serverHeldUntil.Value - now > window)
            return false;

        try
        {
            using (_serverStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            using (context.OpenReadTransaction())
            {
                foreach (var backupState in backupStates.Values)
                {
                    if (backupState.Stale)
                        continue;

                    var nextBackup = backupState.NextBackup;
                    if (nextBackup == null || nextBackup.DateTime - now > window)
                        continue;

                    if (IsActiveOnThisNode(context, backupState) == false)
                        continue;

                    if (nextBackup.IsFull)
                        return true;

                    var backupStatus = backupState.GetMostUpdatedLocalBackupStatus(backupState.BackupStatus);
                    if (HasNoChangesSinceLastBackup(context, backupState, backupState.Configuration, backupStatus, lastEtag, lastChangeVector) == false)
                        return true;
                }
            }
        }
        catch (Exception e)
        {
            if (_logger.IsWarnEnabled)
                _logger.Warn($"Could not check whether the idle database '{database.Name}' should stay loaded for a backup that is due soon.", e);
        }

        return false;
    }

    internal bool CanSkipIncrementalBackup(ClusterOperationContext context, DatabaseBackupState backupState)
    {
        var nextBackup = backupState.NextBackup;
        if (nextBackup == null || nextBackup.IsFull)
            return false;

        if (TryGetIdleDatabase(backupState, out var idleDatabase) == false)
            return false;

        var backupStatus = backupState.GetMostUpdatedLocalBackupStatus(backupState.BackupStatus);

        return HasNoChangesSinceLastBackup(context, backupState, backupState.Configuration, backupStatus, idleDatabase.LastEtag, idleDatabase.LastChangeVector);
    }

    private bool HasNoChangesSinceLastBackup(ClusterOperationContext context, DatabaseBackupState backupState, PeriodicBackupConfiguration configuration, PeriodicBackupStatus backupStatus, long lastEtag,
        string lastChangeVector)
    {
        if (backupStatus == null)
            return false;

        using (var rawRecord = _serverStore.Cluster.ReadRawDatabaseRecord(context, backupState.DatabaseName))
        {
            if (rawRecord == null || BackupUtils.HasChangesSinceLastBackup(backupStatus, lastEtag, lastChangeVector, rawRecord.EtagForBackup))
                return false;
        }

        return BackupUtils.IsFullBackupRequired(backupStatus, configuration) == false;
    }

    private bool TryGetIdleDatabase(DatabaseBackupState backupState, out IdleDatabaseSnapshot idleDatabase)
    {
        idleDatabase = default;

        return _serverStore.IdleDatabases.ContainsKey(backupState.DatabaseName) &&
               _serverStore.DatabasesLandlord.DatabasesCache.TryGetValue(backupState.DatabaseName, out _) == false &&
               _idleDatabases.TryGetValue(backupState.DatabaseName, out idleDatabase);
    }

    internal readonly record struct IdleDatabaseSnapshot(DateTime LastAccessTime, long LastEtag, string LastChangeVector, bool DisableOngoingTasks);

    private void SaveSkippedIncrementalBackups(List<DatabaseBackupState> backupStates)
    {
        if (backupStates.Count == 0)
            return;

        _ = Task.Run(async () =>
        {
            var processed = 0;

            try
            {
                var useBatch = _serverStore.Engine.CommandsVersionManager.CanPutCommand(nameof(UpdatePeriodicBackupStatusBatchCommand));

                foreach (var chunk in backupStates.Chunk(_serverStore.Configuration.Backup.MaxStatusUpdatesPerBatch))
                {
                    try
                    {
                        var updates = GetSkippedIncrementalBackupStatuses(chunk);
                        if (updates.Count == 0)
                            continue;

                        if (_serverStore.LeaderTag == null)
                            SaveBackupStatusesLocally(updates);
                        else if (useBatch)
                            await SaveBackupStatusesAsync(updates);
                        else
                            await SaveBackupStatusesOneByOneAsync(updates);

                        await UpdateSkippedIncrementalBackupsHistoryAsync(updates);
                    }
                    catch (OperationCanceledException) when (_serverStore.ServerShutdown.IsCancellationRequested)
                    {
                        return;
                    }
                    catch (Exception e)
                    {
                        if (_logger.IsWarnEnabled)
                            _logger.Warn("Failed to save the backup statuses of the skipped incremental backups.", e);
                    }
                    finally
                    {
                        foreach (var backupState in chunk)
                            backupState.StatusUpdateInProgress.Lower();

                        processed += chunk.Length;
                    }
                }
            }
            finally
            {
                for (var i = processed; i < backupStates.Count; i++)
                    backupStates[i].StatusUpdateInProgress.Lower();
            }
        });
    }

    private async Task UpdateSkippedIncrementalBackupsHistoryAsync(List<(DatabaseBackupState BackupState, PeriodicBackupStatus BackupStatus)> updates)
    {
        try
        {
            await BackupHistoryStorage.UpdateBackupHistoryAsync(_serverStore, updates.Select(update => new BackupHistoryUpdate(update.BackupState.DatabaseName, update.BackupStatus.TaskId,
                BackupHistoryEntry.CreateForSkippedIncrementalBackup(update.BackupStatus, update.BackupStatus.LastIncrementalBackupInternal.Value, _serverStore.NodeTag,
                    update.BackupState.Configuration.Name), Result: null)).ToList());
        }
        catch (Exception e) when (_serverStore.ServerShutdown.IsCancellationRequested == false)
        {
            if (_logger.IsWarnEnabled)
                _logger.Warn($"Failed to update the backup history of {updates.Count} skipped incremental backups.", e);
        }
    }

    private List<(DatabaseBackupState BackupState, PeriodicBackupStatus BackupStatus)> GetSkippedIncrementalBackupStatuses(DatabaseBackupState[] backupStates)
    {
        var updates = new List<(DatabaseBackupState BackupState, PeriodicBackupStatus BackupStatus)>(backupStates.Length);

        using (_serverStore.ContextPool.AllocateOperationContext(out JsonOperationContext context))
        {
            foreach (var backupState in backupStates)
            {
                var nextBackup = backupState.NextBackup;
                if (backupState.Stale || nextBackup == null || TryGetIdleDatabase(backupState, out _) == false)
                    continue;

                var currentStatus = backupState.GetMostUpdatedLocalBackupStatus(backupState.BackupStatus);
                var backupStatus = JsonDeserializationClient.PeriodicBackupStatus(context.ReadObject(currentStatus.ToJson(), "skipped-incremental-backup-status"));

                backupStatus.Version++;
                backupStatus.LastIncrementalBackup = backupStatus.LastIncrementalBackupInternal = nextBackup.DateTime;

                if (backupStatus.LocalBackup != null)
                {
                    backupStatus.LocalBackup.LastIncrementalBackup = nextBackup.DateTime;
                    backupStatus.LocalBackup.IncrementalBackupDurationInMs = 0;
                }

                updates.Add((backupState, backupStatus));
            }
        }

        return updates;
    }

    private async Task SaveBackupStatusesAsync(List<(DatabaseBackupState BackupState, PeriodicBackupStatus BackupStatus)> updates)
    {
        var commands = updates
            .Select(x => new UpdatePeriodicBackupStatusCommand(x.BackupState.DatabaseName, RaftIdGenerator.DontCareId) { PeriodicBackupStatus = x.BackupStatus })
            .ToList();

        try
        {
            var (index, _) = await _serverStore.SendToLeaderAsync(new UpdatePeriodicBackupStatusBatchCommand(commands, RaftIdGenerator.NewId()), _serverStore.ServerShutdown);
            await _serverStore.WaitForCommitIndexChange(RachisConsensus.CommitIndexModification.GreaterOrEqual, index, _serverStore.ServerShutdown);
        }
        catch (Exception e) when (_serverStore.ServerShutdown.IsCancellationRequested == false)
        {
            if (_logger.IsWarnEnabled)
                _logger.Warn($"Failed to save the backup statuses of {updates.Count} skipped incremental backups in the cluster, saving them locally.", e);

            SaveBackupStatusesLocally(updates);
            return;
        }

        foreach (var (backupState, backupStatus) in updates)
            OnBackupStatusSaved(backupState, backupStatus);
    }

    private async Task SaveBackupStatusesOneByOneAsync(List<(DatabaseBackupState BackupState, PeriodicBackupStatus BackupStatus)> updates)
    {
        foreach (var (backupState, backupStatus) in updates)
        {
            try
            {
                var command = new UpdatePeriodicBackupStatusCommand(backupState.DatabaseName, RaftIdGenerator.NewId()) { PeriodicBackupStatus = backupStatus };

                var (index, _) = await _serverStore.SendToLeaderAsync(command, _serverStore.ServerShutdown);
                await _serverStore.WaitForCommitIndexChange(RachisConsensus.CommitIndexModification.GreaterOrEqual, index, _serverStore.ServerShutdown);

                OnBackupStatusSaved(backupState, backupStatus);
            }
            catch (Exception e) when (_serverStore.ServerShutdown.IsCancellationRequested == false)
            {
                if (_logger.IsWarnEnabled)
                    _logger.Warn($"Failed to save the backup status of the skipped incremental backup {backupState} in the cluster, saving it locally.", e);

                SaveBackupStatusLocally(backupState, backupStatus);
            }
        }
    }

    private void SaveBackupStatusesLocally(List<(DatabaseBackupState BackupState, PeriodicBackupStatus BackupStatus)> updates)
    {
        foreach (var (backupState, backupStatus) in updates)
            SaveBackupStatusLocally(backupState, backupStatus);
    }

    private void SaveBackupStatusLocally(DatabaseBackupState backupState, PeriodicBackupStatus backupStatus)
    {
        try
        {
            if (_serverStore.DatabaseInfoCache.BackupStatusStorage.TryInsert(backupStatus, backupState.DatabaseName))
                OnBackupStatusSaved(backupState, backupStatus);
        }
        catch (Exception e)
        {
            if (_logger.IsWarnEnabled)
                _logger.Warn($"Failed to save the backup status of the skipped incremental backup {backupState} locally.", e);
        }
    }

    private void OnBackupStatusSaved(DatabaseBackupState backupState, PeriodicBackupStatus backupStatus)
    {
        backupState.BackupStatus = backupStatus;
        backupState.NextBackup = backupState.Stale ? null : backupState.GetNextBackupIfActive(backupStatus, out _);
    }

    private bool CanStartAfterDatabaseLoad(DatabaseBackupState backupState, out BackupDecisionCategory category, out string detail, out string reason)
    {
        var now = DateTime.UtcNow;

        using (_serverStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
        using (context.OpenReadTransaction())
        {
            foreach (var backupPolicy in _afterDatabaseLoadPolicies)
            {
                if (backupPolicy.CanDoBackup(context, _serverStore, backupState, now, out reason, out category))
                    continue;

                detail = backupPolicy.Name;

                if (backupPolicy == DisableOngoingTasksPolicy.Instance)
                {
                    backupState.NextBackup = backupState.GetNextOccurrenceAfter(now);

                    var heldUntil = backupState.NextBackup == null ? string.Empty : $" until '{backupState.NextBackup.DateTime}' UTC";
                    reason = $"{reason} Held back{heldUntil}.";
                }

                return false;
            }
        }

        category = default;
        detail = null;
        reason = null;
        return true;
    }

    private BackupAlreadyRunningException CreateBackupAlreadyRunningException(DatabaseBackupState backupState)
    {
        var runningTask = backupState.RunningTask;
        var message = runningTask != null
            ? $"Could not start backup task '{backupState.Configuration.TaskId}' because there is already a running backup under operation id '{runningTask.Id}'"
            : backupState.StatusUpdateInProgress
                ? $"Could not start backup task '{backupState.Configuration.TaskId}' because the status of a skipped incremental backup of this task is being saved, please try again in a few seconds"
                : $"Could not start backup task '{backupState.Configuration.TaskId}' because a backup of this task is already starting";

        return new BackupAlreadyRunningException(message)
        {
            OperationId = runningTask?.Id ?? 0,
            NodeTag = _serverStore.NodeTag
        };
    }

    private bool TryStartStatusUpdate(DatabaseBackupState backupState)
    {
        if (TryGetBackupStates(backupState.DatabaseName, out var backupStates) == false)
            return false;

        lock (backupStates)
        {
            return backupState.Running == false && backupState.StatusUpdateInProgress.Raise();
        }
    }

    private bool TryPublishRunningBackup(DatabaseBackupState backupState, long operationId, OperationCancelToken runningCancel, bool isBackupNow)
    {
        if (TryGetBackupStates(backupState.DatabaseName, out var backupStates) == false)
            return false;

        lock (backupStates)
        {
            var canStart = isBackupNow
                ? backupStates.TryGetValue(backupState.Configuration.TaskId, out var current) && ReferenceEquals(current, backupState) &&
                  BackupDisabledPolicy.IsDisabled(backupState.Configuration, out _, out _) == false
                : backupState.Stale == false;

            if (canStart == false)
                return false;

            backupState.OperationId = operationId;
            backupState.RunningCancel = runningCancel;
            return true;
        }
    }

    internal bool IsActiveOnThisNode(ClusterOperationContext context, DatabaseBackupState backupState)
    {
        return GetTaskStatus(backupState.Configuration, backupState.DatabaseName, out _, context) == TaskStatus.ActiveByCurrentNode;
    }

    private bool TryGetTestingStuff(string databaseName, out TestingStuffInternal testingStuff)
    {
        testingStuff = null;
        return _forTestingPurposes?.DatabaseTestingStuffInternals?.TryGetValue(databaseName, out testingStuff) == true;
    }

    private DateTime? GetServerHeldUntil(out IServerBackupPolicy heldBy)
    {
        heldBy = null;

        var serverBackupPolicies = _serverBackupPolicies;
        if (serverBackupPolicies == null)
            return null;

        DateTime? serverHeldUntil = null;
        foreach (var policy in serverBackupPolicies)
        {
            var heldUntil = policy.HeldUntil;
            if (heldUntil != null && (serverHeldUntil == null || heldUntil > serverHeldUntil))
            {
                serverHeldUntil = heldUntil;
                heldBy = policy;
            }
        }

        return serverHeldUntil;
    }

    private TimeSpan GetWaitBeforeNextRun(IServerBackupPolicy failedServerPolicy, bool concurrentBackupsLimitReached)
    {
        // after a server problem wait the hold (LowMemoryBackupDelayInMin, CpuCreditsExhaustionBackupDelayInMin)
        // or ConcurrentBackupsDelayInSec instead of the regular BackupRunnerFrequencyInSec
        var runnerFrequency = _serverStore.Configuration.Backup.BackupRunnerFrequency.AsTimeSpan;

        var heldUntil = failedServerPolicy?.HeldUntil;
        if (heldUntil != null)
        {
            var hold = heldUntil.Value - _serverStore.Server.Time.GetUtcNow();
            return hold > runnerFrequency ? hold : runnerFrequency;
        }

        if (concurrentBackupsLimitReached == false)
            return runnerFrequency;

        var concurrentBackupsDelay = _serverStore.Configuration.Backup.ConcurrentBackupsDelay.AsTimeSpan;
        return concurrentBackupsDelay < runnerFrequency ? concurrentBackupsDelay : runnerFrequency;
    }

    private void OnRunningBackupsChanged(bool fullLimitFreed)
    {
        if (fullLimitFreed)
            _wakeUp.Set();
    }

    private void OnDatabaseLoaded(string databaseName)
    {
        _disableOngoingTasksMarkers.TryRemove(databaseName, out _);
    }

    internal void AddDatabaseAlert(string databaseName, AlertRaised alert)
    {
        if (_serverStore.DatabasesLandlord.TryGetDatabaseIfLoaded(databaseName, out var database))
        {
            database.NotificationCenter.Add(alert);
            return;
        }

        _serverStore.NotificationCenter.Add(alert);
    }

    public sealed class RunningBackupTask
    {
        public Task Task { get; set; }

        public long Id { get; set; }
    }

    internal sealed record RunningBackupStart(DateTime StartedAtUtc, bool IsFull, DateTime BackupTimeUtc);

    internal TestingStuff _forTestingPurposes;

    internal TestingStuff ForTestingPurposesOnly()
    {
        if (_forTestingPurposes != null)
            return _forTestingPurposes;

        return _forTestingPurposes = new TestingStuff(this);
    }


    public class TestingStuff
    {
        private readonly ServerBackupRunner _runner;

        public TestingStuff()
        {
            DatabaseTestingStuffInternals = new ConcurrentDictionary<string, TestingStuffInternal>();
        }

        internal TestingStuff(ServerBackupRunner runner) : this()
        {
            _runner = runner;
        }

        internal ConcurrentDictionary<string, TestingStuffInternal> DatabaseTestingStuffInternals { get; set; }

        internal Action BeforeReadingDecisionLogs;

        internal Action BeforeRunnerPass;

        internal Action<string> BeforeUpdatingBackupTracking;

        internal int CountInQueue(DatabaseBackupState backupState) => _runner._backupQueue.Count(x => ReferenceEquals(x, backupState));

        internal int QueueLength => _runner._backupQueue.Count;
    }

    internal class TestingStuffInternal
    {
        internal Action OnMissingResponsibleNode;
        internal bool SimulateActiveByOtherNodeStatus_Reschedule;
        internal bool SimulateActiveByOtherNodeStatus_UpdateConfigurations;
        internal bool SimulateActiveByCurrentNode_UpdateConfigurations;
        internal bool SimulateDisableNodeStatus_UpdateConfigurations;
        internal bool SimulateFailedBackup;
        internal bool SimulateFailedBackupStart;
        internal bool BackupStatusFromMemoryOnly;

        internal TaskCompletionSource<object> OnBackupTaskRunHoldBackupExecution;

        internal Action AfterBackupBatchCompleted;

        internal ManualResetEvent HoldBackupFromFinishing;
    }

}
