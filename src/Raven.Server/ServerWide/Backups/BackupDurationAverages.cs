using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using Raven.Client.Documents.Operations.Backups;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;

namespace Raven.Server.ServerWide.Backups;

internal sealed class BackupDurationAverages
{
    internal const int RunsForAverage = 5;

    internal const int MaxRunsReadPerKind = 2 * RunsForAverage;

    private readonly object _locker = new();
    private BackupType _backupType;
    private List<BackupDuration> _durationsBeforeHistory = [];
    private MovingAverage _full;
    private MovingAverage _incremental;
    private bool _loadedFromHistory;

    internal BackupDurationAverages(BackupType backupType)
    {
        _backupType = backupType;
    }

    internal bool IsLoadedFromHistory => Volatile.Read(ref _loadedFromHistory);

    internal void Add(BackupType backupType, BackupDuration duration)
    {
        lock (_locker)
        {
            if (backupType != _backupType)
                return;

            if (_loadedFromHistory == false)
            {
                _durationsBeforeHistory = KeepNewest(_durationsBeforeHistory.Append(duration));
                return;
            }

            ref var average = ref GetMovingAverage(duration.BackupKind);
            if (duration.CreatedAt <= average.NewestCreatedAt)
                return;

            average = new MovingAverage(
                AverageInMs: average.RunsCount == 0 ? duration.DurationInMs : average.AverageInMs + (duration.DurationInMs - average.AverageInMs) / RunsForAverage,
                RunsCount: average.RunsCount < RunsForAverage ? average.RunsCount + 1 : RunsForAverage,
                NewestCreatedAt: duration.CreatedAt);
        }
    }

    internal void AddFromHistory(BackupType backupType, List<BackupDuration> durations)
    {
        lock (_locker)
        {
            if (_loadedFromHistory || backupType != _backupType)
                return;

            var newestDurations = KeepNewest(_durationsBeforeHistory.Concat(durations));
            _full = GetPlainAverage(newestDurations, BackupKind.Full);
            _incremental = GetPlainAverage(newestDurations, BackupKind.Incremental);
            _durationsBeforeHistory = [];
            _loadedFromHistory = true;
        }
    }

    internal void Reset(BackupType backupType)
    {
        lock (_locker)
        {
            _backupType = backupType;
            _durationsBeforeHistory = [];
            _full = default;
            _incremental = default;
            _loadedFromHistory = false;
        }
    }

    internal (BackupDurationEstimate Full, BackupDurationEstimate Incremental) GetAverages()
    {
        MovingAverage full;
        MovingAverage incremental;

        lock (_locker)
        {
            full = _full;
            incremental = _incremental;
        }

        return (ToEstimate(full), ToEstimate(incremental));
    }

    private ref MovingAverage GetMovingAverage(BackupKind backupKind)
    {
        if (backupKind == BackupKind.Full)
            return ref _full;

        return ref _incremental;
    }

    private static BackupDurationEstimate ToEstimate(MovingAverage average) =>
        new(average.RunsCount == 0 ? null : average.AverageInMs, average.RunsCount);

    private static MovingAverage GetPlainAverage(List<BackupDuration> durations, BackupKind backupKind)
    {
        var totalDurationInMs = 0L;
        var runsCount = 0;
        var newestCreatedAt = default(DateTime);

        foreach (var duration in durations)
        {
            if (duration.BackupKind != backupKind)
                continue;

            totalDurationInMs += duration.DurationInMs;
            runsCount++;

            if (duration.CreatedAt > newestCreatedAt)
                newestCreatedAt = duration.CreatedAt;
        }

        return runsCount == 0 ? default : new MovingAverage(totalDurationInMs / runsCount, runsCount, newestCreatedAt);
    }

    private static List<BackupDuration> KeepNewest(IEnumerable<BackupDuration> durations) =>
        durations
            .DistinctBy(duration => (duration.BackupKind, duration.CreatedAt))
            .GroupBy(duration => duration.BackupKind)
            .SelectMany(kindDurations => kindDurations.OrderByDescending(duration => duration.CreatedAt).Take(RunsForAverage))
            .ToList();

    private readonly record struct MovingAverage(long AverageInMs, int RunsCount, DateTime NewestCreatedAt);
}
