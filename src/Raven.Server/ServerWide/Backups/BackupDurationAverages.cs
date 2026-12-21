using System;
using System.Collections.Generic;
using System.Threading;
using Raven.Client.Documents.Operations.Backups;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;

namespace Raven.Server.ServerWide.Backups;

internal sealed class BackupDurationAverages
{
    internal const int RunsForAverage = 5;

    private readonly object _locker = new();
    private BackupType _backupType;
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
            if (_loadedFromHistory == false || backupType != _backupType)
                return;

            ref var average = ref duration.BackupKind == BackupKind.Full ? ref _full : ref _incremental;
            if (duration.CreatedAt <= average.NewestCreatedAt)
                return;

            average = new MovingAverage(
                AverageInMs: average.RunsCount == 0 ? duration.DurationInMs : average.AverageInMs + (duration.DurationInMs - average.AverageInMs) / RunsForAverage,
                RunsCount: average.RunsCount < RunsForAverage ? average.RunsCount + 1 : RunsForAverage,
                NewestCreatedAt: duration.CreatedAt);
        }
    }

    internal void AddFromHistory(BackupType backupType, Func<List<BackupDuration>> readDurations)
    {
        lock (_locker)
        {
            if (_loadedFromHistory || backupType != _backupType)
                return;

            var durations = readDurations();
            _full = GetPlainAverage(durations, BackupKind.Full);
            _incremental = GetPlainAverage(durations, BackupKind.Incremental);
            _loadedFromHistory = true;
        }
    }

    internal void Reset(BackupType backupType)
    {
        lock (_locker)
        {
            _backupType = backupType;
            _full = default;
            _incremental = default;
            _loadedFromHistory = false;
        }
    }

    internal (BackupDurationEstimate Full, BackupDurationEstimate Incremental) GetAverages()
    {
        lock (_locker)
        {
            return (ToEstimate(_full), ToEstimate(_incremental));
        }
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

    private readonly record struct MovingAverage(long AverageInMs, int RunsCount, DateTime NewestCreatedAt);
}
