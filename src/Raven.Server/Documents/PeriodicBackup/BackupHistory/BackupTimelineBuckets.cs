using System;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

internal readonly record struct BackupTimelineBuckets(DateTime Start, long SizeInTicks, DateTime From, DateTime To)
{
    internal long GetIndex(long ticks) => (ticks - Start.Ticks) / SizeInTicks;

    internal long GetStartTicks(long index) => Start.Ticks + index * SizeInTicks;

    internal DateTime GetStart(long index) => new(GetStartTicks(index), DateTimeKind.Utc);
}
