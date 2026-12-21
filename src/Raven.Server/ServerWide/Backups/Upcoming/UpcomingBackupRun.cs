using System;
using System.Collections.Generic;
using System.Linq;
using Raven.Client.Documents.Operations.Backups;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Sparrow.Json.Parsing;

namespace Raven.Server.ServerWide.Backups.Upcoming;

public sealed class UpcomingBackupRun : IDynamicJson
{
    public string DatabaseName { get; set; }
    public int? ShardNumber { get; set; }
    public string NodeTag { get; set; }
    public long TaskId { get; set; }
    public string TaskName { get; set; }
    public BackupKind BackupKind { get; set; }
    public BackupType BackupType { get; set; }
    public DateTime ScheduledStart { get; set; }
    public DateTime EstimatedStart { get; set; }
    public long? EstimatedDurationInMs { get; set; }
    public int EstimatedFromRunsCount { get; set; }
    public UpcomingBackupStatus Status { get; set; }
    public UpcomingBackupReason? Reason { get; set; }
    public string ReasonDetails { get; set; }
    public DateTime? IdleSince { get; set; }
    public List<UpcomingBackupDestination> Destinations { get; set; } = [];

    internal BackupRunType GetRunType() => BackupHistoryEntry.GetRunType(BackupKind, BackupType);

    public DynamicJsonValue ToJson()
    {
        var json = new DynamicJsonValue
        {
            [nameof(DatabaseName)] = DatabaseName,
            [nameof(NodeTag)] = NodeTag,
            [nameof(TaskId)] = TaskId,
            [nameof(TaskName)] = TaskName,
            [nameof(BackupKind)] = BackupKind,
            [nameof(BackupType)] = BackupType,
            [nameof(ScheduledStart)] = ScheduledStart,
            [nameof(EstimatedStart)] = EstimatedStart,
            [nameof(EstimatedDurationInMs)] = EstimatedDurationInMs,
            [nameof(EstimatedFromRunsCount)] = EstimatedFromRunsCount,
            [nameof(Status)] = Status,
            [nameof(Destinations)] = new DynamicJsonArray(Destinations.Select(destination => destination.ToJson()))
        };

        if (ShardNumber.HasValue)
            json[nameof(ShardNumber)] = ShardNumber;

        if (Reason.HasValue)
            json[nameof(Reason)] = Reason;

        if (ReasonDetails != null)
            json[nameof(ReasonDetails)] = ReasonDetails;

        if (IdleSince.HasValue)
            json[nameof(IdleSince)] = IdleSince;

        return json;
    }
}
