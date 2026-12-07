using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryTimelineRequest
{
    public string[] Databases { get; set; }

    public string[] OverlapDatabases { get; set; }

    public DynamicJsonValue ToJson() => new()
    {
        [nameof(Databases)] = new DynamicJsonArray(Databases),
        [nameof(OverlapDatabases)] = new DynamicJsonArray(OverlapDatabases)
    };
}
