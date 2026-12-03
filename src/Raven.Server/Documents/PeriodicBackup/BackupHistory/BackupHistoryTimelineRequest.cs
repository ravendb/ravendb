using System.Collections.Generic;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryTimelineRequest
{
    public List<string> Databases { get; set; }

    public List<string> OverlapDatabases { get; set; }

    public DynamicJsonValue ToJson() => new()
    {
        [nameof(Databases)] = new DynamicJsonArray(Databases),
        [nameof(OverlapDatabases)] = new DynamicJsonArray(OverlapDatabases)
    };
}
