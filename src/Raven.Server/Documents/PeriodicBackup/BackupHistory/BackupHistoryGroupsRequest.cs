using System.Collections.Generic;
using System.Linq;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryGroupsRequest
{
    public List<BackupGroupKey> Groups { get; set; }

    public DynamicJsonValue ToJson() => new()
    {
        [nameof(Groups)] = new DynamicJsonArray(Groups.Select(group => group.ToJson()))
    };
}
