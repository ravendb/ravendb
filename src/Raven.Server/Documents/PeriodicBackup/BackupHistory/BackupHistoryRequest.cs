using System.Collections.Generic;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryRequest
{
    public List<string> Databases { get; set; }

    public DynamicJsonValue ToJson() =>
        new()
        {
            [nameof(Databases)] = new DynamicJsonArray(Databases)
        };
}
