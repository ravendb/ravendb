using System.Collections.Generic;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryRequest
{
    public List<string> Databases { get; set; }

    public List<string> OverlapDatabases { get; set; }

    public DynamicJsonValue ToJson()
    {
        var json = new DynamicJsonValue { [nameof(Databases)] = new DynamicJsonArray(Databases) };
        if (OverlapDatabases != null)
            json[nameof(OverlapDatabases)] = new DynamicJsonArray(OverlapDatabases);

        return json;
    }
}
