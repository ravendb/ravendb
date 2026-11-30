using System.Collections.Generic;
using System.Linq;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryRequest
{
    public List<string> Databases { get; set; }

    public List<string> OverlapDatabases { get; set; }

    public List<BackupGroup> Groups { get; set; }

    public DynamicJsonValue ToJson()
    {
        var json = new DynamicJsonValue { [nameof(Databases)] = new DynamicJsonArray(Databases) };
        if (OverlapDatabases != null)
            json[nameof(OverlapDatabases)] = new DynamicJsonArray(OverlapDatabases);

        if (Groups != null)
            json[nameof(Groups)] = new DynamicJsonArray(Groups.Select(group => group.ToJson()));

        return json;
    }
}
