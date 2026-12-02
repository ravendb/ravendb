using System.Collections.Generic;
using System.Linq;
using Raven.Client.Exceptions;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryRequest
{
    public List<string> Databases { get; set; }

    public List<string> OverlapDatabases { get; set; }

    public List<BackupGroup> Groups { get; set; }

    internal void Validate()
    {
        if (Groups.Any(group => group.DatabaseName == null || group.FullBackup == null))
            throw new BadRequestException($"Every group in '{nameof(Groups)}' must have a '{nameof(BackupGroup.DatabaseName)}' and a '{nameof(BackupGroup.FullBackup)}'");
    }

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
