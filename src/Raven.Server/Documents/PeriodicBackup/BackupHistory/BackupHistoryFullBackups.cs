using System.Collections.Generic;
using System.Linq;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryFullBackups : IDynamicJson
{
    public List<BackupHistoryFullBackup> FullBackups { get; set; } = [];

    public DynamicJsonValue ToJson() => new()
    {
        [nameof(FullBackups)] = new DynamicJsonArray(FullBackups.Select(fullBackup => fullBackup.ToJson()))
    };
}

public sealed class BackupHistoryFullBackup : IDynamicJson
{
    public BackupGroupKey Group { get; set; }
    public BackupHistoryEntry FullBackup { get; set; }

    public DynamicJsonValue ToJson() => new()
    {
        [nameof(Group)] = Group.ToJson(),
        [nameof(FullBackup)] = FullBackup.ToJson()
    };
}
