using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.BackupHistory;

public sealed class BackupHistoryRequest
{
    public string[] Databases { get; set; }

    public DynamicJsonValue ToJson() => new()
    {
        [nameof(Databases)] = new DynamicJsonArray(Databases)
    };
}
