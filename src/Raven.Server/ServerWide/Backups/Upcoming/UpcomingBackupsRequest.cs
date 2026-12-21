using Sparrow.Json.Parsing;

namespace Raven.Server.ServerWide.Backups.Upcoming;

public sealed class UpcomingBackupsRequest
{
    public string[] Databases { get; set; }

    public DynamicJsonValue ToJson() => new()
    {
        [nameof(Databases)] = new DynamicJsonArray(Databases)
    };
}
