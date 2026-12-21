using Sparrow.Json.Parsing;

namespace Raven.Server.ServerWide.Backups.Upcoming;

public sealed class UpcomingBackupsTimelineRequest
{
    public string[] Databases { get; set; }

    public string[] OverlapDatabases { get; set; }

    public DynamicJsonValue ToJson() => new()
    {
        [nameof(Databases)] = new DynamicJsonArray(Databases),
        [nameof(OverlapDatabases)] = new DynamicJsonArray(OverlapDatabases)
    };
}
