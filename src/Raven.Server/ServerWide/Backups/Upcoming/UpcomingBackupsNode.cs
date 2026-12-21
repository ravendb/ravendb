using Sparrow.Json.Parsing;

namespace Raven.Server.ServerWide.Backups.Upcoming;

public sealed class UpcomingBackupsNode : IDynamicJson
{
    public string NodeTag { get; set; }
    public int MaxConcurrentBackups { get; set; }
    public int UnreadableTasksCount { get; set; }

    public DynamicJsonValue ToJson() =>
        new()
        {
            [nameof(NodeTag)] = NodeTag,
            [nameof(MaxConcurrentBackups)] = MaxConcurrentBackups,
            [nameof(UnreadableTasksCount)] = UnreadableTasksCount
        };
}
