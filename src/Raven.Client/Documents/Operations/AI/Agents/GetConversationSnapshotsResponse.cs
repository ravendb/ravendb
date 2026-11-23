using System.Collections.Generic;
using Raven.Client.Documents.AI;

namespace Raven.Client.Documents.Operations.AI.Agents;

internal class GetConversationSnapshotsResponse
{
    public List<AiConversationSnapshot> Snapshots { get; set; }
}
