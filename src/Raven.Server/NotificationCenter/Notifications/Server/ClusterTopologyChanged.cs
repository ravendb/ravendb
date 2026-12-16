using System.Collections.Generic;
using Raven.Client.Http;
using Raven.Client.ServerWide;
using Raven.Server.Commercial;
using Sparrow.Json.Parsing;

namespace Raven.Server.NotificationCenter.Notifications.Server
{
    public sealed class ClusterTopologyChanged : Notification
    {
        internal ClusterTopologyChanged() : base(NotificationType.ClusterTopologyChanged, null)
        {
        }

        public override string Id => $"{Type}";

        public ClusterTopology Topology { get; internal set; }

        public Dictionary<string, NodeStatus> Status { get; internal set; }

        public string Leader { get; internal set; }

        public string NodeTag { get; set; }
        
        public long CurrentTerm { get; internal set; }

        public RachisState CurrentState { get; set; }

        public Dictionary<string, DetailsPerNode> NodeLicenseDetails { get; internal set; }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();

            json[nameof(Topology)] = Topology.ToJson();
            json[nameof(Leader)] = Leader;
            json[nameof(NodeTag)] = NodeTag;
            json[nameof(Status)] = DynamicJsonValue.Convert(Status);
            json[nameof(CurrentTerm)] = CurrentTerm;
            json[nameof(NodeLicenseDetails)] = DynamicJsonValue.Convert(NodeLicenseDetails);
            json[nameof(CurrentState)] = CurrentState;

            return json;
        }

        public static ClusterTopologyChanged Create(ClusterTopology clusterTopology, 
            string leaderTag, string nodeTag, long term, RachisState state,
            Dictionary<string, NodeStatus> status,
            Dictionary<string, DetailsPerNode> nodeLicenseDetails)
        {
            return new ClusterTopologyChanged
            {
                Severity = NotificationSeverity.Info,
                Title = "Cluster topology was changed",
                Topology = clusterTopology,
                Leader = leaderTag,
                NodeTag = nodeTag,
                CurrentState = state,
                Status = status,
                CurrentTerm = term,
                NodeLicenseDetails = nodeLicenseDetails,
                IsPersistent = false
            };
        }
    }
}
