using Raven.Client.Http;
using Raven.Server.ServerWide.Maintenance;
using Sparrow.Json;

namespace Raven.Server.Rachis
{
    internal sealed partial class JsonDeserializationRachis
    {
        [JsonDeserializer]
        public static partial ClusterTopology ClusterTopology(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial RachisHello RachisHello(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial RequestVote RequestVote(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial RequestVoteResponse RequestVoteResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial AppendEntries AppendEntries(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial AppendEntriesResponse AppendEntriesResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial RachisEntry RachisEntry(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial LogLengthNegotiation LogLengthNegotiation(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial LogLengthNegotiationResponse LogLengthNegotiationResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial InstallSnapshot InstallSnapshot(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial InstallSnapshotResponse InstallSnapshotResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial PutRaftCommand.PutRaftCommandResult PutRaftCommandResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ClusterMaintenanceSupervisor.ClusterMaintenanceConnectionHeader ClusterMaintenanceConnectionHeader(BlittableJsonReaderObject json);
    }
}
