using Raven.Client.Http;
using Raven.Server.ServerWide.Maintenance;
using Sparrow.Json;

namespace Raven.Server.Rachis
{
    internal sealed partial class JsonDeserializationRachis
    {
        [BlittableJsonDeserializer]
        public static partial ClusterTopology ClusterTopology(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RachisHello RachisHello(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RequestVote RequestVote(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RequestVoteResponse RequestVoteResponse(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial AppendEntries AppendEntries(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial AppendEntriesResponse AppendEntriesResponse(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RachisEntry RachisEntry(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial LogLengthNegotiation LogLengthNegotiation(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial LogLengthNegotiationResponse LogLengthNegotiationResponse(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial InstallSnapshot InstallSnapshot(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial InstallSnapshotResponse InstallSnapshotResponse(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial PutRaftCommand.PutRaftCommandResult PutRaftCommandResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ClusterMaintenanceSupervisor.ClusterMaintenanceConnectionHeader ClusterMaintenanceConnectionHeader(BlittableJsonReaderObject json);
    }
}
