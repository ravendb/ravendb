using System;
using System.Collections.Generic;
using System.Linq;
using JetBrains.Annotations;
using Raven.Client.Http;
using Raven.Server.Documents.Commands.Replication;
using Raven.Server.Documents.Replication.Stats;
using Raven.Server.Json;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.Handlers.Processors.Replication
{
    internal abstract class AbstractReplicationHandlerProcessorForGetIncomingActivityTimes<TRequestHandler, TOperationContext> : AbstractHandlerProxyReadProcessor<ReplicationIncomingLastActivityTimePreview, TRequestHandler, TOperationContext>
        where TOperationContext : JsonOperationContext
        where TRequestHandler : AbstractDatabaseRequestHandler<TOperationContext>
    {
        protected AbstractReplicationHandlerProcessorForGetIncomingActivityTimes([NotNull] TRequestHandler requestHandler)
            : base(requestHandler)
        {
        }

        protected override RavenCommand<ReplicationIncomingLastActivityTimePreview> CreateCommandForNode(string nodeTag)
        {
            return new GetReplicationIncomingActivityTimesInfoCommand(nodeTag);
        }
    }

    public sealed class ReplicationIncomingLastActivityTimePreview : IFillFromBlittableJson
    {
        public IDictionary<IncomingConnectionInfo, DateTime> Stats;

        public DynamicJsonValue ToJson()
        {
            return new DynamicJsonValue
            {
                [nameof(Stats)] = new DynamicJsonArray(Stats.Select(IncomingActivityTimeToJson))
            };
        }

        private DynamicJsonValue IncomingActivityTimeToJson(KeyValuePair<IncomingConnectionInfo, DateTime> kvp)
        {
            return new DynamicJsonValue
            {
                ["Key"] = kvp.Key.ToJson(),
                ["Value"] = kvp.Value
            };
        }

        // Stats is written as an array of key and value pairs, because its keys are objects.
        public void FillFromBlittableJson(BlittableJsonReaderObject json)
        {
            Stats = new Dictionary<IncomingConnectionInfo, DateTime>();
            if (json.TryGet(nameof(Stats), out BlittableJsonReaderArray stats) == false || stats == null)
                return;

            foreach (BlittableJsonReaderObject stat in stats)
            {
                if (stat.TryGet("Key", out BlittableJsonReaderObject key) && key != null && stat.TryGet("Value", out DateTime lastActivity))
                    Stats[JsonDeserializationServer.ReplicationIncomingConnectionInfo(key)] = lastActivity;
            }
        }
    }
}
