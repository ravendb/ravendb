using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using JetBrains.Annotations;
using Raven.Client.Http;
using Raven.Server.Documents.Commands.Replication;
using Raven.Server.Documents.Replication;
using Raven.Server.Documents.Replication.Stats;
using Raven.Server.Json;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.Handlers.Processors.Replication
{
    internal abstract class AbstractReplicationHandlerProcessorForGetIncomingRejectionInfo<TRequestHandler, TOperationContext> : AbstractHandlerProxyReadProcessor<ReplicationIncomingRejectionInfoPreview, TRequestHandler, TOperationContext>
        where TOperationContext : JsonOperationContext
        where TRequestHandler : AbstractDatabaseRequestHandler<TOperationContext>
    {
        protected AbstractReplicationHandlerProcessorForGetIncomingRejectionInfo([NotNull] TRequestHandler requestHandler)
            : base(requestHandler)
        {
        }

        protected override RavenCommand<ReplicationIncomingRejectionInfoPreview> CreateCommandForNode(string nodeTag)
        {
            return new GetIncomingReplicationRejectionInfoCommand(nodeTag);
        }
    }

    public sealed class ReplicationIncomingRejectionInfoPreview : IFillFromBlittableJson
    {
        public IDictionary<IncomingConnectionInfo, ConcurrentQueue<ReplicationLoader.IncomingConnectionRejectionInfo>> Stats;

        public DynamicJsonValue ToJson()
        {
            return new DynamicJsonValue
            {
                [nameof(Stats)] = new DynamicJsonArray(Stats.Select(IncomingRejectionInfoToJson))
            };
        }

        private DynamicJsonValue IncomingRejectionInfoToJson(KeyValuePair<IncomingConnectionInfo, ConcurrentQueue<ReplicationLoader.IncomingConnectionRejectionInfo>> kvp)
        {
            return new DynamicJsonValue
            {
                ["Key"] = kvp.Key.ToJson(),
                ["Value"] = new DynamicJsonArray(kvp.Value.Select(x => new DynamicJsonValue
                {
                    ["Reason"] = x.Reason,
                    ["When"] = x.When
                }))
            };
        }

        // Stats is written as an array of key and value pairs, because its keys are objects.
        public void FillFromBlittableJson(BlittableJsonReaderObject json)
        {
            Stats = new Dictionary<IncomingConnectionInfo, ConcurrentQueue<ReplicationLoader.IncomingConnectionRejectionInfo>>();
            if (json.TryGet(nameof(Stats), out BlittableJsonReaderArray stats) == false || stats == null)
                return;

            foreach (BlittableJsonReaderObject stat in stats)
            {
                if (stat.TryGet("Key", out BlittableJsonReaderObject key) == false || key == null ||
                    stat.TryGet("Value", out BlittableJsonReaderArray rejections) == false || rejections == null)
                    continue;

                ConcurrentQueue<ReplicationLoader.IncomingConnectionRejectionInfo> queue = new();
                foreach (BlittableJsonReaderObject rejection in rejections)
                {
                    rejection.TryGet("Reason", out string reason);
                    rejection.TryGet("When", out DateTime when);
                    queue.Enqueue(new ReplicationLoader.IncomingConnectionRejectionInfo { Reason = reason, When = when });
                }

                Stats[JsonDeserializationServer.ReplicationIncomingConnectionInfo(key)] = queue;
            }
        }
    }
}
