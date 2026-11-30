using System;
using System.Collections.Generic;
using System.Net.Http;
using System.Text;
using Microsoft.AspNetCore.Http;
using Raven.Client.Documents.Operations.CompareExchange;
using Raven.Client.Http;
using Raven.Server.Documents.Sharding.Executors;
using Sparrow.Json;

namespace Raven.Server.Documents.Sharding.Operations;

/// <summary>
/// Reads atomic guards from the shards that own their documents, as a cluster-wide read: each shard hides a guard of a
/// cluster transaction it has not applied yet.
/// </summary>
internal readonly struct ShardedGetAtomicGuardsOperation : IShardedOperation<BlittableJsonReaderObject, Dictionary<string, (long Index, BlittableJsonReaderObject Value)>>
{
    private readonly HttpContext _httpContext;
    private readonly Dictionary<int, List<string>> _keysByShard;
    private readonly JsonOperationContext _resultContext;

    public ShardedGetAtomicGuardsOperation(HttpContext httpContext, Dictionary<int, List<string>> keysByShard, JsonOperationContext resultContext)
    {
        _httpContext = httpContext;
        _keysByShard = keysByShard;
        _resultContext = resultContext;
    }

    public HttpRequest HttpRequest => _httpContext.Request;

    public RavenCommand<BlittableJsonReaderObject> CreateCommandForShard(int shardNumber) => new GetAtomicGuardsCommand(_keysByShard[shardNumber]);

    public Dictionary<string, (long Index, BlittableJsonReaderObject Value)> Combine(Dictionary<int, ShardExecutionResult<BlittableJsonReaderObject>> results)
    {
        var combined = new Dictionary<string, (long Index, BlittableJsonReaderObject Value)>(StringComparer.OrdinalIgnoreCase);
        foreach (var shardResult in results.Values)
        {
            if (shardResult.Result == null || shardResult.Result.TryGet("Results", out BlittableJsonReaderArray items) == false)
                continue;

            foreach (BlittableJsonReaderObject item in items)
            {
                var value = CompareExchangeValue<BlittableJsonReaderObject>.CreateFrom(item);
                combined[value.Key] = (value.Index, value.Value?.Clone(_resultContext));
            }
        }

        return combined;
    }

    private sealed class GetAtomicGuardsCommand : RavenCommand<BlittableJsonReaderObject>
    {
        private readonly List<string> _keys;

        public GetAtomicGuardsCommand(List<string> keys)
        {
            _keys = keys;
            ResponseType = RavenCommandResponseType.Object;
        }

        public override bool IsReadRequest => true;

        public override HttpRequestMessage CreateRequest(JsonOperationContext ctx, ServerNode node, out string url)
        {
            var sb = new StringBuilder(node.Url).Append("/databases/").Append(node.Database).Append("/cmpxchg?txMode=ClusterWide");
            foreach (var key in _keys)
                sb.Append("&key=").Append(Uri.EscapeDataString(key));

            url = sb.ToString();
            return new HttpRequestMessage { Method = HttpMethod.Get };
        }

        public override void SetResponse(JsonOperationContext context, BlittableJsonReaderObject response, bool fromCache)
        {
            Result = response;
        }
    }
}
