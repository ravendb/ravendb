using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Microsoft.Extensions.Primitives;
using Raven.Client.Util;
using Raven.Server.Documents.Sharding.Operations;
using Raven.Server.ServerWide.Context;
using Raven.Server.Web.System.Processors.CompareExchange;
using Sparrow.Json;

namespace Raven.Server.Documents.Sharding.Handlers.Processors.CompareExchange;

internal sealed class ShardedCompareExchangeHandlerProcessorForGetCompareExchangeValues : AbstractCompareExchangeHandlerProcessorForGetCompareExchangeValues<ShardedDatabaseRequestHandler, TransactionOperationContext>
{
    public ShardedCompareExchangeHandlerProcessorForGetCompareExchangeValues([NotNull] ShardedDatabaseRequestHandler requestHandler) 
        : base(requestHandler, requestHandler.DatabaseContext.CompareExchangeStorage)
    {
    }

    // Each shard applies cluster transactions on its own, so in a cluster-wide read the shard that owns the document reads
    // its atomic guard, as a sharded Load does
    protected override async ValueTask GetCompareExchangeValuesByKeyAsync(StringValues keys, bool clusterWideTx)
    {
        if (clusterWideTx == false || keys.Any(ClusterWideTransactionHelper.IsAtomicGuardKey) == false)
        {
            await base.GetCompareExchangeValuesByKeyAsync(keys, clusterWideTx);
            return;
        }

        var sw = Stopwatch.StartNew();

        using (ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            var guardKeys = keys.Where(ClusterWideTransactionHelper.IsAtomicGuardKey).Distinct(StringComparer.OrdinalIgnoreCase).ToList();
            var idsByShard = ShardLocator.GetDocumentIdsByShards(context, RequestHandler.DatabaseContext, guardKeys.Select(ClusterWideTransactionHelper.ExtractDocumentIdFromAtomicGuard));
            var keysByShard = idsByShard.ToDictionary(x => x.Key, x => x.Value.Ids.Select(ClusterWideTransactionHelper.GetAtomicGuardKey).ToList());

            var op = new ShardedGetAtomicGuardsOperation(HttpContext, keysByShard, context);
            var guards = await RequestHandler.DatabaseContext.ShardExecutor.ExecuteParallelForShardsAsync(keysByShard.Keys.ToArray(), op, RequestHandler.AbortRequestToken);

            using (ClusterContextPool.AllocateOperationContext(out ClusterOperationContext clusterContext))
            using (clusterContext.OpenReadTransaction())
            {
                var items = new List<(string Key, long Index, BlittableJsonReaderObject Value)>(keys.Count);
                foreach (var key in keys)
                {
                    if (ClusterWideTransactionHelper.IsAtomicGuardKey(key))
                    {
                        items.Add(guards.TryGetValue(key, out var guard) ? (key, guard.Index, guard.Value) : (key, -1, null));
                        continue;
                    }

                    var item = CompareExchangeStorage.GetCompareExchangeValue(clusterContext, key);
                    items.Add((key, item.Index, item.Value));
                }

                await WriteCompareExchangeValuesByKeyAsync(context, items, sw);
            }
        }
    }
}
