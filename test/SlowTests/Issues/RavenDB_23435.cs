using System;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Http;
using Raven.Client.Util;
using Raven.Server.Documents.Sharding;
using Raven.Server.Documents.Sharding.Executors;
using Raven.Server.ServerWide.Commands;
using Sparrow.Json;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Issues;

public class RavenDB_23435 : RavenTestBase
{
    public RavenDB_23435(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.Sharding)]
    public async Task ReplacedShardExecutorMustNotDisposeRequestExecutorsThatAreStillInUse()
    {
        using var store = Sharding.GetDocumentStore();
        var orchestrator = Sharding.GetOrchestrator(store.Database);

        // a long-lived user of the shard executor (e.g. a sharded subscription worker) keeps the request executor it got
        var (requestExecutor, oldShardExecutor) = GetRequestExecutorForShard(orchestrator, shardNumber: 0);

        // every node publishes its urls on startup, which replaces the shard executor of each orchestrator
        var url = Server.ServerStore.GetNodeHttpServerUrl();
        var (index, _) = await Server.ServerStore.SendToLeaderAsync(new UpdateServerPublishedUrlsCommand(Server.ServerStore.NodeTag, url, url, RaftIdGenerator.NewId()));
        await Server.ServerStore.Cluster.WaitForIndexNotification(index);

        var collected = await WaitForValueAsync(() =>
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            return oldShardExecutor.TryGetTarget(out _) == false;
        }, true);
        Assert.True(collected, "The replaced shard executor wasn't garbage collected");

        using (requestExecutor.ContextPool.AllocateOperationContext(out JsonOperationContext _))
        {
            // throws OperationCanceledException if the request executor was disposed
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (RequestExecutor RequestExecutor, WeakReference<ShardExecutor> ShardExecutor) GetRequestExecutorForShard(ShardedDatabaseContext orchestrator, int shardNumber)
    {
        var shardExecutor = orchestrator.ShardExecutor;
        return (shardExecutor.GetRequestExecutorAt(shardNumber), new WeakReference<ShardExecutor>(shardExecutor));
    }
}
