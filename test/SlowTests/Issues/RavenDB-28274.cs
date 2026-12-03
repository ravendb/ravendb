using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.ServerWide.Operations;
using Raven.Server.ServerWide.Commands.Indexes;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Issues;

public class RavenDB_28274 : RavenTestBase
{
    public RavenDB_28274(ITestOutputHelper output) : base(output)
    {
    }

    private const string Map = "map('Orders', o => ({ Company: o.Company, Count: 1 }))";

    // a reduce that never calls groupBy(...).aggregate(...): the bare reduce(...) call is swallowed by the
    // null-propagation reference resolver, so the index compiles as map-reduce without any group by fields
    private const string ReduceWithoutGroupBy = "reduce(function (results) { return results; })";

    private const string ReduceWithOnlyComment = "// TODO: write the reduce";

    [RavenTheory(RavenTestCategory.Indexes | RavenTestCategory.JavaScript)]
    [RavenData(ReduceWithoutGroupBy, DatabaseMode = RavenDatabaseMode.All)]
    [RavenData(ReduceWithOnlyComment, DatabaseMode = RavenDatabaseMode.All)]
    public void PuttingJavaScriptMapReduceIndexWithoutGroupByAggregateShouldThrow(Options options, string reduce)
    {
        using (var store = GetDocumentStore(options))
        {
            var definition = new IndexDefinition
            {
                Name = "Orders/ByCompany",
                Maps = new HashSet<string> { Map },
                Reduce = reduce
            };

            var e = Assert.ThrowsAny<Exception>(() => store.Maintenance.Send(new PutIndexesOperation(definition)));
            Assert.Contains("groupBy(...).aggregate(...)", e.Message);

            Assert.Null(store.Maintenance.Send(new GetIndexOperation(definition.Name)));
        }
    }

    [RavenFact(RavenTestCategory.Indexes | RavenTestCategory.Sharding)]
    public async Task ShardedDatabaseShouldLoadWhenRecordContainsInvalidJavaScriptMapReduceIndex()
    {
        // on disk, so the data survives the disable / enable cycle below
        using (var store = Sharding.GetDocumentStore(new Options { RunInMemory = false }))
        {
            var validIndex = new IndexDefinition
            {
                Name = "Orders/ByCompanyMap",
                Maps = new HashSet<string> { Map }
            };
            await store.Maintenance.SendAsync(new PutIndexesOperation(validIndex));

            using (var session = store.OpenAsyncSession())
            {
                await session.StoreAsync(new Order { Company = "companies/1" }, "orders/1");
                await session.SaveChangesAsync();
            }

            Indexes.WaitForIndexing(store);

            // simulate a record written before the PUT validation existed: send the command directly, bypassing the handler
            var invalidIndex = new IndexDefinition
            {
                Name = "Orders/ByCompany",
                Maps = new HashSet<string> { Map },
                Reduce = ReduceWithoutGroupBy
            };
            var command = new PutIndexCommand(invalidIndex, store.Database, source: null, DateTime.UtcNow, Guid.NewGuid().ToString(),
                revisionsToKeep: 10, IndexDeploymentMode.Parallel);
            var (raftIndex, _) = await Server.ServerStore.SendToLeaderAsync(command);
            await Server.ServerStore.Cluster.WaitForIndexNotification(raftIndex);

            // reload the database so the orchestrator context is built from the record
            await store.Maintenance.Server.SendAsync(new ToggleDatabasesStateOperation(store.Database, disable: true));
            await store.Maintenance.Server.SendAsync(new ToggleDatabasesStateOperation(store.Database, disable: false));

            using (var session = store.OpenAsyncSession())
            {
                await session.StoreAsync(new Order { Company = "companies/2" }, "orders/2");
                await session.SaveChangesAsync();
            }

            using (var session = store.OpenAsyncSession())
            {
                var order = await session.LoadAsync<Order>("orders/1");
                Assert.NotNull(order);

                var results = await session.Query<Order>(validIndex.Name).Customize(x => x.WaitForNonStaleResults()).ToListAsync();
                Assert.Equal(2, results.Count);
            }
        }
    }

    private class Order
    {
        public string Id { get; set; }
        public string Company { get; set; }
    }
}
