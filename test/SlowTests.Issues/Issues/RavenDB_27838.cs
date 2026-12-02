using System.Linq;
using System.Threading.Tasks;
using FastTests;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.ServerWide.Operations;
using Raven.Server.Config;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues
{
    public class RavenDB_27838 : RavenTestBase
    {
        private const string IndexName = "Orders/CountByCompany";
        private const string ReplacementIndexName = Constants.Documents.Indexing.SideBySideIndexNamePrefix + IndexName;

        public RavenDB_27838(ITestOutputHelper output) : base(output)
        {
        }

        private class Order
        {
            public string Company;
            public int Quantity;
        }

        private class OrderCount
        {
        }

        [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Indexes)]
        public async Task OutputDocumentsOfReplacedReplacementAreDeletedAfterRestart()
        {
            using var store = GetDocumentStore(new Options
            {
                RunInMemory = false,
                // the side-by-side replacement must not swap after the restart
                ModifyDatabaseRecord = r => r.Settings[RavenConfiguration.GetKey(x => x.Indexing.IndexStartupBehavior)] = "Pause"
            });
            await store.Maintenance.SendAsync(new StartIndexingOperation());

            await StoreOrdersAsync(store, count: 50, quantity: 1);
            await StoreOrdersAsync(store, count: 500, quantity: 0);

            await DeployIndexVersionAsync(store, version: 1, count: "1");

            // version 2 is buggy: it writes output for the first orders, then fails on orders with no quantity and gets into
            // the error state before catching up, so it never replaces version 1
            await DeployIndexVersionAsync(store, version: 2, count: "1 / order.Quantity");
            Assert.Equal(IndexState.Error, await WaitForValueAsync(async () =>
                (await store.Maintenance.SendAsync(new GetIndexStatisticsOperation(ReplacementIndexName))).State, IndexState.Error));
            await store.Maintenance.SendAsync(new StopIndexingOperation());

            var version2 = await store.Maintenance.SendAsync(new GetIndexOperation(ReplacementIndexName));
            var version2OutputPrefix = $"OrderCounts/{version2.ReduceOutputIndex}/";
            Assert.NotEmpty(await LoadStartingWithAsync(store, version2OutputPrefix));

            // version 3 fixes version 2 and replaces it, the output of version 2 is now only a pending deletion of version 3
            await DeployIndexVersionAsync(store, version: 3, count: "1");

            await RestartDatabaseAsync(store);

            // version 4 replaces version 3 and must take over its pending deletions
            await DeployIndexVersionAsync(store, version: 4, count: "1");

            await store.Maintenance.SendAsync(new StartIndexingOperation());
            Indexes.WaitForIndexing(store);

            Assert.Empty(await LoadStartingWithAsync(store, version2OutputPrefix));
        }

        private static async Task StoreOrdersAsync(IDocumentStore store, int count, int quantity)
        {
            using var session = store.OpenAsyncSession();
            for (int i = 0; i < count; i++)
                await session.StoreAsync(new Order { Company = "companies/1", Quantity = quantity });
            await session.SaveChangesAsync();
        }

        private static Task DeployIndexVersionAsync(IDocumentStore store, int version, string count)
        {
            return store.Maintenance.SendAsync(new PutIndexesOperation(new IndexDefinition
            {
                Name = IndexName,
                Maps = { $"from order in docs.Orders select new {{ order.Company, Count = {count}, Version = {version} }}" },
                Reduce = $"from result in results group result by result.Company into g select new {{ Company = g.Key, Count = g.Sum(x => x.Count), Version = {version} }}",
                OutputReduceToCollection = "OrderCounts",
                Configuration = { [RavenConfiguration.GetKey(x => x.Indexing.MapBatchSize)] = "128" }
            }));
        }

        private static async Task<OrderCount[]> LoadStartingWithAsync(IDocumentStore store, string idPrefix)
        {
            using var session = store.OpenAsyncSession();
            return (await session.Advanced.LoadStartingWithAsync<OrderCount>(idPrefix)).ToArray();
        }

        private static async Task RestartDatabaseAsync(IDocumentStore store)
        {
            await store.Maintenance.Server.SendAsync(new ToggleDatabasesStateOperation(store.Database, disable: true));
            await store.Maintenance.Server.SendAsync(new ToggleDatabasesStateOperation(store.Database, disable: false));
        }
    }
}
