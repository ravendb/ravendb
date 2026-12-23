using System.Collections.Generic;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Server.Config;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues
{
    public class RavenDB_28307 : RavenTestBase
    {
        private const string IndexName = "Orders/ByCompany";

        public RavenDB_28307(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Indexes)]
        public async Task IndexFromDatabaseRecordIsPausedWhenIndexStartupBehaviorIsPause()
        {
            using var store = GetDocumentStore(new Options
            {
                RunInMemory = false,
                ModifyDatabaseRecord = r =>
                {
                    r.Settings[RavenConfiguration.GetKey(x => x.Indexing.IndexStartupBehavior)] = "Pause";
                    r.Indexes = new Dictionary<string, IndexDefinition>
                    {
                        [IndexName] = new IndexDefinition { Name = IndexName, Maps = { "from order in docs.Orders select new { order.Company }" } }
                    };
                }
            });

            var stats = await store.Maintenance.SendAsync(new GetIndexStatisticsOperation(IndexName));

            Assert.Equal(IndexRunningStatus.Paused, stats.Status);
        }
    }
}
