using System.Linq;
using FastTests;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Queries.Timings;
using Raven.Server.Config;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_28505(ITestOutputHelper output) : RavenTestBase(output)
{
    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [InlineData(null, "order by Age as long", "FieldSortedScan", null)]
    [InlineData("BitmapPipeline", "order by Age as long", "BitmapPipeline", null)]
    [InlineData(null, "where Name = 'a' and Age >= 0 order by Age as long", "BitmapPipeline", null)]
    [InlineData("FieldSortedScan", "where Name = 'a' and Age >= 0 order by Age as long", "FieldSortedScan", null)]
    [InlineData("BitmapPipeline", "where Name = 'a' and Age >= 0", "BitmapPipeline", "1")]
    public void ForcedExecutionStrategyIsVisibleInTheQueryPlan(string forced, string rql, string expectedStrategy, string expectedEntryScanAfter)
    {
        using var store = GetDocumentStore();
        using (var session = store.OpenSession())
        {
            for (int i = 0; i < 10; i++)
                session.Store(new Item { Name = i % 2 == 0 ? "a" : "b", Age = i });
            session.SaveChanges();
        }

        new Items_Index(forced).Execute(store);
        Indexes.WaitForIndexing(store);

        using (var session = store.OpenSession())
        {
            _ = session.Advanced.RawQuery<Item>($"from index 'Items/Index' {rql} include timings()").Timings(out var timings).ToList();

            var plan = (QueryInspectionNode)timings.QueryPlan;
            Assert.Equal(expectedStrategy, FindParameter(plan, "OptimizationHint"));
            Assert.Equal(expectedEntryScanAfter, FindParameter(plan, "SwitchedAfterClauses"));
        }
    }

    private static string FindParameter(QueryInspectionNode node, string name) =>
        node.Parameters != null && node.Parameters.TryGetValue(name, out var value)
            ? value
            : node.Children?.Select(child => FindParameter(child, name)).FirstOrDefault(x => x != null);

    private class Item
    {
        public string Name { get; set; }
        public int Age { get; set; }
    }

    private class Items_Index : AbstractIndexCreationTask<Item>
    {
        public Items_Index(string forced)
        {
            Map = items => from item in items select new { item.Name, item.Age };
            SearchEngineType = Raven.Client.Documents.Indexes.SearchEngineType.Corax;

            if (forced != null)
                Configuration[RavenConfiguration.GetKey(x => x.Indexing.CoraxForcedExecutionStrategy)] = forced;
        }
    }
}
