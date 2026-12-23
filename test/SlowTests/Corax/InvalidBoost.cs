using System.Linq;
using FastTests;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.Exceptions;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Corax;

public class InvalidBoost(ITestOutputHelper output) : RavenTestBase(output)
{
    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData("NaN", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("Infinity", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("-Infinity", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData(1e39, SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData(-1, SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("-0.5", SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void QueryBoostIsRejected(Options options, object boost)
    {
        using var store = GetDocumentStore(options);
        using (var session = store.OpenSession())
        {
            session.Store(new Item { Name = "a" }, "items/1");
            session.SaveChanges();
        }

        using (var session = store.OpenSession())
        {
            var query = session.Advanced
                .RawQuery<Item>("from Items where boost(Name = 'a', $boost) order by score()")
                .AddParameter("boost", boost);

            Assert.Throws<InvalidQueryException>(() => query.ToList());
        }
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Indexes)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void DocumentBoostIsRejected(Options options)
    {
        using var store = GetDocumentStore(options);
        using (var session = store.OpenSession())
        {
            session.Store(new Item { Name = "a" }, "items/1");
            session.Store(new Item { Name = "nan" }, "items/2");
            session.Store(new Item { Name = "inf" }, "items/3");
            session.Store(new Item { Name = "-inf" }, "items/4");
            session.SaveChanges();
        }

        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = "BoostedItems",
            Maps =
            {
                "from item in docs.Items select new { item.Name }.Boost(item.Name == \"nan\" ? float.NaN : item.Name == \"inf\" ? float.PositiveInfinity : item.Name == \"-inf\" ? float.NegativeInfinity : 2f)"
            }
        }));
        Indexes.WaitForIndexing(store, allowErrors: true);

        var errors = store.Maintenance.Send(new GetIndexErrorsOperation(["BoostedItems"])).Single().Errors;
        Assert.Equal(["items/2", "items/3"], errors.Select(x => x.Document).Order());
    }

    private class Item
    {
        public string Id { get; set; }
        public string Name { get; set; }
    }
}
