using System.Linq;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Exceptions;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_27819 : RavenTestBase
{
    public RavenDB_27819(ITestOutputHelper output) : base(output)
    {
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void NumericArgumentMustBeRejected(Options options)
    {
        using var store = GetDocumentStore(options);
        CreateData(store);

        using var querySession = store.OpenSession();
        var query = querySession.Advanced.DocumentQuery<Item, Items_Index>()
            .WhereEquals(x => x.Tag, "t1")
            .AndAlso()
            .WhereStartsWith("Name", 1);

        Assert.Throws<InvalidQueryException>(() => query.ToList());
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All, Data = new object[] { "startsWith" })]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All, Data = new object[] { "endsWith" })]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All, Data = new object[] { "search" })]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All, Data = new object[] { "regex" })]
    public void NumericArgumentOfAStringMethodMustBeRejected(Options options, string method)
    {
        using var store = GetDocumentStore(options);
        CreateData(store);

        using var session = store.OpenSession();
        Assert.Throws<InvalidQueryException>(() => session.Advanced
            .RawQuery<Item>($"from index 'Items/Index' where Tag = 't1' and {method}(Name, 1)")
            .ToList());
        Assert.Throws<InvalidQueryException>(() => session.Advanced
            .RawQuery<Item>($"from index 'Items/Index' where Tag = 't1' and {method}(Name, $p)")
            .AddParameter("p", 1.5)
            .ToList());
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void NumericParameterMustBeRejectedWhenTheQueryShapeIsCached(Options options)
    {
        using var store = GetDocumentStore(options);
        CreateData(store);

        const string query = "from index 'Items/Index' where Tag = 't1' and startsWith(Name, $p)";
        using var session = store.OpenSession();
        var results = session.Advanced.RawQuery<Item>(query).AddParameter("p", "t1").ToList();
        Assert.Equal("t1-abc", Assert.Single(results).Name);

        Assert.Throws<InvalidQueryException>(() => session.Advanced.RawQuery<Item>(query).AddParameter("p", 1).ToList());
    }

    private void CreateData(IDocumentStore store)
    {
        using (var session = store.OpenSession())
        {
            session.Store(new Item { Name = "t1-abc", Tag = "t1" });
            session.Store(new Item { Name = "1x", Tag = "t1" });
            session.SaveChanges();
        }

        new Items_Index().Execute(store);
        Indexes.WaitForIndexing(store);
    }

    private class Item
    {
        public string Id { get; set; }
        public string Name { get; set; }
        public string Tag { get; set; }
    }

    private class Items_Index : AbstractIndexCreationTask<Item>
    {
        public Items_Index()
        {
            Map = items => from i in items
                select new { i.Name, i.Tag };
        }
    }
}
