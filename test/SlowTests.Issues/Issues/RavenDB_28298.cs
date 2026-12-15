using System.Collections.Generic;
using System.Linq;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.BulkInsert;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Linq;
using Raven.Client.Documents.Session;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_28298 : RavenTestBase
{
    public RavenDB_28298(ITestOutputHelper output) : base(output)
    {
    }

    private const int Count = 1000;

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void RandomPageMustBeAPrefixOfTheQueryWithoutLimit(Options options)
    {
        using IDocumentStore store = CreateStore(options);

        List<int> all = Ages(store, start: 0, take: null);
        Assert.Equal(Count, all.Count);
        foreach (int k in new[] { 1, 2, 30, 31, 500, Count - 1, Count })
            Assert.Equal(all.Take(k), Ages(store, start: 0, take: k));

        List<int> filtered = Ages(store, start: 0, take: null, maxAge: 500);
        Assert.Equal(500, filtered.Count);
        foreach (int k in new[] { 1, 14, 15, 499, 500, 600 })
            Assert.Equal(filtered.Take(k), Ages(store, start: 0, take: k, maxAge: 500));
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void RandomPagesMustCoverEveryDocumentOnce(Options options)
    {
        using IDocumentStore store = CreateStore(options);

        List<int> pages = new();
        for (int start = 0; start < Count; start += 30)
            pages.AddRange(Ages(store, start, take: 30));

        Assert.Equal(Ages(store, start: 0, take: null), pages);
        Assert.Equal(Enumerable.Range(0, Count), pages.Order());
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void DistinctRandomPageMustMatchTheLimitedPage(Options options)
    {
        using IDocumentStore store = CreateStore(options);

        foreach (int k in new[] { 1, 30, 31, Count })
        {
            using IDocumentSession session = store.OpenSession();
            List<int> distinct = session.Query<Item, Items_Index>()
                .Customize(x => x.RandomOrdering("x"))
                .Select(x => x.Age)
                .Distinct()
                .Take(k)
                .ToList();

            Assert.Equal(Ages(store, start: 0, take: k), distinct);
        }
    }

    private IDocumentStore CreateStore(Options options)
    {
        IDocumentStore store = GetDocumentStore(options);
        using (BulkInsertOperation bulk = store.BulkInsert())
        {
            for (int i = 0; i < Count; i++)
                bulk.Store(new Item { Age = i }, $"items/{i}");
        }

        new Items_Index().Execute(store);
        Indexes.WaitForIndexing(store);
        return store;
    }

    private static List<int> Ages(IDocumentStore store, int start, int? take, int? maxAge = null)
    {
        using IDocumentSession session = store.OpenSession();
        IRavenQueryable<Item> query = session.Query<Item, Items_Index>()
            .Customize(x => x.RandomOrdering("x"))
            .Skip(start);
        if (maxAge.HasValue)
            query = query.Where(x => x.Age < maxAge.Value);
        if (take.HasValue)
            query = query.Take(take.Value);
        return query.Select(x => x.Age).ToList();
    }

    private class Item
    {
        public string Id { get; set; }
        public int Age { get; set; }
    }

    private class Items_Index : AbstractIndexCreationTask<Item>
    {
        public Items_Index()
        {
            Map = items => from i in items
                select new { i.Age };
        }
    }
}
