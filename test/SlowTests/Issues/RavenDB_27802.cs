using System.Linq;
using System.Net.Http;
using System.Text.Json;
using System.Threading.Tasks;
using FastTests;
using Raven.Client;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.Documents.Queries.Highlighting;
using Raven.Client.Documents.Session;
using Raven.Server.Extensions;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_27802 : RavenTestBase
{
    public RavenDB_27802(ITestOutputHelper output) : base(output)
    {
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void PageMustBeFilledFromTheRemainingMatches(Options options)
    {
        using var store = GetDocumentStore(options);
        CreateItemsAndDeleteWithIndexingStopped(store, "items/11", "items/12");

        using var querySession = store.OpenSession();
        var page = querySession.Query<Item, Items_Index>().Where(x => x.Age > 10).OrderBy(x => x.Age).Take(5).ToList();

        Assert.Equal(new long[] { 13, 14, 15, 16, 17 }, page.Select(x => x.Age));
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void UnsortedPageMustBeFilledFromTheRemainingMatches(Options options)
    {
        using var store = GetDocumentStore(options);
        CreateItemsAndDeleteWithIndexingStopped(store, "items/0", "items/1");

        using var querySession = store.OpenSession();
        var all = querySession.Query<Item, Items_Index>().Where(x => x.Age < 10 || x.Age > 25).ToList();
        var page = querySession.Query<Item, Items_Index>().Where(x => x.Age < 10 || x.Age > 25).Take(5).ToList();

        Assert.Equal(12, all.Count);
        Assert.Equal(all.Take(5).Select(x => x.Id), page.Select(x => x.Id));

        all = querySession.Query<Item, Items_Index>().ToList();
        page = querySession.Query<Item, Items_Index>().Take(5).ToList();

        Assert.Equal(28, all.Count);
        Assert.Equal(all.Take(5).Select(x => x.Id), page.Select(x => x.Id));
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void SortedPageWithoutWhereMustBeFilledFromTheRemainingMatches(Options options)
    {
        using var store = GetDocumentStore(options);
        CreateItemsAndDeleteWithIndexingStopped(store, "items/0", "items/1", "items/2");

        using var querySession = store.OpenSession();
        var page = querySession.Query<Item, Items_Index>().OrderBy(x => x.Age).Take(5).ToList();

        Assert.Equal(new long[] { 3, 4, 5, 6, 7 }, page.Select(x => x.Age));
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void DescendingPageWithoutWhereMustKeepRowsWithoutAValueLast(Options options)
    {
        using var store = GetDocumentStore(options);
        using (var session = store.OpenSession())
        {
            for (int i = 0; i < 30; i++)
                session.Store(new Item { Age = i, Tag = $"n{i:00}" }, $"items/{i}");
            session.Store(new Item { Age = 30 }, "items/30");
            session.Store(new Item { Age = 31 }, "items/31");
            var withoutTag = new ItemWithoutTag { Age = 32 };
            session.Store(withoutTag, "items/32");
            session.Advanced.GetMetadataFor(withoutTag)[Constants.Documents.Metadata.Collection] = "Items";
            session.SaveChanges();
        }

        new Items_Index().Execute(store);
        using (var session = store.OpenSession())
            session.Query<Item>().OrderByDescending(x => x.Tag).ToList();
        Indexes.WaitForIndexing(store);

        store.Maintenance.Send(new StopIndexingOperation());
        using (var session = store.OpenSession())
        {
            for (int i = 17; i < 30; i++)
                session.Delete($"items/{i}");
            session.SaveChanges();
        }

        using var querySession = store.OpenSession();
        foreach (var indexName in new[] { new Items_Index().IndexName, null })
        {
            var all = querySession.Query<Item>(indexName).OrderByDescending(x => x.Tag).ToList();
            var page = querySession.Query<Item>(indexName).OrderByDescending(x => x.Tag).Take(5).ToList();
            var uncappedPageAfterOffset = querySession.Query<Item>(indexName).Statistics(out _).OrderByDescending(x => x.Tag).Skip(2).Take(5).ToList();
            var pageAfterOffset = querySession.Query<Item>(indexName).OrderByDescending(x => x.Tag).Skip(2).Take(5).ToList();

            Assert.Equal(20, all.Count);
            Assert.Equal(all.Take(5).Select(x => x.Id), page.Select(x => x.Id));
            Assert.Equal(uncappedPageAfterOffset.Select(x => x.Id), pageAfterOffset.Select(x => x.Id));
        }
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void RandomPageMustBeFilledFromTheRemainingMatches(Options options)
    {
        using var store = GetDocumentStore(options);
        using (var bulk = store.BulkInsert())
        {
            for (int i = 0; i < 1000; i++)
                bulk.Store(new Item { Age = i }, $"items/{i}");
        }

        new Items_Index().Execute(store);
        Indexes.WaitForIndexing(store);

        store.Maintenance.Send(new StopIndexingOperation());
        using (var session = store.OpenSession())
        {
            for (int i = 0; i < 1000; i++)
            {
                if (i % 10 != 0)
                    session.Delete($"items/{i}");
            }
            session.SaveChanges();
        }

        using var querySession = store.OpenSession();
        foreach (var seed in new[] { "a", "b", "c", "d", "e" })
        {
            var all = querySession.Query<Item, Items_Index>().Customize(x => x.RandomOrdering(seed)).ToList();
            var page = querySession.Query<Item, Items_Index>().Customize(x => x.RandomOrdering(seed)).Take(50).ToList();

            Assert.Equal(100, all.Count);
            Assert.Equal(all.Take(50).Select(x => x.Id), page.Select(x => x.Id));
        }

        for (int run = 0; run < 5; run++)
        {
            var page = querySession.Query<Item, Items_Index>().Customize(x => x.RandomOrdering()).Take(50).ToList();
            Assert.Equal(50, page.Select(x => x.Id).Distinct().Count());
        }
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void RandomPagesMustFitTogether(Options options)
    {
        using var store = GetDocumentStore(options);
        CreateItemsAndDeleteWithIndexingStopped(store);

        using var querySession = store.OpenSession();
        var all = querySession.Query<Item, Items_Index>().Customize(x => x.RandomOrdering("x")).ToList();
        var pages = Enumerable.Range(0, 5).SelectMany(i => querySession.Query<Item, Items_Index>().Customize(x => x.RandomOrdering("x")).Skip(i * 7).Take(7).ToList());

        Assert.Equal(all.Select(x => x.Id), pages.Select(x => x.Id));
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void RefilledPageMustNotRepeatRowsWithEqualSortKeys(Options options)
    {
        using var store = GetDocumentStore(options);
        using (var bulk = store.BulkInsert())
        {
            for (int i = 0; i < 3000; i++)
                bulk.Store(new Item { Tag = "x", Age = i % 3 });
        }

        new Items_Index().Execute(store);
        Indexes.WaitForIndexing(store);

        using (var session = store.OpenSession())
        {
            var first = session.Query<Item, Items_Index>().OrderBy(x => x.Tag).ThenByDescending(x => x.Age).Take(20).ToList();

            store.Maintenance.Send(new StopIndexingOperation());
            foreach (var item in first.Take(5))
                session.Delete(item);
            session.SaveChanges();
        }

        using var querySession = store.OpenSession();
        var page = querySession.Query<Item, Items_Index>().OrderBy(x => x.Tag).ThenByDescending(x => x.Age).Take(20).ToList();

        Assert.Equal(20, page.Select(x => x.Id).Distinct().Count());
        Assert.All(page, x => Assert.Equal(2, x.Age));
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying | RavenTestCategory.Highlighting)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void RefilledPageMustKeepTheHighlightings(Options options)
    {
        using var store = GetDocumentStore(options);
        using (var session = store.OpenSession())
        {
            for (int i = 1; i <= 10; i++)
                session.Store(new Product { Category = "x", Name = $"chai {i}" }, $"products/{i}");
            session.SaveChanges();
        }

        var highlightingOptions = new HighlightingOptions { PreTags = ["<b>"], PostTags = ["</b>"] };
        using (var session = store.OpenSession())
            Query(session, sorted: false, highlightingOptions, out _).ToList();

        Indexes.WaitForIndexing(store);
        store.Maintenance.Send(new StopIndexingOperation());
        using (var session = store.OpenSession())
        {
            session.Delete("products/2");
            session.SaveChanges();
        }

        foreach (var sorted in new[] { false, true })
        {
            using var session = store.OpenSession();
            var all = Query(session, sorted, highlightingOptions, out var allHighlightings).ToList();
            var page = Query(session, sorted, highlightingOptions, out var pageHighlightings).Take(5).ToList();

            Assert.Equal(9, all.Count);
            Assert.Equal(all.Take(5).Select(x => x.Id), page.Select(x => x.Id));
            Assert.All(page, x => Assert.Equal(allHighlightings.GetFragments(x.Id), pageHighlightings.GetFragments(x.Id)));
        }

        static IQueryable<Product> Query(IDocumentSession session, bool sorted, HighlightingOptions options, out Highlightings highlightings)
        {
            var query = session.Query<Product>().Highlight(x => x.Name, 18, 1, options, out highlightings).Where(x => x.Category == "x");
            return sorted ? query.OrderBy(x => x.Name) : query;
        }
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task HugePageSizeMustKeepTheOffset(Options options)
    {
        using var store = GetDocumentStore(options);
        using (var bulk = store.BulkInsert())
        {
            for (int i = 0; i < 3000; i++)
                bulk.Store(new Item { Age = i }, $"items/{i}");
        }

        new Items_Index().Execute(store);
        Indexes.WaitForIndexing(store);

        // only a raw query can ask for a page size above int.MaxValue
        using var client = new HttpClient().WithConventions(store.Conventions);
        foreach (var (query, first) in new[] { ("from index 'Items/Index' where Age >= 2 order by Age as long", 2502), ("from index 'Items/Index' order by Age as long", 2500) })
        {
            var response = await client.PostAsync($"{store.Urls[0]}/databases/{store.Database}/queries", new StringContent(
                $"{{\"Query\":\"{query}\",\"Start\":2500,\"PageSize\":{long.MaxValue},\"SkipStatistics\":true}}"));
            using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
            var ids = json.RootElement.GetProperty("Results").EnumerateArray().Select(x => x.GetProperty("@metadata").GetProperty("@id").GetString());

            Assert.Equal(Enumerable.Range(first, 3000 - first).Select(i => $"items/{i}"), ids);
        }
    }

    private void CreateItemsAndDeleteWithIndexingStopped(Raven.Client.Documents.IDocumentStore store, params string[] idsToDelete)
    {
        using (var session = store.OpenSession())
        {
            for (int i = 0; i < 30; i++)
                session.Store(new Item { Age = i }, $"items/{i}");
            session.SaveChanges();
        }

        new Items_Index().Execute(store);
        Indexes.WaitForIndexing(store);

        store.Maintenance.Send(new StopIndexingOperation());
        using (var session = store.OpenSession())
        {
            foreach (var id in idsToDelete)
                session.Delete(id);
            session.SaveChanges();
        }
    }

    private class Item
    {
        public string Id { get; set; }
        public long Age { get; set; }
        public string Tag { get; set; }
    }

    private class ItemWithoutTag
    {
        public long Age { get; set; }
    }

    private class Product
    {
        public string Id { get; set; }
        public string Category { get; set; }
        public string Name { get; set; }
    }

    private class Items_Index : AbstractIndexCreationTask<Item>
    {
        public Items_Index()
        {
            Map = items => from i in items
                select new { i.Age, i.Tag };
        }
    }
}
