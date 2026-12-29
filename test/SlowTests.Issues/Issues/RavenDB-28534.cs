using System.Collections.Generic;
using System.Linq;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Session;
using Raven.Server.Config;
using Sparrow.Extensions;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_28534(ITestOutputHelper output) : RavenTestBase(output)
{
    private const int NumberOfDocuments = 800;
    private const int PageSize = 25;

    [RavenFact(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    public void ScoreThenName()
    {
        using var store = GetDocumentStore(Options.ForSearchEngine(RavenSearchEngineMode.Corax, includeScoresAndDistances: true));
        StoreItems(store);

        var items = Query(store, "score(), Name");

        Assert.Equal(NumberOfDocuments, items.Count);
        Assert.Equal(5, items.Select(x => x.Score).Distinct().Count());
        AssertSortedByScoreThenName(items);
        AssertPages(store, "score(), Name", items);
    }

    [RavenFact(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    public void ScoreDescThenName()
    {
        using var store = GetDocumentStore(Options.ForSearchEngine(RavenSearchEngineMode.Corax, includeScoresAndDistances: true));
        StoreItems(store);

        var items = Query(store, "score() desc, Name");

        Assert.Equal(NumberOfDocuments, items.Count);
        for (var i = 1; i < items.Count; i++)
        {
            var (previous, current) = (items[i - 1], items[i]);

            Assert.True(previous.Score <= current.Score);
            if (previous.Score.AlmostEquals(current.Score) == false)
                continue;

            Assert.True(string.CompareOrdinal(previous.Name, current.Name) < 0);
        }

        AssertPages(store, "score() desc, Name", items);
    }

    [RavenFact(RavenTestCategory.Querying | RavenTestCategory.Corax | RavenTestCategory.Spatial)]
    public void ScoreThenDistanceThenName()
    {
        using var store = GetDocumentStore(Options.ForSearchEngine(RavenSearchEngineMode.Corax, includeScoresAndDistances: true));
        StoreItems(store);

        var items = Query(store, "score(), spatial.distance(Location, spatial.point(0, 0)), Name");

        Assert.Equal(NumberOfDocuments, items.Count);
        for (var i = 1; i < items.Count; i++)
        {
            var (previous, current) = (items[i - 1], items[i]);

            Assert.True(previous.Score >= current.Score);
            if (previous.Score.AlmostEquals(current.Score) == false)
                continue;

            Assert.True(previous.Lat <= current.Lat);
            if (previous.Lat.AlmostEquals(current.Lat) == false)
                continue;

            Assert.True(string.CompareOrdinal(previous.Name, current.Name) < 0);
        }

        AssertPages(store, "score(), spatial.distance(Location, spatial.point(0, 0)), Name", items);
    }

    [RavenFact(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    public void ScoreThenThreeFields()
    {
        using var store = GetDocumentStore(Options.ForSearchEngine(RavenSearchEngineMode.Corax, includeScoresAndDistances: true));
        StoreItems(store);

        var items = Query(store, "score(), Category desc, Number as long, Name");

        Assert.Equal(NumberOfDocuments, items.Count);
        for (var i = 1; i < items.Count; i++)
        {
            var (previous, current) = (items[i - 1], items[i]);

            Assert.True(previous.Score >= current.Score);
            if (previous.Score.AlmostEquals(current.Score) == false)
                continue;

            Assert.True(string.CompareOrdinal(previous.Category, current.Category) >= 0);
            if (previous.Category != current.Category)
                continue;

            Assert.True(previous.Number <= current.Number);
            if (previous.Number != current.Number)
                continue;

            Assert.True(string.CompareOrdinal(previous.Name, current.Name) < 0);
        }

        AssertPages(store, "score(), Category desc, Number as long, Name", items);
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax | RavenTestCategory.Lucene)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void FilterKeepsTheOrderWhenTheQueryHasToReadMoreDocuments(Options options)
    {
        options.ModifyDatabaseRecord += record => record.Settings[RavenConfiguration.GetKey(x => x.Indexing.CoraxIncludeDocumentScore)] = "true";
        using var store = GetDocumentStore(options);
        StoreItems(store);

        var items = Query(store, "score(), Name filter Number = 3");

        Assert.Equal(NumberOfDocuments / 10, items.Count);
        AssertSortedByScoreThenName(items);
        AssertPages(store, "score(), Name filter Number = 3", items);
    }

    [RavenFact(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    public void PagingIsStableWhenDocumentsAreEqualOnAllFields()
    {
        using var store = GetDocumentStore(Options.ForSearchEngine(RavenSearchEngineMode.Corax, includeScoresAndDistances: true));
        StoreItems(store);

        var items = new List<Item>();
        for (var start = 0; start < NumberOfDocuments; start += PageSize)
            items.AddRange(Query(store, $"score(), Category limit {PageSize} offset {start}"));

        for (var i = 1; i < items.Count; i++)
        {
            var (previous, current) = (items[i - 1], items[i]);

            Assert.True(previous.Score >= current.Score);
            if (previous.Score.AlmostEquals(current.Score) == false)
                continue;

            Assert.True(string.CompareOrdinal(previous.Category, current.Category) <= 0);
        }

        Assert.Equal(NumberOfDocuments, items.Count);
        Assert.Equal(NumberOfDocuments, items.Select(x => x.Id).Distinct().Count());
    }

    private static void AssertSortedByScoreThenName(List<Item> items)
    {
        for (var i = 1; i < items.Count; i++)
        {
            var (previous, current) = (items[i - 1], items[i]);

            Assert.True(previous.Score >= current.Score);
            if (previous.Score.AlmostEquals(current.Score) == false)
                continue;

            Assert.True(string.CompareOrdinal(previous.Name, current.Name) < 0);
        }
    }

    private static void AssertPages(IDocumentStore store, string orderBy, List<Item> all)
    {
        long skippedResults = 0;
        for (var start = 0; start < all.Count; start += PageSize)
        {
            var expected = all.Skip(start).Take(PageSize).ToList();
            var page = Query(store, $"{orderBy} limit {PageSize} offset {start + skippedResults}", out var statistics);
            skippedResults += statistics.SkippedResults;

            Assert.Equal(expected.Count, page.Count);
            for (var i = 0; i < page.Count; i++)
            {
                Assert.Equal(expected[i].Id, page[i].Id);
                Assert.Equal(expected[i].Score, page[i].Score);
            }
        }
    }

    private static List<Item> Query(IDocumentStore store, string orderBy) => Query(store, orderBy, out _);

    private static List<Item> Query(IDocumentStore store, string orderBy, out QueryStatistics statistics)
    {
        using var session = store.OpenSession();
        var items = session.Advanced.RawQuery<Item>($"from index '{new ItemsIndex().IndexName}' where Tags = 'common' order by {orderBy}").Statistics(out statistics).ToList();
        foreach (var item in items)
            item.Score = session.Advanced.GetMetadataFor(item).GetDouble(Raven.Client.Constants.Documents.Metadata.IndexScore);

        return items;
    }

    private void StoreItems(IDocumentStore store)
    {
        using (var bulkInsert = store.BulkInsert())
        {
            for (var i = 0; i < NumberOfDocuments; i++)
            {
                // The more 'common' tags, the better the score.
                var frequency = 1 + i / 5 % 5;
                bulkInsert.Store(new Item
                {
                    Id = $"items/{i}",
                    Tags = [.. Enumerable.Repeat("common", frequency), .. Enumerable.Repeat("filler", 5 - frequency)],
                    Name = $"name-{i * 7 % NumberOfDocuments:D4}",
                    Category = $"category-{i % 3}",
                    Number = i % 10,
                    Lat = 1 + i % 4
                });
            }
        }

        new ItemsIndex().Execute(store);
        Indexes.WaitForIndexing(store);
    }

    private class ItemsIndex : AbstractIndexCreationTask<Item>
    {
        public ItemsIndex()
        {
            Map = items => from item in items
                           select new { item.Tags, item.Name, item.Category, item.Number, Location = CreateSpatialField(item.Lat, 0) };
        }
    }

    private class Item
    {
        public string Id { get; set; }
        public string[] Tags { get; set; }
        public string Name { get; set; }
        public string Category { get; set; }
        public long Number { get; set; }
        public double Lat { get; set; }
        public double Score { get; set; }
    }
}
