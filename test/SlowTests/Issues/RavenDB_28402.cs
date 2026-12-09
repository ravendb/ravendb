using System.Collections.Generic;
using System.Linq;
using FastTests;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Session;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Issues;

public class RavenDB_28402 : RavenTestBase
{
    public RavenDB_28402(ITestOutputHelper output) : base(output)
    {
    }

    private class Item
    {
        public string Id { get; set; }
        public string Name { get; set; }
    }

    private class Items_ByName : AbstractIndexCreationTask<Item>
    {
        public Items_ByName()
        {
            Map = items => from item in items select new { item.Name };
        }
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void StringRangeFindsTheTermsBelowABoundThatStartsALeafPage(Options options)
    {
        const int count = 2000;
        using var store = GetDocumentStore(options);
        using (var bulk = store.BulkInsert())
        {
            for (int i = 0; i < count; i++)
                bulk.Store(new Item { Name = $"k{i:D6}" }, $"items/{i}");
        }

        new Items_ByName().Execute(store);
        Indexes.WaitForIndexing(store);

        // the terms are k000000 .. k001999, so i of them sort below the i-th one, whichever page of the term tree it starts
        var wrong = new List<string>();
        for (int i = 1; i < count; i++)
        {
            using var session = store.OpenSession();
            session.Advanced.RawQuery<Item>("from index 'Items/ByName' where Name < $bound limit 0")
                .AddParameter("bound", $"k{i:D6}").NoCaching().Statistics(out QueryStatistics stats).ToList();
            if (stats.TotalResults != i)
                wrong.Add($"Name < 'k{i:D6}': {stats.TotalResults}");
        }

        Assert.Empty(wrong);
    }
}
