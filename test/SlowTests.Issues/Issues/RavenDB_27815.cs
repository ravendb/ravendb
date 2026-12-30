using System.Linq;
using FastTests;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Queries;
using Raven.Client.Documents.Queries.Highlighting;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_27815 : RavenTestBase
{
    public RavenDB_27815(ITestOutputHelper output) : base(output)
    {
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying | RavenTestCategory.Highlighting)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void EveryClauseOnTheFieldMustBeHighlighted(Options options)
    {
        using var store = GetDocumentStore(options);
        using (var session = store.OpenSession())
        {
            session.Store(new Item { Text = "hello world" });
            session.Store(new Item { Text = "goodbye moon" });
            session.SaveChanges();
        }

        new Items_Index().Execute(store);
        Indexes.WaitForIndexing(store);

        using var querySession = store.OpenSession();
        var results = querySession.Advanced.DocumentQuery<Item, Items_Index>()
            .Highlight(x => x.Text, 100, 1, out Highlightings highlightings)
            .Search(x => x.Text, "hello")
            .OrElse()
            .Search(x => x.Text, "goodbye")
            .ToList();

        Assert.Equal(2, results.Count);
        Assert.All(results, x => Assert.NotEmpty(highlightings.GetFragments(x.Id)));
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying | RavenTestCategory.Highlighting)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void EveryWordIsHighlightedOnceAndExcludedClausesAddNone(Options options)
    {
        using var store = GetDocumentStore(options);
        using (var session = store.OpenSession())
        {
            session.Store(new Item { Text = "hello world" }, "items/1");
            session.Store(new Item { Text = "goodbye moon" }, "items/2");
            session.Store(new Item { Text = "say hello" }, "items/3");
            session.SaveChanges();
        }

        new Items_Index().Execute(store);
        Indexes.WaitForIndexing(store);

        Assert.Single(Fragments(store, "search(Text, 'hello') or Text = $p", "items/1", new Parameters { ["p"] = "\u00AD" }));
        Assert.DoesNotContain(Fragments(store, "search(Text, 'hello') or Text = ' '", "items/3"), f => f.Contains("say</b>"));
        Assert.Single(Fragments(store, "search(Text, 'hello') or search(Text, 'hell*')", "items/1"));
        Assert.Single(Fragments(store, "search(Text, 'moon') or search(Text, 'MOON')", "items/2"));
        Assert.Single(Fragments(store, "search(Text, 'hello') or search(Text, '*')", "items/1"));
        Assert.Empty(Fragments(store, "search(Text, 'hello') or search(Text, '*')", "items/2"));
        // Lucene does not highlight IN at all
        Assert.Equal(options.SearchEngineMode == RavenSearchEngineMode.Corax ? 1 : 0, Fragments(store, "Text in ('moon', 'MOON')", "items/2").Length);
        Assert.Equal(options.SearchEngineMode == RavenSearchEngineMode.Corax ? 1 : 0, Fragments(store, "Text in (null, 'hello')", "items/1").Length);
        Assert.Empty(Fragments(store, "Text all in (null)", "items/1"));

        Assert.DoesNotContain(Fragments(store, "search(Text, 'hello') or not search(Text, 'world')", "items/1"), f => f.Contains("world</b>"));
        Assert.DoesNotContain(Fragments(store, "search(Text, 'hello') and (when($on = true, search(Text, 'world')) or search(Text, 'hello'))", "items/1",
            new Parameters { ["on"] = false }), f => f.Contains("world</b>"));
        Assert.Single(Fragments(store, "search(Text, 'hello') and Text >= 'w'", "items/1"));
        Assert.Single(Fragments(store, "search(Text, 'hello') or Text between 'w' and 'x'", "items/1"));
    }

    private static string[] Fragments(IDocumentStore store, string where, string id, Parameters parameters = null)
    {
        using var commands = store.Commands();
        var result = commands.Query(new IndexQuery { Query = $"from index 'Items/Index' where {where} include highlight(Text, 100, 5)", QueryParameters = parameters });
        return result.Highlightings is { } all && all.TryGetValue("Text", out var byId) && byId.TryGetValue(id, out var fragments) ? fragments : [];
    }

    private class Item
    {
        public string Id { get; set; }
        public string Text { get; set; }
    }

    private class Items_Index : AbstractIndexCreationTask<Item>
    {
        public Items_Index()
        {
            Map = items => from i in items
                select new { i.Text };
            Store(x => x.Text, FieldStorage.Yes);
            Index(x => x.Text, FieldIndexing.Search);
            TermVector(x => x.Text, FieldTermVector.WithPositionsAndOffsets);
        }
    }
}
