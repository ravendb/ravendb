using System.Linq;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Corax.Vectors;

public class VectorIndexingAfterSearch(ITestOutputHelper output) : RavenTestBase(output)
{
    [RavenFact(RavenTestCategory.Vector)]
    public void DocumentsStoredAfterAVectorSearchAreIndexed()
    {
        using var store = GetDocumentStore(Options.ForSearchEngine(RavenSearchEngineMode.Corax));
        new Items_ByVector().Execute(store);

        Store(store, new Item { Vector = [0.1f, 0.2f, 0.3f, 0.4f] });
        Assert.Equal(1, CountByVector(store));

        Store(store, new Item { Vector = [0.1f, 0.2f, 0.3f, 0.5f] });
        Assert.Equal(2, CountByVector(store));

        int CountByVector(IDocumentStore store)
        {
            using var session = store.OpenSession();
            return session.Query<Item, Items_ByVector>()
                .VectorSearch(field => field.WithField(x => x.Vector), value => value.ByEmbedding([0.1f, 0.2f, 0.3f, 0.4f]))
                .ToList().Count;
        }
    }

    [RavenFact(RavenTestCategory.Vector)]
    public void TextStoredAfterAVectorSearchOnTheEmptyIndexIsIndexed()
    {
        using var store = GetDocumentStore(Options.ForSearchEngine(RavenSearchEngineMode.Corax));
        new Items_ByText().Execute(store);
        Assert.Equal(0, CountByText(store));

        Store(store, new Item { Text = "a red car" });
        Assert.Equal(1, CountByText(store));

        int CountByText(IDocumentStore store)
        {
            using var session = store.OpenSession();
            return session.Advanced.RawQuery<Item>("from index 'Items/ByText' where vector.search(Vector, 'a red car')").ToList().Count;
        }
    }

    private void Store(IDocumentStore store, Item item)
    {
        using (var session = store.OpenSession())
        {
            session.Store(item);
            session.SaveChanges();
        }

        Indexes.WaitForIndexing(store);
    }

    private class Item
    {
        public string Text { get; set; }
        public float[] Vector { get; set; }
    }

    private class Items_ByVector : AbstractIndexCreationTask<Item>
    {
        public Items_ByVector()
        {
            Map = items => from item in items select new { Vector = CreateVector(item.Vector) };
            SearchEngineType = Raven.Client.Documents.Indexes.SearchEngineType.Corax;
        }
    }

    private class Items_ByText : AbstractIndexCreationTask<Item>
    {
        public Items_ByText()
        {
            Map = items => from item in items select new { Vector = CreateVector(item.Text) };
            SearchEngineType = Raven.Client.Documents.Indexes.SearchEngineType.Corax;
        }
    }
}
