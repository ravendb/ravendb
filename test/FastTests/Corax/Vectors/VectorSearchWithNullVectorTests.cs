using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Indexes.Vector;
using Raven.Client.Documents.Linq;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Corax.Vectors;

public class VectorSearchWithNullVectorTests(ITestOutputHelper output) : RavenTestBase(output)
{
    // the shop embeds every paragraph of a description: the second paragraph of products/1 was rewritten and is not embedded yet, and nothing of products/5 is
    private static Product[] Shop =>
    [
        new() { Name = "Espresso machine", ParagraphEmbeddings = [[1f, 0f, 0f, 0f], null, [0f, 1f, 0f, 0f]] },
        new() { Name = "Espresso grinder", ParagraphEmbeddings = [[1f, 0.1f, 0f, 0f]] },
        new() { Name = "Espresso tamper", ParagraphEmbeddings = [[0.1f, 1f, 0f, 0f]] },
        new() { Name = "Cookbook", ParagraphEmbeddings = [[0f, 0f, 1f, 0f]] },
        new() { Name = "Espresso cups" }
    ];

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task SimilarProductsMustBeFoundWhenAParagraphOfTheProductHasNoEmbeddingYet(Options options)
    {
        using var store = await GetStoreAsync<Products_ByParagraphEmbeddings>(options, Shop);
        using var session = store.OpenAsyncSession();

        var similar = await session.Query<Entry, Products_ByParagraphEmbeddings>()
            .VectorSearch(x => x.WithField(e => e.Paragraphs), v => v.ForDocument("products/1"), minimumSimilarity: 0.8f)
            .OfType<Product>()
            .ToListAsync();

        // products/2 is near the paragraph before the one without an embedding, and products/3 is near the paragraph after it
        Assert.Equal(["products/1", "products/2", "products/3"], similar.Select(p => p.Id).Order());
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task NoSimilarProductsAreFoundForAProductWithoutEmbeddings(Options options)
    {
        using var store = await GetStoreAsync<Products_ByParagraphEmbeddings>(options, Shop);
        using var session = store.OpenAsyncSession();

        var similar = await session.Query<Entry, Products_ByParagraphEmbeddings>()
            .VectorSearch(x => x.WithField(e => e.Paragraphs), v => v.ForDocument("products/5"), minimumSimilarity: 0.8f)
            .OfType<Product>()
            .ToListAsync();

        Assert.Empty(similar);
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task AFilteredSearchMustSkipTheParagraphsThatHaveNoEmbeddingYet(Options options)
    {
        using var store = await GetStoreAsync<Products_ByParagraphEmbeddings>(options, Shop);
        using var session = store.OpenAsyncSession();

        var found = await session.Query<Entry, Products_ByParagraphEmbeddings>()
            .Where(x => x.Name.StartsWith("Espresso"))
            .VectorSearch(x => x.WithField(e => e.Paragraphs), v => v.ByEmbedding([0f, 1f, 0f, 0f]), minimumSimilarity: 0.8f)
            .OfType<Product>()
            .ToListAsync();

        // products/1 matches by the paragraph after the one without an embedding
        Assert.Equal(["products/1", "products/3"], found.Select(p => p.Id).Order());
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task AFilteredSearchFindsNothingWhenNoProductIsEmbeddedYet(Options options)
    {
        using var store = await GetStoreAsync<Products_ByParagraphEmbeddings>(options, new Product { Name = "Espresso machine" }, new Product { Name = "Espresso cups" });
        using var session = store.OpenAsyncSession();

        var found = await session.Query<Entry, Products_ByParagraphEmbeddings>()
            .Where(x => x.Name == "Espresso machine")
            .VectorSearch(x => x.WithField(e => e.Paragraphs), v => v.ByEmbedding([1f, 0f, 0f, 0f]), minimumSimilarity: 0.8f)
            .OfType<Product>()
            .ToListAsync();

        Assert.Empty(found);
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task AFilteredSearchMustSkipAProductWithAnEmptyListOfTexts(Options options)
    {
        using var store = await GetStoreAsync<Products_ByParagraphTexts>(options,
            new Product { Name = "Espresso cups", ParagraphTexts = [] },
            new Product { Name = "Espresso machine", ParagraphTexts = ["espresso machine"] });
        using var session = store.OpenAsyncSession();

        var found = await session.Query<Entry, Products_ByParagraphTexts>()
            .Where(x => x.Name.StartsWith("Espresso"))
            .VectorSearch(x => x.WithField(e => e.Paragraphs), v => v.ByText("espresso machine"), minimumSimilarity: 0.8f)
            .OfType<Product>()
            .ToListAsync();

        Assert.Equal(["products/2"], found.Select(p => p.Id));
    }

    private async Task<IDocumentStore> GetStoreAsync<TIndex>(Options options, params Product[] products) where TIndex : AbstractIndexCreationTask, new()
    {
        var store = GetDocumentStore(options);
        using (var session = store.OpenAsyncSession())
        {
            for (var i = 0; i < products.Length; i++)
                await session.StoreAsync(products[i], $"products/{i + 1}");

            await session.SaveChangesAsync();
        }

        await new TIndex().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);
        return store;
    }

    private class Product
    {
        public string Id { get; set; }
        public string Name { get; set; }
        public float[][] ParagraphEmbeddings { get; set; }
        public string[] ParagraphTexts { get; set; }
    }

    private class Entry
    {
        public object Paragraphs { get; set; }
        public string Name { get; set; }
    }

    private class Products_ByParagraphEmbeddings : AbstractIndexCreationTask<Product, Entry>
    {
        public Products_ByParagraphEmbeddings()
        {
            Map = products => from p in products
                select new Entry { Paragraphs = CreateVector(p.ParagraphEmbeddings), Name = p.Name };

            VectorIndexes.Add(x => x.Paragraphs, new VectorOptions { SourceEmbeddingType = VectorEmbeddingType.Single, Dimensions = 4 });

            // the product page projects from the index
            StoreAllFields(FieldStorage.Yes);
        }
    }

    private class Products_ByParagraphTexts : AbstractIndexCreationTask<Product, Entry>
    {
        public Products_ByParagraphTexts()
        {
            Map = products => from p in products
                select new Entry { Paragraphs = CreateVector(p.ParagraphTexts), Name = p.Name };

            VectorIndexes.Add(x => x.Paragraphs, new VectorOptions { SourceEmbeddingType = VectorEmbeddingType.Text });

            StoreAllFields(FieldStorage.Yes);
        }
    }
}
