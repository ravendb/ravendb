using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Indexes.Counters;
using Raven.Client.Documents.Indexes.TimeSeries;
using Raven.Client.Documents.Indexes.Vector;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.Documents.Queries.Highlighting;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.Embeddings;

public class VectorChunkHighlightingTests(ITestOutputHelper output) : EmbeddingsGenerationTestBase(output)
{
    private const string MultiChunkText = "apple banana fruit\ncomputer technology machine";
    private const string SecondaryChunkText = "ocean water sea\nmountain rock stone";

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task IncludeHighlightReturnsMatchingChunkText(Options options)
    {
        using var store = GetDocumentStore(options);

        var dto = new Dto { TextualValue = MultiChunkText };
        using (var session = store.OpenSession())
        {
            session.Store(dto);
            session.SaveChanges();
        }

        var aiTaskDone = Etl.WaitForEtlToComplete(store);
        var configuration = CreateChunkingConfiguration(storeChunkText: true);
        AddEmbeddingsGenerationTask(store, configuration);

        Assert.True(await aiTaskDone.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced.DocumentQuery<Dto>()
                .WaitForNonStaleResults()
                .VectorSearch(f => f.WithText(d => d.TextualValue).UsingTask(configuration.Identifier), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValue", 2048, 5, out Highlightings highlightings)
                .ToList();

            Assert.NotEmpty(results);

            var fragments = highlightings.GetFragments(results[0].Id);
            Assert.NotEmpty(fragments);
            // the chunk nearest to "fruit" is the "apple banana fruit" line, not the "computer ..." one
            Assert.Contains("apple", fragments[0]);
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task NoChunkTextWhenStoreChunkTextDisabled(Options options)
    {
        using var store = GetDocumentStore(options);

        var dto = new Dto { TextualValue = MultiChunkText };
        using (var session = store.OpenSession())
        {
            session.Store(dto);
            session.SaveChanges();
        }

        var aiTaskDone = Etl.WaitForEtlToComplete(store);
        var configuration = CreateChunkingConfiguration(storeChunkText: false);
        AddEmbeddingsGenerationTask(store, configuration);

        Assert.True(await aiTaskDone.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);

        using (var session = store.OpenSession())
        {
            // the query must still succeed and return the matching document; there is simply no chunk text to return
            var results = session.Advanced.DocumentQuery<Dto>()
                .WaitForNonStaleResults()
                .VectorSearch(f => f.WithText(d => d.TextualValue).UsingTask(configuration.Identifier), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValue", 2048, 5, out Highlightings highlightings)
                .ToList();

            Assert.NotEmpty(results);
            Assert.Empty(highlightings.GetFragments(results[0].Id));
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task IncludeHighlightWorksWithInt8Quantization(Options options)
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Dto { TextualValue = MultiChunkText });
            session.SaveChanges();
        }

        var aiTaskDone = Etl.WaitForEtlToComplete(store);
        var configuration = CreateChunkingConfiguration(storeChunkText: true, quantization: VectorEmbeddingType.Int8);
        AddEmbeddingsGenerationTask(store, configuration);

        Assert.True(await aiTaskDone.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced.DocumentQuery<Dto>()
                .WaitForNonStaleResults()
                .VectorSearch(f => f.WithText(d => d.TextualValue).UsingTask(configuration.Identifier).TargetQuantization(VectorEmbeddingType.Int8), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValue", 2048, 5, out Highlightings highlightings)
                .ToList();

            Assert.NotEmpty(results);
            var fragments = highlightings.GetFragments(results[0].Id);
            Assert.NotEmpty(fragments);
            Assert.Contains("apple", fragments[0]);
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task IncludeHighlightWorksWithMultipleQueryVectors(Options options)
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Dto { TextualValue = MultiChunkText });
            session.SaveChanges();
        }

        var aiTaskDone = Etl.WaitForEtlToComplete(store);
        var configuration = CreateChunkingConfiguration(storeChunkText: true);
        AddEmbeddingsGenerationTask(store, configuration);

        Assert.True(await aiTaskDone.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced.DocumentQuery<Dto>()
                .WaitForNonStaleResults()
                .VectorSearch(f => f.WithText(d => d.TextualValue).UsingTask(configuration.Identifier), v => v.ByTexts(["fruit", "machine"]), minimumSimilarity: 0.5f)
                .Highlight("TextualValue", 2048, 5, out Highlightings highlightings)
                .ToList();

            Assert.NotEmpty(results);
            var fragments = highlightings.GetFragments(results[0].Id);
            Assert.NotEmpty(fragments);
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task IncludeHighlightResolvesEachFieldWithMultipleVectorSearches(Options options)
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Dto { TextualValue = MultiChunkText, SecondaryValue = SecondaryChunkText });
            session.SaveChanges();
        }

        var aiTaskDone = Etl.WaitForEtlToComplete(store);
        var configuration = CreateMultiFieldChunkingConfiguration(storeChunkText: true);
        AddEmbeddingsGenerationTask(store, configuration);

        Assert.True(await aiTaskDone.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);

        using (var session = store.OpenSession())
        {
            // Two vector searches over two different fields on a dynamic (auto) index, each with its own highlight().
            // Each highlight must resolve to its own captured query vector - previously only a single vector search
            // per query could be highlighted (the field name was matched by cardinality, not by name).
            var results = session.Advanced.DocumentQuery<Dto>()
                .WaitForNonStaleResults()
                .VectorSearch(f => f.WithText(d => d.TextualValue).UsingTask(configuration.Identifier), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .AndAlso()
                .VectorSearch(f => f.WithText(d => d.SecondaryValue).UsingTask(configuration.Identifier), v => v.ByText("sea"), minimumSimilarity: 0.5f)
                .Highlight("TextualValue", 2048, 5, out Highlightings textualHighlightings)
                .Highlight("SecondaryValue", 2048, 5, out Highlightings secondaryHighlightings)
                .ToList();

            Assert.NotEmpty(results);

            // each field is highlighted independently, against the query vector captured for that field
            var textualFragments = textualHighlightings.GetFragments(results[0].Id);
            Assert.NotEmpty(textualFragments);
            Assert.Contains("apple", textualFragments[0]);

            var secondaryFragments = secondaryHighlightings.GetFragments(results[0].Id);
            Assert.NotEmpty(secondaryFragments);
            Assert.Contains("ocean", secondaryFragments[0]);
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task IncludeHighlightWorksOnStaticIndex(Options options)
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Dto { TextualValue = MultiChunkText });
            session.SaveChanges();
        }

        var aiTaskDone = Etl.WaitForEtlToComplete(store);
        var configuration = CreateChunkingConfiguration(storeChunkText: true);
        AddEmbeddingsGenerationTask(store, configuration);

        Assert.True(await aiTaskDone.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);

        await new VectorViaLoadVectorIndex().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced.DocumentQuery<Dto, VectorViaLoadVectorIndex>()
                .VectorSearch(f => f.WithField("TextualValueVector"), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValueVector", 2048, 5, out Highlightings highlightings)
                .ToList();

            Assert.NotEmpty(results);
            var fragments = highlightings.GetFragments(results[0].Id);
            Assert.NotEmpty(fragments);
            Assert.Contains("apple", fragments[0]);
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task DoesNotThrowWhenEmbeddingsDocumentMissing(Options options)
    {
        using var store = GetDocumentStore(options);

        string dtoId;
        using (var session = store.OpenSession())
        {
            var dto = new Dto { TextualValue = MultiChunkText };
            session.Store(dto);
            session.SaveChanges();
            dtoId = dto.Id;
        }

        var aiTaskDone = Etl.WaitForEtlToComplete(store);
        var configuration = CreateChunkingConfiguration(storeChunkText: true);
        AddEmbeddingsGenerationTask(store, configuration);

        Assert.True(await aiTaskDone.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);

        using (var session = store.OpenSession())
        {
            // get the document into the index, with its chunk text, before taking that chunk text away
            var results = session.Advanced.DocumentQuery<Dto>()
                .WaitForNonStaleResults()
                .VectorSearch(f => f.WithText(d => d.TextualValue).UsingTask(configuration.Identifier), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValue", 2048, 5, out Highlightings highlightings)
                .ToList();

            Assert.NotEmpty(results);
            Assert.NotEmpty(highlightings.GetFragments(results[0].Id));
        }

        // Deleting the embeddings document also drops the document from the vector index once indexing catches up, and a
        // query that returns nothing would not exercise the highlighter at all. Stopping indexing first keeps the index
        // entry in place while its chunk text source is gone - the state the highlighter has to survive.
        store.Maintenance.Send(new StopIndexingOperation());

        // remove the per-document embeddings document that holds the chunk text
        using (var session = store.OpenSession())
        {
            session.Delete("embeddings/" + dtoId);
            session.SaveChanges();
        }

        using (var session = store.OpenSession())
        {
            // the query must not throw even though the chunk text source is gone; it simply yields no fragments
            var results = session.Advanced.DocumentQuery<Dto>()
                .VectorSearch(f => f.WithText(d => d.TextualValue).UsingTask(configuration.Identifier), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValue", 2048, 5, out Highlightings highlightings)
                .ToList();

            // the document is still indexed, so the highlighter does run - it just has no chunk text to report
            Assert.NotEmpty(results);
            Assert.Empty(highlightings.GetFragments(results[0].Id));
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task IncludeHighlightMergesWithTermHighlightingOnSameField(Options options)
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Dto { TextualValue = MultiChunkText });
            session.SaveChanges();
        }

        var aiTaskDone = Etl.WaitForEtlToComplete(store);
        var configuration = CreateChunkingConfiguration(storeChunkText: true);
        AddEmbeddingsGenerationTask(store, configuration);

        Assert.True(await aiTaskDone.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);

        using (var session = store.OpenSession())
        {
            // The same source field is both full-text searched ("banana") and vector searched ("fruit") under a single
            // highlight(). The term highlighter runs first and stores its tagged fragments; the vector chunk highlighter
            // must append its raw chunk fragments rather than overwrite them - both must survive.
            var results = session.Advanced.DocumentQuery<Dto>()
                .WaitForNonStaleResults()
                .Search("TextualValue", "banana")
                .AndAlso()
                .VectorSearch(f => f.WithText(d => d.TextualValue).UsingTask(configuration.Identifier), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValue", 2048, 5, out Highlightings highlightings)
                .ToList();

            Assert.NotEmpty(results);

            var fragments = highlightings.GetFragments(results[0].Id);
            Assert.NotEmpty(fragments);

            // a term-highlight fragment (carries the closing markup tag) produced by the search("banana") clause
            Assert.Contains(fragments, f => f.Contains("</b>"));
            // a raw vector chunk fragment (no markup) produced by the vector search
            Assert.Contains(fragments, f => f.Contains("</b>") == false);
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task DoesNotReturnChunksBelowMinimumSimilarity(Options options)
    {
        // The document matches as soon as one of its chunks is near enough to the query, so the highlighter must apply
        // the query's minimumSimilarity itself - otherwise it would surface the document's unrelated chunks as well.
        // The threshold is derived from the model's own scores rather than hard-coded, so the test does not depend on
        // absolute similarity values: it sits between the near ("apple banana fruit") and far ("computer ...") chunk.
        float nearSimilarity = NormalizedSimilarity("fruit", "apple banana fruit");
        float farSimilarity = NormalizedSimilarity("fruit", "computer technology machine");
        Assert.True(farSimilarity < nearSimilarity, $"far ({farSimilarity}) < near ({nearSimilarity})");
        float minimumSimilarity = (nearSimilarity + farSimilarity) / 2f;

        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Dto { TextualValue = MultiChunkText });
            session.SaveChanges();
        }

        var aiTaskDone = Etl.WaitForEtlToComplete(store);
        var configuration = CreateChunkingConfiguration(storeChunkText: true);
        AddEmbeddingsGenerationTask(store, configuration);

        Assert.True(await aiTaskDone.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced.DocumentQuery<Dto>()
                .WaitForNonStaleResults()
                .VectorSearch(f => f.WithText(d => d.TextualValue).UsingTask(configuration.Identifier), v => v.ByText("fruit"), minimumSimilarity: minimumSimilarity)
                .Highlight("TextualValue", 2048, 5, out Highlightings highlightings)
                .ToList();

            Assert.NotEmpty(results);

            var fragments = highlightings.GetFragments(results[0].Id);
            Assert.NotEmpty(fragments);
            Assert.Contains(fragments, f => f.Contains("apple"));
            Assert.DoesNotContain(fragments, f => f.Contains("computer"));
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task IncludeHighlightReturnsOnlyChunksOfHighlightedField(Options options)
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Dto { TextualValue = MultiChunkText, SecondaryValue = SecondaryChunkText });
            session.SaveChanges();
        }

        var aiTaskDone = Etl.WaitForEtlToComplete(store);
        var configuration = CreateMultiFieldChunkingConfiguration(storeChunkText: true);
        AddEmbeddingsGenerationTask(store, configuration);

        Assert.True(await aiTaskDone.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced.DocumentQuery<Dto>()
                .WaitForNonStaleResults()
                .VectorSearch(f => f.WithText(d => d.TextualValue).UsingTask(configuration.Identifier), v => v.ByText("fruit"))
                .Highlight("TextualValue", 2048, 10, out Highlightings highlightings)
                .ToList();

            Assert.NotEmpty(results);

            var fragments = highlightings.GetFragments(results[0].Id);
            Assert.Contains(fragments, f => f.Contains("apple"));
            Assert.DoesNotContain(fragments, f => f.Contains("ocean") || f.Contains("mountain"));
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task IncludeHighlightReturnsOnlyChunksOfHighlightedFieldOnStaticIndex(Options options)
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Dto { TextualValue = MultiChunkText, SecondaryValue = "orange pear fruit\nmountain rock stone" });
            session.SaveChanges();
        }

        var aiTaskDone = Etl.WaitForEtlToComplete(store);
        var configuration = CreateMultiFieldChunkingConfiguration(storeChunkText: true);
        AddEmbeddingsGenerationTask(store, configuration);

        Assert.True(await aiTaskDone.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);

        await new VectorViaLoadVectorIndex().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced.DocumentQuery<Dto, VectorViaLoadVectorIndex>()
                .VectorSearch(f => f.WithField("TextualValueVector"), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValueVector", 2048, 5, out Highlightings highlightings)
                .ToList();

            Assert.NotEmpty(results);
            var fragments = highlightings.GetFragments(results[0].Id);
            Assert.Contains(fragments, f => f.Contains("apple"));
            Assert.DoesNotContain(fragments, f => f.Contains("orange"));
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightThrowsWhenLoadVectorPathIsNotConstant(Options options) => IncludeHighlightThrowsForLoadVectorWithDynamicPath<VectorViaLoadVectorWithDynamicPathIndex>(options);

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightThrowsWhenLoadVectorPathOfJsIndexIsNotConstant(Options options) => IncludeHighlightThrowsForLoadVectorWithDynamicPath<VectorViaLoadVectorWithDynamicPathJsIndex>(options);

    private async Task IncludeHighlightThrowsForLoadVectorWithDynamicPath<TIndex>(Options options) where TIndex : AbstractIndexCreationTask, new()
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Dto { TextualValue = MultiChunkText, SecondaryValue = "TextualValue" });
            session.SaveChanges();
        }

        var aiTaskDone = Etl.WaitForEtlToComplete(store);
        var configuration = CreateChunkingConfiguration(storeChunkText: true);
        AddEmbeddingsGenerationTask(store, configuration);

        Assert.True(await aiTaskDone.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);

        await new TIndex().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenSession())
        {
            var exception = Assert.ThrowsAny<Exception>(() => session.Advanced.DocumentQuery<Dto, TIndex>()
                .VectorSearch(f => f.WithField("TextualValueVector"), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValueVector", 2048, 5, out _)
                .ToList());

            Assert.Contains("does not use a constant path", exception.Message);
        }
    }

    private sealed class VectorViaLoadVectorWithDynamicPathIndex : AbstractIndexCreationTask<Dto>
    {
        public VectorViaLoadVectorWithDynamicPathIndex()
        {
            Map = dtos => from dto in dtos
                          select new { TextualValueVector = LoadVector(dto.SecondaryValue, "localaitask") };
        }
    }

    private sealed class VectorViaLoadVectorWithDynamicPathJsIndex : AbstractJavaScriptIndexCreationTask
    {
        public VectorViaLoadVectorWithDynamicPathJsIndex()
        {
            Maps = ["map('Dtos', function (doc) { return { TextualValueVector: loadVector(doc.SecondaryValue, 'localaitask') }; })"];
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightReturnsChunksOfBothPathsWhenFieldIsLoadedFromTwoConstantPaths(Options options) => IncludeHighlightReturnsChunksOfFieldLoadedFromTwoConstantPaths<VectorViaLoadVectorFromTwoPathsIndex>(options);

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightReturnsChunksOfBothPathsWhenFieldOfJsIndexIsLoadedFromTwoConstantPaths(Options options) => IncludeHighlightReturnsChunksOfFieldLoadedFromTwoConstantPaths<VectorViaLoadVectorFromTwoPathsJsIndex>(options);

    private async Task IncludeHighlightReturnsChunksOfFieldLoadedFromTwoConstantPaths<TIndex>(Options options) where TIndex : AbstractIndexCreationTask, new()
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Dto { TextualValue = "apple banana fruit", SecondaryValue = "orange pear fruit" });
            session.SaveChanges();
        }

        await GenerateEmbeddingsAsync(store);

        await new TIndex().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced.DocumentQuery<Dto, TIndex>()
                .VectorSearch(f => f.WithField("TextualValueVector"), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValueVector", 2048, 5, out Highlightings highlightings)
                .ToList();

            var result = Assert.Single(results);
            Assert.Equal(["apple banana fruit", "orange pear fruit"], highlightings.GetFragments(result.Id).Order());
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightDoesNotReturnChunkOfNullValue(Options options) => IncludeHighlightSkipsChunkOfNullValue<VectorViaLoadVectorFromTwoPathsIndex>(options);

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightDoesNotReturnChunkOfNullValueOnJsIndex(Options options) => IncludeHighlightSkipsChunkOfNullValue<VectorViaLoadVectorFromTwoPathsJsIndex>(options);

    private async Task IncludeHighlightSkipsChunkOfNullValue<TIndex>(Options options) where TIndex : AbstractIndexCreationTask, new()
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Dto { TextualValue = "apple banana fruit", SecondaryValue = null });
            session.SaveChanges();
        }

        await GenerateEmbeddingsAsync(store);

        await new TIndex().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced.DocumentQuery<Dto, TIndex>()
                .VectorSearch(f => f.WithField("TextualValueVector"), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValueVector", 2048, 5, out Highlightings highlightings)
                .ToList();

            var result = Assert.Single(results);
            Assert.Equal(["apple banana fruit"], highlightings.GetFragments(result.Id));
        }
    }

    private sealed class VectorViaLoadVectorFromTwoPathsIndex : AbstractMultiMapIndexCreationTask<Dto>
    {
        public VectorViaLoadVectorFromTwoPathsIndex()
        {
            AddMap<Dto>(dtos => from dto in dtos
                                select new { TextualValueVector = LoadVector("TextualValue", "localaitask") });

            AddMap<Dto>(dtos => from dto in dtos
                                select new { TextualValueVector = LoadVector("SecondaryValue", "localaitask") });
        }
    }

    private sealed class VectorViaLoadVectorFromTwoPathsJsIndex : AbstractJavaScriptIndexCreationTask
    {
        public VectorViaLoadVectorFromTwoPathsJsIndex()
        {
            Maps =
            [
                "map('Dtos', function (doc) { return { TextualValueVector: loadVector('TextualValue', 'localaitask') }; })",
                "map('Dtos', function (doc) { return { TextualValueVector: loadVector('SecondaryValue', 'localaitask') }; })"
            ];
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightReturnsChunksOfPathIndexedInLaterBatch(Options options) => IncludeHighlightReturnsChunksOfSecondPathIndexedLater<VectorViaLoadVectorFromPathPerDocumentIndex>(options);

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightReturnsChunksOfPathIndexedInLaterBatchByJsIndex(Options options) => IncludeHighlightReturnsChunksOfSecondPathIndexedLater<VectorViaLoadVectorFromPathPerDocumentJsIndex>(options);

    private async Task IncludeHighlightReturnsChunksOfSecondPathIndexedLater<TIndex>(Options options) where TIndex : AbstractIndexCreationTask, new()
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Dto { TextualValue = "apple banana fruit" }, "dtos/1");
            session.SaveChanges();
        }

        await GenerateEmbeddingsAsync(store);

        await new TIndex().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);

        var embeddingsGenerated = Etl.WaitForEtlToComplete(store);
        using (var session = store.OpenSession())
        {
            session.Store(new Dto { SecondaryValue = "orange pear fruit" }, "dtos/2");
            session.SaveChanges();
        }

        Assert.True(await embeddingsGenerated.WaitAsync(DefaultEtlTimeout));
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenSession())
        {
            session.Advanced.DocumentQuery<Dto, TIndex>()
                .VectorSearch(f => f.WithField("TextualValueVector"), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValueVector", 2048, 5, out Highlightings highlightings)
                .ToList();

            Assert.Contains("apple banana fruit", highlightings.GetFragments("dtos/1"));
            Assert.Contains("orange pear fruit", highlightings.GetFragments("dtos/2"));
        }
    }

    private sealed class VectorViaLoadVectorFromPathPerDocumentIndex : AbstractMultiMapIndexCreationTask<Dto>
    {
        public VectorViaLoadVectorFromPathPerDocumentIndex()
        {
            AddMap<Dto>(dtos => from dto in dtos
                                where dto.SecondaryValue == null
                                select new { TextualValueVector = LoadVector("TextualValue", "localaitask") });

            AddMap<Dto>(dtos => from dto in dtos
                                where dto.SecondaryValue != null
                                select new { TextualValueVector = LoadVector("SecondaryValue", "localaitask") });
        }
    }

    private sealed class VectorViaLoadVectorFromPathPerDocumentJsIndex : AbstractJavaScriptIndexCreationTask
    {
        public VectorViaLoadVectorFromPathPerDocumentJsIndex()
        {
            Maps =
            [
                "map('Dtos', function (doc) { if (doc.SecondaryValue == null) return { TextualValueVector: loadVector('TextualValue', 'localaitask') }; })",
                "map('Dtos', function (doc) { if (doc.SecondaryValue != null) return { TextualValueVector: loadVector('SecondaryValue', 'localaitask') }; })"
            ];
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightReturnsChunksOfConstantPathWhenAnotherFieldHasDynamicPath(Options options) => IncludeHighlightReturnsChunksOfConstantPath<VectorViaConstantAndDynamicLoadVectorIndex>(options);

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightReturnsChunksOfConstantPathWhenAnotherFieldOfJsIndexHasDynamicPath(Options options) => IncludeHighlightReturnsChunksOfConstantPath<VectorViaConstantAndDynamicLoadVectorJsIndex>(options);

    private async Task IncludeHighlightReturnsChunksOfConstantPath<TIndex>(Options options) where TIndex : AbstractIndexCreationTask, new()
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Dto { TextualValue = MultiChunkText, SecondaryValue = "TextualValue" });
            session.SaveChanges();
        }

        await GenerateEmbeddingsAsync(store);

        await new TIndex().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced.DocumentQuery<Dto, TIndex>()
                .VectorSearch(f => f.WithField("TextualValueVector"), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValueVector", 2048, 5, out Highlightings highlightings)
                .ToList();

            var result = Assert.Single(results);
            Assert.Equal(["apple banana fruit", "computer technology machine"], highlightings.GetFragments(result.Id));
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightDoesNotThrowWhenAnotherSearchedFieldHasDynamicPath(Options options) => IncludeHighlightDoesNotThrowForSearchedFieldWithDynamicPath<VectorViaConstantAndDynamicLoadVectorIndex>(options);

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightDoesNotThrowWhenAnotherSearchedFieldOfJsIndexHasDynamicPath(Options options) => IncludeHighlightDoesNotThrowForSearchedFieldWithDynamicPath<VectorViaConstantAndDynamicLoadVectorJsIndex>(options);

    private async Task IncludeHighlightDoesNotThrowForSearchedFieldWithDynamicPath<TIndex>(Options options) where TIndex : AbstractIndexCreationTask, new()
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Dto { TextualValue = MultiChunkText, SecondaryValue = "TextualValue" });
            session.SaveChanges();
        }

        await GenerateEmbeddingsAsync(store);

        await new TIndex().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced.DocumentQuery<Dto, TIndex>()
                .VectorSearch(f => f.WithField("TextualValueVector"), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .OrElse()
                .VectorSearch(f => f.WithField("DynamicVector"), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValueVector", 2048, 5, out Highlightings highlightings)
                .ToList();

            var result = Assert.Single(results);
            Assert.Equal(["apple banana fruit", "computer technology machine"], highlightings.GetFragments(result.Id));
        }
    }

    private sealed class VectorViaConstantAndDynamicLoadVectorIndex : AbstractIndexCreationTask<Dto>
    {
        public VectorViaConstantAndDynamicLoadVectorIndex()
        {
            Map = dtos => from dto in dtos
                          select new
                          {
                              TextualValueVector = LoadVector("TextualValue", "localaitask"),
                              DynamicVector = LoadVector(dto.SecondaryValue, "localaitask")
                          };
        }
    }

    private sealed class VectorViaConstantAndDynamicLoadVectorJsIndex : AbstractJavaScriptIndexCreationTask
    {
        public VectorViaConstantAndDynamicLoadVectorJsIndex()
        {
            Maps =
            [
                @"map('Dtos', function (doc) {
                    return {
                        TextualValueVector: loadVector('TextualValue', 'localaitask'),
                        DynamicVector: loadVector(doc.SecondaryValue, 'localaitask')
                    };
                })"
            ];
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightDoesNotThrowOnTimeSeriesJsIndexWithConstantPath(Options options) => IncludeHighlightDoesNotThrowOnTimeSeriesIndex<VectorViaLoadVectorTimeSeriesJsIndex>(options);

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightDoesNotThrowOnTimeSeriesIndexWithConstantPath(Options options) => IncludeHighlightDoesNotThrowOnTimeSeriesIndex<VectorViaLoadVectorTimeSeriesIndex>(options);

    private async Task IncludeHighlightDoesNotThrowOnTimeSeriesIndex<TIndex>(Options options) where TIndex : AbstractTimeSeriesIndexCreationTask, new()
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            var dto = new Dto { TextualValue = MultiChunkText };
            session.Store(dto);
            session.TimeSeriesFor(dto, "HeartRate").Append(new DateTime(2026, 1, 1), 1);
            session.SaveChanges();
        }

        await GenerateEmbeddingsAsync(store);

        await new TIndex().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced.DocumentQuery<Dto, TIndex>()
                .VectorSearch(f => f.WithField("TextualValueVector"), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValueVector", 2048, 5, out Highlightings highlightings)
                .ToList();

            Assert.Single(results);
            // a time series index returns the map output, not the document, so the highlighter has no document id to load the chunks from
            Assert.Empty(highlightings.ResultIndents);
        }
    }

    private sealed class VectorViaLoadVectorTimeSeriesIndex : AbstractTimeSeriesIndexCreationTask
    {
        public override TimeSeriesIndexDefinition CreateIndexDefinition() => new()
        {
            Maps = { @"from ts in timeSeries.Dtos.HeartRate select new { TextualValueVector = LoadVector(""TextualValue"", ""localaitask"", ts.DocumentId, ""Dtos"") }" }
        };
    }

    private sealed class VectorViaLoadVectorTimeSeriesJsIndex : AbstractJavaScriptTimeSeriesIndexCreationTask
    {
        public VectorViaLoadVectorTimeSeriesJsIndex()
        {
            Maps =
            [
                @"timeSeries.map('Dtos', 'HeartRate', function (ts) {
                    return {
                        TextualValueVector: loadVector('TextualValue', 'localaitask', ts.DocumentId, 'Dtos')
                    };
                })"
            ];
        }
    }

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightDoesNotThrowOnCountersJsIndexWithConstantPath(Options options) => IncludeHighlightDoesNotThrowOnCountersIndex<VectorViaLoadVectorCountersJsIndex>(options);

    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public Task IncludeHighlightDoesNotThrowOnCountersIndexWithConstantPath(Options options) => IncludeHighlightDoesNotThrowOnCountersIndex<VectorViaLoadVectorCountersIndex>(options);

    private async Task IncludeHighlightDoesNotThrowOnCountersIndex<TIndex>(Options options) where TIndex : AbstractCountersIndexCreationTask, new()
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            var dto = new Dto { TextualValue = MultiChunkText };
            session.Store(dto);
            session.CountersFor(dto).Increment("Likes");
            session.SaveChanges();
        }

        await GenerateEmbeddingsAsync(store);

        await new TIndex().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced.DocumentQuery<Dto, TIndex>()
                .VectorSearch(f => f.WithField("TextualValueVector"), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                .Highlight("TextualValueVector", 2048, 5, out Highlightings highlightings)
                .ToList();

            Assert.Single(results);
            // a counters index returns the map output, not the document, so the highlighter has no document id to load the chunks from
            Assert.Empty(highlightings.ResultIndents);
        }
    }

    private sealed class VectorViaLoadVectorCountersIndex : AbstractCountersIndexCreationTask
    {
        public override CountersIndexDefinition CreateIndexDefinition() => new()
        {
            Maps = { @"from counter in counters.Dtos.Likes select new { TextualValueVector = LoadVector(""TextualValue"", ""localaitask"", counter.DocumentId, ""Dtos"") }" }
        };
    }

    private sealed class VectorViaLoadVectorCountersJsIndex : AbstractJavaScriptCountersIndexCreationTask
    {
        public VectorViaLoadVectorCountersJsIndex()
        {
            Maps =
            [
                @"counters.map('Dtos', 'Likes', function (counter) {
                    return {
                        TextualValueVector: loadVector('TextualValue', 'localaitask', counter.DocumentId, 'Dtos')
                    };
                })"
            ];
        }
    }

    [RavenFact(RavenTestCategory.Vector | RavenTestCategory.Querying | RavenTestCategory.Corax | RavenTestCategory.BackupExportImport)]
    public async Task IncludeHighlightReturnsNothingUntilIndexBuiltBeforeLoadVectorPathWasStoredIndexesADocument()
    {
        // the snapshot was taken before RavenDB-28215: VectorViaLoadVectorIndex has indexed dtos/1, but no LoadVector path is stored for its field
        var backupPath = NewDataPath(forceCreateDir: true);
        using (var file = File.Create(Path.Combine(backupPath, "RavenDB_28215.ravendb-snapshot")))
        using (var stream = typeof(VectorChunkHighlightingTests).Assembly.GetManifestResourceStream("SlowTests.Data.RavenDB_28215.RavenDB_28215.ravendb-snapshot"))
        {
            Assert.NotNull(stream);
            await stream.CopyToAsync(file);
        }

        using var store = GetDocumentStore();
        var databaseName = GetDatabaseName();

        using (Backup.RestoreDatabase(store, new RestoreBackupConfiguration { BackupLocation = backupPath, DatabaseName = databaseName }))
        {
            var (queriesWorkerRegistered, _) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, CreateMultiFieldChunkingConfiguration(storeChunkText: true), databaseName);
            Assert.True(queriesWorkerRegistered);

            var index = (await GetDatabase(databaseName)).IndexStore.GetIndex(nameof(VectorViaLoadVectorIndex));
            Assert.False(index.IndexFieldsPersistence.TryReadEmbeddingsGenerationPaths("TextualValueVector", out _));

            using (var session = store.OpenSession(databaseName))
            {
                var results = session.Advanced.DocumentQuery<Dto, VectorViaLoadVectorIndex>()
                    .VectorSearch(f => f.WithField("TextualValueVector"), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                    .Highlight("TextualValueVector", 2048, 5, out Highlightings highlightings)
                    .ToList();

                Assert.Contains(results, x => x.Id == "dtos/1");
                Assert.Empty(highlightings.GetFragments("dtos/1"));
            }

            using (var session = store.OpenSession(databaseName))
            {
                session.Store(new Dto { TextualValue = "table chair furniture" });
                session.SaveChanges();
            }

            await Indexes.WaitForIndexingAsync(store, databaseName);

            using (var session = store.OpenSession(databaseName))
            {
                var results = session.Advanced.DocumentQuery<Dto, VectorViaLoadVectorIndex>()
                    .VectorSearch(f => f.WithField("TextualValueVector"), v => v.ByText("fruit"), minimumSimilarity: 0.5f)
                    .Highlight("TextualValueVector", 2048, 5, out Highlightings highlightings)
                    .ToList();

                Assert.Contains(results, x => x.Id == "dtos/1");

                var fragments = highlightings.GetFragments("dtos/1");
                Assert.Contains(fragments, f => f.Contains("apple"));
                Assert.DoesNotContain(fragments, f => f.Contains("orange"));
            }
        }
    }

    private async Task GenerateEmbeddingsAsync(DocumentStore store)
    {
        var aiTaskDone = Etl.WaitForEtlToComplete(store);
        var configuration = CreateMultiFieldChunkingConfiguration(storeChunkText: true);
        AddEmbeddingsGenerationTask(store, configuration);

        Assert.True(await aiTaskDone.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);
    }

    // RavenDB reports vector similarity on a [0, 1] scale where 0.5 is orthogonal, i.e. (cosine + 1) / 2.
    private float NormalizedSimilarity(string queryText, string chunkText)
    {
        float[] query = GenerateEmbeddingForTextViaOnnx(queryText);
        float[] chunk = GenerateEmbeddingForTextViaOnnx(chunkText);
        Assert.Equal(query.Length, chunk.Length);

        float dot = 0f, querySquared = 0f, chunkSquared = 0f;
        for (int i = 0; i < query.Length; i++)
        {
            dot += query[i] * chunk[i];
            querySquared += query[i] * query[i];
            chunkSquared += chunk[i] * chunk[i];
        }

        float cosine = dot / (MathF.Sqrt(querySquared) * MathF.Sqrt(chunkSquared));
        return (cosine + 1f) / 2f;
    }

    private static EmbeddingsGenerationConfiguration CreateMultiFieldChunkingConfiguration(bool storeChunkText)
    {
        var chunking = new ChunkingOptions { ChunkingMethod = ChunkingMethod.PlainTextSplitLines, MaxTokensPerChunk = 8 };
        var configuration = new EmbeddingsGenerationConfiguration
        {
            Name = DefaultEmbeddingGenerationTaskName,
            ConnectionStringName = DefaultConnectionStringName,
            Collection = "Dtos",
            EmbeddingsPathConfigurations =
            [
                new EmbeddingPathConfiguration { Path = "TextualValue", ChunkingOptions = chunking },
                new EmbeddingPathConfiguration { Path = "SecondaryValue", ChunkingOptions = chunking }
            ],
            ChunkingOptionsForQuerying = chunking,
            Quantization = VectorEmbeddingType.Single,
            StoreChunkText = storeChunkText
        };

        configuration.Identifier = configuration.GenerateIdentifier();
        return configuration;
    }

    private static EmbeddingsGenerationConfiguration CreateChunkingConfiguration(bool storeChunkText, VectorEmbeddingType quantization = VectorEmbeddingType.Single)
    {
        var configuration = new EmbeddingsGenerationConfiguration
        {
            Name = DefaultEmbeddingGenerationTaskName,
            ConnectionStringName = DefaultConnectionStringName,
            Collection = "Dtos",
            EmbeddingsPathConfigurations =
            [
                new EmbeddingPathConfiguration
                {
                    Path = "TextualValue",
                    ChunkingOptions = new ChunkingOptions { ChunkingMethod = ChunkingMethod.PlainTextSplitLines, MaxTokensPerChunk = 8 }
                }
            ],
            ChunkingOptionsForQuerying = new ChunkingOptions { ChunkingMethod = ChunkingMethod.PlainTextSplitLines, MaxTokensPerChunk = 8 },
            Quantization = quantization,
            StoreChunkText = storeChunkText
        };

        configuration.Identifier = configuration.GenerateIdentifier();
        return configuration;
    }

    private sealed class VectorViaLoadVectorIndex : AbstractIndexCreationTask<Dto>
    {
        public VectorViaLoadVectorIndex()
        {
            Map = dtos => from dto in dtos
                          select new { TextualValueVector = LoadVector("TextualValue", "localaitask") };
        }
    }

    private sealed class Dto
    {
        public string Id { get; set; }
        public string TextualValue { get; set; }
        public string SecondaryValue { get; set; }
    }
}
