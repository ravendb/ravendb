using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Indexes.Vector;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Queries.Timings;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.Embeddings;

public class LoadVectorQuantizationTests(ITestOutputHelper output) : EmbeddingsGenerationTestBase(output)
{
    [RavenMultiplatformTheory(RavenTestCategory.Indexes | RavenTestCategory.Querying | RavenTestCategory.Vector, RavenArchitecture.AllX64)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task CanIndexAlreadyQuantizedVectorAndQueryItProperly_Int8(Options options)
    {
        using var store = GetDocumentStore(options);
        string id;
        using (var session = store.OpenSession())
        {
            var dto = new Dto { Name = "car" };
            session.Store(dto);
            session.SaveChanges();
            id = dto.Id;
        }

        var etl = Etl.WaitForEtlToComplete(store);
        var nameConfig = new EmbeddingPathConfiguration()
        {
            Path = "Name", ChunkingOptions = new ChunkingOptions() { ChunkingMethod = ChunkingMethod.PlainTextSplitLines, MaxTokensPerChunk = 2048 }
        };
        var (configuration, connectionString) = AddEmbeddingsGenerationTask(store, embeddingsPaths: new List<EmbeddingPathConfiguration>()
        {
            nameConfig
        }, targetQuantization: VectorEmbeddingType.Int8);
        
        await etl.WaitAsync(DefaultEtlTimeout);
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);
        AssertEmbeddingsForPath(store, configuration, connectionString, "Name", ["car"], id, VectorEmbeddingType.Int8);
        
        
        await new Index().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenSession())
        {
            
            QueryTimings timings = null;
            var results = session.Query<Dto, Index>()
                .Customize(x => x.Timings(out timings))
                .VectorSearch(f => f.WithField(s => s.Name), v => v.ByText("car"))
                .ToList();
            Assert.Equal(1, results.Count);
            Assert.NotNull(timings);
            var usedSimilarityMethod = FindSimilarityMethod((QueryInspectionNode)timings.QueryPlan);
            Assert.Equal("CosineSimilarityI8", usedSimilarityMethod);
        }
    }
    
    [RavenMultiplatformTheory(RavenTestCategory.Indexes | RavenTestCategory.Querying | RavenTestCategory.Vector, RavenArchitecture.AllX64)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task CanPerformQuantizationInIndexFromEtl(Options options)
    {
        using var store = GetDocumentStore(options);
        var id = "dtos/1";
        using (var session = store.OpenSession())
        {
            session.Store(new Dto { Name = "car" }, id);
            session.SaveChanges();
        }

        var etl = Etl.WaitForEtlToComplete(store);
        var (configuration, connectionString) = AddEmbeddingsGenerationTask(store, embeddingsPaths: new List<EmbeddingPathConfiguration>()
        {
            new EmbeddingPathConfiguration() { Path = "Name", ChunkingOptions = new ChunkingOptions() { ChunkingMethod = ChunkingMethod.PlainTextSplitLines, MaxTokensPerChunk = 2048 }}
        }, targetQuantization: VectorEmbeddingType.Single);
        Assert.True(await etl.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);
        
        AssertEmbeddingsForPath(store, configuration, connectionString, "Name", ["car"], id);
        
        await new QuantizationInIndex().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenSession())
        {
            
            QueryTimings timings = null;
            var results = session.Query<Dto, QuantizationInIndex>()
                .Customize(x => x.Timings(out timings))
                .VectorSearch(f => f.WithField(s => s.Name), v => v.ByText("car"))
                .ToList();
            Assert.Equal(1, results.Count);
            Assert.NotNull(timings);
            var usedSimilarityMethod = FindSimilarityMethod((QueryInspectionNode)timings.QueryPlan);
            Assert.Equal("CosineSimilarityI8", usedSimilarityMethod);
        }
    }

    [RavenMultiplatformTheory(RavenTestCategory.Indexes | RavenTestCategory.Querying | RavenTestCategory.Vector, RavenArchitecture.AllX64)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task CanIndexAlreadyQuantizedVectorAndQueryItProperly_Int1(Options options)
    {
        using var store = GetDocumentStore(options);
        var id = "dtos/1";
        using (var session = store.OpenSession())
        {
            session.Store(new Dto { Name = "car" }, id);
            session.SaveChanges();
        }

        var etl = Etl.WaitForEtlToComplete(store);
        var (configuration, connectionString) = AddEmbeddingsGenerationTask(store, targetQuantization: VectorEmbeddingType.Binary);
        Assert.True(await etl.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configuration);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);

        AssertEmbeddingsForPath(store, configuration, connectionString, "Name", ["car"], id, VectorEmbeddingType.Binary);

        await new Index().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenSession())
        {
            
            QueryTimings timings = null;
            var results = session.Query<Dto, Index>()
                .Customize(x => x.Timings(out timings))
                .VectorSearch(f => f.WithField(s => s.Name), v => v.ByText("car"))
                .ToList();
            Assert.Equal(1, results.Count);
            Assert.NotNull(timings);
            var usedSimilarityMethod = FindSimilarityMethod((QueryInspectionNode)timings.QueryPlan);
            Assert.Equal("HammingDistance", usedSimilarityMethod);
        }
    }
    
    [RavenMultiplatformTheory(RavenTestCategory.Indexes | RavenTestCategory.Querying | RavenTestCategory.Vector, RavenArchitecture.AllX64)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task QuantizedValuesInCacheAreSeparated(Options options)
    {
        using var store = GetDocumentStore(options);
        string id = "Dtos/1";
        using (var session = store.OpenSession())
        {
            session.Store(new Dto { Name = "car" }, id);
            session.SaveChanges();
        }

        var etl = Etl.WaitForEtlToComplete(store);
        var (configurationSingle, connectionStringSingle) = AddEmbeddingsGenerationTask(embeddingsGenerationTaskName: "secondEtl", store: store, targetQuantization: VectorEmbeddingType.Single);
        Assert.True(await etl.WaitAsync(DefaultEtlTimeout));
        var (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configurationSingle);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);
        AssertEmbeddingsForPath(store, configurationSingle, connectionStringSingle, "Name", ["car"], id, VectorEmbeddingType.Single);
        etl.Reset();
        
        var (configurationInt8, connectionStringInt8) = AddEmbeddingsGenerationTask(store, targetQuantization: VectorEmbeddingType.Int8);
        Assert.True(await etl.WaitAsync(DefaultEtlTimeout));
        (queriesWorkerRegistered, indexingWorkerRegistered) = await WaitForEmbeddingsGenerationWorkerToRegisterAsync(store, configurationInt8);
        Assert.True(queriesWorkerRegistered);
        Assert.True(indexingWorkerRegistered);
        AssertEmbeddingsForPath(store, configurationInt8, connectionStringInt8, "Name", ["car"], id, VectorEmbeddingType.Int8);

        
        
        await new Index().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenSession())
        {
            
            QueryTimings timings = null;
            var results = session.Query<Dto, Index>()
                .Customize(x => x.Timings(out timings))
                .VectorSearch(f => f.WithField(s => s.Name), v => v.ByText("car"))
                .ToList();
            Assert.Equal(1, results.Count);
            Assert.NotNull(timings);
            var usedSimilarityMethod = FindSimilarityMethod((QueryInspectionNode)timings.QueryPlan);
            WaitForUserToContinueTheTest(store);
            Assert.Equal("CosineSimilarityI8", usedSimilarityMethod);
        }
    }

    private static string FindSimilarityMethod(QueryInspectionNode node)
    {
        if (node.Parameters != null && node.Parameters.TryGetValue("SimilarityMethod", out var value))
            return value;
        if (node.Children != null)
        {
            foreach (var child in node.Children)
            {
                var result = FindSimilarityMethod(child);
                if (result != null)
                    return result;
            }
        }
        return null;
    }

    private class QuantizationInIndex : AbstractIndexCreationTask<Dto>
    {
        public QuantizationInIndex()
        {
            Map = dtos => from doc in dtos
                          select new
                          {
                              Name = LoadVector("Name", "localaitask"),
                          };
            
            Vector(x => x.Name, factory => factory.SourceEmbedding(VectorEmbeddingType.Single).DestinationEmbedding(VectorEmbeddingType.Int8));
        }
    }
    
    private class Index : AbstractIndexCreationTask<Dto>
    {
        public Index()
        {
            Map = dtos => dtos.Select(x => new
            {
                Name = LoadVector("Name", "localaitask"),
            });
        }
    }

    private class Dto
    {
        public string Id { get; set; }
        public object Vector { get; set; }
        public string Name { get; set; }
    }
}
