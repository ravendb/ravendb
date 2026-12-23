using System;
using System.Collections.Generic;
using System.Linq;
using System.Numerics.Tensors;
using System.Runtime.InteropServices;
using FastTests;
using FastTests.Voron.FixedSize;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Commands;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Queries.Vector;
using Raven.Server.Config;
using Tests.Infrastructure;
using Voron.Data.Graphs;
using Xunit;
using VectorEmbeddingType = Raven.Client.Documents.Indexes.Vector.VectorEmbeddingType;

namespace SlowTests.Corax.Vectors;

public class VectorSimilarityScoreTests(ITestOutputHelper output) : RavenTestBase(output)
{
    [RavenTheory(RavenTestCategory.Vector)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void TestSinglesSimilarity(Options options, int seed) => TestSinglesSimilarityBase<Index>(options, seed);
    
    [RavenTheory(RavenTestCategory.Vector)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void TestSinglesSimilarityJs(Options options, int seed) => TestSinglesSimilarityBase<IndexJs>(options, seed);
    
    private void TestSinglesSimilarityBase<TIndex>(Options options, int seed)
        where TIndex : AbstractIndexCreationTask, new()
    {
        var random = new Random(seed);
        var dimensions = random.Next(7, 1600);
        using var store = GetDocumentStoreWithDocument<TIndex>(options, random, dimensions);

        using var session = store.OpenSession();
        var doc = session.Advanced.DocumentQuery<Dto>().NoTracking().NoCaching().First();

        var queryVector = Enumerable.Range(0, dimensions).Select(_ => random.NextSingle()).ToArray();

        var query = session.Query<Dto, TIndex>()
            .VectorSearch(f => f.WithField(d => d.Singles), v => v.ByEmbedding(queryVector))
            .OrderByScore();


        using IEnumerator<StreamResult<Dto>> streamResults = session.Advanced.Stream(query, out _);

        Assert.True(streamResults.MoveNext());
        Assert.NotNull(streamResults.Current);
        Assert.NotNull(streamResults.Current.Metadata[Constants.Documents.Metadata.IndexScore]);
        var similarity = (float)streamResults.Current.Metadata.GetDouble(Constants.Documents.Metadata.IndexScore);

        var expectedSimilarity = TensorPrimitives.CosineSimilarity(queryVector, doc.Singles);
        
        Assert.Equal(expectedSimilarity, similarity, 0.0001f);
    }

    [RavenTheory(RavenTestCategory.Vector)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData(1253422244, SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData(1351777189, SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData(1833646005, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void TestInt8Similarity(Options options, int seed) => TestInt8SimilarityBase<Index>(options, seed);
    
    [RavenTheory(RavenTestCategory.Vector)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData(1253422244, SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData(1351777189, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void TestInt8SimilarityJs(Options options, int seed) => TestInt8SimilarityBase<IndexJs>(options, seed);
    
    private void TestInt8SimilarityBase<TIndex>(Options options, int seed)
        where TIndex : AbstractIndexCreationTask, new()
    {
        var random = new Random(seed);
        var dimensions = random.Next(7, 1600);
        using var store = GetDocumentStoreWithDocument<TIndex>(options, random, dimensions);

        using var session = store.OpenSession();
        var doc = session.Advanced.DocumentQuery<Dto>().NoTracking().NoCaching().First();

        
        
        
        var queryVector = VectorQuantizer.ToInt8(Enumerable.Range(0, dimensions).Select(_ => random.NextSingle()).ToArray());

        var query = session.Query<Dto, TIndex>()
            .VectorSearch(f => f.WithField(d => d.Int8), v => v.ByEmbedding(queryVector))
            .OrderByScore();


        using IEnumerator<StreamResult<Dto>> streamResults = session.Advanced.Stream(query, out _);

        Assert.True(streamResults.MoveNext());
        Assert.NotNull(streamResults.Current);
        Assert.NotNull(streamResults.Current.Metadata[Constants.Documents.Metadata.IndexScore]);
        var similarity = (float)streamResults.Current.Metadata.GetDouble(Constants.Documents.Metadata.IndexScore);
        
        var expectedSimilarity = 1 - Hnsw.CosineDistanceI8(MemoryMarshal.Cast<sbyte, byte>(queryVector), MemoryMarshal.Cast<sbyte, byte>(doc.Int8));
        Assert.Equal(expectedSimilarity, similarity, 0.0001f);
    }
    
    [RavenTheory(RavenTestCategory.Vector)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void TestBinarySimilarity(Options options, int seed) => TestBinarySimilarityBase<Index>(options, seed);
    
    [RavenTheory(RavenTestCategory.Vector)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenDataWithRandomSeed(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void TestBinarySimilarityJs(Options options, int seed) => TestBinarySimilarityBase<IndexJs>(options, seed);
    
    private void TestBinarySimilarityBase<TIndex>(Options options, int seed)
    where TIndex : AbstractIndexCreationTask, new()
    {
        var random = new Random(seed);
        var dimensions = random.Next(7, 1600);
        using var store = GetDocumentStoreWithDocument<TIndex>(options, random, dimensions);

        using var session = store.OpenSession();
        var doc = session.Advanced.DocumentQuery<Dto>().NoTracking().NoCaching().First();
        byte[] queryVector;
        var commonsBits = -1L;
        do
        {
            queryVector = VectorQuantizer.ToInt1(Enumerable.Range(0, dimensions).Select(_ => random.NextSingle()).ToArray());
            commonsBits = TensorPrimitives.HammingBitDistance<byte>(queryVector, doc.Binary);
        } while (commonsBits <= 0);

        var query = session.Query<Dto, TIndex>()
            .VectorSearch(f => f.WithField(d => d.Binary), v => v.ByEmbedding(queryVector))
            .OrderByScore();
        
        using IEnumerator<StreamResult<Dto>> streamResults = session.Advanced.Stream(query, out _);

        Assert.True(streamResults.MoveNext());
        Assert.NotNull(streamResults.Current);
        Assert.NotNull(streamResults.Current.Metadata[Constants.Documents.Metadata.IndexScore]);
        var similarity = (float)streamResults.Current.Metadata.GetDouble(Constants.Documents.Metadata.IndexScore);
        
        var hammingBitDistance = (queryVector.Length * 8f - commonsBits) / (queryVector.Length * 8f);
        
        Assert.Equal(hammingBitDistance, similarity, 0.0001f);
    }

    private IDocumentStore GetDocumentStoreWithDocument<TIndex>(Options options, Random random, int dimension)
    where TIndex : AbstractIndexCreationTask, new()
    {
        options.ModifyDatabaseRecord += record =>
        {
            record.Settings[RavenConfiguration.GetKey(x => x.Indexing.CoraxIncludeDocumentScore)] = true.ToString();
        };

        var store = GetDocumentStore(options);
        using var session = store.OpenSession();

        var singles = Enumerable.Range(0, dimension).Select(x => (random.NextInt64() % 2 == 0 ? -1 : 1 ) * random.NextSingle()).ToArray();
        var int8 = VectorQuantizer.ToInt8(singles);
        var binary = VectorQuantizer.ToInt1(singles);

        session.Store(new Dto(singles, int8, binary));
        session.SaveChanges();
        
        new TIndex().Execute(store);
        Indexes.WaitForIndexing(store);
        
        return store;
    }

    private record Dto(float[] Singles, sbyte[] Int8, byte[] Binary);

    private class Index : AbstractIndexCreationTask<Dto>
    {
        public Index()
        {
            Map = dtos => from doc in dtos
                select new { Singles = CreateVector(doc.Singles), Int8 = CreateVector(doc.Int8), Binary = CreateVector(doc.Binary) };

            Vector(f => f.Int8, i => i.SourceEmbedding(VectorEmbeddingType.Int8));
            Vector(f => f.Binary, i => i.SourceEmbedding(VectorEmbeddingType.Binary));
        }
    }
    
    private class IndexJs : AbstractJavaScriptIndexCreationTask
    {
        public IndexJs()
        {
            Maps = new HashSet<string>()
            {
                $@"map('Dtos', function (dto) {{
                return {{
                    Singles: createVector(dto.Singles),
                    Int8: createVector(dto.Int8),
                    Binary: createVector(dto.Binary)
                }};
            }})"
            };

            Fields = new();
            Fields.Add("Int8", new IndexFieldOptions(){Vector = new()
            {
                SourceEmbeddingType = VectorEmbeddingType.Int8,
                DestinationEmbeddingType = VectorEmbeddingType.Int8
            }});
            Fields.Add("Binary", new IndexFieldOptions(){Vector = new()
            {
                SourceEmbeddingType = VectorEmbeddingType.Binary,
                DestinationEmbeddingType = VectorEmbeddingType.Binary
            }});
        }
    }
}
