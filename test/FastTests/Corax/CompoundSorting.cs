using System.Linq;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Session;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Corax;

public class CompoundSorting : RavenTestBase
{
    //We want to test if every comparer works good as second etc since it has different method to evaluate than single one.
    //Also Ascending/Descending
    public CompoundSorting(ITestOutputHelper output) : base(output)
    {
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying | RavenTestCategory.Indexes)]
    [RavenData(true, SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData(false, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CompoundSorting_Spatial(Options options, bool boxedComparer)
    {
        using var store = GetDatabaseWithDocuments(options, out var indexName);
        using var session = store.OpenSession();

        var spatialAsc = GetBaseQuery(session, indexName, boxedComparer)
            .OrderByDistance(i => i.Spatial, 0, 0)
            .ToList()
            .Select(i => i.Id);
        
        Assert.Equal(new[]{"1", "2", "3"}, spatialAsc);
        
        var spatialDesc = GetBaseQuery(session, indexName, boxedComparer)
            .OrderByDistanceDescending(i => i.Spatial, 0, 0)
            .ToList()
            .Select(i => i.Id);
        
        Assert.Equal(new[]{"2", "1", "3"}, spatialDesc);

    }
    
    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying | RavenTestCategory.Indexes)]
    [RavenData(true, SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData(false, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CompoundSorting_Alphanumerical(Options options, bool boxedComparer)
    {
        using var store = GetDatabaseWithDocuments(options, out var indexName);
        using var session = store.OpenSession();

        var alphaNumericalAsc = GetBaseQuery(session, indexName, boxedComparer)
            .OrderBy(i => i.Alphanumeric, OrderingType.AlphaNumeric)
            .ToList()
            .Select(i => i.Id);
        
        Assert.Equal(new[]{"1", "2", "3"}, alphaNumericalAsc);
        
        var alphanumericalDesc = GetBaseQuery(session, indexName, boxedComparer)
            .OrderByDescending(i => i.Alphanumeric, OrderingType.AlphaNumeric)
            .ToList()
            .Select(i => i.Id);
        
        Assert.Equal(new[]{"2", "1", "3"}, alphanumericalDesc);

    }
    
     
    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying | RavenTestCategory.Indexes)]
    [RavenData(true, SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData(false, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CompoundSorting_Int(Options options, bool boxedComparer)
    {
        using var store = GetDatabaseWithDocuments(options, out var indexName);
        using var session = store.OpenSession();

        var intAsc = GetBaseQuery(session, indexName, boxedComparer)
            .OrderBy(i => i.Integer, OrderingType.Long)
            .ToList()
            .Select(i => i.Id);
        
        Assert.Equal(new[]{"1", "2", "3"}, intAsc);
        
        var intDesc = GetBaseQuery(session, indexName, boxedComparer)
            .OrderByDescending(i => i.Integer, OrderingType.Long)
            .ToList()
            .Select(i => i.Id);
        
        Assert.Equal(new[]{"2", "1", "3"}, intDesc);

    }
    
    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying | RavenTestCategory.Indexes)]
    [RavenData(true, SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData(false, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CompoundSorting_String_Floating(Options options, bool boxedComparer)
    {
        using var store = GetDatabaseWithDocuments(options, out var indexName);
        using var session = store.OpenSession();

        var queryStrAscFloatAsc = GetBaseQuery(session, indexName, boxedComparer)
            .OrderBy(nameof(Dto.Floating), OrderingType.Double)
            .ToList()
            .Select(i => i.Id);
        Assert.Equal(new[]{"1", "2", "3"}, queryStrAscFloatAsc);

        var queryStrAscFloatDesc = GetBaseQuery(session, indexName, boxedComparer)
            .OrderByDescending(nameof(Dto.Floating), OrderingType.Double)
            .ToList()
            .Select(i => i.Id);
        Assert.Equal(new[]{"2", "1", "3"}, queryStrAscFloatDesc);
    }

    private IDocumentStore GetDatabaseWithDocuments(Options options, out string indexName, bool includeScoresAndDistances = false)
    { 
        var store = GetDocumentStore(includeScoresAndDistances ? Options.IncludeDistancesAndScores(options) : options);
        var index = new SortingIndex();
        index.Execute(store);
        indexName = index.IndexName;
        using (var session = store.OpenSession())
        {
            var firstDoc = new Dto()
            {
                Id = "1",
                Name = "Maciej",
                Alphanumeric = "aaa1",
                Floating = 10.5,
                Integer = 1111,
                Lat = 10,
                Lon = 10
            };

            var secondDoc = new Dto()
            {
                Id = "2",
                Name = "Maciej",
                Alphanumeric = "aaa2",
                Floating = 11.5,
                Integer = 1112,
                Lat = 12,
                Lon = 12
            };

            var thirdDoc = new Dto()
            {
                Id = "3",
                Name = "XYZ",
                Alphanumeric = "aaa2",
                Floating = 12.5,
                Integer = 2222,
                Lat = 0,
                Lon = 0
            };
            session.Store(firstDoc);
            session.Store(secondDoc);
            session.Store(thirdDoc);
            session.SaveChanges();
        }
        Indexes.WaitForIndexing(store);
        return store;
    }

    [RavenTheory(RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void GetIndexScoreAsMetadataCompound(Options options)
    {
        using var store = GetDatabaseWithDocuments(options, out var indexName, includeScoresAndDistances: true);
        using var session = store.OpenSession();
        var queryResults = session.Advanced
            .DocumentQuery<Dto, SortingIndex>()
            .Search(i => i.Name, "maciej xyz")
            .OrderByScore()
            .OrderByDescending(i => i.Integer)
            .ToList();

        foreach (var metadata in queryResults.Select(doc => session.Advanced.GetMetadataFor(doc)))
        {
            Assert.NotNull(metadata[Raven.Client.Constants.Documents.Metadata.IndexScore]);
            Assert.NotEqual(0, (double)metadata[Raven.Client.Constants.Documents.Metadata.IndexScore], 10);
        }
    }

    [RavenTheory(RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void GetIndexScoreAsMetadataSingle(Options options)
    {
        using var store = GetDatabaseWithDocuments(options, out var indexName, includeScoresAndDistances: true);
        using var session = store.OpenSession();
        var queryResults = session.Advanced
            .DocumentQuery<Dto, SortingIndex>()
            .Search(i => i.Name, "maciej xyz")
            .OrderByScore()
            .ToList();

        foreach (var metadata in queryResults.Select(doc => session.Advanced.GetMetadataFor(doc)))
        {
            Assert.NotNull(metadata[Raven.Client.Constants.Documents.Metadata.IndexScore]);
            Assert.NotEqual(0, (double)metadata[Raven.Client.Constants.Documents.Metadata.IndexScore], 10);
        }
    }

    [RavenTheory(RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CompoundAndNonCompoundShouldReturnExactlyTheSameScore(Options options)
    {
        using var store = GetDatabaseWithDocuments(options, out var indexName, includeScoresAndDistances: true);
        using var session = store.OpenSession();
        var singleCmp = session.Advanced
            .DocumentQuery<Dto, SortingIndex>()
            .Search(i => i.Name, "maciej xyz")
            .OrderByScore()
            .ToList();

        var compoundCmp = session.Advanced
            .DocumentQuery<Dto, SortingIndex>()
            .Search(i => i.Name, "maciej xyz")
            .OrderByScore()
            .OrderByDescending(i => i.Integer)
            .ToList();

        foreach (var united in singleCmp.Union(compoundCmp).GroupBy(i => i.Id))
        {
            double? score = null;
            foreach (var dto in united)
            {
                var metadata = session.Advanced.GetMetadataFor(dto);
                score ??= (double)metadata[Raven.Client.Constants.Documents.Metadata.IndexScore];
                Assert.NotNull(score);
                Assert.Equal(score.Value, (double)metadata[Raven.Client.Constants.Documents.Metadata.IndexScore], 10);
            }
        }
}

    private IDocumentQuery<Dto> GetBaseQuery(IDocumentSession session, string indexName, bool boxedComparer)
    {
        var query = session.Advanced.DocumentQuery<Dto>(indexName)
            .OrderBy(nameof(Dto.Name));

        return boxedComparer 
            ? query.OrderBy(nameof(Dto.Name)).OrderBy(nameof(Dto.Name)) //Up to three comparers are handled via generics, next are handled as interfaces
            : query;

    }
    
    private class Dto
    {
        public string Id { get; set; }
        public string Name { get; set; }
        public double Floating { get; set; }
        public long Integer { get; set; }
        public object Spatial { get; set; }
        public double Lat { get; set; }
        public double Lon { get; set; }
        public string Alphanumeric { get; set; }
    }

    private class SortingIndex : AbstractIndexCreationTask<Dto>
    {
        public SortingIndex()
        {
            Map = docs => from doc in docs
                select new
                {
                    doc.Name, doc.Floating, doc.Integer, Spatial = CreateSpatialField(doc.Lat, doc.Lon), doc.Alphanumeric
                };

            Index(i => i.Name, FieldIndexing.Search);
        }
    }

}
