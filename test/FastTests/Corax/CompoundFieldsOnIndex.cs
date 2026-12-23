using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Corax.Querying.Matches;
using Corax.Querying.Matches.SortingMatches;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.Documents.Queries;
using Raven.Client.Documents.Session;
using Raven.Client.Exceptions;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Corax;

public class CompoundFieldsOnIndex : RavenTestBase
{
    public CompoundFieldsOnIndex(ITestOutputHelper output) : base(output)
    {
    }

    [RavenTheory(RavenTestCategory.Indexes)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CanDefineIndexWithCompoundFieldAndReadItBack(Options options) => CanDefineIndexWithCompoundFieldAndReadItBackInternal<Users_Idx>(options);

    [RavenTheory(RavenTestCategory.Indexes)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CanDefineIndexWithCompoundFieldAndReadItBackMapReduce(Options options) => CanDefineIndexWithCompoundFieldAndReadItBackInternal<MapReduceUsers_Idx>(options);
    
    [RavenTheory(RavenTestCategory.Indexes)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CanDefineIndexWithCompoundFieldAndReadItBackJavaScript(Options options) => CanDefineIndexWithCompoundFieldAndReadItBackInternal<Js_Users_Idx>(options);
    
    [RavenTheory(RavenTestCategory.Indexes)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CanDefineIndexWithCompoundFieldAndReadItBackMapReduceJavaScript(Options options) => CanDefineIndexWithCompoundFieldAndReadItBackInternal<MapReduceUsers_Idx>(options);
    
    private void CanDefineIndexWithCompoundFieldAndReadItBackInternal<TIndex>(Options options) where TIndex : AbstractIndexCreationTask, new()
    {
        using var store = GetDocumentStore(options);
        var index = new TIndex();
        index.Execute(store);
        var definition = store.Maintenance.Send(new GetIndexOperation(index.IndexName));
        Assert.NotEmpty(definition.CompoundFields);
    }


    [RavenTheory(RavenTestCategory.Indexes)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CanIndexWithCompoundField(Options options) => CanIndexWithCompoundFieldInternal<Users_Idx>(options);
    
    [RavenTheory(RavenTestCategory.Indexes)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CanIndexWithCompoundFieldMapReduce(Options options) => CanIndexWithCompoundFieldInternal<MapReduceUsers_Idx>(options);

    [RavenTheory(RavenTestCategory.Indexes)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CanIndexWithCompoundFieldJavaScript(Options options) => CanIndexWithCompoundFieldInternal<Js_Users_Idx>(options);
    
    [RavenTheory(RavenTestCategory.Indexes)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CanIndexWithCompoundFieldJavaScriptMapReduce(Options options) => CanIndexWithCompoundFieldInternal<MapReduceJs_Users_Idx>(options);
    
    private void CanIndexWithCompoundFieldInternal<TIndex>(Options options) where TIndex : AbstractIndexCreationTask, new()
    {
        using var store = GetDocumentStore(options);
        var index = new TIndex();
        var i2 = new Users_Idx();
        i2.Execute(store);
        index.Execute(store);
        using (var s = store.OpenSession())
        {
            s.Store(new User("Corax", "Hadera", new DateTime(2014, 4, 1)));
            s.Store(new User("aCorax", "Hader", new DateTime(2014, 4, 1)));
            s.Store(new User("Lucene", "Hadera", new DateTime(2009, 4, 1)));

            s.Store(new User("Corax", "Torun", new DateTime(2021, 4, 1)));
            
            s.Store(new User("A", "IL", new DateTime(2014, 4, 1)));
            s.Store(new User("B", "IL", new DateTime(2014, 4, 1)));
            s.Store(new User("A", "IL", new DateTime(2009, 4, 1)));

            
            s.SaveChanges();
        }
        
        Indexes.WaitForIndexing(store);
        using (var s = store.OpenSession())
        {
            var users = s.Query<User, TIndex>()
                .Where(x => x.Name == "Corax")
                .OrderBy(x => x.Birthday)
                .ToList();

            Assert.Equal(2, users.Count);
            Assert.Equal(2014, users[0].Birthday.Year);
            Assert.Equal(2021, users[1].Birthday.Year);
        }
        
        using (var s = store.OpenSession())
        {
            var users = s.Query<User, TIndex>()
                .Where(x => x.Location == "IL")
                .OrderBy(x => x.Name)
                .ThenBy(x=>x.Birthday)
                .ToList();
            Assert.Equal(3, users.Count);
            Assert.Equal(2009, users[0].Birthday.Year);
            Assert.Equal(2014, users[1].Birthday.Year);
            Assert.Equal(2014, users[2].Birthday.Year);
            
            Assert.Equal("A", users[1].Name);
            Assert.Equal("B", users[2].Name);
        }
        
        using (var s = store.OpenSession())
        {
            var users = s.Query<User, TIndex>()
                .Where(x => x.Location == "Hadera")
                .OrderBy(x => x.Name)
                .ToList();
            Assert.Equal(2, users.Count);
            Assert.Equal("Corax", users[0].Name);
            Assert.Equal("Lucene", users[1].Name);
        }
    }

    [RavenFact(RavenTestCategory.Querying)]
    public async Task CanOptimizeToSkipSorting() => await CanOptimizeToSkipSortingInternal<Users_Idx>();
    
    [RavenFact(RavenTestCategory.Querying)]
    public async Task CanOptimizeToSkipSortingMapReduce() => await CanOptimizeToSkipSortingInternal<MapReduceUsers_Idx>();
    
    [RavenFact(RavenTestCategory.Querying)]
    public async Task CanOptimizeToSkipSortingJavaScript() => await CanOptimizeToSkipSortingInternal<Js_Users_Idx>();
    
    [RavenFact(RavenTestCategory.Querying)]
    public async Task CanOptimizeToSkipSortingJavaScriptMapReduce() => await CanOptimizeToSkipSortingInternal<MapReduceJs_Users_Idx>();
    
    private async Task CanOptimizeToSkipSortingInternal<TIndex>()  where TIndex : AbstractIndexCreationTask, new()
    {
        await TestQueryBuilder<CompiledQueryMatch, TIndex>(s => s.Advanced.AsyncDocumentQuery<User, TIndex>()
            .WhereEquals(x => x.Location, "Hadera")
            .OrderBy(x => x.Name)
            .GetIndexQuery()
        );
        await TestQueryBuilder<CompiledQueryMatch, TIndex>(s => s.Advanced.AsyncDocumentQuery<User, TIndex>()
            .WhereEquals(x => x.Name, "Corax")
            .OrderBy(x => x.Birthday)
            .GetIndexQuery()
        );
    }

    [RavenTheory(RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CompoundExactMustApplyResidualClause(Options options)
    {
        // (Location, Name) is a compound field. A query with THREE equals clauses
        // (Location, Name, Birthday) is a CompoundExact candidate: the (Location, Name) pair
        // forms the compound. The third clause (Birthday) is a residual that the compound
        // TermQuery does not encode, so it must still be applied — otherwise rows that match
        // the compound but not the residual leak into the result.
        using var store = GetDocumentStore(options);
        new Users_Idx().Execute(store);
        using (var s = store.OpenSession())
        {
            s.Store(new User("A", "IL", new DateTime(2014, 4, 1)));
            s.Store(new User("A", "IL", new DateTime(2009, 4, 1)));
            s.SaveChanges();
        }

        Indexes.WaitForIndexing(store);
        using (var s = store.OpenSession())
        {
            var users = s.Query<User, Users_Idx>()
                .Where(x => x.Location == "IL" && x.Name == "A" && x.Birthday == new DateTime(2014, 4, 1))
                .ToList();

            Assert.Equal(1, users.Count);
            Assert.Equal(2014, users[0].Birthday.Year);
        }
    }

    [RavenFact(RavenTestCategory.Querying)]
    public async Task Will_NOT_OptimizeQueryIfThereIsNoMatchingCompoundIndex() => await Will_NOT_OptimizeQueryIfThereIsNoMatchingCompoundIndexInternal<Users_Idx>();
    
    [RavenFact(RavenTestCategory.Querying)]
    public async Task Will_NOT_OptimizeQueryIfThereIsNoMatchingCompoundIndexMapReduce() => await Will_NOT_OptimizeQueryIfThereIsNoMatchingCompoundIndexInternal<MapReduceUsers_Idx>();
    
    [RavenFact(RavenTestCategory.Querying)]
    public async Task Will_NOT_OptimizeQueryIfThereIsNoMatchingCompoundIndex_JavaScript() => await Will_NOT_OptimizeQueryIfThereIsNoMatchingCompoundIndexInternal<Js_Users_Idx>();

    [RavenFact(RavenTestCategory.Querying)]
    public async Task Will_NOT_OptimizeQueryIfThereIsNoMatchingCompoundIndex_JavaScriptMapReduce() => await Will_NOT_OptimizeQueryIfThereIsNoMatchingCompoundIndexInternal<MapReduceUsers_Idx>();

    private async Task Will_NOT_OptimizeQueryIfThereIsNoMatchingCompoundIndexInternal<TIndex>()  where TIndex : AbstractIndexCreationTask, new()
    {
        await TestQueryBuilder<SortingMatch, TIndex>(s => s.Advanced.AsyncDocumentQuery<User, TIndex>()
            .WhereEquals(x => x.Name, "Lucene")
            .AndAlso()
            .WhereEquals(x=>x.Location, "Hadera")
            .OrderBy(x => x.Birthday)
            .GetIndexQuery()
        );
        
        await TestQueryBuilder<SortingMatch, TIndex>(s => s.Advanced.AsyncDocumentQuery<User, TIndex>()
            .WhereEquals(x => x.Name, "Lucene")
            .OrderBy(x => x.Location)
            .GetIndexQuery()
        );
        
        await TestQueryBuilder<SortingMultiMatch, TIndex>(s => s.Advanced.AsyncDocumentQuery<User, TIndex>()
            .WhereEquals(x => x.Location, "Hadera")
            .OrderBy(nameof(User.Name))
            .OrderBy(nameof(User.Birthday))
            .GetIndexQuery()
        );
    }

    private Task TestQueryBuilder<TExpected, TIndex>(Func<IAsyncDocumentSession, IndexQuery> query)  where TIndex : AbstractIndexCreationTask, new()
    {
        return StreamingOptimization_QueryBuilder.TestQueryBuilder<TExpected,TIndex>(this, false, query);
    }

    [RavenTheory(RavenTestCategory.Indexes | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CompoundFieldRejectsFirstFieldTokenizedByCustomAnalyzerWithoutExplicitIndexing(Options options)
    {
        // A custom analyzer with no explicit Indexing is promoted to FieldIndexing.Search (tokenized) by
        // IndexField.Create. The first source field of a compound field must stay an order-preserving keyword,
        // so this must be rejected - even though options.Indexing is itself null.
        using var store = GetDocumentStore(options);

        var definition = CompoundDefinition(new IndexFieldOptions { Analyzer = "StandardAnalyzer" });

        var ex = Assert.ThrowsAny<RavenException>(() => store.Maintenance.Send(new PutIndexesOperation(definition)));
        Assert.Contains("not compatible with compound fields", ex.Message);
    }

    [RavenTheory(RavenTestCategory.Indexes | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CompoundFieldRejectsFirstFieldWithCustomAnalyzerEvenWhenIndexingIsDefault(Options options)
    {
        // FieldIndexing.Default is normalized to null on the client before the definition is sent, so
        // 'Default + custom analyzer' reaches the server as 'no indexing + analyzer' and IndexField.Create then
        // promotes the field to Search (tokenized). Setting Default therefore does NOT make the analyzer safe -
        // the compound field must still be rejected.
        using var store = GetDocumentStore(options);

        var definition = CompoundDefinition(new IndexFieldOptions { Indexing = FieldIndexing.Default, Analyzer = "StandardAnalyzer" });

        var ex = Assert.ThrowsAny<RavenException>(() => store.Maintenance.Send(new PutIndexesOperation(definition)));
        Assert.Contains("not compatible with compound fields", ex.Message);
    }

    [RavenTheory(RavenTestCategory.Indexes | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CompoundFieldAllowsFirstFieldWithExactIndexing(Options options)
    {
        // Exact survives client normalization and binds the order-preserving Keyword analyzer, so it is a valid
        // compound first field - guards against over-rejecting the safe case.
        using var store = GetDocumentStore(options);

        var definition = CompoundDefinition(new IndexFieldOptions { Indexing = FieldIndexing.Exact });

        store.Maintenance.Send(new PutIndexesOperation(definition));
        Assert.NotNull(store.Maintenance.Send(new GetIndexOperation(definition.Name)));
    }

    [RavenTheory(RavenTestCategory.Indexes | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CompoundFieldRejectsFirstFieldExplicitlyConfiguredAsSearch(Options options)
    {
        using var store = GetDocumentStore(options);

        var definition = CompoundDefinition(new IndexFieldOptions { Indexing = FieldIndexing.Search });

        var ex = Assert.ThrowsAny<RavenException>(() => store.Maintenance.Send(new PutIndexesOperation(definition)));
        Assert.Contains("not compatible with compound fields", ex.Message);
    }

    private static IndexDefinition CompoundDefinition(IndexFieldOptions firstFieldOptions)
    {
        return new IndexDefinition
        {
            Name = "Users/ByNameLocation",
            Maps = { "from u in docs.Users select new { u.Name, u.Location, u.Birthday }" },
            Fields = new Dictionary<string, IndexFieldOptions> { ["Name"] = firstFieldOptions },
            CompoundFields = new List<string[]> { new[] { "Name", "Birthday" } }
        };
    }


    private record User(string Name, string Location, DateTime Birthday, string Id = null);

    private class MapReduceUsers_Idx : AbstractIndexCreationTask<User, User>
    {
        public MapReduceUsers_Idx()
        {
            Map  = users => 
                from u in users 
                select new { u.Name, u.Location, u.Birthday, u.Id };

            Reduce = users => from u in users
                group u by u.Id
                into g
                select new {g.First().Name, g.First().Location, g.First().Birthday, g.First().Id};
            
            CompoundField("Name", "Birthday");
            CompoundField("Location", "Name");
        }
    }
    
    private class Users_Idx : AbstractIndexCreationTask<User>
    {
        public Users_Idx()
        {
            Map = users => 
                from u in users 
                select new { u.Name, u.Location, u.Birthday };

            CompoundField("Name", "Birthday");
            CompoundField("Location", "Name");
        }
    }
    
    private class Js_Users_Idx : AbstractJavaScriptIndexCreationTask
    {
        public Js_Users_Idx()
        {
            Maps = new HashSet<string>() { @"map('Users', (user) => {
                    return {
                        Name: user.Name,
                        Location: user.Location,
                        Birthday: user.Birthday
                    };
})"};
            
            CompoundField("Name", "Birthday");
            CompoundField("Location", "Name");
        }
    }
    
    private class MapReduceJs_Users_Idx : AbstractJavaScriptIndexCreationTask
    {
        public MapReduceJs_Users_Idx()
        {
            Maps = new HashSet<string>() { @"map('Users', (user) => {
                    return {
                        Name: user.Name,
                        Location: user.Location,
                        Birthday: user.Birthday,
                        Id: id(user)
                    };
})"};
            
            Reduce = @"groupBy(x => ( { Id: x.Id } ))
                                .aggregate(g => {return {
                                    Name: g.values[0].Name,
                                    Location: g.values[0].Location,
                                    Birthday: g.values[0].Birthday,
                                    Id: g.values[0].Id
                               };})";
            
            CompoundField("Name", "Birthday");
            CompoundField("Location", "Name");
        }
    }
}
