using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Corax.Querying.Planning;
using FastTests;
using Raven.Client.Documents.Indexes;
using Raven.Server.Documents.Indexes.Persistence.Corax;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_28294 : RavenTestBase
{
    public RavenDB_28294(ITestOutputHelper output) : base(output)
    {
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData("from index 'Users/Index' where Age > 10", SearchEngineMode = RavenSearchEngineMode.Corax, DatabaseMode = RavenDatabaseMode.Single)]
    [RavenData("from index 'Users/Index' where Age > 10 order by Name", SearchEngineMode = RavenSearchEngineMode.Corax, DatabaseMode = RavenDatabaseMode.Single)]
    [RavenData("from index 'Users/Index' where Age > 10 or Name = 'n1'", SearchEngineMode = RavenSearchEngineMode.Corax, DatabaseMode = RavenDatabaseMode.Single)]
    [RavenData("from index 'Users/Index' where Age > 10 limit 5", SearchEngineMode = RavenSearchEngineMode.Corax, DatabaseMode = RavenDatabaseMode.Single)]
    [RavenData("from index 'Users/Index' where startsWith(Name, 'n1')", SearchEngineMode = RavenSearchEngineMode.Corax, DatabaseMode = RavenDatabaseMode.Single)]
    [RavenData("from index 'Users/Index' where startsWith(Tags, 't')", SearchEngineMode = RavenSearchEngineMode.Corax, DatabaseMode = RavenDatabaseMode.Single)]
    [RavenData("from index 'Users/Index' where Tags > 'w'", SearchEngineMode = RavenSearchEngineMode.Corax, DatabaseMode = RavenDatabaseMode.Single)]
    public async Task TreeScanThatFillsTheResultCalibratesItsEstimate(Options options, string rql)
    {
        using var store = GetDocumentStore(options);
        var index = new Users_Index();
        await index.ExecuteAsync(store);
        using (var bulk = store.BulkInsert())
        {
            for (int i = 0; i < 1000; i++)
                await bulk.StoreAsync(new User { Name = "n" + i, Age = i % 50, Tags = i < 200 ? [$"t{i}a", $"t{i}b", "x", "y"] : ["x", "y"] });
        }
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenAsyncSession())
            await session.Advanced.AsyncRawQuery<User>(rql).ToListAsync();

        var database = await Databases.GetDocumentDatabaseInstanceFor(store);
        var cache = ((CoraxIndexPersistence)database.IndexStore.GetIndex(index.IndexName).IndexPersistence).SharedPlanCache;
        var ranges = cache.Snapshot().SelectMany(e => Flatten(e.Template.Clauses))
            .Where(c => c.ClauseType is ClauseType.GreaterThan or ClauseType.StartsWith)
            .ToList();

        // fewer than 512 terms in range: the raw estimate is the exact postings count capped at the entries count,
        // so a complete tally capped the same way gives a factor of 1
        Assert.Equal(1.0, Assert.Single(ranges).RangeEstimateCalibration.Factor);
    }

    private static IEnumerable<ClauseInfo> Flatten(IEnumerable<ClauseInfo> clauses) =>
        clauses.SelectMany(c => c.SubClauses is null ? [c] : Flatten(c.SubClauses).Prepend(c));

    private class User
    {
        public string Name { get; set; }
        public int Age { get; set; }
        public string[] Tags { get; set; }
    }

    private class Users_Index : AbstractIndexCreationTask<User>
    {
        public Users_Index()
        {
            Map = users => from u in users select new { u.Name, u.Age, u.Tags };
        }
    }
}
