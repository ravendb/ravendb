using System.Linq;
using FastTests;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.Documents.Queries.Timings;
using Raven.Client.Documents.Session;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_27924 : RavenTestBase
{
    public RavenDB_27924(ITestOutputHelper output) : base(output)
    {
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax, ForceCoraxStrategies = false)]
    public void TotalsTakenWithoutReadingEqualTheEntriesRead(Options options)
    {
        using var store = GetDocumentStore(options);
        new Orders_ByCompany().Execute(store);

        using (var session = store.OpenSession())
        {
            for (var i = 0; i < 20; i++)
                session.Store(new Order { Company = i % 2 == 0 ? "A" : "B" }, $"orders/{i}");
            session.SaveChanges();
        }

        Indexes.WaitForIndexing(store);

        // each update leaves an entry with nothing to index: 7 A and 8 B remain
        for (var i = 0; i < 5; i++)
        {
            store.Operations.Send(new PatchOperation($"orders/{i}", null, new PatchRequest { Script = "delete this.Company" }));
            Indexes.WaitForIndexing(store);
        }

        Assert.Equal(15, store.Maintenance.Send(new GetIndexStatisticsOperation("Orders/ByCompany")).EntriesCount);

        using var s = store.OpenSession();
        Assert.Equal(8, Total("where Company != 'A'"));
        Assert.Equal(15, Total("where when($on != null, Company = 'A')", ("on", null)));
        Assert.Equal(15, Total("where true and not Company in ($none)", ("none", new string[0])));
        Assert.Equal(15, Total("where exists(Company)"));

        // every entry left has a Company, so a scan of its terms reaches them all
        s.Advanced.RawQuery<Order>("from index 'Orders/ByCompany' order by Company include timings()")
            .Timings(out QueryTimings timings)
            .Statistics(out QueryStatistics sortedStats)
            .Take(2)
            .ToList();
        Assert.Equal("FieldSortedScan", Find((QueryInspectionNode)timings.QueryPlan, "CompiledQuery")?.Parameters["OptimizationHint"]);
        Assert.Equal(15, sortedStats.TotalResults);

        long Total(string where, params (string Name, object Value)[] parameters)
        {
            Query().Statistics(out QueryStatistics stats).Take(0).ToList();
            Assert.Equal(Query().Take(1000).ToList().Count, stats.TotalResults);
            return stats.TotalResults;

            IRawDocumentQuery<Order> Query()
            {
                var query = s.Advanced.RawQuery<Order>($"from index 'Orders/ByCompany' {where}");
                foreach (var (name, value) in parameters)
                    query = query.AddParameter(name, value);
                return query;
            }
        }

        static QueryInspectionNode Find(QueryInspectionNode node, string operation) =>
            node.Operation == operation ? node : node.Children?.Select(c => Find(c, operation)).FirstOrDefault(c => c != null);
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void ExistsTotalOfADynamicFieldCountsTheEntriesHoldingIt(Options options)
    {
        using var store = GetDocumentStore(options);
        new Orders_ByFlag().Execute(store);

        using (var session = store.OpenSession())
        {
            for (var i = 0; i < 10; i++)
                session.Store(new Order { Company = i < 4 ? "A" : "B" }, $"orders/{i}");
            session.SaveChanges();
        }

        Indexes.WaitForIndexing(store);

        using var s = store.OpenSession();
        var read = s.Advanced.RawQuery<Order>("from index 'Orders/ByFlag' where exists(Flag)").Take(1000).ToList();
        s.Advanced.RawQuery<Order>("from index 'Orders/ByFlag' where exists(Flag)").Statistics(out QueryStatistics stats).Take(0).ToList();

        Assert.Equal(4, read.Count);
        Assert.Equal(read.Count, stats.TotalResults);
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void ExistsTotalOfASpatialFieldEqualsTheEntriesRead(Options options)
    {
        using var store = GetDocumentStore(options);
        new Places_ByLocation().Execute(store);

        using (var session = store.OpenSession())
        {
            for (var i = 0; i < 8; i++)
                session.Store(new Place { Lat = 10 + i, Lng = 20 + i }, $"places/{i}");
            session.SaveChanges();
        }

        Indexes.WaitForIndexing(store);

        using var s = store.OpenSession();
        var read = s.Advanced.RawQuery<Place>("from index 'Places/ByLocation' where exists(Location)").Take(1000).ToList();
        s.Advanced.RawQuery<Place>("from index 'Places/ByLocation' where exists(Location)").Statistics(out QueryStatistics stats).Take(0).ToList();

        Assert.Equal(8, read.Count);
        Assert.Equal(read.Count, stats.TotalResults);
    }

    private class Order
    {
        public string Id { get; set; }
        public string Company { get; set; }
    }

    private class Orders_ByCompany : AbstractIndexCreationTask<Order>
    {
        public Orders_ByCompany()
        {
            Map = orders => from o in orders select new { o.Company };
        }
    }

    private class Orders_ByFlag : AbstractIndexCreationTask<Order>
    {
        public Orders_ByFlag()
        {
            // an order without the dynamic field gets no non-existing marker for it
            Map = orders => from o in orders select new { o.Company, _ = o.Company == "A" ? CreateField("Flag", "x") : null };
        }
    }

    private class Place
    {
        public string Id { get; set; }
        public double Lat { get; set; }
        public double Lng { get; set; }
    }

    private class Places_ByLocation : AbstractIndexCreationTask<Place>
    {
        public Places_ByLocation()
        {
            // one geohash term per point, so the field never holds several terms
            Map = places => from p in places select new { Location = CreateSpatialField(p.Lat, p.Lng) };
            Spatial("Location", x => x.Geography.GeohashPrefixTreeIndex(1));
        }
    }
}
