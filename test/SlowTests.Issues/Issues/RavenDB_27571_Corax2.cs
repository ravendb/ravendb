using System;
using System.Collections.Generic;
using System.Linq;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Linq.Indexing;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.Documents.Queries.Timings;
using Raven.Client.Documents.Session;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_27571_Corax2 : RavenTestBase
{
    public RavenDB_27571_Corax2(ITestOutputHelper output) : base(output)
    {
    }

    private static readonly DateTime Base = new(2024, 1, 1, 0, 0, 0, DateTimeKind.Utc);

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax | RavenTestCategory.Lucene)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void ParameterKindsDecideEachExecutionOfOneQuery(Options options)
    {
        using var store = SeedItems(options);

        // written apart: two comparisons, the long bound against the truncated value
        const string apart = "from index 'Items/ByTag' where (Tag = 't' and Price > $lo) and Price <= $hi";
        Assert.Equal(new[] { "items/10.5", "items/12" }, Query(store, apart, ("lo", 10.0), ("hi", 12.0)));
        Assert.Empty(Query(store, apart, ("lo", 10L), ("hi", 10.5)));
        Assert.Equal(new[] { "items/12" }, Query(store, apart, ("lo", 10L), ("hi", 12L)));
        Assert.Equal(new[] { "items/10.5", "items/12" }, Query(store, apart, ("lo", 10.0), ("hi", 12.0)));

        // one pair: compared as doubles
        const string sibling = "from index 'Items/ByTag' where Tag = 't' and (Price > $lo and Price <= $hi)";
        Assert.Equal(new[] { "items/10.5" }, Query(store, sibling, ("lo", 10L), ("hi", 10.5)));
        Assert.Equal(new[] { "items/12" }, Query(store, sibling, ("lo", 10L), ("hi", 12L)));
        Assert.Equal(new[] { "items/10.5" }, Query(store, sibling, ("lo", 10L), ("hi", 10.5)));
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void NullBoundOfAPairWrittenApartOnAMultiValuedFieldLeavesThatEndOpen(Options options)
    {
        // the "x" documents give each term a second entry: a range scan misses a term held by one entry
        using var store = SeedItems(options,
            new Item { Id = "items/a", Tag = "t", Values = new long[] { 2, 7 } },
            new Item { Id = "items/b", Tag = "t", Values = new long[] { 8, 9 } },
            new Item { Id = "items/c", Tag = "t", Values = new long[] { 1 } },
            new Item { Id = "items/d", Tag = "t", Values = null },
            new Item { Id = "items/x1", Tag = "x", Values = new long[] { 1, 2, 7 } },
            new Item { Id = "items/x2", Tag = "x", Values = new long[] { 8, 9 } });

        const string rql = "from index 'Items/ByTag' where Tag = 't' and Values >= $lo and Values < $hi";
        Assert.Equal(new[] { "items/a", "items/c" }, Query(store, rql, ("lo", null), ("hi", 5L)));
        // an open upper end also returns the null values
        Assert.Equal(new[] { "items/a", "items/b", "items/d" }, Query(store, rql, ("lo", 3L), ("hi", null)));
        Assert.Equal(new[] { "items/a" }, Query(store, rql, ("lo", 3L), ("hi", 5L)));
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax | RavenTestCategory.Lucene)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void NegatedPairOnAMultiValuedField(Options options)
    {
        using var store = SeedItems(options,
            new Item { Id = "items/a", Tag = "t", Kind = "k", Values = new long[] { 2, 7 } },
            new Item { Id = "items/b", Tag = "t", Kind = "k", Values = new long[] { 2, 4 } },
            new Item { Id = "items/c", Tag = "t", Kind = "k", Values = new long[] { 8, 9 } },
            new Item { Id = "items/e", Tag = "t", Kind = "k", Values = new long[] { 1, 2 } });

        // apart: some element is >= 3 and some element is < 5
        Assert.Equal(new[] { "items/c", "items/e" },
            Query(store, "from index 'Items/ByTag' where Tag = 't' and not (Kind = 'k' and Values >= $lo and Values < $hi)", ("lo", 3L), ("hi", 5L)));
        // one pair: one element is in [3, 5)
        Assert.Equal(new[] { "items/a", "items/c", "items/e" },
            Query(store, "from index 'Items/ByTag' where Tag = 't' and not (Kind = 'k' and (Values >= $lo and Values < $hi))", ("lo", 3L), ("hi", 5L)));
        Assert.Equal(new[] { "items/a", "items/c", "items/e" },
            Query(store, "from index 'Items/ByTag' where Tag = 't' and not (Kind = 'k' and (Values >= 3 and Values < 5))"));
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax | RavenTestCategory.Lucene)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void PairWithAnExclusiveBoundOnEqualValuesMatchesNothing(Options options)
    {
        using var store = SeedItems(options);

        Assert.Empty(Query(store, "from index 'Items/ByTag' where Price > $x and Price < $x", ("x", 12.0)));
        Assert.Empty(Query(store, "from index 'Items/ByTag' where Price >= $x and Price < $x", ("x", 12.0)));
        Assert.Empty(Query(store, "from index 'Items/ByTag' where Price > $x and Price <= $x", ("x", 12L)));
        Assert.Equal(new[] { "items/12" }, Query(store, "from index 'Items/ByTag' where Price >= $x and Price <= $x", ("x", 12.0)));
        Assert.Equal(new[] { "items/12" }, Query(store, "from index 'Items/ByTag' where Tag = 't' and Price >= 12 and Price <= 12"));
        Assert.Empty(Query(store, "from index 'Items/ByTag' where Tag = 't' and Price >= 12 and Price < 12"));
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData("FieldSortedScan", "order by CreatedAt", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("FieldSortedScan", "order by CreatedAt desc", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("BitmapPipeline", "order by CreatedAt", SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void ExclusiveBoundsHoldOnASortedScan(Options options, string strategy, string orderBy)
    {
        using var store = SeedCoins(options);

        var halfOpen = Ran(store, $"from index 'Coins/ByCustomer' where CreatedAt >= $from and CreatedAt < $to {orderBy}",
            ("from", Base.AddHours(2)), ("to", Base.AddHours(5)), ("rvn_corax_strategy", strategy));
        Assert.Equal(Ordered("coins/2", "coins/3", "coins/4"), halfOpen.Ids);
        Assert.Equal(strategy, halfOpen.Strategy);

        var openLow = Ran(store, $"from index 'Coins/ByCustomer' where CreatedAt > $from and CreatedAt <= $to {orderBy}",
            ("from", Base.AddHours(2)), ("to", Base.AddHours(5)), ("rvn_corax_strategy", strategy));
        Assert.Equal(Ordered("coins/3", "coins/4", "coins/5"), openLow.Ids);
        Assert.Equal(strategy, openLow.Strategy);

        string[] Ordered(params string[] ids) => orderBy.EndsWith(" desc") ? ids.Reverse().ToArray() : ids;
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData("CompoundSortedScan", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("BitmapPipeline", SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void ExclusiveBoundsHoldOnACompoundScan(Options options, string strategy)
    {
        using var store = SeedCoins(options);

        // customers/1 holds the odd hours
        var exclusive = Ran(store, "from index 'Coins/ByCustomer' where CustomerId = 'customers/1' and CreatedAt > $from and CreatedAt < $to order by CreatedAt",
            ("from", Base.AddHours(1)), ("to", Base.AddHours(7)), ("rvn_corax_strategy", strategy));
        Assert.Equal(new[] { "coins/3", "coins/5" }, exclusive.Ids);
        Assert.Equal(strategy, exclusive.Strategy);

        // with an open end the pair is not a compound range
        foreach (var (where, to) in new[] { ("CreatedAt >= $from and CreatedAt < $to", (object)null), ("CreatedAt between $from and $to", "NULL") })
        {
            var open = Ran(store, $"from index 'Coins/ByCustomer' where CustomerId = 'customers/1' and {where} order by CreatedAt",
                ("from", Base.AddHours(4)), ("to", to), ("rvn_corax_strategy", strategy));
            Assert.Equal(new[] { "coins/5", "coins/7", "coins/9" }, open.Ids);
            Assert.Equal(strategy, open.Strategy);
        }
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData("CreatedAt >= $from and CreatedAt < $to", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("((CustomerId in ($c) and CreatedAt >= $from) and CreatedAt < $to) and Amount >= 0", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("CustomerId in ($c) and CreatedAt >= $from and CreatedAt < $to and Amount >= 0", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("CustomerId in ($c) and (CreatedAt >= $from and CreatedAt < $to)", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("CreatedAt < $to and CustomerId in ($c) and CreatedAt >= $from", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("(CustomerId in ($c) and CreatedAt >= $from) and (Amount >= 0 and CreatedAt < $to)", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("CustomerId in ($c) and exact(CreatedAt >= $from and CreatedAt < $to)", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("CustomerId in ($c) and when($from != null, CreatedAt >= $from and CreatedAt < $to)", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("(CreatedAt >= $from and CreatedAt < $to) or CustomerId = 'none'", SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void RangePairIsOneHalfOpenClauseInThePlan(Options options, string where)
    {
        using var store = SeedCoins(options);
        using var session = store.OpenSession();

        var results = session.Advanced.RawQuery<Coin>($"from index 'Coins/ByCustomer' where {where} include timings()")
            .AddParameter("c", new[] { "customers/0", "customers/1" })
            .AddParameter("from", Base.AddHours(2))
            .AddParameter("to", Base.AddHours(5))
            .Timings(out QueryTimings timings)
            .ToList();

        Assert.Equal(new[] { "coins/2", "coins/3", "coins/4" }, results.Select(x => x.Id).OrderBy(x => x).ToArray());

        var onCreatedAt = new List<QueryInspectionNode>();
        Collect((QueryInspectionNode)timings.QueryPlan, onCreatedAt);
        var clause = Assert.Single(onCreatedAt);
        Assert.Equal("Inclusive", clause.Parameters["LowOption"]);
        Assert.Equal("Exclusive", clause.Parameters["HighOption"]);
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax | RavenTestCategory.Lucene)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void PairTakenApartUnderOrKeepsItsAnd(Options options)
    {
        using var store = SeedItems(options,
            new Item { Id = "items/a", Tag = "t", Kind = "k", Values = new long[] { 2, 7 } },
            new Item { Id = "items/b", Tag = "t", Kind = "z", Values = new long[] { 8, 9 } },
            new Item { Id = "items/c", Tag = "t", Kind = "k", Values = new long[] { 1, 2 } },
            new Item { Id = "items/z", Tag = "z", Kind = "k", Values = new long[] { 8, 9 } },
            new Item { Id = "items/x1", Tag = "x", Kind = "x", Values = new long[] { 1, 2, 7 } },
            new Item { Id = "items/x2", Tag = "x", Kind = "x", Values = new long[] { 8, 9 } });

        // written apart on a multi-valued field: two comparisons, both must hold
        Assert.Equal(new[] { "items/a", "items/x1", "items/z" },
            Query(store, "from index 'Items/ByTag' where ((Values >= 3 and Values >= 1) and Values < 5) or Tag = 'z'"));
        Assert.Equal(new[] { "items/a", "items/x1", "items/z" },
            Query(store, "from index 'Items/ByTag' where ((Values >= $a and Values >= $c) and Values < $b) or Tag = 'z'", ("a", 3L), ("b", 5L), ("c", 1L)));

        // a guard that is off removes the pair
        const string guarded = "from index 'Items/ByTag' where Tag = 't' and (Kind = 'z' or when($on != null, Kind = 'k' and Values >= $lo and Values < $hi))";
        Assert.Equal(new[] { "items/b" }, Query(store, guarded, ("on", null), ("lo", 3L), ("hi", 5L)));
        Assert.Equal(new[] { "items/a", "items/b" }, Query(store, guarded, ("on", 1L), ("lo", 3L), ("hi", 5L)));
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void BoundsOfTwoPairsStayWithTheirPairWhenTheExecutionOrderChanges(Options options)
    {
        var tagged = new HashSet<int> { 0, 10, 15, 19, 20, 30, 150 };
        using var store = SeedItems(options, Enumerable.Range(0, 200)
            .Select(i => new Item { Id = $"items/{i}", Tag = tagged.Contains(i) ? "t" : "x", A = i, B = i })
            .ToArray());

        // the narrower pair runs first, so the pairs swap places between executions of one cached plan; the forced entry scan checks both
        const string rql = "from index 'Items/ByTag' where Tag = 't' and (A > $a1 and A <= $a2) and (B >= $b1 and B < $b2)";
        Assert.Equal(new[] { "items/15", "items/19", "items/20" }, Query(store, rql, ("a1", 10L), ("a2", 20L), ("b1", 0L), ("b2", 150L), ("rvn_corax_entry_scan", 1L)));
        Assert.Equal(new[] { "items/10", "items/15", "items/19" }, Query(store, rql, ("a1", 0L), ("a2", 150L), ("b1", 10L), ("b2", 20L), ("rvn_corax_entry_scan", 1L)));
        Assert.Equal(new[] { "items/15", "items/19", "items/20" }, Query(store, rql, ("a1", 10L), ("a2", 20L), ("b1", 0L), ("b2", 150L), ("rvn_corax_entry_scan", 1L)));
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void OpenEndsOfAPairKeepTheOtherBound(Options options)
    {
        using var store = SeedItems(options);

        const string rql = "from index 'Items/ByTag' where Tag = 't' and (Price > $lo and Price < $hi)";
        Assert.Equal(new[] { "items/15", "items/15.5" }, Query(store, rql, ("lo", 12.0), ("hi", null)));
        Assert.Equal(new[] { "items/10", "items/10.5" }, Query(store, rql, ("lo", null), ("hi", 12.0)));
        Assert.Equal(new[] { "items/10", "items/10.5", "items/12", "items/15", "items/15.5" }, Query(store, rql, ("lo", null), ("hi", null)));
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void ExclusiveAndOpenBoundsHoldOnAnEntryScan(Options options)
    {
        var tagged = new (double Price, string Kind)[] { (10, "a"), (10.5, "b"), (12, "c"), (15, "d"), (15.5, "e") }
            .Select(x => new Item { Id = $"items/{x.Price.ToString(System.Globalization.CultureInfo.InvariantCulture)}", Tag = "t", Price = x.Price, Kind = x.Kind });
        var others = Enumerable.Range(0, 40).Select(i => new Item { Id = $"others/{i}", Tag = "x", Price = 10 + i * 0.125, Kind = $"c{i}" });
        using var store = SeedItems(options, tagged.Append(new Item { Id = "items/none", Tag = "t" }).Concat(others).ToArray());

        // each pair matches more entries than Tag, so gate 1 checks it on every entry of Tag; -1 keeps the bitmap
        const string prices = "from index 'Items/ByTag' where Tag = 't' and (Price > $lo and Price < $hi)";
        foreach (var gate in new[] { -1L, 1L })
        {
            Assert.Equal(new[] { "items/12", "items/15" }, Query(store, prices, ("lo", 10.5), ("hi", 15.5), ("rvn_corax_entry_scan", gate)));
            Assert.Equal(new[] { "items/15", "items/15.5", "items/none" }, Query(store, prices, ("lo", 12.0), ("hi", null), ("rvn_corax_entry_scan", gate)));
            Assert.Equal(new[] { "items/10", "items/10.5" }, Query(store, prices, ("lo", null), ("hi", 12.0), ("rvn_corax_entry_scan", gate)));
            Assert.Equal(new[] { "items/12" },
                Query(store, "from index 'Items/ByTag' where Tag = 't' and (Kind > $lo and Kind < $hi)", ("lo", "b"), ("hi", "d"), ("rvn_corax_entry_scan", gate)));
        }
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void DatePairWithOneBoundThatIsNotADate(Options options)
    {
        using var store = SeedCoins(options);

        var from = Base.AddHours(2).ToString("o");
        Assert.Equal(Enumerable.Range(2, 8).Select(i => $"coins/{i}").ToArray(),
            Query(store, "from index 'Coins/ByCustomer' where CreatedAt >= $from and CreatedAt < $to", ("from", from), ("to", "zzz")));
        Assert.Equal(Enumerable.Range(2, 8).Select(i => $"coins/{i}").ToArray(),
            Query(store, "from index 'Coins/ByCustomer' where CreatedAt between $from and $to", ("from", from), ("to", "zzz")));
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax | RavenTestCategory.Lucene)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void PairWithANullStringBoundMatchesNoNullValue(Options options)
    {
        // what DocumentQuery sends for WhereGreaterThanOrEqual("Price", 10).AndAlso().WhereLessThan("Price", null)
        using var store = SeedItems(options, new[] { 5, 10, 10.5, 11, (double?)null }
            .Select(p => new Item { Id = $"items/{p?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "null"}", Tag = "p", Price = p })
            .ToArray());

        Assert.Equal(new[] { "items/10", "items/10.5", "items/11" },
            Query(store, "from index 'Items/ByTag' where Tag = 'p' and Price >= $lo and Price < $hi", ("lo", 10L), ("hi", "NULL")));
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax | RavenTestCategory.Lucene)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void MoreLikeThisTakesItsBaseDocumentsFromTheClauseAsWritten(Options options)
    {
        using var store = GetDocumentStore(options);
        new Items_ByBody().Execute(store);
        using (var session = store.OpenSession())
        {
            session.Store(new Item { Id = "items/a", Tag = "v", Values = new long[] { 8, 9 }, Body = "alpha beta" });
            session.Store(new Item { Id = "items/b", Tag = "v", Values = new long[] { 1, 2 }, Body = "gamma delta" });
            session.Store(new Item { Id = "items/c", Tag = "v", Values = new long[] { 2, 7 }, Body = "epsilon zeta" });
            session.Store(new Item { Id = "items/x1", Tag = "x", Values = new long[] { 9 }, Body = "alpha beta extra" });
            session.Store(new Item { Id = "items/x2", Tag = "x", Values = new long[] { 9 }, Body = "gamma delta extra" });
            session.Store(new Item { Id = "items/x3", Tag = "x", Values = new long[] { 9 }, Body = "epsilon zeta extra" });
            // gives each value term a second entry: a range scan misses a term held by one entry
            session.Store(new Item { Id = "items/y", Tag = "y", Values = new long[] { 1, 7, 8 }, Body = "omega" });
            session.SaveChanges();
        }

        Indexes.WaitForIndexing(store);

        const string mlt = "{ \"Fields\": [\"Body\"], \"MinimumTermFrequency\": 1, \"MinimumDocumentFrequency\": 1 }";
        // the base document is not the first entry of the index
        Assert.Equal(new[] { "items/x2" }, Query(store, $"from index 'Items/ByBody' where moreLikeThis(id() = 'items/b', '{mlt}')"));
        // as written, each bound may hold for a different element: only items/c (2, 7) holds both, items/a and items/b one each
        Assert.Equal(new[] { "items/x3" }, Query(store, $"from index 'Items/ByBody' where moreLikeThis(Tag = 'v' and (Values >= 3 and Values < 5), '{mlt}')"));
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void QueryKeepsItsParametersWhenTheIndexStartsToBoost(Options options)
    {
        using var store = GetDocumentStore(options);
        new Prices_ByTag().Execute(store);
        using (var session = store.OpenSession())
        {
            session.Store(new Item { Id = "items/15", Tag = "x", Price = 15 });
            session.Store(new Item { Id = "items/35", Tag = "y", Price = 35 });
            session.SaveChanges();
        }

        Indexes.WaitForIndexing(store);

        const string cached = "from index 'Prices/ByTag' where Price >= 10 and Tag = 'x' and Price <= 20";
        Assert.Equal(new[] { "items/15" }, Query(store, cached));

        // the boosting index plans the bounds as written, and a query of the same shape is planned first
        new BoostedPrices_ByTag().Execute(store);
        Assert.True(WaitForValue(() => store.Maintenance.Send(new GetIndexOperation("Prices/ByTag")).Maps.Single().Contains("Boost"), true));
        Indexes.WaitForIndexing(store);
        Assert.Equal(new[] { "items/35" }, Query(store, "from index 'Prices/ByTag' where Price >= 30 and Tag = 'y' and Price <= 40"));
        Assert.Equal(new[] { "items/15" }, Query(store, cached));
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData("CompoundSortedScan", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("BitmapPipeline", SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void LongAndDoubleBoundsOnACompoundField(Options options, string strategy)
    {
        using var store = SeedCoins(options);

        // customers/0 holds the even amounts: compared as doubles, 6 is below 6.5
        var pair = Ran(store, "from index 'Coins/ByCustomer' where CustomerId = 'customers/0' and (Amount > $lo and Amount < $hi) order by Amount",
            ("lo", 2L), ("hi", 6.5), ("rvn_corax_strategy", strategy));
        Assert.Equal(new[] { "coins/4", "coins/6" }, pair.Ids);
        Assert.Equal(strategy, pair.Strategy);
    }

    private static void Collect(QueryInspectionNode node, List<QueryInspectionNode> onCreatedAt)
    {
        if (node == null)
            return;

        if (node.Parameters != null && node.Parameters.TryGetValue("FieldName", out var field) && field == nameof(Coin.CreatedAt))
            onCreatedAt.Add(node);

        foreach (var child in node.Children ?? new List<QueryInspectionNode>())
            Collect(child, onCreatedAt);
    }

    private static string[] Query(IDocumentStore store, string rql, params (string Name, object Value)[] parameters)
    {
        using var session = store.OpenSession();
        var query = session.Advanced.RawQuery<IdOnly>(rql);
        foreach (var (name, value) in parameters)
            query = query.AddParameter(name, value);
        return query.ToList().Select(x => x.Id).OrderBy(x => x, StringComparer.Ordinal).ToArray();
    }

    // the ids in the order the query returned them and the strategy that ran
    private static (string[] Ids, string Strategy) Ran(IDocumentStore store, string rql, params (string Name, object Value)[] parameters)
    {
        using var session = store.OpenSession();
        var query = session.Advanced.RawQuery<IdOnly>(rql + " include timings()").Timings(out QueryTimings timings);
        foreach (var (name, value) in parameters)
            query = query.AddParameter(name, value);
        var ids = query.ToList().Select(x => x.Id).ToArray();
        return (ids, Find((QueryInspectionNode)timings.QueryPlan)?.Parameters["OptimizationHint"]);

        static QueryInspectionNode Find(QueryInspectionNode node) =>
            node.Operation == "CompiledQuery" ? node : node.Children?.Select(Find).FirstOrDefault(c => c != null);
    }

    private IDocumentStore SeedItems(Options options, params Item[] items)
    {
        if (items.Length == 0)
        {
            items = new[] { 10, 10.5, 12, 15, 15.5 }
                .Select(p => new Item { Id = $"items/{p.ToString(System.Globalization.CultureInfo.InvariantCulture)}", Tag = "t", Price = p })
                .ToArray();
        }

        var store = GetDocumentStore(options);
        new Items_ByTag().Execute(store);
        using (var session = store.OpenSession())
        {
            foreach (var item in items)
                session.Store(item);
            session.SaveChanges();
        }

        Indexes.WaitForIndexing(store);
        return store;
    }

    private IDocumentStore SeedCoins(Options options)
    {
        var store = GetDocumentStore(options);
        new Coins_ByCustomer().Execute(store);
        using (var session = store.OpenSession())
        {
            for (var i = 0; i < 10; i++)
                session.Store(new Coin { Id = $"coins/{i}", CustomerId = $"customers/{i % 2}", CreatedAt = Base.AddHours(i), Amount = i });
            session.SaveChanges();
        }

        Indexes.WaitForIndexing(store);
        return store;
    }

    private class IdOnly
    {
        public string Id { get; set; }
    }

    private class Item
    {
        public string Id { get; set; }
        public string Tag { get; set; }
        public string Kind { get; set; }
        public double? Price { get; set; }
        public long[] Values { get; set; }
        public long A { get; set; }
        public long B { get; set; }
        public string Body { get; set; }
    }

    private class Coin
    {
        public string Id { get; set; }
        public string CustomerId { get; set; }
        public DateTime CreatedAt { get; set; }
        public long Amount { get; set; }
    }

    private class Items_ByTag : AbstractIndexCreationTask<Item>
    {
        public Items_ByTag()
        {
            Map = items => from i in items select new { i.Tag, i.Kind, i.Price, i.Values, i.A, i.B };
        }
    }

    private class Items_ByBody : AbstractIndexCreationTask<Item>
    {
        public Items_ByBody()
        {
            Map = items => from i in items select new { i.Tag, i.Values, i.Body };
            Index(x => x.Body, FieldIndexing.Search);
            Store(x => x.Body, FieldStorage.Yes);
            TermVector(x => x.Body, FieldTermVector.Yes);
        }
    }

    private class Prices_ByTag : AbstractIndexCreationTask<Item>
    {
        public override string IndexName => "Prices/ByTag";

        public Prices_ByTag()
        {
            Map = items => from i in items select new { i.Tag, i.Price };
        }
    }

    private class BoostedPrices_ByTag : AbstractIndexCreationTask<Item>
    {
        public override string IndexName => "Prices/ByTag";

        public BoostedPrices_ByTag()
        {
            Map = items => from i in items select new { i.Tag, i.Price }.Boost(2);
        }
    }

    private class Coins_ByCustomer : AbstractIndexCreationTask<Coin>
    {
        public Coins_ByCustomer()
        {
            Map = coins => from c in coins select new { c.CustomerId, c.CreatedAt, c.Amount };
            CompoundField(c => c.CustomerId, c => c.CreatedAt);
            CompoundField(c => c.CustomerId, c => c.Amount);
        }
    }
}
