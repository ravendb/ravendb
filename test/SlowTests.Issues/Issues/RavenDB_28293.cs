using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.Documents.Queries.Timings;
using Raven.Client.Json;
using Raven.Server.Documents.Indexes;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_28293 : RavenTestBase
{
    public RavenDB_28293(ITestOutputHelper output) : base(output)
    {
    }

    private const string IndexName = "Items/ByAll";

    private static readonly Func<Dictionary<string, object>, bool> All = _ => true;
    private static readonly Func<Dictionary<string, object>, bool> InG1 = d => (string)d["G"] == "g1";

    private static readonly (string Where, Func<Dictionary<string, object>, bool> Filter, Key[] Keys)[] Shapes =
    [
        ("", All, [new("Tags")]),
        ("", All, [new("Tags", Asc: false)]),
        ("", All, [new("Tags", NullsFirst: false)]),
        ("", All, [new("Tags", Asc: false, NullsFirst: true)]),
        ("where G = 'g1'", InG1, [new("Tags")]),
        ("where G = 'g1'", InG1, [new("Tags", Asc: false)]),
        ("where Tags > 'w15'", d => Values(d, "Tags").Any(v => v is string s && string.CompareOrdinal(s, "w15") > 0), [new("Tags")]),
        ("where Tags > 'w15'", d => Values(d, "Tags").Any(v => v is string s && string.CompareOrdinal(s, "w15") > 0), [new("Tags", Asc: false)]),
        ("", All, [new("Tags"), new("S")]),
        ("where G = 'g1'", InG1, [new("Tags", Asc: false), new("S")]),
        ("", All, [new("G"), new("Tags", Asc: false)]),
        ("", All, [new("G"), new("Tags")]),
        ("", All, [new("G"), new("Tags", NullsFirst: false)]),
        ("", All, [new("G"), new("Tags", Asc: false, NullsFirst: true)]),
        ("", All, [new("G"), new("L", Kind: Kind.Long, NullsFirst: false)]),
        ("", All, [new("L", Kind: Kind.Long)]),
        ("", All, [new("L", Asc: false, Kind: Kind.Long, NullsFirst: true)]),
        ("where L > 0", d => Values(d, "L").Any(v => v is long l && l > 0), [new("L", Kind: Kind.Long)]),
        ("", All, [new("D", Kind: Kind.Double)]),
        ("", All, [new("D", Asc: false, Kind: Kind.Double)]),
        ("", All, [new("E", Asc: false, Kind: Kind.Double)]),
        ("", All, [new("U")]),
        ("", All, [new("U", Asc: false)]),
        ("", All, [new("U", Asc: false, NullsFirst: true)])
    ];

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void EveryStrategyAndEveryPageFollowTheSortKey(Options options)
    {
        using var store = GetDocumentStore(options);
        var docs = RandomItems();
        Store(store, docs);
        AssertShapes(store, docs, Shapes, pageSize: 7, forced: true);

        // drop a value, replace a value, drop the nulls
        using (var commands = store.Commands())
        {
            for (int i = 0; i < docs.Count; i++)
            {
                foreach (var field in new[] { "Tags", "L" })
                {
                    var values = ((object[])docs[i][field]).ToList();
                    int first = values.FindIndex(v => v != null);
                    if (i % 3 == 0 && values.Count(v => v != null) > 1)
                        values.RemoveAt(first);
                    else if (i % 3 == 1)
                        values[first] = field == "L" ? 100L + i : (object)$"x{i:00}";
                    else
                        values.RemoveAll(v => v == null);
                    docs[i][field] = values.ToArray();
                }
                commands.Put($"items/{i:00000}", null, docs[i], new Dictionary<string, object> { ["@collection"] = "Items" });
            }
        }
        Indexes.WaitForIndexing(store);
        AssertShapes(store, docs, Shapes, pageSize: 7, forced: true);
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying | RavenTestCategory.Sharding)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax, DatabaseMode = RavenDatabaseMode.Sharded)]
    public void ShardedPagesFollowTheSortKey(Options options)
    {
        using var store = GetDocumentStore(options);
        var docs = RandomItems();
        Store(store, docs);

        // every document has its own smallest and largest U, so the merge of the shards has no ties to break
        AssertShapes(store, docs, Shapes.Where(s => s.Keys[0].Field == "U").ToArray(), pageSize: 7, forced: false);
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying | RavenTestCategory.Sharding)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax, DatabaseMode = RavenDatabaseMode.Sharded)]
    public void ShardedMergeTellsNegativeZeroFromNull(Options options)
    {
        using var store = GetDocumentStore(options);
        // the bits of -0.0 are long.MinValue, a value the merge key reader also uses for a missing key
        var docs = Enumerable.Range(0, 30).Select(i => new Dictionary<string, object>
        {
            ["D"] = i switch { 0 => new object[] { -0.0, 3.5 }, 1 => new object[] { null }, _ => new object[] { i + 0.5 } }
        }).ToList();
        Store(store, docs);

        AssertShapes(store, docs, [("", All, [new("D", Kind: Kind.Double, NullsFirst: false)])], pageSize: 7, forced: false);
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void TheWalkKeepsEachDocumentAtItsFirstValueAcrossReadBatches(Options options)
    {
        using var store = GetDocumentStore(options);

        // 8,200 documents share "common", so its posting list spans two 8192-id reads of the walk, and a read holds a p and a q of the same document;
        // 16,400 documents in all also take two chunks of the descending key read
        var docs = Enumerable.Range(0, 8200).Select(i => new object[] { $"u{i:00000}", "common" })
            .Concat(Enumerable.Range(0, 8200).Select(i => new object[] { $"q{i:00000}", $"p{i:00000}" }))
            .Select(tags => new Dictionary<string, object> { ["Tags"] = tags })
            .ToList();
        Store(store, docs);

        AssertShapes(store, docs, [("", All, [new("Tags")]), ("", All, [new("Tags", Asc: false)])], pageSize: 5000, forced: true);
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void ThousandsOfNullsLeadAMultiValuedField(Options options)
    {
        using var store = GetDocumentStore(options);

        // the null list holds thousands of ids in a leaf, ahead of the documents that hold a null and a value
        var docs = Enumerable.Range(0, 3020)
            .Select(i => new Dictionary<string, object> { ["Tags"] = i < 3000 ? new object[] { null } : i < 3010 ? new object[] { null, $"b{i}" } : new object[] { $"c{i}", "a" } })
            .ToList();
        Store(store, docs);

        AssertShapes(store, docs, [("", All, [new("Tags")]), ("", All, [new("Tags", Asc: false)])], pageSize: 1000, forced: true);
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task AnIndexBuiltBeforeTheCanonicalRowsSortsAMultiValuedFieldInMemory(Options options)
    {
        using var store = GetDocumentStore(options);
        Store(store, RandomItems());

        const string rql = $"from index '{IndexName}' order by Tags";
        var streaming = new Dictionary<string, object> { ["rvn_corax_strategy"] = "BitmapPipeline", ["rvn_corax_sort"] = "IndexOrderStreaming" };
        Assert.Equal("IndexOrderStreaming", Run(store, rql, streaming).SortStrategy);

        // an index is created at the current version only, so mark this one as built by 7.2
        var definition = (await GetDatabase(store.Database)).IndexStore.GetIndex(IndexName).Definition;
        typeof(IndexDefinitionBaseServerSide<IndexField>).GetField("_indexVersion", BindingFlags.NonPublic | BindingFlags.Instance)!
            .SetValue(definition, IndexDefinitionBaseServerSide.IndexVersion.SpatialSortByNearestPoint_72);

        Assert.Equal("InMemorySort", Run(store, rql, streaming).SortStrategy);
        Assert.NotEqual("FieldSortedScan", Run(store, rql).Hint);
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void ACachedPlanStopsStartingTheWalkAtTheBoundOnceTheSortFieldTurnsMultiValued(Options options)
    {
        using var store = GetDocumentStore(options);
        PutIndexWithManyMultiValuedFields(store);

        const string rql = $"from index '{IndexName}' where Tags >= 'm' order by Tags";
        var streaming = new Dictionary<string, object> { ["rvn_corax_strategy"] = "BitmapPipeline", ["rvn_corax_sort"] = "IndexOrderStreaming" };
        PutWithPair(store, 0, "n");
        PutWithPair(store, 1, "m");
        Assert.Equal(["items/00001", "items/00000"], Run(store, rql, streaming).Ids);

        PutWithPair(store, 0, "a", "n");
        Assert.Equal(["items/00000", "items/00001"], Run(store, rql, streaming).Ids);
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void ACachedPlanStopsDroppingTheEqualitySortKeyOnceTheSortFieldTurnsMultiValued(Options options)
    {
        using var store = GetDocumentStore(options);
        PutIndexWithManyMultiValuedFields(store);

        // while Tags is single-valued, the equality makes it the same for every match, so the sort runs by S alone
        const string rql = $"from index '{IndexName}' where Tags = 'x' order by Tags, S";
        PutWithPair(store, 0, "x");
        PutWithPair(store, 1, "x");
        var first = Run(store, rql);
        Assert.Equal(["items/00000", "items/00001"], first.Ids);
        Assert.NotNull(first.SortStrategy); // a SortingMatch: one sort key left

        PutWithPair(store, 1, "a", "x");
        Assert.Equal(["items/00001", "items/00000"], Run(store, rql).Ids);
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void ABatchThatWritesNoMaxRowStillRemovesAnOldOne(Options options)
    {
        using var store = GetDocumentStore(options);
        // a max row left behind would put the first document ahead of the second
        var docs = new List<Dictionary<string, object>>
        {
            new() { ["Tags"] = new object[] { "a", "c" } }, new() { ["Tags"] = new object[] { "b" } }, new() { ["Tags"] = new object[] { "c" } }
        };
        Store(store, docs);

        docs[0]["Tags"] = new object[] { "a" };
        using (var commands = store.Commands())
            commands.Put("items/00000", null, docs[0], new Dictionary<string, object> { ["@collection"] = "Items" });
        Indexes.WaitForIndexing(store);

        AssertShapes(store, docs, [("", All, [new("Tags", Asc: false)])], pageSize: 1, forced: true);
    }

    // with over 512 multi-valued fields the plan cache is not told that one more field turned multi-valued
    private static void PutIndexWithManyMultiValuedFields(IDocumentStore store)
    {
        var pairs = string.Join(", ", Enumerable.Range(0, 600).Select(i => $"F{i} = d.Pair"));
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition { Name = IndexName, Maps = { $"from d in docs.Items select new {{ d.Tags, d.S, {pairs} }}" } }));
    }

    private void PutWithPair(IDocumentStore store, int i, params string[] tags)
    {
        using (var commands = store.Commands())
            commands.Put($"items/{i:00000}", null, new Dictionary<string, object> { ["Tags"] = tags, ["S"] = $"s{i}", ["Pair"] = new[] { "x", "y" } },
                new Dictionary<string, object> { ["@collection"] = "Items" });
        Indexes.WaitForIndexing(store);
    }

    private void Store(IDocumentStore store, List<Dictionary<string, object>> docs)
    {
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = IndexName, Maps = { "from d in docs.Items select new { d.Tags, d.U, d.L, d.D, d.E, d.G, d.S }" }
        }));
        using (var bulk = store.BulkInsert())
        {
            for (int i = 0; i < docs.Count; i++)
                bulk.Store(docs[i], $"items/{i:00000}", new MetadataAsDictionary { ["@collection"] = "Items" });
        }
        Indexes.WaitForIndexing(store);
    }

    private static List<Dictionary<string, object>> RandomItems()
    {
        var random = new Random(28293);
        var items = Enumerable.Range(0, 60).Select(i => new Dictionary<string, object>
        {
            ["Tags"] = WithNull(random, Enumerable.Range(0, random.Next(1, 6)).Select(_ => (object)$"w{random.Next(30):00}")),
            ["U"] = new object[] { $"w{random.Next(30):00}", $"z{99 - i:00}", $"a{i:00}", $"w{random.Next(30):00}" },
            ["L"] = WithNull(random, Enumerable.Range(0, random.Next(1, 5)).Select(_ => (object)(long)random.Next(-50, 51))),
            ["D"] = WithNull(random, Enumerable.Range(0, random.Next(1, 5)).Select(_ => (object)(random.Next(-40, 41) * 0.5))),
            // few max rows, so a descending read takes the min rows first
            ["E"] = i % 5 == 0 ? new object[] { i * 0.5 + 1, -i * 0.25 - 1 } : new object[] { i % 7 * 1.5 },
            ["G"] = $"g{i % 3}",
            ["S"] = $"s{i:00}"
        }).ToList();
        items[0]["L"] = new object[] { "abc", 7L, 3L }; // a text value is not a value of a numeric sort
        items[5]["U"] = ((object[])items[5]["U"]).Prepend(null).ToArray(); // the only null of U, so the sharded merge still has no ties
        return items;

        static object[] WithNull(Random random, IEnumerable<object> values)
        {
            var list = values.ToList();
            if (random.Next(5) == 0)
                list.Insert(random.Next(list.Count + 1), null);
            return list.ToArray();
        }
    }

    private static void AssertShapes(IDocumentStore store, List<Dictionary<string, object>> docs,
        (string Where, Func<Dictionary<string, object>, bool> Filter, Key[] Keys)[] shapes, int pageSize, bool forced)
    {
        foreach (var (where, filter, keys) in shapes)
        {
            var rql = $"from index '{IndexName}' {where} order by {string.Join(", ", keys.Select(k => k.ToString()))}";
            var expected = Expected(docs, filter, keys);

            AssertSame(expected, Run(store, rql).Ids, rql);
            AssertSame(expected, Pages(store, rql, pageSize, expected.Length), $"{rql} in pages of {pageSize}");
            if (forced == false)
                continue;

            foreach (var sort in new[] { "IndexOrderStreaming", "InMemorySort" })
                AssertSame(expected, Run(store, rql, new() { ["rvn_corax_strategy"] = "BitmapPipeline", ["rvn_corax_sort"] = sort }).Ids, $"{rql} [{sort}]");

            // a walk started at the bound of a range on the sort field meets a multi-valued document at a value in range, so it is never chosen
            if (where.Contains(keys[0].Field) == false)
                AssertSame(expected, Run(store, rql, new() { ["rvn_corax_strategy"] = "FieldSortedScan" }).Ids, $"{rql} [FieldSortedScan]");
        }
    }

    private static void AssertSame(string[] expected, string[] actual, string what) =>
        Assert.Equal($"{what}: {string.Join(", ", expected)}", $"{what}: {string.Join(", ", actual)}");

    // the last page takes all that is left
    private static string[] Pages(IDocumentStore store, string rql, int pageSize, int total)
    {
        var ids = new List<string>();
        for (int skip = 0; skip < total; skip += pageSize)
        {
            using var session = store.OpenSession();
            var query = session.Advanced.RawQuery<Item>(rql).NoCaching().Skip(skip);
            if (skip + pageSize < total)
                query = query.Take(pageSize);
            ids.AddRange(query.ToList().Select(x => x.Id));
        }
        return ids.ToArray();
    }

    private static (string[] Ids, string Hint, string SortStrategy) Run(IDocumentStore store, string rql, Dictionary<string, object> parameters = null)
    {
        using var session = store.OpenSession();
        var query = session.Advanced.RawQuery<Item>($"{rql} include timings()").NoCaching().Timings(out QueryTimings timings);
        foreach (var (name, value) in parameters ?? new Dictionary<string, object>())
            query = query.AddParameter(name, value);

        var ids = query.ToList().Select(x => x.Id).ToArray();
        var plan = timings.QueryPlan as QueryInspectionNode;
        string hint = null, sortStrategy = null;
        Find(plan, "CompiledQuery")?.Parameters?.TryGetValue("OptimizationHint", out hint);
        Find(plan, "SortingMatch")?.Parameters?.TryGetValue("Strategy", out sortStrategy);
        return (ids, hint, sortStrategy);
    }

    private static QueryInspectionNode Find(QueryInspectionNode node, string operation)
    {
        if (node == null || node.Operation == operation)
            return node;
        return node.Children?.Select(c => Find(c, operation)).FirstOrDefault(x => x != null);
    }

    // the order every strategy must produce, computed from the documents
    private static string[] Expected(List<Dictionary<string, object>> docs, Func<Dictionary<string, object>, bool> filter, Key[] keys)
    {
        return docs.Select((doc, seq) => (Keys: keys.Select(k => k.Of(doc)).ToArray(), Seq: seq))
            .Where(x => filter(docs[x.Seq]))
            .OrderBy(x => x, Comparer<(object[] Keys, int Seq)>.Create((x, y) =>
            {
                for (int i = 0; i < keys.Length; i++)
                {
                    int c = (x.Keys[i], y.Keys[i]) switch
                    {
                        (null, null) => 0,
                        (null, _) => keys[i].NullsLead ? -1 : 1,
                        (_, null) => keys[i].NullsLead ? 1 : -1,
                        var (a, b) => keys[i].Asc ? Order.Compare(a, b) : Order.Compare(b, a)
                    };
                    if (c != 0)
                        return c;
                }
                return x.Seq.CompareTo(y.Seq); // ties by entry id, which is the order the documents were first stored in
            }))
            .Select(x => $"items/{x.Seq:00000}")
            .ToArray();
    }

    private static readonly Comparer<object> Order = Comparer<object>.Create((x, y) => x is string s ? string.CompareOrdinal(s, (string)y) : ((IComparable)x).CompareTo(y));

    private static object[] Values(Dictionary<string, object> doc, string field) => doc.GetValueOrDefault(field) as object[] ?? [doc.GetValueOrDefault(field)];

    private enum Kind
    {
        String,
        Long,
        Double
    }

    private record Key(string Field, bool Asc = true, Kind Kind = Kind.String, bool? NullsFirst = null)
    {
        // the index default puts nulls at the small end
        public bool NullsLead => NullsFirst ?? Asc;

        // the smallest value ascending, the largest descending, null without a value or with a null that leads
        public object Of(Dictionary<string, object> doc)
        {
            var values = Values(doc, Field);
            var real = values.Select(v => Kind switch
            {
                Kind.String => v as string,
                Kind.Long => v is long l ? (object)l : null,
                _ => v switch { long l => (double)l, double d => (object)d, _ => null }
            }).Where(v => v != null).ToList();

            if (real.Count == 0 || (values.Contains(null) && NullsLead))
                return null;
            return Asc ? real.Min(Order) : real.Max(Order);
        }

        public override string ToString() =>
            Field + Kind switch { Kind.Long => " as long", Kind.Double => " as double", _ => "" } + (Asc ? "" : " desc") +
            NullsFirst switch { true => " nulls first", false => " nulls last", _ => "" };
    }

    private class Item
    {
        public string Id { get; set; }
    }
}
