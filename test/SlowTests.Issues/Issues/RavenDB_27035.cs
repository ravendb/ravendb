using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using FastTests;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Queries.Timings;
using Raven.Client.Json;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_27035 : RavenTestBase
{
    public RavenDB_27035(ITestOutputHelper output) : base(output)
    {
    }

    private class Movie
    {
        public string Id { get; set; }

        public object Title { get; set; }

        public int Year { get; set; }
    }

    private class Movies_ByTitle : AbstractIndexCreationTask<Movie>
    {
        public Movies_ByTitle()
        {
            Map = movies => from m in movies
                            select new
                            {
                                m.Title
                            };
        }
    }

    // the second field keeps a document without Title in the index, so Title lands in the non-existing posting list
    private class Movies_ByTitleAndYear : AbstractIndexCreationTask<Movie>
    {
        public Movies_ByTitleAndYear()
        {
            Map = movies => from m in movies
                            select new
                            {
                                m.Title,
                                m.Year
                            };
        }
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void OrderByShouldNotDropDocumentsWhenFieldHasTimeAndStringValues(Options options)
    {
        using (var store = GetDocumentStore(options))
        {
            using (var session = store.OpenSession())
            {
                session.Store(new Movie { Id = "movies/1", Title = "Alpha" });
                session.Store(new Movie { Id = "movies/2", Title = "Beta" });
                session.Store(new Movie { Id = "movies/3", Title = "Gamma" });
                session.Store(new Movie { Id = "movies/4", Title = "Zulu" });
                session.Store(new Movie { Id = "movies/5", Title = "01:02:03" }); // indexed as a TimeSpan, marks Title as a time field
                session.SaveChanges();
            }

            store.ExecuteIndex(new Movies_ByTitle());
            Indexes.WaitForIndexing(store);

            using (var session = store.OpenSession())
            {
                Assert.Equal(5, session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitle'").ToList().Count);
                Assert.Equal(5, session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitle' order by Title").ToList().Count);
                Assert.Equal(5, session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitle' order by Title desc").ToList().Count);
            }
        }
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void OrderByAsLongShouldNotDropDocumentsWhenFieldHasNumericAndStringValues(Options options)
    {
        using (var store = GetDocumentStore(options))
        {
            using (var session = store.OpenSession())
            {
                session.Store(new Movie { Id = "movies/1", Title = "Alpha" });
                session.Store(new Movie { Id = "movies/2", Title = "Beta" });
                session.Store(new Movie { Id = "movies/3", Title = "Gamma" });
                session.Store(new Movie { Id = "movies/4", Title = "Zulu" });
                session.Store(new Movie { Id = "movies/5", Title = 300L });
                session.SaveChanges();
            }

            store.ExecuteIndex(new Movies_ByTitle());
            Indexes.WaitForIndexing(store);

            using (var session = store.OpenSession())
            {
                Assert.Equal(5, session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitle' order by Title as long").ToList().Count);
                Assert.Equal(5, session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitle' order by Title as double").ToList().Count);
            }
        }
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(DatabaseMode = RavenDatabaseMode.Single, SearchEngineMode = RavenSearchEngineMode.Corax, ForceCoraxStrategies = false)]
    public void DirectScanIsStillUsedWhenTheSortFieldIsHomogeneous(Options options)
    {
        using (var store = GetDocumentStore(options))
        {
            using (var session = store.OpenSession())
            {
                for (var i = 0; i < 10; i++)
                    session.Store(new Movie { Id = $"movies/{i}", Title = (long)i });

                session.SaveChanges();
            }

            store.ExecuteIndex(new Movies_ByTitle());
            Indexes.WaitForIndexing(store);

            using (var session = store.OpenSession())
            {
                QueryTimings timings = null;

                var results = session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitle' order by Title as long include timings()")
                    .Timings(out timings)
                    .ToList();

                Assert.Equal(10, results.Count);

                var plan = Assert.IsType<QueryInspectionNode>(timings.QueryPlan);

                // the numeric tree covers every entry, so the scan drives the query and the sort is elided
                Assert.True(PlanContains(plan, "DirectScan"), PlanOperations(plan));
                Assert.False(PlanContains(plan, "SortingMatch"), PlanOperations(plan));
            }
        }
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(DatabaseMode = RavenDatabaseMode.Single, SearchEngineMode = RavenSearchEngineMode.Corax, ForceCoraxStrategies = false)]
    public void DirectScanIsStillUsedWhenTheSortFieldIsAllStrings(Options options)
    {
        using (var store = GetDocumentStore(options))
        {
            using (var session = store.OpenSession())
            {
                for (var i = 0; i < 10; i++)
                    session.Store(new Movie { Id = $"movies/{i}", Title = $"movie-{i}" });

                session.SaveChanges();
            }

            store.ExecuteIndex(new Movies_ByTitle());
            Indexes.WaitForIndexing(store);

            using (var session = store.OpenSession())
            {
                QueryTimings timings = null;

                var results = session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitle' order by Title include timings()")
                    .Timings(out timings)
                    .ToList();

                Assert.Equal(10, results.Count);

                var plan = Assert.IsType<QueryInspectionNode>(timings.QueryPlan);

                Assert.True(PlanContains(plan, "DirectScan"), PlanOperations(plan));
                Assert.False(PlanContains(plan, "SortingMatch"), PlanOperations(plan));
            }
        }
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(DatabaseMode = RavenDatabaseMode.Single, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void OneValueOfAnotherTypeIsEnoughToDisqualifyTheScan(Options options)
    {
        using (var store = GetDocumentStore(options))
        {
            SetupNullAndMissingValues(store, extraStringTitle: true);

            using (var session = store.OpenSession())
            {
                QueryTimings timings = null;

                var results = session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitleAndYear' order by Title as long include timings()")
                    .Timings(out timings)
                    .ToList();

                Assert.Equal(5, results.Count);

                var plan = Assert.IsType<QueryInspectionNode>(timings.QueryPlan);

                Assert.True(PlanContains(plan, "SortingMatch"), PlanOperations(plan));
            }
        }
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(DatabaseMode = RavenDatabaseMode.Single, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void NullAndMissingValuesAloneDoNotChangeTheResultSet(Options options)
    {
        using (var store = GetDocumentStore(options))
        {
            SetupNullAndMissingValues(store, extraStringTitle: false);

            using (var session = store.OpenSession())
            {
                var results = session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitleAndYear' order by Title as long").ToList();

                Assert.Equal(4, results.Count);
            }
        }
    }

    private void SetupNullAndMissingValues(IDocumentStore store, bool extraStringTitle)
    {
        using (var session = store.OpenSession())
        {
            session.Store(new Movie { Id = "movies/1", Title = 10L, Year = 2001 });
            session.Store(new Movie { Id = "movies/2", Title = 20L, Year = 2002 });
            session.Store(new Movie { Id = "movies/3", Title = null, Year = 2003 });

            if (extraStringTitle)
                session.Store(new Movie { Id = "movies/5", Title = "Alpha", Year = 2005 });

            session.SaveChanges();
        }

        // no Title field at all - it lands in the field's non-existing posting list
        using (var bulk = store.BulkInsert())
            bulk.Store(new { Year = 2004 }, "movies/4", new MetadataAsDictionary { [Constants.Documents.Metadata.Collection] = "Movies" });

        store.ExecuteIndex(new Movies_ByTitleAndYear());
        Indexes.WaitForIndexing(store);
    }

    // after the fix a mixed-type field falls back to SortingMatch, so a page has to come out of the sort, not the scan
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void PagingANumericOrderByOnAMixedTypeFieldReturnsTheCorrectPage(Options options)
    {
        using (var store = GetDocumentStore(options))
        {
            using (var session = store.OpenSession())
            {
                session.Store(new Movie { Id = "movies/10", Title = 10L });
                session.Store(new Movie { Id = "movies/20", Title = 20L });
                session.Store(new Movie { Id = "movies/30", Title = 30L });
                session.Store(new Movie { Id = "movies/40", Title = 40L });
                session.Store(new Movie { Id = "movies/str", Title = "Alpha" });
                session.SaveChanges();
            }

            store.ExecuteIndex(new Movies_ByTitle());
            Indexes.WaitForIndexing(store);

            using (var session = store.OpenSession())
            {
                var page = session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitle' order by Title as long desc limit 2")
                    .ToList();

                Assert.Equal(new[] { "movies/40", "movies/30" }, page.Select(x => x.Id).ToArray());
            }
        }
    }

    // terms sharing 160 bytes are equal in the bytes the textual sort key keeps, so a page must not be picked by them
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void PagingATextualOrderByOnCollidingTermsReturnsTheCorrectPage(Options options)
    {
        var prefix = new string('a', 160);

        using (var store = GetDocumentStore(options))
        {
            using (var session = store.OpenSession())
            {
                for (var i = 1; i <= 4; i++)
                    session.Store(new Movie { Id = $"movies/{i}", Title = prefix + i.ToString("0000") });

                session.Store(new Movie { Id = "movies/time", Title = "01:02:03" });
                session.SaveChanges();
            }

            store.ExecuteIndex(new Movies_ByTitle());
            Indexes.WaitForIndexing(store);

            using (var session = store.OpenSession())
            {
                var page = session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitle' order by Title as string desc limit 2")
                    .ToList();

                Assert.Equal(new[] { "movies/4", "movies/3" }, page.Select(x => x.Id).ToArray());
            }
        }
    }

    // A list holding both a null and a number puts the same entry in the longs tree and in the null posting list. Summing
    // the two counted it twice, and the surplus hid the string-valued entry the scan then dropped.
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(DatabaseMode = RavenDatabaseMode.Single, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void OrderByAsLongShouldNotDropDocumentsWhenAListHoldsNullAndANumber(Options options)
    {
        using (var store = GetDocumentStore(options))
        {
            using (var session = store.OpenSession())
            {
                session.Store(new Movie { Id = "movies/1", Title = new object[] { null, 10L } });
                session.Store(new Movie { Id = "movies/2", Title = "Alpha" });
                session.SaveChanges();
            }

            store.ExecuteIndex(new Movies_ByTitle());
            Indexes.WaitForIndexing(store);

            using (var session = store.OpenSession())
            {
                var results = session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitle' order by Title as long include timings()")
                    .Timings(out var timings)
                    .ToList();

                var plan = Assert.IsType<QueryInspectionNode>(timings.QueryPlan);
                Assert.True(results.Count == 2, $"got {results.Count}: {PlanOperations(plan)}");
            }
        }
    }

    // An entry without the field has a row in the field's entries -> terms tree as well as in the non-existing posting
    // list, so adding both counted it twice and the surplus hid the entry whose empty list produced no term at all.
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(DatabaseMode = RavenDatabaseMode.Single, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void OrderByShouldNotDropAnEntryThatProducedNoTerm(Options options)
    {
        using (var store = GetDocumentStore(options))
        {
            using (var session = store.OpenSession())
            {
                session.Store(new Movie { Id = "movies/1", Title = "Alpha", Year = 2001 });
                session.Store(new Movie { Id = "movies/2", Title = new object[] { }, Year = 2002 });
                session.SaveChanges();
            }

            using (var bulk = store.BulkInsert())
                bulk.Store(new { Year = 2003 }, "movies/3", new MetadataAsDictionary { [Constants.Documents.Metadata.Collection] = "Movies" });

            store.ExecuteIndex(new Movies_ByTitleAndYear());
            Indexes.WaitForIndexing(store);

            using (var session = store.OpenSession())
            {
                var results = session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitleAndYear' order by Title include timings()")
                    .Timings(out var timings)
                    .ToList();

                var plan = Assert.IsType<QueryInspectionNode>(timings.QueryPlan);
                Assert.True(results.Count == 3, $"got {results.Count}: {PlanOperations(plan)}");
            }
        }
    }

    // Without a Title-less entry the non-existing check doesn't turn the scan off. The null entry already has a row in the
    // entries -> terms tree, so adding the null posting list again counted it twice and hid the empty list's entry.
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(DatabaseMode = RavenDatabaseMode.Single, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void OrderByShouldNotDropAnEntryThatProducedNoTermWhenEveryEntryHasTheField(Options options)
    {
        using (var store = GetDocumentStore(options))
        {
            using (var session = store.OpenSession())
            {
                session.Store(new Movie { Id = "movies/1", Title = "Alpha" });
                session.Store(new Movie { Id = "movies/2", Title = new object[] { } });
                session.Store(new Movie { Id = "movies/3", Title = null });
                session.SaveChanges();
            }

            store.ExecuteIndex(new Movies_ByTitle());
            Indexes.WaitForIndexing(store);

            using (var session = store.OpenSession())
            {
                var results = session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitle' order by Title include timings()")
                    .Timings(out var timings)
                    .ToList();

                var plan = Assert.IsType<QueryInspectionNode>(timings.QueryPlan);
                Assert.True(results.Count == 3, $"got {results.Count}: {PlanOperations(plan)}");
            }
        }
    }

    // The strategy is picked once and cached with the plan, so a value of another type indexed after the first query
    // must still turn the scan off for the next one.
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(DatabaseMode = RavenDatabaseMode.Single, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void OrderByAsLongKeepsAnEntryOfAnotherTypeIndexedAfterThePlanWasCached(Options options)
    {
        using (var store = GetDocumentStore(options))
        {
            using (var session = store.OpenSession())
            {
                for (var i = 1; i <= 3; i++)
                    session.Store(new Movie { Id = $"movies/{i}", Title = (long)i });

                session.SaveChanges();
            }

            store.ExecuteIndex(new Movies_ByTitle());
            Indexes.WaitForIndexing(store);

            using (var session = store.OpenSession())
                Assert.Equal(3, session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitle' order by Title as long").ToList().Count);

            using (var session = store.OpenSession())
            {
                session.Store(new Movie { Id = "movies/str", Title = "Alpha" });
                session.SaveChanges();
            }

            Indexes.WaitForIndexing(store);

            using (var session = store.OpenSession())
            {
                var results = session.Advanced.RawQuery<Movie>("from index 'Movies/ByTitle' order by Title as long include timings()")
                    .Timings(out var timings)
                    .ToList();

                var plan = Assert.IsType<QueryInspectionNode>(timings.QueryPlan);
                Assert.True(results.Count == 4, $"got {results.Count}: {PlanOperations(plan)}");
            }
        }
    }

    private class Show
    {
        public string Id { get; set; }

        public object Title { get; set; }

        public object Extra { get; set; }

        public string Lang { get; set; }
    }

    // Title is declared, so the order by carries a real field id, and CreateField writes a second term into it
    private class Shows_ByTitle : AbstractIndexCreationTask<Show>
    {
        public Shows_ByTitle()
        {
            Map = shows => from s in shows
                           select new
                           {
                               s.Title,
                               _ = CreateField("Title", s.Extra)
                           };
        }
    }

    // shows/1 sits in the null posting list and in the longs tree at once, so the counts the gate sums are not
    // disjoint and reach NumberOfEntries even though shows/2 has no long term at all (reported by Maciej Aszyk).
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(DatabaseMode = RavenDatabaseMode.Single, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void OrderByAsLongKeepsAnEntryWhenAStaticNullAndADynamicNumberShareTheField(Options options) => AssertKeepsBothShows<Shows_ByTitle>(options);

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(DatabaseMode = RavenDatabaseMode.Single, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void OrderByAsLongKeepsAnEntryWhenAJavaScriptIndexSharesTheField(Options options) => AssertKeepsBothShows<Shows_ByTitle_JavaScript>(options);

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(DatabaseMode = RavenDatabaseMode.Single, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void OrderByAsLongKeepsAnEntryWhenABoostedJavaScriptIndexSharesTheField(Options options) => AssertKeepsBothShows<Shows_ByTitle_BoostedJavaScript>(options);

    private void AssertKeepsBothShows<TIndex>(Options options) where TIndex : IAbstractIndexCreationTask, new()
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Show { Id = "shows/1", Title = null, Extra = 10L });
            session.Store(new Show { Id = "shows/2", Title = "Alpha", Extra = "Beta" });
            session.SaveChanges();
        }

        var index = new TIndex();
        store.ExecuteIndex(index);
        Indexes.WaitForIndexing(store);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced.RawQuery<Show>($"from index '{index.IndexName}' order by Title as long").ToList();

            Assert.Equal(2, results.Count);
        }
    }

    private class Shows_ByTitle_JavaScript : AbstractJavaScriptIndexCreationTask
    {
        public Shows_ByTitle_JavaScript()
        {
            Maps = new HashSet<string>
            {
                @"map('Shows', function (s) {
                    return { Title: s.Title, _: [ createField('Title', s.Extra, { indexing: 'Default', storage: false, termVector: null }) ] };
                })"
            };
        }
    }

    private class Shows_ByTitle_BoostedJavaScript : AbstractJavaScriptIndexCreationTask
    {
        public Shows_ByTitle_BoostedJavaScript()
        {
            Maps = new HashSet<string>
            {
                @"map('Shows', function (s) {
                    return boost({ Title: s.Title, _: [ createField('Title', s.Extra, { indexing: 'Default', storage: false, termVector: null }) ] }, 2);
                })"
            };
        }
    }

    private class Item
    {
        public string Id { get; set; }

        public string[] Tags { get; set; }
    }

    private class Items_ByTag : AbstractIndexCreationTask<Item>
    {
        public Items_ByTag()
        {
            Map = items => from i in items
                           select new
                           {
                               _ = i.Tags.Select(t => CreateField("Tag", t))
                           };
        }
    }

    // the WHERE-clause streaming optimization drops the sort and streams the tree, which orders a multi-termed
    // document by whichever term it meets first. The oracle is the same query with the optimization refused.
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void WhereStreamingKeepsTheOrderWhenCreateFieldWritesSeveralTerms(Options options)
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Item { Id = "items/1", Tags = new[] { "a", "z" } });
            session.Store(new Item { Id = "items/2", Tags = new[] { "m" } });
            session.SaveChanges();
        }

        store.ExecuteIndex(new Items_ByTag());
        Indexes.WaitForIndexing(store);

        Assert.Equal(
            Ids(store, "from index 'Items/ByTag' where exists(Tag) or exists(Tag) order by Tag desc"),
            Ids(store, "from index 'Items/ByTag' where exists(Tag) order by Tag desc"));
    }

    private static string[] Ids(IDocumentStore store, string rql)
    {
        using var session = store.OpenSession();
        return session.Advanced.RawQuery<Item>(rql).ToList().Select(x => x.Id).ToArray();
    }

    // exists() doesn't drive a scan here, a range on the sort field does. The scan walks the field's tree, so it orders a
    // document by the first of its terms it meets, while the bitmap pipeline sorts it by its smallest one.
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(DatabaseMode = RavenDatabaseMode.Single, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void WhereOnTheSortFieldKeepsTheOrderWhenCreateFieldWritesSeveralTerms(Options options)
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Item { Id = "items/1", Tags = new[] { "a", "z" } });
            session.Store(new Item { Id = "items/2", Tags = new[] { "m" } });
            session.Store(new Show { Id = "shows/1", Title = 1L, Extra = 9L });
            session.Store(new Show { Id = "shows/2", Title = 5L, Extra = 5L });
            session.SaveChanges();
        }

        store.ExecuteIndex(new Items_ByTag());
        store.ExecuteIndex(new Shows_ByTitle());
        Indexes.WaitForIndexing(store);

        foreach (var rql in new[]
                 {
                     "from index 'Items/ByTag' where Tag >= 'a' order by Tag desc",
                     "from index 'Items/ByTag' where Tag > 'a' order by Tag",
                     "from index 'Shows/ByTitle' where Title >= 0 order by Title as long desc"
                 })
        {
            var expected = BitmapPipelineIds(store, rql);
            var actual = Ids(store, rql);
            Assert.True(expected.SequenceEqual(actual), $"{rql}: expected [{string.Join(", ", expected)}], got [{string.Join(", ", actual)}]");
        }
    }

    private class Shows_ByLangAndTitle : AbstractIndexCreationTask<Show>
    {
        public Shows_ByLangAndTitle()
        {
            Map = shows => from s in shows
                           select new
                           {
                               s.Lang,
                               s.Title,
                               _ = CreateField("Title", s.Extra)
                           };

            CompoundField("Lang", "Title");
        }
    }

    // the compound key is built from the declared values only, so a range on its second field misses a document
    // whose matching term came from CreateField
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(DatabaseMode = RavenDatabaseMode.Single, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CompoundScanKeepsADocumentWhoseRangeTermCameFromCreateField(Options options)
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Show { Id = "shows/1", Lang = "en", Title = 1L, Extra = 9L });
            session.Store(new Show { Id = "shows/2", Lang = "en", Title = 5L, Extra = 5L });
            session.SaveChanges();
        }

        store.ExecuteIndex(new Shows_ByLangAndTitle());
        Indexes.WaitForIndexing(store);

        foreach (var rql in new[]
                 {
                     "from index 'Shows/ByLangAndTitle' where Lang = 'en' and Title >= 3 order by Title as long",
                     "from index 'Shows/ByLangAndTitle' where Lang = 'en' and Title between 3 and 10 order by Title as long desc"
                 })
        {
            var expected = BitmapPipelineIds(store, rql);
            var actual = Ids(store, rql);
            Assert.True(expected.SequenceEqual(actual), $"{rql}: expected [{string.Join(", ", expected)}], got [{string.Join(", ", actual)}]");
        }
    }

    private class Movies_ByTitleWithDynamicField : AbstractIndexCreationTask<Movie>
    {
        public Movies_ByTitleWithDynamicField()
        {
            Map = movies => from m in movies
                            select new
                            {
                                m.Title,
                                _ = CreateField("Dyn", m.Year)
                            };
        }
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(DatabaseMode = RavenDatabaseMode.Single, SearchEngineMode = RavenSearchEngineMode.Corax, ForceCoraxStrategies = false)]
    public void AnIndexWithDynamicFieldsThatRecordsTheMarkerPerEntryKeepsTheOrderByOptimizations(Options options)
    {
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            for (var i = 0; i < 10; i++)
                session.Store(new Movie { Id = $"movies/{i}", Title = (long)(9 - i), Year = 2000 + i });

            session.SaveChanges();
        }

        store.ExecuteIndex(new Movies_ByTitleWithDynamicField());
        Indexes.WaitForIndexing(store);

        const string rql = "from index 'Movies/ByTitleWithDynamicField' order by Title as long";

        using var session2 = store.OpenSession();
        var scanned = session2.Advanced.RawQuery<Movie>(rql + " include timings()")
            .Timings(out var timings)
            .ToList();

        var plan = Assert.IsType<QueryInspectionNode>(timings.QueryPlan);
        Assert.True(PlanContains(plan, "DirectScan"), PlanOperations(plan));
        Assert.False(PlanContains(plan, "SortingMatch"), PlanOperations(plan));
        Assert.Equal(BitmapPipelineIds(store, rql), scanned.Select(x => x.Id).ToArray());
    }

    // the snapshot holds an index built by 7.2.6, before the marker was recorded per entry
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void AnIndexWrittenBeforeThePerEntryMarkerStillSortsItsDynamicFields(Options options)
    {
        var backupPath = NewDataPath(forceCreateDir: true);
        using (var file = File.Create(Path.Combine(backupPath, "RavenDB_27565.ravendb-snapshot")))
        using (var stream = typeof(RavenDB_27035).Assembly.GetManifestResourceStream("SlowTests.Data.RavenDB_27565.RavenDB_27565.ravendb-snapshot"))
        {
            Assert.NotNull(stream);
            stream.CopyTo(file);
        }

        var databaseName = GetDatabaseName();
        using var store = GetDocumentStore(options);
        using (Backup.RestoreDatabase(store, new RestoreBackupConfiguration { BackupLocation = backupPath, DatabaseName = databaseName }))
        {
            const string rql = "from index 'Items/ByCategoryAndTag' order by Tag desc";

            using var session = store.OpenSession(databaseName);
            var results = session.Advanced.RawQuery<Item>(rql + " include timings()")
                .Timings(out var timings)
                .ToList();

            var plan = Assert.IsType<QueryInspectionNode>(timings.QueryPlan);
            Assert.False(PlanContains(plan, "DirectScan"), PlanOperations(plan));

            using var bitmapSession = store.OpenSession(databaseName);
            var expected = bitmapSession.Advanced.RawQuery<Item>(rql).AddParameter("rvn_corax_strategy", "BitmapPipeline").ToList().Select(x => x.Id).ToArray();
            Assert.Equal(expected, results.Select(x => x.Id).ToArray());
        }
    }

    private static string[] BitmapPipelineIds(IDocumentStore store, string rql)
    {
        using var session = store.OpenSession();
        return session.Advanced.RawQuery<Item>(rql).AddParameter("rvn_corax_strategy", "BitmapPipeline").ToList().Select(x => x.Id).ToArray();
    }

    private static bool PlanContains(QueryInspectionNode node, string operation)
    {
        if (node.Operation != null && node.Operation.Contains(operation, StringComparison.OrdinalIgnoreCase))
            return true;

        if (node.Children == null)
            return false;

        foreach (var child in node.Children)
        {
            if (PlanContains(child, operation))
                return true;
        }

        return false;
    }

    private static string PlanOperations(QueryInspectionNode node)
    {
        var operations = new List<string>();
        Collect(node, operations);
        return string.Join(" -> ", operations);

        static void Collect(QueryInspectionNode current, List<string> into)
        {
            into.Add(current.Operation);

            if (current.Children == null)
                return;

            foreach (var child in current.Children)
                Collect(child, into);
        }
    }
}
