using System;
using System.Linq;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Indexes.Analysis;
using Raven.Client.Documents.Operations.Analyzers;
using Raven.Client.Documents.Operations.Indexes;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_22989(ITestOutputHelper output) : RavenTestBase(output)
{
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("berlin", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("ber*", "berlin, bern", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*lin", "berlin, dublin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*erl*", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchWithWildcardsWorksOnAutoIndex(Options options, string term, string expected)
    {
        using var store = GetDocumentStore(options);
        StoreBerlinBernDublin(store);

        var found = Search(store, "from Cities where search(Name, $term)", term);

        Assert.Equal(expected, found);
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("berlin", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("ber*", "berlin, bern", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*lin", "berlin, dublin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*erl*", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchWithWildcardsWorksOnFieldWithDefaultIndexing(Options options, string term, string expected)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = "Cities",
            Maps = { "from city in docs.Cities select new { city.Name }" }
        }));
        StoreBerlinBernDublin(store);

        var found = Search(store, "from index 'Cities' where search(Name, $term)", term);

        Assert.Equal(expected, found);
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("berlin", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("ber*", "berlin, bern", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*lin", "berlin, dublin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*erl*", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchWithWildcardsWorksOnExactField(Options options, string term, string expected)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = "Cities",
            Maps = { "from city in docs.Cities select new { city.Name }" },
            Fields = { { "Name", new IndexFieldOptions { Indexing = FieldIndexing.Exact } } }
        }));
        StoreBerlinBernDublin(store);

        var found = Search(store, "from index 'Cities' where search(Name, $term)", term);

        Assert.Equal(expected, found);
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("berlin", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("ber*", "berlin, bern", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*lin", "berlin, dublin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*erl*", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchWithWildcardsWorksOnFieldWithDefaultSearchAnalyzer(Options options, string term, string expected)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = "Cities",
            Maps = { "from city in docs.Cities select new { city.Name }" },
            Fields = { { "Name", new IndexFieldOptions { Indexing = FieldIndexing.Search } } }
        }));
        StoreBerlinBernDublin(store);

        var found = Search(store, "from index 'Cities' where search(Name, $term)", term);

        Assert.Equal(expected, found);
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("berlin", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("ber*", "berlin, bern", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*lin", "berlin, dublin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*erl*", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchWithWildcardsWorksOnFieldWithStandardAnalyzer(Options options, string term, string expected)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = "Cities",
            Maps = { "from city in docs.Cities select new { city.Name }" },
            Fields = { { "Name", new IndexFieldOptions { Indexing = FieldIndexing.Search, Analyzer = "StandardAnalyzer" } } }
        }));
        StoreBerlinBernDublin(store);

        var found = Search(store, "from index 'Cities' where search(Name, $term)", term);

        Assert.Equal(expected, found);
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("berlin", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("ber*", "berlin, bern", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*lin", "berlin, dublin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*erl*", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchWithWildcardsWorksOnFieldWithNGramAnalyzer(Options options, string term, string expected)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = "Cities",
            Maps = { "from city in docs.Cities select new { city.Name }" },
            Fields = { { "Name", new IndexFieldOptions { Indexing = FieldIndexing.Search, Analyzer = "NGramAnalyzer" } } }
        }));
        StoreBerlinBernDublin(store);

        var found = Search(store, "from index 'Cities' where search(Name, $term)", term);

        Assert.Equal(expected, found);
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("berlin", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("ber*", "berlin, bern", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*lin", "berlin, dublin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*erl*", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchWithWildcardsWorksOnFieldWithKeywordAnalyzer(Options options, string term, string expected)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = "Cities",
            Maps = { "from city in docs.Cities select new { city.Name }" },
            Fields = { { "Name", new IndexFieldOptions { Indexing = FieldIndexing.Search, Analyzer = "KeywordAnalyzer" } } }
        }));
        StoreBerlinBernDublin(store);

        var found = Search(store, "from index 'Cities' where search(Name, $term)", term);

        Assert.Equal(expected, found);
    }

    // Custom analyzer that keeps '*' in the search term.
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("berlin", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("ber*", "berlin, bern", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*lin", "berlin, dublin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*erl*", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchWithWildcardsWorksWhenCustomAnalyzerKeepsAsterisk(Options options, string term, string expected)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = "Cities",
            Maps = { "from city in docs.Cities select new { city.Name }" },
            Fields = { { "Name", new IndexFieldOptions { Indexing = FieldIndexing.Search, Analyzer = "WhitespaceAnalyzer" } } }
        }));
        StoreBerlinBernDublin(store);

        var found = Search(store, "from index 'Cities' where search(Name, $term)", term);

        Assert.Equal(expected, found);
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("berlin", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchWithoutWildcardWorksOnFieldWithSimpleAnalyzer(Options options, string term, string expected)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = "Cities",
            Maps = { "from city in docs.Cities select new { city.Name }" },
            Fields = { { "Name", new IndexFieldOptions { Indexing = FieldIndexing.Search, Analyzer = "SimpleAnalyzer" } } }
        }));
        StoreBerlinBernDublin(store);

        var found = Search(store, "from index 'Cities' where search(Name, $term)", term);

        Assert.Equal(expected, found);
    }

    // Custom analyzer that removes '*' from the search term, so a wildcard term finds nothing.
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("ber*", "berlin, bern", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*lin", "berlin, dublin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*erl*", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchWithWildcardsFindsNothingWhenSimpleAnalyzerRemovesAsterisk(Options options, string term, string notExpected)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = "Cities",
            Maps = { "from city in docs.Cities select new { city.Name }" },
            Fields = { { "Name", new IndexFieldOptions { Indexing = FieldIndexing.Search, Analyzer = "SimpleAnalyzer" } } }
        }));
        StoreBerlinBernDublin(store);

        var found = Search(store, "from index 'Cities' where search(Name, $term)", term);

        Assert.NotEqual(notExpected, found);
        Assert.Empty(found);
    }

    // SimpleAnalyzer removes '*' and splits the term on '-', so the query is the phrase "noord holland".
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("noord-holland", "noord-holland", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("noord-holland*", "noord-holland", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*noord-holland", "noord-holland", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*noord-holland*", "noord-holland", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchWithWildcardsIsPhraseSearchWhenSimpleAnalyzerRemovesAsteriskAndSplitsTheTerm(Options options, string term, string expected)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = "Cities",
            Maps = { "from city in docs.Cities select new { city.Name }" },
            Fields = { { "Name", new IndexFieldOptions { Indexing = FieldIndexing.Search, Analyzer = "SimpleAnalyzer" } } }
        }));

        using (var session = store.OpenSession())
        {
            session.Store(new City { Name = "noord-holland" });
            session.Store(new City { Name = "noord-brabant" });
            session.SaveChanges();
        }

        var found = Search(store, "from index 'Cities' where search(Name, $term)", term);

        Assert.Equal(expected, found);
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("berlin", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchWithoutWildcardWorksOnFieldWithSubclassOfStandardAnalyzer(Options options, string term, string expected)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new PutAnalyzersOperation(new AnalyzerDefinition
        {
            Name = "StandardAnalyzerSubclass",
            Code = StandardAnalyzerSubclassCode
        }));
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = "Cities",
            Maps = { "from city in docs.Cities select new { city.Name }" },
            Fields = { { "Name", new IndexFieldOptions { Indexing = FieldIndexing.Search, Analyzer = "StandardAnalyzerSubclass" } } }
        }));
        StoreBerlinBernDublin(store);

        var found = Search(store, "from index 'Cities' where search(Name, $term)", term);

        Assert.Equal(expected, found);
    }

    // Custom analyzer that removes '*' from the search term, so a wildcard term finds nothing.
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("ber*", "berlin, bern", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*lin", "berlin, dublin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*erl*", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchWithWildcardsFindsNothingWhenSubclassOfStandardAnalyzerRemovesAsterisk(Options options, string term, string notExpected)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new PutAnalyzersOperation(new AnalyzerDefinition
        {
            Name = "StandardAnalyzerSubclass",
            Code = StandardAnalyzerSubclassCode
        }));
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = "Cities",
            Maps = { "from city in docs.Cities select new { city.Name }" },
            Fields = { { "Name", new IndexFieldOptions { Indexing = FieldIndexing.Search, Analyzer = "StandardAnalyzerSubclass" } } }
        }));
        StoreBerlinBernDublin(store);

        var found = Search(store, "from index 'Cities' where search(Name, $term)", term);

        Assert.NotEqual(notExpected, found);
        Assert.Empty(found);
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("berlin", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("ber*", "berlin, bern", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*lin", "berlin, dublin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*erl*", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchWithWildcardsWorksOnDynamicField(Options options, string term, string expected)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = "Cities",
            Maps = { "from city in docs.Cities select new { _ = CreateField(\"Name\", city.Name, new CreateFieldOptions { Indexing = FieldIndexing.Search }) }" }
        }));
        StoreBerlinBernDublin(store);

        var found = Search(store, "from index 'Cities' where search(Name, $term)", term);

        Assert.Equal(expected, found);
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("berlin", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("ber*", "berlin, bern", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*lin", "berlin, dublin", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*erl*", "berlin", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchWithWildcardsWorksOnDynamicFieldWhenSearchAnalyzerIsUsedForDynamicFields(Options options, string term, string expected)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
        {
            Name = "Cities",
            Maps = { "from city in docs.Cities select new { _ = CreateField(\"Name\", city.Name, new CreateFieldOptions { Indexing = FieldIndexing.Search }) }" },
            Configuration = { { "Indexing.Querying.UseSearchAnalyzerForDynamicFieldsIfNotSetExplicitlyInSearchQuery", "true" } }
        }));
        StoreBerlinBernDublin(store);

        var found = Search(store, "from index 'Cities' where search(Name, $term)", term);

        Assert.Equal(expected, found);
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene | RavenTestCategory.Corax)]
    [RavenData("noord-holland", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("Noord-Holland", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("holland", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("holland noord", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("the", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("noord*", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("NOORD*", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("noord-hol*", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("the*", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*land", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*ord-holland", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*olla*", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*ord-hol*", SearchEngineMode = RavenSearchEngineMode.All)]
    [RavenData("*the*", SearchEngineMode = RavenSearchEngineMode.All)]
    public void SearchOnDynamicFieldReturnsTheSameResultsAsOnStaticSearchFieldWhenSearchAnalyzerIsUsedForDynamicFields(Options options, string term)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new PutIndexesOperation(
            new IndexDefinition
            {
                Name = "StaticField",
                Maps = { "from city in docs.Cities select new { city.Name }" },
                Fields = { { "Name", new IndexFieldOptions { Indexing = FieldIndexing.Search } } }
            },
            new IndexDefinition
            {
                Name = "DynamicField",
                Maps = { "from city in docs.Cities select new { _ = CreateField(\"Name\", city.Name, new CreateFieldOptions { Indexing = FieldIndexing.Search }) }" },
                Configuration = { { "Indexing.Querying.UseSearchAnalyzerForDynamicFieldsIfNotSetExplicitlyInSearchQuery", "true" } }
            }));

        using (var session = store.OpenSession())
        {
            session.Store(new City { Name = "noord-holland" });
            session.Store(new City { Name = "noord-brabant" });
            session.Store(new City { Name = "theodore" });
            session.SaveChanges();
        }

        var onStaticField = Search(store, "from index 'StaticField' where search(Name, $term)", term);
        var onDynamicField = Search(store, "from index 'DynamicField' where search(Name, $term)", term);

        Assert.Equal(onStaticField, onDynamicField);
    }

    private static void StoreBerlinBernDublin(IDocumentStore store)
    {
        using var session = store.OpenSession();
        session.Store(new City { Name = "berlin" });
        session.Store(new City { Name = "bern" });
        session.Store(new City { Name = "dublin" });
        session.SaveChanges();
    }

    private static string Search(IDocumentStore store, string rql, string term)
    {
        using var session = store.OpenSession();
        var names = session.Advanced.RawQuery<City>(rql)
            .AddParameter("term", term)
            .WaitForNonStaleResults()
            .ToList()
            .Select(x => x.Name)
            .OrderBy(x => x, StringComparer.Ordinal);

        return string.Join(", ", names);
    }

    private class City
    {
        public string Name { get; set; }
    }

    private const string StandardAnalyzerSubclassCode = @"
using System.IO;
using Lucene.Net.Analysis;
using Lucene.Net.Analysis.Standard;
namespace CustomAnalyzers
{
    public class StandardAnalyzerSubclass : StandardAnalyzer
    {
        public StandardAnalyzerSubclass() : base(Lucene.Net.Util.Version.LUCENE_30)
        {
        }

        public override TokenStream TokenStream(string fieldName, TextReader reader)
        {
            return base.TokenStream(fieldName, reader);
        }
    }
}";
}
