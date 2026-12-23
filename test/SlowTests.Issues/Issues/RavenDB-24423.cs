using System;
using System.Linq;
using System.Text;
using Corax.Pipeline;
using Corax.Pipeline.Parsing;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Session;
using Sparrow;
using Sparrow.Server;
using Sparrow.Threading;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_24423(ITestOutputHelper output) : RavenTestBase(output)
{
    protected record Dto(string Title, int? IntValue = null, string Id = null);

    [RavenTheory(RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void CanSortBengaliAlphabetByOrderByAlphaNumeric(Options options)
    {
        using var store = GetDocumentStore(options);
        using (var session = store.OpenSession())
        {
            session.Store(new Dto("বাংলাবর্ণমালাবালিপি"));
            session.Store(new Dto("বাংলাবর্ণমালা1"));
            session.SaveChanges();

            var result = session.Advanced.DocumentQuery<Dto>()
                .WaitForNonStaleResults()
                .OrderBy(x => x.Title, OrderingType.AlphaNumeric)
                .ToList();
            Assert.NotNull(result);
        }
    }


    [RavenTheory(RavenTestCategory.Corax)]
    [InlineData("𐀀")]
    [InlineData("𐀁")]
    public void Utf8_4BytesCanBeParsed(string str)
    {
        var bytes = Encoding.UTF8.GetBytes(str);
        Assert.Equal(4, bytes.Length);
        Token[] tokens = new Token[16];
        byte[] dest = new byte[64];
        using var bsc = new ByteStringContext(SharedMultipleUseFlag.None);
        using var defaultAnalyzer = global::Corax.Analyzers.Analyzer.CreateLowercaseAnalyzer(bsc);
        var outputTokens = tokens.AsSpan();
        var outputBytes = dest.AsSpan();
        defaultAnalyzer.Execute(bytes.AsSpan(), ref outputBytes, ref outputTokens);
        Assert.Equal(4, outputBytes.Length);

        Assert.Equal(1, outputTokens.Length);
        Assert.Equal(4, (int)outputTokens[0].Length);
    }


    [RavenTheory(RavenTestCategory.Corax)]
    [InlineData(1, 0x007F)]
    [InlineData(0x0080, 0x07FF)]
    [InlineData(0x0800, 0xFFFF)]
    [InlineData(0x010000, 0x10FFFF)]
    public void CanParseAllRunes(int from, int toInclusive)
    {
        using var bsc = new ByteStringContext(SharedMultipleUseFlag.None);
        using var defaultAnalyzer = global::Corax.Analyzers.Analyzer.CreateLowercaseAnalyzer(bsc);
        Span<Token> tokens = stackalloc Token[16];
        Span<byte> buffer = stackalloc byte[16];
        for (int i = from; i <= toInclusive; ++i)
        {
            if (Rune.TryCreate(i, out var rune) == false)
                continue;

            var localTokens = tokens;
            var localBuffer = buffer;

            var str = rune.ToString();
            var sourceString = Encodings.Utf8.GetBytes(str);

            defaultAnalyzer.Execute(sourceString.AsSpan(), ref localBuffer, ref localTokens);

            var lowerRune = ScalarTransformers.ToLowerInvariantLikeLucene(rune);
            var lowerStr = lowerRune.ToString();
            var lowerBytes = Encodings.Utf8.GetBytes(lowerStr);
            Assert.Equal(lowerBytes.Length, (int)localTokens[0].Length);
            Assert.True(lowerBytes.AsSpan().SequenceEqual(localBuffer.Slice(0, lowerBytes.Length)));
        }
    }
    
    [RavenTheory(RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CoraxAndLuceneAlphanumericalSortIdenticalForCasedAstral(Options options)
    {
        // The Deseret block holds cased characters outside the BMP (capitals U+10400-U+10427, smalls U+10428-U+1044F).
        // Corax used to fold them with Rune.ToLowerInvariant while Lucene (lowercasing per UTF-16 code unit) left them
        // untouched, so the two engines produced different sort orders. They must now be identical.
        using var store = GetDocumentStore(options);

        using (var bulk = store.BulkInsert())
        {
            for (int i = 0x10400; i <= 0x1044F; i++)
                bulk.Store(new Dto(char.ConvertFromUtf32(i), IntValue: i));
        }

        new Index().Execute(store);
        new LuceneIndex().Execute(store);
        Indexes.WaitForIndexing(store);

        using var session = store.OpenSession();
        var corax = session.Query<Dto, Index>().OrderBy(x => x.Title, OrderingType.AlphaNumeric).ToList();
        var lucene = session.Query<Dto, LuceneIndex>().OrderBy(x => x.Title, OrderingType.AlphaNumeric).ToList();

        Assert.Equal(lucene.Select(x => x.Id), corax.Select(x => x.Id));
    }

    protected class LuceneIndex : Index
    {
        public override string IndexName => nameof(LuceneIndex);

        public LuceneIndex() : base()
        {
            SearchEngineType = Raven.Client.Documents.Indexes.SearchEngineType.Lucene;
        }
    }

    protected class Index : AbstractIndexCreationTask<Dto>
    {
        public Index()
        {
            Map = dtos => from dto in dtos select new { dto.Title };
        }
    }
}
