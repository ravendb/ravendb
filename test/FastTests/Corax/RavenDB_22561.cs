using System;
using System.Collections.Generic;
using System.Linq;
using FastTests.Voron.FixedSize;
using Raven.Client.Documents;
using Raven.Client.Documents.Session;
using Raven.Server.Documents.Queries.Sorting.AlphaNumeric;
using Sparrow;
using Sparrow.Server;
using Sparrow.Threading;
using Tests.Infrastructure;
using Voron.Util;
using Xunit;

namespace FastTests.Corax;

public class RavenDB_22561_LLT : NoDisposalNeeded
{
    private ContextBoundNativeList<float> _scorePlaceHolder = default;

    public RavenDB_22561_LLT(ITestOutputHelper output) : base(output)
    {
    }

    [RavenTheory(RavenTestCategory.Corax)]
    [InlineData(100, 2103911694)]
    [InlineData(1000, 1078327866)]
    [InlineData(10000, 52744038)]
    [InlineDataWithRandomSeed(100)]
    [InlineDataWithRandomSeed(1_000)]
    [InlineDataWithRandomSeed(10_000)]
    public void CanHeapSortDataLong(int size, int seed)
    {
        using var bsc = new ByteStringContext(SharedMultipleUseFlag.None);
        var random = new System.Random(seed);
        var table = Enumerable.Range(0, size).Select(x => (long)random.Next(-1_000_000, 1_000_000)).ToArray();
        var randomToDuplicate = random.Next(0, size - 10);
        for (int i = 1; i < randomToDuplicate + 10; ++i)
            table[i] = table[randomToDuplicate];

        random.Shuffle(table);

        for (int pageSize = (size / 10); pageSize <= size; pageSize += (size / 10))
        {
            var indexes = new int[pageSize].AsSpan();
            var terms = new long[pageSize].AsSpan();
            var sorter = global::Corax.Querying.Matches.SortingMatches.HeapSorterBuilder.BuildSingleNumericalSorter(indexes, terms, false, nullIsSmallest: true);

            for (var docPos = 0; docPos < size; ++docPos)
                sorter.Insert(docPos, table[docPos]);

            ContextBoundNativeList<long> result = new ContextBoundNativeList<long>(bsc);
            sorter.Fill(table, ref result, ref _scorePlaceHolder, Span<float>.Empty);
            Assert.Equal(table.OrderBy(x => x).Take(pageSize).ToArray().AsSpan(), result.ToSpan());
            result.Dispose();
        }
    }

    [RavenTheory(RavenTestCategory.Corax)]
    [InlineDataWithRandomSeed(100)]
    [InlineDataWithRandomSeed(1_000)]
    [InlineDataWithRandomSeed(10_000)]
    public void CanHeapSortDataLongCompound(int size, int seed)
    {
        using var bsc = new ByteStringContext(SharedMultipleUseFlag.None);
        var random = new System.Random(seed);
        var table = Enumerable.Range(0, size).Select(x => (long)random.Next(size / 10)).ToArray();
        var secondTable = Enumerable.Range(0, size).Select(x => (long)random.Next(-1_000_000, 1_000_000)).ToArray();
        var randomToDuplicate = random.Next(0, size - 10);
        for (int i = 1; i < randomToDuplicate + 10; ++i)
            table[i] = table[randomToDuplicate];

        random.Shuffle(table);

        Assert.NotEqual(table.ToHashSet().Count, size);

        for (int pageSize = (size / 10); pageSize <= size; pageSize += (size / 10))
        {
            var indexes = new int[pageSize].AsSpan();
            var terms = new long[pageSize].AsSpan();
            var sorter = global::Corax.Querying.Matches.SortingMatches.HeapSorterBuilder.BuildCompoundNumericalSorter(indexes, terms, false,
                new TestLongComparable(secondTable), nullIsSmallest: true);

            for (var docPos = 0; docPos < size; ++docPos)
                sorter.Insert(docPos, table[docPos]);

            ContextBoundNativeList<long> result = new ContextBoundNativeList<long>(bsc);
            sorter.Fill(table, ref result, ref _scorePlaceHolder, Span<float>.Empty);
            Assert.Equal(table.Zip(secondTable).OrderBy(x => x.First).ThenBy(x => x.Second).Take(pageSize).Select(x => x.First).ToArray().AsSpan(), result.ToSpan());
            result.Dispose();
        }
    }

    private class TestLongComparable(long[] table) : IComparer<int>
    {
        public int Compare(int x, int y)
        {
            return table[x].CompareTo(table[y]);
        }
    }

    [RavenTheory(RavenTestCategory.Corax)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public void CanHeapSortNullPagingString(bool nullFirst, bool descending)
    {
        string[] expectedOrder = (nullFirst, descending) switch
        {
            (true, false) => [null, null, "aaa", "bbb", "ccc"],
            (true, true) => ["ccc", "bbb", "aaa", null, null],
            (false, false) => ["aaa", "bbb", "ccc", null, null],
            (false, true) => [null, null, "ccc", "bbb", "aaa"],
        };

        string[] sourceData = [null, null, "aaa", "bbb", "ccc"];
        int totalSize = sourceData.Length;
        var positions = Enumerable.Range(0, totalSize).Select(x => (long)x).ToArray();
        using var bsc = new ByteStringContext(SharedMultipleUseFlag.None);

        for (int take = 1; take <= expectedOrder.Length; take++)
        {
            var indexes = new int[take].AsSpan();
            var terms = new ByteString[take].AsSpan();
            var sorter = global::Corax.Querying.Matches.SortingMatches.HeapSorterBuilder
                .BuildSingleAlphanumericalSorter(indexes, terms, bsc, descending, nullFirst);

            var nullIndexes = new ContextBoundNativeList<int>(bsc);
            for (int docPos = 0; docPos < totalSize; ++docPos)
            {
                if (sourceData[docPos] == null)
                    nullIndexes.Add(docPos);
                else
                    sorter.Insert(docPos, Encodings.Utf8.GetBytes(sourceData[docPos]));
            }

            ContextBoundNativeList<long> result = new(bsc);
            sorter.Fill(positions, ref result, ref _scorePlaceHolder, Span<float>.Empty, nullIndexes);

            var actual = result.ToSpan().ToArray().Select(pos => sourceData[(int)pos]).ToArray();
            Assert.Equal(expectedOrder.Take(take), actual);

            result.Dispose();
            nullIndexes.Dispose();
        }
    }

    // the 10_000 items cases run in SlowTests.Corax.RavenDB_22561_LLT
    [RavenTheory(RavenTestCategory.Corax)]
    [InlineDataWithRandomSeed(100)]
    [InlineDataWithRandomSeed(1_000)]
    [InlineData(100, 2103911694)]
    [InlineData(1000, 1078327866)]
    public void CanHeapSortDataString(int size, int seed) => AssertHeapSortDataString(size, seed);

    public static void AssertHeapSortDataString(int size, int seed)
    {
        ContextBoundNativeList<float> scorePlaceHolder = default;
        using var bsc = new ByteStringContext(SharedMultipleUseFlag.None);
        var random = new System.Random(seed);
        var sourceData = Enumerable.Range(0, size).Select(x => RandomString(random.Next(6, 16))).ToArray();
        var randomToDuplicate = random.Next(0, size - 10);
        for (int i = 1; i < randomToDuplicate + 10; ++i)
            sourceData[i] = sourceData[randomToDuplicate];

        var positions = Enumerable.Range(0, size).Select(x => (long)x).ToArray();

        for (int pageSize = (size / 10); pageSize <= size; pageSize += (size / 10))
        {
            var indexes = new int[pageSize].AsSpan();
            var terms = new ByteString[pageSize].AsSpan();
            var sorter = global::Corax.Querying.Matches.SortingMatches.HeapSorterBuilder.BuildSingleAlphanumericalSorter(indexes, terms, bsc, false, true);

            for (var docPos = 0; docPos < size; ++docPos)
                sorter.Insert(docPos, Encodings.Utf8.GetBytes(sourceData[docPos]));

            ContextBoundNativeList<long> result = new ContextBoundNativeList<long>(bsc);
            sorter.Fill(positions, ref result, ref scorePlaceHolder, Span<float>.Empty, default);

            var expectedOrder = sourceData.OrderBy(x => x, AlphaNumericFieldComparator.StringAlphanumComparer.Instance).Take(pageSize).ToArray();
            List<string> orderFromSorter = new();
            foreach (var pos in result)
                orderFromSorter.Add(sourceData[pos]);

            Assert.Equal(expectedOrder.AsSpan(), orderFromSorter.ToArray().AsSpan());
            result.Dispose();
        }


        random.Shuffle(sourceData);

        string RandomString(int length)
        {
            const string chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890 ";
            var str = new char[length];
            for (int i = 0; i < length; i++)
            {
                str[i] = chars[random.Next(chars.Length)];
            }

            return new string(str);
        }
    }
}

public class RavenDB_22561 : RavenTestBase
{
    public RavenDB_22561(ITestOutputHelper output) : base(output)
    {
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CompoundAlphanumeric(Options options)
    {
        using var store = GetDocumentStore(options);
        using var session = store.OpenSession();
        session.Advanced.MaxNumberOfRequestsPerSession = int.MaxValue;
        var list = new Dto[20];
        for (int i = 0; i < 10; ++i)
        {
            var doc2 = new Dto($"Maciej/{2 * i}", 2 * i + 1);
            var doc1 = new Dto($"Maciej/{2 * i}", 2 * i);
            list[2 * i] = doc1;
            list[2 * i + 1] = doc2;
        }

        var rand = new Random(123154);
        rand.Shuffle(list);

        // lets store them in random order
        foreach (var dto in list)
            session.Store(dto);

        session.SaveChanges();

        List<Dto> dtos = session.Query<Dto>()
            .Customize(x => x.WaitForNonStaleResults())
            .OrderBy(x => x.Name, OrderingType.AlphaNumeric)
            .ThenByDescending(x => x.Number, OrderingType.Long)
            .ToList();

        Assert.Equal(20, dtos.Count);
        for (int i = 0; i < 10; ++i)
        {
            Assert.Equal(dtos[i * 2].Name, $"Maciej/{2 * i}");
            Assert.Equal(dtos[i * 2 + 1].Name, $"Maciej/{2 * i}");
            Assert.Equal(dtos[i * 2].Number, 2 * i + 1);
            Assert.Equal(dtos[i * 2 + 1].Number, 2 * i);
        }

        dtos = session.Query<Dto>()
            .Customize(x => x.WaitForNonStaleResults())
            .OrderBy(x => x.Name, OrderingType.AlphaNumeric)
            .ThenBy(x => x.Number, OrderingType.Long)
            .ToList();

        Assert.Equal(20, dtos.Count);
        for (int i = 0; i < 10; ++i)
        {
            Assert.Equal(dtos[i * 2].Name, $"Maciej/{2 * i}");
            Assert.Equal(dtos[i * 2 + 1].Name, $"Maciej/{2 * i}");
            Assert.Equal(dtos[i * 2].Number, 2 * i);
            Assert.Equal(dtos[i * 2 + 1].Number, 2 * i + 1);
        }
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void CompoundAlphanumericAsSecond(Options options)
    {
        using var store = GetDocumentStore(options);
        using var session = store.OpenSession();
        session.Advanced.MaxNumberOfRequestsPerSession = int.MaxValue;
        var list = new Dto[20];
        for (int i = 0; i < 10; ++i)
        {
            var doc2 = new Dto($"Maciej/{2 * i + 1}", 2 * i);
            var doc1 = new Dto($"Maciej/{2 * i}", 2 * i);
            list[2 * i] = doc1;
            list[2 * i + 1] = doc2;
        }

        var rand = new Random(123154);
        rand.Shuffle(list);

        // lets store them in random order
        foreach (var dto in list)
            session.Store(dto);

        session.SaveChanges();

        List<Dto> dtos = session.Query<Dto>()
            .Customize(x => x.WaitForNonStaleResults())
            .OrderBy(x => x.Number, OrderingType.Long)
            .ThenByDescending(x => x.Name, OrderingType.AlphaNumeric)
            .ToList();

        Assert.Equal(20, dtos.Count);
        for (int i = 0; i < 10; ++i)
        {
            Assert.Equal(dtos[i * 2].Number, 2 * i);
            Assert.Equal(dtos[i * 2 + 1].Number, 2 * i);
            Assert.Equal(dtos[i * 2].Name, $"Maciej/{2 * i + 1}");
            Assert.Equal(dtos[i * 2 + 1].Name, $"Maciej/{2 * i}");
        }

        dtos = session.Query<Dto>()
            .Customize(x => x.WaitForNonStaleResults())
            .OrderBy(x => x.Number, OrderingType.Long)
            .ThenBy(x => x.Name, OrderingType.AlphaNumeric)
            .ToList();

        Assert.Equal(20, dtos.Count);
        for (int i = 0; i < 10; ++i)
        {
            Assert.Equal(dtos[i * 2].Number, 2 * i);
            Assert.Equal(dtos[i * 2 + 1].Number, 2 * i);
            Assert.Equal(dtos[i * 2].Name, $"Maciej/{2 * i}");
            Assert.Equal(dtos[i * 2 + 1].Name, $"Maciej/{2 * i + 1}");
        }
    }

    [RavenTheory(RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void NullAlphanumerical(Options options)
    {
        using var store = GetDocumentStore(options);
        using var session = store.OpenSession();
        session.Advanced.MaxNumberOfRequestsPerSession = int.MaxValue;

        session.Store(new Dto("Maciej", 0));
        session.Store(new Dto(null, 1));
        session.SaveChanges();

        Dto[] results = session.Query<Dto>().OrderBy(x => x.Name, OrderingType.AlphaNumeric).ToArray();
        Assert.Equal(2, results.Length);
    }

    private record Dto(string Name, long Number, string Id = null);
}
