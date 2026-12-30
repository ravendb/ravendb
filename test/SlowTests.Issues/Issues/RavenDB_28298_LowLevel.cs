using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using Corax;
using Corax.Indexing;
using Corax.Mappings;
using Corax.Querying;
using Corax.Querying.Matches;
using Corax.Querying.Matches.Meta;
using Corax.Querying.Matches.SortingMatches;
using Corax.Utils;
using FastTests.Voron;
using Sparrow.Server;
using Sparrow.Threading;
using Tests.Infrastructure;
using Voron;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_28298_LowLevel : StorageTest
{
    public RavenDB_28298_LowLevel(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.Corax)]
    public void SparseRandomTakeMustBeAPrefixOfTakeAll()
    {
        using var bsc = new ByteStringContext(SharedMultipleUseFlag.None);
        Slice.From(bsc, "Id", ByteStringType.Immutable, out Slice idSlice);
        using var builder = IndexFieldsMappingBuilder.CreateForWriter(false).AddBinding(0, idSlice);
        using IndexFieldsMapping mapping = builder.Build();
        using (var writer = new IndexWriter(Env, mapping, SupportedFeatures.All))
        {
            using (var entry = writer.Index("items/1"))
            {
                entry.Write(0, Encoding.UTF8.GetBytes("items/1"));
                entry.EndWriting();
            }
            writer.Commit();
        }

        using var searcher = new IndexSearcher(Env, mapping);

        long[] ids = Enumerable.Range(0, 120_000).Select(i => (long)i)
            .Concat(Enumerable.Range(0, 80_000).Select(i => 1_000_000_000L + i * 37L))
            .ToArray();
        for (int seed = 1; seed <= 10; seed++)
        {
            List<long> all = RandomOrder(searcher, ids, seed, Constants.IndexSearcher.TakeAll);
            Assert.Equal(ids.Length, all.Count);
            Assert.Equal(all.Take(6000), RandomOrder(searcher, ids, seed, 6000));
        }
    }

    private List<long> RandomOrder(IndexSearcher searcher, long[] ids, int seed, int take)
    {
        var bitmap = new BitmapMatch(Allocator);
        bitmap.BitmapState.AddRange(ids);
        IQueryMatch inner = bitmap;
        using SortingMatch sort = searcher.OrderBy(inner, new OrderMetadata(seed), NullsSortMode.NullsLargest, take);

        List<long> result = new();
        long[] buffer = new long[4096];
        int read;
        while ((read = sort.Fill(buffer)) > 0)
            result.AddRange(buffer.Take(read));
        return result;
    }
}
