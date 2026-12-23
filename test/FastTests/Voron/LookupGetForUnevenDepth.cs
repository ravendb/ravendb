using System.Linq;
using Tests.Infrastructure;
using Voron.Data.Lookups;
using Xunit;
using Xunit.Abstractions;

namespace FastTests.Voron;

public class LookupGetForUnevenDepth : StorageTest
{
    private const long Stride = 1L << 40;

    public LookupGetForUnevenDepth(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.Voron)]
    public void GetForFindsKeysInAShallowLeafAfterADeeperLeaf()
    {
        using (var tx = Env.WriteTransaction())
        {
            var lookup = tx.LookupFor<Int64LookupKey>("entries");
            long lastKey = GrowUntilRootSplits(lookup);

            Assert.True(lookup.TryRemove(lastKey, out _));
            Assert.Equal(new[] { false, true }, RootChildrenAreLeaves(lookup));

            var shallowLeaf = lookup.AllEntriesIn(LastRootChild(lookup));
            AssertGetForFinds(lookup, Stride, shallowLeaf[0].Item1.ToLong(), shallowLeaf[1].Item1.ToLong());
        }
    }

    [RavenFact(RavenTestCategory.Voron)]
    public void GetForFindsKeysInADeeperLeafAfterAShallowLeaf()
    {
        using (var tx = Env.WriteTransaction())
        {
            var lookup = tx.LookupFor<Int64LookupKey>("entries");
            long lastKey = GrowUntilRootSplits(lookup);

            var deeperLeaf = lookup.AllEntriesIn(lookup.AllEntriesIn(LastRootChild(lookup))[0].Item2);
            for (long key = deeperLeaf[0].Item1.ToLong() - Stride; lookup.State.BranchPages == 3; key -= Stride)
                Assert.True(lookup.TryRemove(key, out _));

            Assert.Equal(new[] { true, false }, RootChildrenAreLeaves(lookup));

            AssertGetForFinds(lookup, Stride, deeperLeaf[0].Item1.ToLong(), deeperLeaf[1].Item1.ToLong(), lastKey);
        }
    }

    private static void AssertGetForFinds(Lookup<Int64LookupKey> lookup, params long[] keys)
    {
        var values = new long[keys.Length];
        lookup.GetFor(keys, values, -1);

        Assert.Equal(keys, values);
    }

    private static long GrowUntilRootSplits(Lookup<Int64LookupKey> lookup)
    {
        long lastKey = 0;
        while (lookup.State.BranchPages < 3)
        {
            lastKey += Stride;
            lookup.Add(lastKey, lastKey);
        }

        Assert.Equal(new[] { false, false }, RootChildrenAreLeaves(lookup));
        return lastKey;
    }

    private static long LastRootChild(Lookup<Int64LookupKey> lookup)
    {
        return lookup.AllEntriesIn(lookup.State.RootPage)[^1].Item2;
    }

    private static unsafe bool[] RootChildrenAreLeaves(Lookup<Int64LookupKey> lookup)
    {
        return lookup.AllEntriesIn(lookup.State.RootPage)
            .Select(x => ((LookupPageHeader*)lookup.Llt.GetPage(x.Item2).Pointer)->IsLeaf)
            .ToArray();
    }
}
