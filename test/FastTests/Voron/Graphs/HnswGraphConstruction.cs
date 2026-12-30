using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading;
using Tests.Infrastructure;
using Voron;
using Voron.Data.Graphs;
using Xunit;
using VectorEmbeddingType = Voron.Data.Graphs.VectorEmbeddingType;

namespace FastTests.Voron.Graphs;

public class HnswGraphConstruction(ITestOutputHelper output) : StorageTest(output)
{
    // A re-selection works on the list as it was when the work was dispatched. On the first re-selection of each list, the hook plays the part
    // of concurrent placements that append up to a cap of back-links in the meantime. A list that no later placement appends to ends within its
    // cap only through the re-selection that the merge queues. The test does not depend on how the tasks interleave.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void BackLinksAppendedAfterTheSnapshotAreKept()
    {
        var injected = new Dictionary<int, List<long>>();
        var done = new HashSet<long>();
        var checkedLists = 0;
        var lost = 0;

        var random = new Random(3);
        var vectors = Enumerable.Range(0, 400).Select(_ => Enumerable.Range(0, 16).Select(_ => random.NextSingle() * 2 - 1).ToArray()).ToArray();
        using var _ = Slice.From(Allocator, "test", out var treeName);
        using (var tx = Env.WriteTransaction())
        {
            Hnsw.Create(tx.LowLevelTransaction, treeName, vectors[0].Length * sizeof(float), 12, 16, VectorEmbeddingType.Single);
            tx.Commit();
        }

        using (var tx = Env.WriteTransaction())
        {
            using (var registration = Hnsw.RegistrationFor(tx.LowLevelTransaction, treeName, random))
            {
                // One task places every node, so each list is re-selected on the LLT thread in a fixed order.
                registration.MaxConcurrentBatches = vectors.Length;
                var testing = registration.ForTestingPurposesOnly();
                testing.BeforeEdgesReplaced = (state, nodeIndex, level) =>
                {
                    ref var owner = ref state.GetNodeByIndex(nodeIndex);
                    if (level != 0 || done.Add(owner.NodeId) == false)
                        return;

                    var appended = new List<long>();
                    var nodes = state.Nodes;
                    for (var i = 0; i < nodes.Length && appended.Count < state.Options.MaxEdgesAtLevel(0); i++)
                    {
                        ref var target = ref nodes[i];
                        if (i == nodeIndex || target.EdgesPerLevel.Count == 0 || owner.EdgesPerLevel[0].ToSpan().Contains(target.NodeId))
                            continue;

                        // Appends as a concurrent placement does: the index list follows the id list when it mirrors it.
                        owner.EdgesPerLevel[0].Add(state.Llt.Allocator, target.NodeId);
                        if (owner.EdgesIndexesPerLevel.Count > 0 && owner.EdgesIndexesPerLevel[0].Count == owner.EdgesPerLevel[0].Count - 1)
                            owner.EdgesIndexesPerLevel[0].Add(state.Llt.Allocator, i);
                        appended.Add(target.NodeId);
                    }

                    injected.Add(nodeIndex, appended);
                };
                testing.AfterEdgesReplaced = (state, nodeIndex, level) =>
                {
                    if (level != 0 || injected.Remove(nodeIndex, out var ids) == false)
                        return;
                    checkedLists++;
                    var edges = state.GetNodeByIndex(nodeIndex).EdgesPerLevel[0].ToSpan();
                    foreach (var id in ids)
                    {
                        if (edges.Contains(id) == false)
                            lost++;
                    }
                };

                for (var i = 0; i < vectors.Length; i++)
                    registration.Register(i + 1, MemoryMarshal.Cast<float, byte>(vectors[i]));
                registration.Commit(CancellationToken.None);
            }
            tx.Commit();
        }

        Assert.True(checkedLists > 0, "no overfull list was re-selected");
        Assert.Equal(0, lost);
        using (var tx = Env.ReadTransaction())
        using (var state = new Hnsw.SearchState(tx.LowLevelTransaction, treeName))
        {
            foreach (var id in done)
                Assert.True(state.GetDecodedNode(state.GetNodeIndexById(id)).EdgeCountAtLevel(0) <= state.Options.MaxEdgesAtLevel(0), "a list is over its cap");
        }
    }

    // A new node links to nodes that an earlier transaction stored, and each of them is stored again with the link back. The graph is too
    // small for a list to reach its cap, so no selection removes a link.
    [RavenFact(RavenTestCategory.Voron | RavenTestCategory.Vector)]
    public void BackLinksToNodesOfAnEarlierTransactionAreStored()
    {
        const int earlier = 8, later = 4;
        var random = new Random(5);
        var vectors = Enumerable.Range(0, earlier + later).Select(_ => Enumerable.Range(0, 16).Select(_ => random.NextSingle() * 2 - 1).ToArray()).ToArray();
        using var _ = Slice.From(Allocator, "backlinks", out var treeName);
        using (var tx = Env.WriteTransaction())
        {
            Hnsw.Create(tx.LowLevelTransaction, treeName, vectors[0].Length * sizeof(float), 16, 32, VectorEmbeddingType.Single);
            tx.Commit();
        }

        foreach (var (start, count) in new[] { (0, earlier), (earlier, later) })
        {
            using var tx = Env.WriteTransaction();
            using (var registration = Hnsw.RegistrationFor(tx.LowLevelTransaction, treeName, random))
            {
                for (var i = start; i < start + count; i++)
                    registration.Register(i + 1, MemoryMarshal.Cast<float, byte>(vectors[i]));
                registration.Commit(CancellationToken.None);
            }
            tx.Commit();
        }

        using (var tx = Env.ReadTransaction())
        using (var state = new Hnsw.SearchState(tx.LowLevelTransaction, treeName))
        {
            var links = 0;
            for (long id = earlier + 1; id <= earlier + later; id++)
            {
                var levels = state.GetDecodedNode(state.GetNodeIndexById(id)).EdgesPerLevel.Count;
                for (var level = 0; level < levels; level++)
                {
                    // Copied, since loading another node may move the nodes.
                    var edges = state.GetDecodedNode(state.GetNodeIndexById(id)).EdgesPerLevel[level].ToSpan().ToArray();
                    foreach (var edge in edges.Where(e => e <= earlier))
                    {
                        links++;
                        ref var stored = ref state.GetDecodedNode(state.GetNodeIndexById(edge));
                        Assert.True(stored.EdgesPerLevel.Count > level && stored.EdgesPerLevel[level].ToSpan().Contains(id), $"node {edge} is stored without its link to node {id} at level {level}");
                    }
                }
            }

            Assert.True(links > 0, "no new node links to a node of the earlier transaction");
        }
    }
}
