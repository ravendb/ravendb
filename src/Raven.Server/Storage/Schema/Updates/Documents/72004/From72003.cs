using System.Collections.Generic;
using Sparrow;
using Voron;
using Voron.Data;
using Voron.Data.BTrees;
using Voron.Data.Tables;
using Voron.Exceptions;
using Voron.Impl;
using Constants = Voron.Global.Constants;

namespace Raven.Server.Storage.Schema.Updates.Documents
{
    public class From72003 : ISchemaUpdate
    {
        public int From => 72_003;
        public int To => 72_004;
        public SchemaUpgrader.StorageType StorageType => SchemaUpgrader.StorageType.Documents;

        // Global index trees that the startup code or an older upgrade step created with CreateTree(name), outside the global page allocator.
        internal static readonly string[] LegacyGlobalIndexTrees =
        {
            "Docs",
            "CounterKeys", // 4.1, From41016 deletes its table
            "CounterGroupKeys",
            "TimeSeriesKeys",
            "DeletedRangesKey",
            "TimeSeriesStatsKey",
            "AttachmentsFlagAndHash", // From62000
            "DeleteRevisionEtag", // From40011
        };

        public bool Update(UpdateStep step)
        {
            MoveLegacyGlobalIndexTreesIntoAllocator(step.WriteTx);
            return true;
        }

        internal static void MoveLegacyGlobalIndexTreesIntoAllocator(Transaction tx)
        {
            var allocator = TableSchema.CreateGlobalPageAllocator(tx);
            foreach (var name in LegacyGlobalIndexTrees)
            {
                var tree = tx.ReadTree(name, isIndexTree: true, newPageAllocator: allocator);
                if (tree != null)
                    MoveLeftEdgePagesIntoAllocator(tree, allocator);
            }
        }

        /// <summary>
        /// Moves into the allocator the pages on the left edge of the tree (the root down to the first leaf) that none of its sections holds.
        /// A tree created with CreateTree(name) got its first page from the free space handling, and splits keep that page on the left edge.
        /// </summary>
        internal static unsafe void MoveLeftEdgePagesIntoAllocator(Tree tree, NewPageAllocator allocator)
        {
            long parentPageNumber = -1;
            var pageNumber = tree.State.Header.RootPageNumber;
            while (true)
            {
                if (allocator.IsInSection(pageNumber) == false)
                    pageNumber = MovePageIntoAllocator(tree, allocator, pageNumber, parentPageNumber);

                var page = tree.GetReadOnlyTreePage(pageNumber);
                if (page.IsLeaf)
                    return;

                parentPageNumber = pageNumber;
                pageNumber = page.GetNode(0)->PageNumber;
            }
        }

        private static unsafe long MovePageIntoAllocator(Tree tree, NewPageAllocator allocator, long pageNumber, long parentPageNumber)
        {
            var llt = tree.Llt;
            var oldPage = llt.GetPage(pageNumber);
            var newPage = allocator.AllocateSinglePage(pageNumber);
            var newPageNumber = newPage.PageNumber;
            Memory.Copy(newPage.Pointer, oldPage.Pointer, Constants.Storage.PageSize);
            newPage.PageNumber = newPageNumber;

            if (parentPageNumber == -1)
            {
                ref var state = ref tree.State.Modify();
                state.RootPageNumber = newPageNumber;
            }
            else
            {
                var node = tree.ModifyPage(parentPageNumber).GetNode(0);
                if (node->PageNumber != pageNumber)
                    VoronUnrecoverableErrorException.Raise(llt,
                        $"The first node of page {parentPageNumber} references page {node->PageNumber} instead of {pageNumber}, tree: {tree.Name}");
                node->PageNumber = newPageNumber;
            }

            llt.FreePage(pageNumber);
            tree.ClearPagesCache();
            return newPageNumber;
        }

        /// <summary>The trees of the global indexes of all the tables in the storage, as their stored schemas define them.</summary>
        internal static unsafe HashSet<string> GetGlobalIndexTreeNames(Transaction tx)
        {
            var names = new HashSet<string>();
            using (var it = tx.LowLevelTransaction.RootObjects.Iterate(prefetch: false))
            {
                if (it.Seek(Slices.BeforeAllKeys) == false)
                    return names;

                do
                {
                    if (tx.GetRootObjectType(it.CurrentKey) != RootObjectType.Table)
                        continue;

                    var tableTree = tx.ReadTree(it.CurrentKey.ToString(), RootObjectType.Table);
                    var schema = TableSchema.ReadFrom(tx.Allocator, tableTree.DirectRead(TableSchema.SchemasSlice), tableTree.GetDataSize(TableSchema.SchemasSlice));
                    if (schema.Key is { IsGlobal: true })
                        names.Add(schema.Key.Name.ToString());
                    foreach (var index in schema.Indexes.Values)
                    {
                        if (index.IsGlobal)
                            names.Add(index.Name.ToString());
                    }
                    foreach (var index in schema.DynamicKeyIndexes.Values)
                    {
                        if (index.IsGlobal)
                            names.Add(index.Name.ToString());
                    }
                } while (it.MoveNext());
            }

            return names;
        }
    }
}
