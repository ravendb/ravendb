using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using Sparrow;
using Sparrow.Server;
using Voron.Data.Compression;
using Voron.Exceptions;
using Voron.Impl;
using Voron.Impl.FreeSpace;
using Voron.Impl.Paging;
using Constants = Voron.Global.Constants;

namespace Voron.Data.BTrees
{
    public unsafe struct TreeRebalancer
    {
        private readonly LowLevelTransaction _tx;
        private readonly Tree _tree;
        private readonly TreeCursor _cursor;

        private bool _ancestorsChanged;

        public TreeRebalancer(LowLevelTransaction tx, Tree tree, TreeCursor cursor)
        {
            _tx = tx;
            _tree = tree;
            _cursor = cursor;
        }

        private FreeSpaceHandlingDisabler DisableFreeSpaceUsageIfSplittingRootTree()
        {
            return _tree == _tx.RootObjects ? _tx.Environment.FreeSpaceHandling.Disable() : default;
        }

        public TreePage Execute(TreePage page)
        {
            using (DisableFreeSpaceUsageIfSplittingRootTree())
            {
                _tree.ClearPagesCache();
                if (_cursor.PageCount <= 1) // the root page
                {
                    RebalanceRoot(page);
                    return null;
                }

                _cursor.Pop();

                // when an earlier iteration of this cascade re-added a separator into a full ancestor page,
                // that page got split. A split can move pages under different parents and change node
                // positions, so the cursor built during the descent may no longer match the tree.
                // An empty page is possible only on the first iteration, before any split could happen.
                if (_ancestorsChanged && page.NumberOfEntries > 0)
                {
                    RebuildCursorAbovePage(page);

                    // we could reset the flag here, but it is safer to keep rebuilding until the rebalancing ends - the
                    // extra cost is a few page reads per level and is only paid when an ancestor was already split
                    //_ancestorsChanged = false;
                }

                var parentPage = _tree.ModifyPage(_cursor.CurrentPage);
                _cursor.Update(parentPage);

                int positionInParent = -1;
                for (int i = 0; i < parentPage.NumberOfEntries; i++)
                {
                    if (parentPage.GetNode(i)->PageNumber == page.PageNumber)
                    {
                        positionInParent = i;
                        break;
                    }
                }

                if (positionInParent == -1)
                    VoronUnrecoverableErrorException.Raise(_tx,
                        $"The page {page.PageNumber} being rebalanced is not referenced by its cursor parent page {parentPage.PageNumber}, tree: {_tree.Name}");

                parentPage.LastSearchPosition = positionInParent;

                if (page.NumberOfEntries == 0) // empty page, just delete it and fixup parent
                {
                    // need to change the implicit left page
                    if (parentPage.LastSearchPosition == 0 && parentPage.NumberOfEntries > 2)
                    {
                        if (parentPage.GetNode(0)->PageNumber != page.PageNumber)
                            VoronUnrecoverableErrorException.Raise(_tx,
                                $"About to remove the wrong node from parent page {parentPage.PageNumber} (node 0 references {parentPage.GetNode(0)->PageNumber} instead of the emptied page {page.PageNumber}), tree: {_tree.Name}");

                        var newImplicit = parentPage.GetNode(1)->PageNumber;
                        parentPage.RemoveNode(0);
                        parentPage.ChangeImplicitRefPageNode(newImplicit);
                    }
                    else // will be set to rights by the next rebalance call
                    {
                        if (parentPage.GetNode(parentPage.LastSearchPositionOrLastEntry)->PageNumber != page.PageNumber)
                            VoronUnrecoverableErrorException.Raise(_tx,
                                $"About to remove the wrong node from parent page {parentPage.PageNumber} (node {parentPage.LastSearchPositionOrLastEntry} references {parentPage.GetNode(parentPage.LastSearchPositionOrLastEntry)->PageNumber} instead of the emptied page {page.PageNumber}), tree: {_tree.Name}");

                        parentPage.RemoveNode(parentPage.LastSearchPositionOrLastEntry);
                    }

                    _tree.FreePage(page);

                    return parentPage;
                }

                if (page.IsBranch && page.NumberOfEntries == 1)
                {
                    RemoveBranchWithOneEntry(page, parentPage);

                    return parentPage;
                }

                var minKeys = page.IsBranch ? 2 : 1;
                if ((page.UseMoreSizeThan(_tx.DataPager.PageMinSpace)) && page.NumberOfEntries >= minKeys)
                    return null; // above space/keys thresholds

                Debug.Assert(parentPage.NumberOfEntries >= 2); // if we have less than 2 entries in the parent, the tree is invalid

                using var siblingRental = _tree.RentPage(out var siblingInstance);
                var sibling = SetupMoveOrMerge(page, parentPage, siblingInstance);
                Debug.Assert(sibling.PageNumber != page.PageNumber);

                if (page.PageType != sibling.PageType || (page.IsBranch && page.CollapsedLevels != sibling.CollapsedLevels))
                    return null; // leaf & branch, or branches of different heights (sibling leaves always sit at the same depth)

                if (sibling.IsCompressed)
                    return null;

                if (sibling.PageSize != page.PageSize)
                    // if the current page is compressed (but already opened), we need to 
                    // avoid merging it with the right (uncompressed) page
                    return null;

                Debug.Assert(page.IsCompressed == false);

                minKeys = sibling.IsBranch ? 2 : 1; // branch must have at least 2 keys
                if (sibling.NumberOfEntries > minKeys)
                {
                    var pageSizeUsed = page.CalcSizeUsed();
                    var siblingSizeUsed = sibling.CalcSizeUsed();

                    // if both together are a single 75% of a page, we'll just merge them into one
                    // otherwise, we'll try to make both pages hold the same amount of data, to reduce rebalancing on next delete.
                    // When no node can move (too big for the page, or the sibling would end below the minimum), we try to merge
                    if (pageSizeUsed + siblingSizeUsed > AbstractPager.PageMaxSpace * 3 / 4 &&
                        RebalanceNodesBetweenSiblings(parentPage, sibling, page, siblingSizeUsed, pageSizeUsed))
                        return parentPage;
                }

                if (page.LastSearchPosition == 0) // this is the right page, merge left
                {
                    if (TryMergePages(parentPage, sibling, page) == false)
                        return null;
                }
                else // this is the left page, merge right
                {
                    if (TryMergePages(parentPage, page, sibling) == false)
                        return null;
                }

                return parentPage;
            }
        }

        private void RemoveBranchWithOneEntry(TreePage page, TreePage parentPage)
        {
            var pageRefNumber = page.GetNode(0)->PageNumber;

            TreeNodeHeader* nodeHeader = null;

            for (int i = 0; i < parentPage.NumberOfEntries; i++)
            {
                nodeHeader = parentPage.GetNode(i);

                if (nodeHeader->PageNumber == page.PageNumber)
                    break;
            }

            Debug.Assert(nodeHeader->PageNumber == page.PageNumber);

            nodeHeader->PageNumber = pageRefNumber;

            // subtree is now one level shallower than its siblings, record that for the next time
            var promotedChild = _tree.ModifyPage(pageRefNumber);
            promotedChild.CollapsedLevels += page.CollapsedLevels + 1;

            _tree.FreePage(page);
        }

        private bool TryMergePages(TreePage parentPage, TreePage left, TreePage right)
        {
            using (_tx.GetTempPage(left.PageSize, out var mergedPage))
            {
                Memory.Copy(mergedPage.Base, left.Base, left.PageSize);

                var previousSearchPosition = right.LastSearchPosition;

                for (int i = 0; i < right.NumberOfEntries; i++)
                {
                    right.LastSearchPosition = i;

                    Slice key;
                    using (GetActualKey(right, right.LastSearchPositionOrLastEntry, out key))
                    {

                        var node = right.GetNode(i);

                        if (mergedPage.HasSpaceFor(_tx, TreeSizeOf.NodeEntryWithAnotherKey(node, key) + Constants.Tree.NodeOffsetSize) == false)
                        {
                            right.LastSearchPosition = previousSearchPosition;
                            //previous position --> prevent mutation of parameter
                            return false;
                        }

                        mergedPage.CopyNodeDataToEndOfPage(node, key);
                    }
                }

                Memory.Copy(left.Base, mergedPage.Base, left.PageSize);
            }

            left.CollapsedLevels = Math.Max(left.CollapsedLevels, right.CollapsedLevels);
            if (left is DecompressedLeafPage decompressed)
                decompressed.Original.CollapsedLevels = left.CollapsedLevels; // decompressed is a copy, have to set the original one

            if (parentPage.GetNode(parentPage.LastSearchPositionOrLastEntry)->PageNumber != right.PageNumber)
                VoronUnrecoverableErrorException.Raise(_tx,
                    $"About to unlink the wrong node from parent page {parentPage.PageNumber} (node {parentPage.LastSearchPositionOrLastEntry} references {parentPage.GetNode(parentPage.LastSearchPositionOrLastEntry)->PageNumber} instead of the merged right page {right.PageNumber}), tree: {_tree.Name}");

            parentPage.RemoveNode(parentPage.LastSearchPositionOrLastEntry); // unlink the right sibling
            _tree.FreePage(right);

            return true;
        }

        private void RebuildCursorAbovePage(TreePage page)
        {
            using (GetActualKey(page, 0, out Slice key))
            {
                _cursor.Clear();
                var leaf = _tree.DescendToLeaf(key, _cursor, out _, out _);

                // the descent pushes only the branches, so above a leaf the cursor is already complete
                if (((TreePageHeader*)leaf)->PageNumber != page.PageNumber && _cursor.TruncateAt(page.PageNumber) == false)
                    VoronUnrecoverableErrorException.Raise(_tx,
                        $"Could not rebuild the cursor for rebalanced page {page.PageNumber}: descending by its first key does not reach the page, tree: {_tree.Name}");
            }
        }

        private TreePage SetupMoveOrMerge(TreePage page, TreePage parentPage, TreePage siblingInstance)
        {
            TreePage sibling;
            if (parentPage.LastSearchPosition == 0) // we are the left most item
            {
                sibling = _tree.ModifyPage(parentPage.GetNode(1)->PageNumber, siblingInstance);

                sibling.LastSearchPosition = 0;
                page.LastSearchPosition = page.NumberOfEntries;
                parentPage.LastSearchPosition = 1;
            }
            else // there is at least 1 page to our left
            {
                var beyondLast = parentPage.LastSearchPosition == parentPage.NumberOfEntries;
                if (beyondLast)
                    parentPage.LastSearchPosition--;
                parentPage.LastSearchPosition--;
                sibling = _tree.ModifyPage(parentPage.GetNode(parentPage.LastSearchPosition)->PageNumber, siblingInstance);
                parentPage.LastSearchPosition++;
                if (beyondLast)
                    parentPage.LastSearchPosition++;
                sibling.LastSearchPosition = sibling.NumberOfEntries - 1;
                page.LastSearchPosition = 0;
            }
            return sibling;
        }

        /// <summary>
        /// Balance the number of nodes between two pages, so the next delete will not require rebalancing again. 
        /// The parent page separator is updated to reflect the new key in the right page.
        /// </summary>
        private bool RebalanceNodesBetweenSiblings(TreePage parentPage, TreePage from, TreePage to, int fromSizeUsed, int toSizeUsed)
        {
            var fromRightSibling = to.LastSearchPosition != 0;
            var minKeys = from.IsBranch ? 2 : 1;
            var moved = 0;

            while (from.NumberOfEntries > minKeys)
            {
                var nextSize = TreePage.SizeUsedBy(from.GetNode(from.LastSearchPosition));

                // the page starts below the minimum, always take the first node. Afterward, stop when it would be bigger than sibling
                if (moved > 0 && toSizeUsed + nextSize >= fromSizeUsed)
                    break;

                // the sibling must stay above the minimum, or the next delete on it rebalances again
                if (fromSizeUsed - from.SizeFreedByRemovalOf(from.LastSearchPosition) <= _tx.DataPager.PageMinSpace)
                    break;

                if (from.IsBranch)
                {
                    if (TryMoveBranchNode(from, to) == false)
                        break;

                    // the moved node gets its full key, and the one that becomes implicit loses it, so recompute
                    fromSizeUsed = from.CalcSizeUsed();
                    toSizeUsed = to.CalcSizeUsed();
                }
                else
                {
                    if (TryMoveLeafNode(from, to) == false)
                        break;

                    fromSizeUsed -= nextSize;
                    toSizeUsed += nextSize;
                }

                moved++;

                if (fromRightSibling)
                {
                    from.LastSearchPosition = 0;
                    to.LastSearchPosition = to.NumberOfEntries;
                }
                else
                {
                    from.LastSearchPosition = from.NumberOfEntries - 1;
                    to.LastSearchPosition = 0;
                }
            }

            if (moved == 0)
                return false;

            UpdateSeparatorInParentPage(parentPage, from, to);
            return true;
        }

        private bool TryMoveLeafNode(TreePage from, TreePage to)
        {
            Debug.Assert(from.IsBranch == false);
            Slice originalFromKeyStart;
            using (GetActualKey(from, from.LastSearchPositionOrLastEntry, out originalFromKeyStart))
            {
                var fromNode = from.GetNode(from.LastSearchPosition);
                var fromDataSize = fromNode->DataSize;

                if (to.HasSpaceFor(_tx, originalFromKeyStart, fromNode->Flags == TreeNodeFlags.PageRef ? -1 : fromDataSize) == false)
                    return false;

                byte* val = @from.Base + @from.KeysOffsets[@from.LastSearchPosition] + Constants.Tree.NodeHeaderSize +
                            originalFromKeyStart.Size;

                byte* dataPos;
                switch (fromNode->Flags)
                {
                    case TreeNodeFlags.PageRef:
                        dataPos = to.AddPageRefNode(to.LastSearchPosition, originalFromKeyStart, fromNode->PageNumber);
                        break;
                    case TreeNodeFlags.Data:
                        dataPos = to.AddDataNode(to.LastSearchPosition, originalFromKeyStart, fromDataSize);
                        break;
                    case TreeNodeFlags.MultiValuePageRef:
                        dataPos = to.AddMultiValueNode(to.LastSearchPosition, originalFromKeyStart, fromDataSize);
                        break;
                    default:
                        throw new NotSupportedException("Invalid node type to move: " + fromNode->Flags);
                }

                if (dataPos != null && fromDataSize > 0)
                    Memory.Copy(dataPos, val, fromDataSize);

                from.RemoveNode(from.LastSearchPositionOrLastEntry);
                return true;
            }
        }

        private void UpdateSeparatorInParentPage(TreePage parentPage, TreePage from, TreePage to)
        {
            var pos = parentPage.LastSearchPositionOrLastEntry;

            if (parentPage.GetNode(pos)->PageNumber != to.PageNumber && parentPage.GetNode(pos)->PageNumber != from.PageNumber)
                VoronUnrecoverableErrorException.Raise(_tx,
                    $"About to remove the wrong separator from parent page {parentPage.PageNumber} (node {pos} references {parentPage.GetNode(pos)->PageNumber} while moving nodes between {from.PageNumber} and {to.PageNumber}), tree: {_tree.Name}");

            parentPage.RemoveNode(pos);

            Slice newSeparatorKey;
            var scope = GetActualKey(to, 0, out newSeparatorKey); // get the next smallest key it has now
            try
            {
                var pageNumber = to.PageNumber;
                if (parentPage.GetNode(0)->PageNumber == to.PageNumber)
                {
                    pageNumber = from.PageNumber;
                    scope.Dispose();
                    scope = GetActualKey(from, 0, out newSeparatorKey);
                }

                AddSeparatorToParentPage(to, parentPage, pageNumber, newSeparatorKey, pos);
            }
            finally
            {
                scope.Dispose();
            }
        }

        private void AddSeparatorToParentPage(TreePage childPage, TreePage parentPage, long pageNumber, Slice seperatorKey, int separatorKeyPosition)
        {
            var parent = new ParentPageAction(parentPage, childPage, _tree, _cursor, _tx);

            parent.AddSeparator(seperatorKey, pageNumber, separatorKeyPosition);

            if (parent.PerformedSplit)
                _ancestorsChanged = true;
        }

     
        private bool TryMoveBranchNode(TreePage from, TreePage to)
        {
            Debug.Assert(from.IsBranch);

            long pageNum = from.GetNode(from.LastSearchPosition)->PageNumber;

            if (to.LastSearchPosition == 0)
            {
                // cannot add to left implicit side, adjust by moving the left node
                // to the right by one, then adding the new one as the left

                TreeNodeHeader* actualKeyNode;
                Slice implicitLeftKey;
                using (GetActualKey(to, 0, out actualKeyNode, out implicitLeftKey))
                {
                    var implicitLeftNode = to.GetNode(0);
                    var leftPageNumber = implicitLeftNode->PageNumber;

                    // a key stored in the page itself moves when HasSpaceFor defrags the page, so copy it
                    ByteStringContext.InternalScope? copyScope = null;
                    if (implicitLeftNode == actualKeyNode)
                        copyScope = TreeNodeHeader.ToSlice(_tx.Allocator, actualKeyNode, ByteStringType.Immutable, out implicitLeftKey);

                    using (copyScope)
                    {
                        if (to.HasSpaceFor(_tx, implicitLeftKey, -1) == false)
                            return false;

                        to.AddPageRefNode(1, implicitLeftKey, leftPageNumber);
                    }

                    to.ChangeImplicitRefPageNode(pageNum); // setup the new implicit node
                }
            }
            else
            {
                Slice originalFromKey;
                using (GetActualKey(from, from.LastSearchPositionOrLastEntry, out originalFromKey))
                {
                    if (to.HasSpaceFor(_tx, originalFromKey, -1) == false)
                        return false;

                    to.AddPageRefNode(to.LastSearchPosition, originalFromKey, pageNum);
                }
            }

            if (from.LastSearchPositionOrLastEntry == 0)
            {
                var rightPageNumber = from.GetNode(1)->PageNumber;
                from.RemoveNode(0); // remove the original implicit node
                from.ChangeImplicitRefPageNode(rightPageNumber); // setup the new implicit node
                Debug.Assert(from.NumberOfEntries >= 2);
            }
            else
            {
                from.RemoveNode(from.LastSearchPositionOrLastEntry);
            }

            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private ActualKeyScope GetActualKey(TreePage page, int pos, out Slice slice)
        {
            TreeNodeHeader* _;
            return GetActualKey(page, pos, out _, out slice);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private ActualKeyScope GetActualKey(TreePage page, int pos, out TreeNodeHeader* node, out Slice key)
        {
            DecompressedLeafPage decompressedLeafPage = null;
            node = page.GetNode(pos);
            var scope = TreeNodeHeader.ToSlicePtr(_tx.Allocator, node, out key);
            while (key.Size == 0)
            {
                Debug.Assert(page.IsBranch);
                page = _tree.GetReadOnlyTreePage(node->PageNumber);
                if (page.IsCompressed == false)
                    node = page.GetNode(0);
                else
                {
                    decompressedLeafPage?.Dispose();
                    decompressedLeafPage = _tree.DecompressPage(page, DecompressionUsage.Read, skipCache: true);

                    if (decompressedLeafPage.NumberOfEntries > 0)
                    {
                        if (page.NumberOfEntries == 0)
                            node = decompressedLeafPage.GetNode(0);
                        else
                        {
                            // we want to find the smallest key in compressed page
                            // it can be inside compressed part or not compressed one
                            // in particular, it can be the key of compression tombstone node that we don't see after decompression
                            // so we need to take first keys from decompressed and compressed page and compare them

                            var decompressedNode = decompressedLeafPage.GetNode(0);
                            var compressedNode = page.GetNode(0);

                            using (TreeNodeHeader.ToSlicePtr(_tx.Allocator, decompressedNode, out var firstDecompressedKey))
                            using (TreeNodeHeader.ToSlicePtr(_tx.Allocator, compressedNode, out var firstCompressedKey))
                            {
                                node = SliceComparer.CompareInline(firstDecompressedKey, firstCompressedKey) > 0 ? compressedNode : decompressedNode;
                            }
                        }
                    }
                    else
                    {
                        // we have empty page after decompression (each compressed entry has a corresponding CompressionTombstone)
                        // we can safely use the node key of first tombstone (they have proper order)

                        node = page.GetNode(0);
                    }
                }

                scope.Dispose();
                scope = TreeNodeHeader.ToSlicePtr(_tx.Allocator, node, out key);
            }

            return new ActualKeyScope
            {
                DecompressedLeafPage = decompressedLeafPage,
                ExternalScope = scope
            };
        }

        private void RebalanceRoot(TreePage page)
        {
            if (page.NumberOfEntries == 0)
                return; // nothing to do 
            if (!page.IsBranch || page.NumberOfEntries > 1)
            {
                return; // cannot do anything here
            }
            // in this case, we have a root pointer with just one pointer, we can just swap it out

            var node = page.GetNode(0);
            Debug.Assert(node->Flags == (TreeNodeFlags.PageRef));

            var rootPage = _tree.ModifyPage(node->PageNumber);
            rootPage.CollapsedLevels = 0; // levels are owed to siblings, the root has none

            ref var state = ref _tree.State.Modify();
            state.RootPageNumber = rootPage.PageNumber;
            // if the root is a leaf, we ensure the depth is 1 (may be higher because of collapsed leafs)
            state.Depth = rootPage.IsLeaf ? 1 : state.Depth - 1;

            Debug.Assert(rootPage.Dirty);

            _cursor.Pop();
            _cursor.Push(rootPage);

            _tree.FreePage(page);
        }

        public struct ActualKeyScope : IDisposable
        {
            public ByteStringContext.ExternalScope ExternalScope;

            public DecompressedLeafPage DecompressedLeafPage;

            public void Dispose()
            {
                ExternalScope.Dispose();
                DecompressedLeafPage?.Dispose();
            }
        }
    }
}
