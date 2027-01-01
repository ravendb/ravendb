using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.CompilerServices;
using Sparrow;
using Sparrow.Collections;
using Sparrow.Server;
using Voron.Data.BTrees;
using Voron.Data.Tables;
using Voron.Debugging;
using Voron.Exceptions;
using Voron.Impl;
using static Sparrow.PortableExceptions;
using static Voron.VoronExceptions;
using Voron.Impl.Paging;
using Constants = Voron.Global.Constants;

namespace Voron.Data.Fixed
{
    public sealed class FixedSizeTree(
            LowLevelTransaction tx,
            Tree parent, Slice treeName,
            ushort valSize, bool clone = true, bool isIndexTree = false,
            NewPageAllocator newPageAllocator = null)
        : FixedSizeTree<long>(tx, parent, treeName, valSize, clone, isIndexTree, newPageAllocator); 
    
    public unsafe partial class FixedSizeTree<TVal> : IDisposable
        where TVal: unmanaged, IBinaryNumber<TVal>, IMinMaxValue<TVal>
    {
        internal const int BranchEntrySize = sizeof(long) + sizeof(long);
        private readonly LowLevelTransaction _tx;
        private readonly Tree _parent;
        private Slice _treeName;
        private readonly ushort _valSize;
        private readonly bool _isIndexTree;
        private readonly int _entrySize;
        private readonly int _maxEmbeddedEntries;

        private readonly int _tombstonesCapacity;

        private NewPageAllocator _newPageAllocator;

        internal enum AddWithoutGrowingResult
        {
            Added,
            AlreadyExists,
            /// <summary>The embedded tree is full, the add would move it to a page.</summary>
            EmbeddedFull,
            /// <summary>The leaf is full, the add would split it.</summary>
            LeafFull
        }

        private static readonly ObjectPool<FastStack<FixedSizeTreePage<TVal>>> CursorObjectPool = new(() => new FastStack<FixedSizeTreePage<TVal>>(8));
        private FastStack<FixedSizeTreePage<TVal>> _cursor;
        
        private int _changes;

        // Append fast-path: the etag indexes are written with monotonically increasing keys.
        // Optimize for that by remembering where to go without scanning the tree.
        private long _rightmostLeafPageNumber = -1;
        private TVal _treeMaxKey = TVal.MinValue;

        public LowLevelTransaction Llt => _tx;

        internal RootObjectType? Type
        {
            get
            {
                var header = _parent.DirectRead(_treeName);
                if (header == null)
                    return null;

                return ((FixedSizeTreeHeader.Embedded*)header)->RootObjectType;
            }
        }

        public bool HasNewPageAllocator => _newPageAllocator != null;

        public static ushort GetValueSize(LowLevelTransaction tx, Tree parent, Slice treeName)
        {
            var header = (FixedSizeTreeHeader.Embedded*)parent.DirectRead(treeName);
            if (header == null)
                throw new InvalidOperationException("No such tree: " + treeName);

            switch (header->RootObjectType)
            {
                case RootObjectType.EmbeddedFixedSizeTree:
                case RootObjectType.FixedSizeTree:
                    break;
                default:
                    throw new ArgumentOutOfRangeException("Tried to open '" + treeName + "' as FixedSizeTree, but is actually " + header->RootObjectType);
            }

            return header->ValueSize;
        }

        public readonly struct DirectAddScope : IDisposable
        {
            private readonly FixedSizeTree<TVal> _parent;

            public DirectAddScope(FixedSizeTree<TVal> parent)
            {
                _parent = parent;
                if (_parent._directAddUsage++ != 0)
                {
                    ThrowScopeAlreadyOpen();
                }
            }

            public void Dispose()
            {
                _parent._directAddUsage--;
            }

            [DoesNotReturn]
            private void ThrowScopeAlreadyOpen()
            {
                var message = $"Write operation already requested on a tree name: {_parent}. " +
                              $"{nameof(Tree.DirectAdd)} method cannot be called recursively while the scope is already opened.";

                throw new InvalidOperationException(message);
            }

        }

        public static bool TryRepurposeInstance(FixedSizeTree<TVal> tree, Slice treeName, bool clone)
        {
            new DirectAddScope(tree).Dispose();// verifying that we aren't holding a ptr out

            tree._rightmostLeafPageNumber = -1; // reset the old values
            tree._treeMaxKey = TVal.MinValue;
            tree._cachedLargeHeader = null;

            // Setting the name of the tree has to happen before returning even if the return is null
            // because we are repurposing the tree and we dont want the tree to be returned with the wrong
            // name.
            if (clone)
            {
                if (tree._treeName.HasValue)
                    tree._tx.Allocator.Release(ref tree._treeName.Content);

                tree._treeName = treeName.Clone(tree._tx.Allocator);
            }
            else
            {
                tree._treeName = treeName;
            }

            var header = (FixedSizeTreeHeader.Embedded*)tree._parent.DirectRead(treeName);
            if (header == null)
                return false;

            switch (header->RootObjectType)
            {
                case RootObjectType.EmbeddedFixedSizeTree:
                case RootObjectType.FixedSizeTree:
                    if (header->ValueSize != tree._valSize)
                        ThrowInvalidFixedSizeTreeSize(tree, header);

                    if (tree._tx.Flags == TransactionFlags.ReadWrite && (tree._parent.ReadHeader().Flags & TreeFlags.FixedSizeTrees) != TreeFlags.FixedSizeTrees)
                    {
                        ref var state = ref tree._parent.ModifyHeader();
                        state.Flags |= TreeFlags.FixedSizeTrees;
                    }

                    return true;
                default:
                    ThrowInvalidFixedSizeTree(treeName, header);
                    break; // will never get here
            }

            return false;
        }

        [DoesNotReturn]
        private static void ThrowInvalidFixedSizeTreeSize(FixedSizeTree<TVal> tree, FixedSizeTreeHeader.Embedded* header)
        {
            throw new InvalidFixedSizeTree($"The expected value len {tree._valSize} does not match actual value len {header->ValueSize} for {tree._treeName}");
        }

        [DoesNotReturn]
        private static void ThrowInvalidFixedSizeTree(Slice treeName, FixedSizeTreeHeader.Embedded* header)
        {
            throw new InvalidFixedSizeTree($"Tried to open '{treeName}' as FixedSizeTree, but is actually {header->RootObjectType}");
        }

        static FixedSizeTree()
        {
            if (sizeof(TVal) != sizeof(long))
                throw new NotSupportedException($"The usage of '{nameof(FixedSizeTree<TVal>)}' is restricted to fixed size values of {sizeof(long)} bytes, but the current value is {sizeof(TVal)} bytes");
        }

        public FixedSizeTree(LowLevelTransaction tx, Tree parent, Slice treeName, ushort valSize, bool clone = true, bool isIndexTree = false, NewPageAllocator newPageAllocator = null)
        {
            _tx = tx;
            _parent = parent;
            _valSize = valSize;
            _isIndexTree = isIndexTree;

            if (newPageAllocator != null)
                SetNewPageAllocator(newPageAllocator);

            _entrySize = sizeof(long) + _valSize;
            _maxEmbeddedEntries = (Constants.Storage.PageSize / 8) / _entrySize;
            if (_maxEmbeddedEntries == 0)
                ThrowInvalidFixedTreeValueSize();

            _tombstonesCapacity = FixedSizeTreePage<TVal>.GetTombstonesLayout(Constants.Storage.PageSize, _entrySize).Capacity;

            TryRepurposeInstance(this, treeName, clone);
        }

        [DoesNotReturn]
        private static void ThrowInvalidFixedTreeValueSize()
        {
            throw new InvalidFixedSizeTree($"The value size must be small than {Constants.Storage.PageSize / 8}");
        }

        public long[] Debug(FixedSizeTreePage<TVal> p)
        {
            var entrySize = _entrySize;
            return Debug(p, entrySize);
        }

        public static long[] Debug(FixedSizeTreePage<TVal> p, int entrySize)
        {
            if (p.IsValid == false)
                return null;
            return Debug(p.Pointer + p.StartPosition, p.NumberOfEntries,
                p.IsLeaf ? entrySize : BranchEntrySize);
        }

        public Slice Name => _treeName;

        public static long[] Debug(byte* p, int entries, int size)
        {
            var a = new long[entries];
            for (int i = 0; i < entries; i++)
            {
                a[i] = *((long*)(p + (size * i)));
            }
            return a;
        }

        public bool Add(TVal key)
        {
            return Add(key, default(Slice));
        }

        public bool Add(TVal key, Slice val)
        {
            if (_valSize == 0 && val.HasValue && val.Size != 0)
                throw new InvalidOperationException("When the value size is zero, no value can be specified");
            if (_valSize != 0 && !val.HasValue)
                throw new InvalidOperationException("When the value size is not zero, the value must be specified");
            if (val.HasValue && val.Size != _valSize)
                throw new InvalidOperationException($"The value size must be of size '{_valSize}' but was of size '{val.Size}'.");

            bool isNew;
            using (DirectAdd(key, out isNew, out byte* ptr))
            {
                if (val.HasValue && val.Size != 0)
                    val.CopyTo(ptr);
            }

            return isNew;
        }

        public bool Add(TVal key, byte[] val)
        {
            using (Slice.From(_tx.Allocator, val, ByteStringType.Immutable, out Slice str))
            {
                return Add(key, str);
            }
        }
        
        public bool Add(TVal key, long val)
        {
            using (Slice.From(_tx.Allocator, (byte*)&val, sizeof(long), ByteStringType.Immutable, out Slice str))
            {
                return Add(key, str);
            }
        }

        public DirectAddScope DirectAdd(TVal key, out bool isNew, out byte* ptr)
        {
            ThrowIfReadOnly(_tx, "Cannot add a value in a read only transaction");

            _changes++;

            isNew = false;
            switch (Type)
            {
                case null:
                    ptr = AddNewEntry(key);
                    isNew = true;
                    break;
                case RootObjectType.EmbeddedFixedSizeTree:
                    ptr = AddEmbeddedEntry(key, out isNew);
                    break;
                case RootObjectType.FixedSizeTree:
                    ptr = AddLargeEntry(key, out isNew);
                    break;
                default:
                    ThrowInvalidFixedSizeTreeType();
                    ptr = null; // Never happens
                    break;
            }
            return new DirectAddScope(this);
        }

        internal AddWithoutGrowingResult TryAddWithoutGrowing(TVal key, out long leafPageNumber)
        {
            ThrowIfReadOnly(_tx, "Cannot add a value in a read only transaction");
            System.Diagnostics.Debug.Assert(_valSize == 0, "only for trees without values, the caller writes no value");
            leafPageNumber = default; // set only for LeafFull

            _changes++;
            bool isNew;
            using (new DirectAddScope(this))
            {
                switch (Type)
                {
                    case null:
                        _changes++;
                        AddNewEntry(key);
                        return AddWithoutGrowingResult.Added;
                    case RootObjectType.EmbeddedFixedSizeTree:
                        var header = (FixedSizeTreeHeader.Embedded*)_parent.DirectRead(_treeName);
                        if (header->NumberOfEntries >= _maxEmbeddedEntries && Contains(key) == false)
                            return AddWithoutGrowingResult.EmbeddedFull;
                        AddEmbeddedEntry(key, out isNew);
                        break;
                    case RootObjectType.FixedSizeTree:
                        if (_rightmostLeafPageNumber != -1 && key > _treeMaxKey && TryAppendToRightmostLeaf(key, out isNew, out _))
                            break;
                        var page = FindPageFor(key);
                        if (page.LastMatch != 0 && page.NumberOfTombstones == 0 && page.NumberOfEntries + 1 > _tombstonesCapacity)
                        {
                            leafPageNumber = page.PageNumber;
                            return AddWithoutGrowingResult.LeafFull;
                        }
                        AddToLeaf(page, key, out isNew);
                        break;
                    default:
                        ThrowInvalidFixedSizeTreeType();
                        return default;
                }
            }

            return isNew ? AddWithoutGrowingResult.Added : AddWithoutGrowingResult.AlreadyExists;
        }

        [DoesNotReturn]
        private void ThrowInvalidFixedSizeTreeType()
        {
            throw new InvalidFixedSizeTree(Type?.ToString());
        }

        private bool CursorIsOnRightmostEdge()
        {
            foreach (var branch in _cursor)
            {
                if (branch.LastSearchPosition != branch.NumberOfEntries - 1)
                    return false;
            }

            return true;
        }

        // Append fast-path: the etag indexes use monotonically increasing keys, 
        // take advantage of that by remembering where to go without scanning the tree.
        private bool TryAppendToRightmostLeaf(TVal key, out bool isNew, out byte* valuePtr)
        {
            isNew = false;
            valuePtr = null;

            var rightmost = GetReadOnlyPage(_rightmostLeafPageNumber);
            if (rightmost.IsLeaf == false ||
                rightmost.NumberOfTombstones != 0 ||
                rightmost.NumberOfEntries + 1 > _tombstonesCapacity || // would split
                (rightmost.NumberOfEntries != 0 && key <= rightmost.GetKey(rightmost.NumberOfEntries - 1)))
                return false;

            var appendPage = ModifyPage(rightmost);
            appendPage.ResetStartPosition();
            appendPage.LastSearchPosition = (short)appendPage.NumberOfEntries;

            using (ModifyLargeHeader(out FixedSizeTreeHeader.Large* header))
            {
                appendPage.NumberOfEntries++;
                header->NumberOfEntries++;
            }

            *((TVal*)(appendPage.Pointer + appendPage.StartPosition + (appendPage.LastSearchPosition * _entrySize))) = key;

            _treeMaxKey = key;
            _rightmostLeafPageNumber = appendPage.PageNumber;

            isNew = true;
            ValidateTree();
            valuePtr = appendPage.Pointer + appendPage.StartPosition + (appendPage.LastSearchPosition * _entrySize) + sizeof(long);
            return true;
        }

        private byte* AddLargeEntry(TVal key, out bool isNew)
        {
            if (_rightmostLeafPageNumber != -1 && key > _treeMaxKey && TryAppendToRightmostLeaf(key, out isNew, out byte* appended))
                return appended;

            return AddToLeaf(FindPageFor(key), key, out isNew);
        }

        private byte* AddToLeaf(FixedSizeTreePage<TVal> page, TVal key, out bool isNew)
        {
            page = ModifyPage(page);

            if (_lastMatch == 0) // update
            {
                if (page.IsTombstoned(page.LastSearchPosition) == false)
                {
                    isNew = false;
                    return page.Pointer + page.StartPosition + (page.LastSearchPosition * _entrySize) + sizeof(long);
                }

                // the key is still physically there, only tombstoned - bring it back to life in place
                page.RemoveTombstone(page.LastSearchPosition);

                using (ModifyLargeHeader(out FixedSizeTreeHeader.Large* resurrected))
                {
                    resurrected->NumberOfEntries++;
                }

                isNew = true;
                ValidateTree();
                return page.Pointer + page.StartPosition + (page.LastSearchPosition * _entrySize) + sizeof(long);
            }


            if (page.LastMatch > 0)
                page.LastSearchPosition++; // after the last one

            var reusedSlot = TryRepurposeTombstone(page);
            if (reusedSlot != -1)
            {
                page.RemoveTombstone(reusedSlot);
                page.SetKey(key, reusedSlot);
                page.LastSearchPosition = (short)reusedSlot;

                using (ModifyLargeHeader(out FixedSizeTreeHeader.Large* reused))
                {
                    reused->NumberOfEntries++;
                }

                isNew = true;
                ValidateTree();
                return page.Pointer + page.StartPosition + (reusedSlot * _entrySize) + sizeof(long);
            }

            if (page.NumberOfEntries + 1 > _tombstonesCapacity)
            {
                if (page.NumberOfTombstones > 0)
                {
                    // reclaim the tombstoned entries before considering a split, mirroring what
                    // ResetStartPosition does for the classic layout
                    page.CompactTombstones();
                    return AddLargeEntry(key, out isNew);
                }

                PageSplit(page, key);

                // now we know we have enough space, or we need to split the parent pageNum
                var addLargeEntry = AddLargeEntry(key, out _);
                isNew = true;
                ValidateTree();
                return addLargeEntry;
            }

            if (page.NumberOfTombstones > 0 && page.LastSearchPosition < page.NumberOfEntries)
            {
                // adding an entry in the middle will invalidate all the bitmap positions, we compact the tombstones first, then retry the add
                page.CompactTombstones();
                return AddLargeEntry(key, out isNew);
            }

            using (ModifyLargeHeader(out FixedSizeTreeHeader.Large* header))
            {
                page.ResetStartPosition();

                var entriesToMove = page.NumberOfEntries - page.LastSearchPosition;
                if (entriesToMove > 0)
                {
                    Memory.Move(page.Pointer + page.StartPosition + ((page.LastSearchPosition + 1) * _entrySize),
                        page.Pointer + page.StartPosition + (page.LastSearchPosition * _entrySize),
                        entriesToMove * _entrySize);
                }

                page.NumberOfEntries++;
                header->NumberOfEntries++;

                isNew = true;
                *((TVal*)(page.Pointer + page.StartPosition + (page.LastSearchPosition * _entrySize))) = key;

                // A new global maximum was appended, cache it for the append fast-path
                if (key > _treeMaxKey && page.LastSearchPosition == page.NumberOfEntries - 1 && CursorIsOnRightmostEdge())
                {
                    _treeMaxKey = key;
                    _rightmostLeafPageNumber = page.PageNumber;
                }

                ValidateTree();

                return (page.Pointer + page.StartPosition + (page.LastSearchPosition * _entrySize) + sizeof(long));
            }
        }

        private static int TryRepurposeTombstone(FixedSizeTreePage<TVal> page)
        {
            if (page.NumberOfTombstones == 0)
                return -1;

            var pos = page.LastSearchPosition;
            if (pos < page.NumberOfEntries && page.IsTombstoned(pos))
                return pos;

            if (pos > 0 && page.IsTombstoned(pos - 1))
                return pos - 1;

            return -1;
        }

        [Conditional("VALIDATE")]
        private void ValidateTree()
        {
            ValidateTree_Forced();
        }

        public void ValidateTree_Forced()
        {
            if (Type != RootObjectType.FixedSizeTree)
                return;

            var header = (FixedSizeTreeHeader.Large*)_parent.DirectRead(_treeName);

            var stack = new Stack<FixedSizeTreePage<TVal>>();
            stack.Push(GetReadOnlyPage(header->RootPageNumber));

            var numberOfEntriesInTree = 0;

            while (stack.Count > 0)
            {
                var cur = stack.Pop();

                if (cur.NumberOfEntries == 0)
                    throw new InvalidOperationException($"Page {cur.PageNumber} has no entries");

                if (cur.IsBranch && cur.HasTombstonesBitmap)
                    throw new InvalidOperationException($"Branch page {cur.PageNumber} is marked as tracking tombstones");

                if (cur.HasTombstonesBitmap)
                {
                    if (cur.StartPosition != Constants.FixedSizeTree.PageHeaderSize)
                        throw new InvalidOperationException($"Page {cur.PageNumber} tracks tombstones but its entries do not start at the page header, so the bitmap does not match the entry positions");

                    if (cur.NumberOfEntries > _tombstonesCapacity)
                        throw new InvalidOperationException($"Page {cur.PageNumber} holds {cur.NumberOfEntries} entries, more than the {_tombstonesCapacity} that fit next to a tombstone bitmap");

                    var tombstones = cur.NumberOfEntries - cur.CountActiveEntriesFrom(0);
                    if (tombstones != cur.NumberOfTombstones)
                        throw new InvalidOperationException($"Page {cur.PageNumber} says it has {cur.NumberOfTombstones} tombstones, but the bitmap has {tombstones}");
                }

                var prev = cur.GetKey(0);
                if (cur.IsBranch)
                    stack.Push(GetReadOnlyPage(cur.GetEntry(0)->PageNumber));
                else if (cur.IsTombstoned(0) == false)
                    numberOfEntriesInTree++;

                for (int i = 1; i < cur.NumberOfEntries; i++)
                {
                    var curKey = cur.GetKey(i);
                    if (prev >= curKey)
                        throw new InvalidOperationException($"Page {cur.PageNumber} is not sorted");

                    prev = curKey;

                    if (cur.IsBranch)
                        stack.Push(GetReadOnlyPage(cur.GetEntry(i)->PageNumber));
                    else if (cur.IsTombstoned(i) == false)
                        numberOfEntriesInTree++;
                }
            }

            if (numberOfEntriesInTree != header->NumberOfEntries)
            {
                throw new InvalidOperationException($"Expected number of entries {header->NumberOfEntries}, actual {numberOfEntriesInTree}");
            }

            ValidateKeyRanges(GetReadOnlyPage(header->RootPageNumber), TVal.MinValue, TVal.MaxValue, hasUpperBound: false);
        }

        // every key under a branch entry is at least its key, and smaller than the key of the next entry
        private void ValidateKeyRanges(FixedSizeTreePage<TVal> page, TVal lowerBound, TVal upperBound, bool hasUpperBound)
        {
            for (int i = 0; i < page.NumberOfEntries; i++)
            {
                var key = page.GetKey(i);
                bool isChecked = page.IsBranch ? i > 0 : page.IsTombstoned(i) == false;
                if (isChecked && (key < lowerBound || (hasUpperBound && key >= upperBound)))
                    throw new InvalidOperationException($"Page {page.PageNumber} has the key {key} at {i}, outside of its range [{lowerBound}, {upperBound})");

                if (page.IsBranch == false)
                    continue;

                bool hasNext = i + 1 < page.NumberOfEntries;
                ValidateKeyRanges(GetReadOnlyPage(page.GetEntry(i)->PageNumber),
                    i == 0 ? lowerBound : key,
                    hasNext ? page.GetKey(i + 1) : upperBound,
                    hasNext || hasUpperBound);
            }
        }

        /// <summary>
        /// Copies the live keys of the leaf <paramref name="leafPageNumber"/> to <paramref name="destination"/>, in order, or
        /// all the keys when the tree is embedded (then the page number is not used). Returns how many.
        /// </summary>
        internal int CopyLeafKeys(long leafPageNumber, Span<TVal> destination)
        {
            int count = 0;
            switch (Type)
            {
                case null:
                    return 0;
                case RootObjectType.EmbeddedFixedSizeTree:
                    var ptr = _parent.DirectRead(_treeName);
                    var header = (FixedSizeTreeHeader.Embedded*)ptr;
                    byte* dataStart = ptr + sizeof(FixedSizeTreeHeader.Embedded);
                    for (int i = 0; i < header->NumberOfEntries; i++)
                    {
                        destination[count++] = FixedSizeTreePage<TVal>.GetEntry(dataStart, i, _entrySize)->GetKey<TVal>();
                    }

                    return count;
                case RootObjectType.FixedSizeTree:
                    var leaf = GetReadOnlyPage(leafPageNumber);
                    System.Diagnostics.Debug.Assert(leaf.IsLeaf);
                    for (int i = 0; i < leaf.NumberOfEntries; i++)
                    {
                        if (leaf.IsTombstoned(i) == false)
                            destination[count++] = leaf.GetKey(i);
                    }
                    return count;
                default:
                    ThrowInvalidFixedSizeTreeType();
                    return 0;
            }
        }

        internal FixedSizeTreePage<TVal> GetReadOnlyPage(long pageNumber)
        {
            var readOnlyPage = _tx.GetPage(pageNumber);
            return new FixedSizeTreePage<TVal>(readOnlyPage.Pointer, _entrySize, Constants.Storage.PageSize);
        }

        internal FixedSizeTreePageHeader GetPageHeader(long pageNumber)
        {
            return _tx.GetPageHeader<FixedSizeTreePageHeader>(pageNumber);
        }

        internal enum LeafLookup
        {
            /// <summary>The leaf was not read: only the branch pages on the way were.</summary>
            NotRead,
            /// <summary>There is no leaf page: the entries are in the parent's value, or the tree does not exist.</summary>
            InParent,
            /// <summary>The root is the leaf.</summary>
            Root,
            /// <summary>The walk reached a leaf above the deepest level (deletes can leave one), and read it.</summary>
            AlreadyRead
        }

        /// <summary>
        /// Finds the leaf that holds <paramref name="key"/> without reading it. <paramref name="pageNumber"/> is the leaf page,
        /// not set for <see cref="LeafLookup.InParent"/>. Every key from <paramref name="key"/> up to, not including,
        /// <paramref name="nextLeafFirstKey"/> is in the same leaf (<c>TVal.MaxValue</c> for the last leaf). This does not use
        /// or fill the per transaction search state.
        /// </summary>
        internal LeafLookup LookupLeaf(TVal key, out long pageNumber, out TVal nextLeafFirstKey)
        {
            pageNumber = default;
            nextLeafFirstKey = TVal.MaxValue;
            if (Type != RootObjectType.FixedSizeTree)
                return LeafLookup.InParent;
            var header = (FixedSizeTreeHeader.Large*)_parent.DirectRead(_treeName);
            if (header->Depth < 2)
            {
                pageNumber = header->RootPageNumber;
                return LeafLookup.Root;
            }
            var page = GetReadOnlyPage(header->RootPageNumber);
            for (var level = 1; ; level++)
            {
                // below the last branch level there is a leaf, which we do not read
                if (page.IsLeaf)
                {
                    pageNumber = page.PageNumber;
                    return LeafLookup.AlreadyRead;
                }
                BinarySearch(ref page, key);
                if (page.LastMatch < 0 && page.LastSearchPosition > 0)
                    page.LastSearchPosition--;
                if (page.LastSearchPosition + 1 < page.NumberOfEntries)
                    nextLeafFirstKey = page.GetKey(page.LastSearchPosition + 1);
                var childPageNumber = page.GetEntry(page.LastSearchPosition)->PageNumber;
                if (level == header->Depth - 1)
                {
                    pageNumber = childPageNumber;
                    return LeafLookup.NotRead;
                }
                page = GetReadOnlyPage(childPageNumber);
            }
        }

        private FixedSizeTreePage<TVal> FindPageFor(TVal key)
        {
            var header = (FixedSizeTreeHeader.Large*)_parent.DirectRead(_treeName);
            var page = GetReadOnlyPage(header->RootPageNumber);
            if (_cursor == null)
                _cursor = CursorObjectPool.Allocate();
            else
                _cursor.WeakClear();

            while (page.IsLeaf == false)
            {
                BinarySearch(ref page, key);
                if (page.LastMatch < 0 && page.LastSearchPosition > 0)
                    page.LastSearchPosition--;
                _cursor.Push(page);
                var childPageNumber = page.GetEntry(page.LastSearchPosition)->PageNumber;
                page = GetReadOnlyPage(childPageNumber);
            }

            BinarySearch(ref page, key);
            return page;
        }

        private FixedSizeTreePage<TVal> NewPage(FixedSizeTreePageFlags flags, long nearbyPage)
        {
            FixedSizeTreePage<TVal> allocatePage;

            using (FreeSpaceTree ? _tx.Environment.FreeSpaceHandling.Disable() : null)
            {
                // we cannot recursively call free space handling to ensure that we won't modify a section
                // relevant for a page which is currently being changed allocated

                var page = _newPageAllocator?.AllocateSinglePage(nearbyPage) ?? _tx.AllocatePage(1);

                var header = (FixedSizeTreePageHeader*)page.Pointer;
                header->TreeFlags = flags;
                header->NumberOfTombstones = 0;

                allocatePage = new FixedSizeTreePage<TVal>(page.Pointer, _entrySize, Constants.Storage.PageSize);
            }

            allocatePage.Dirty = true;
            allocatePage.Flags = PageFlags.Single | PageFlags.FixedSizeTreePage;
            allocatePage.StartPosition = (ushort)Constants.FixedSizeTree.PageHeaderSize;
            allocatePage.NumberOfEntries = 0;
            allocatePage.ValueSize = _valSize;

            return allocatePage;
        }

        private void FreePage(long pageNumber, bool modifyPageCount = true)
        {
            if (modifyPageCount)
            {
                using (ModifyLargeHeader(out var largeHeader))
                    largeHeader->PageCount--;
            }

            if (FreeSpaceTree)
            {
                // we cannot recursively call free space handling to ensure that we won't modify a section
                // relevant for a page which is currently being freed, so we will free it on tx commit

                _tx.FreePageOnCommit(pageNumber);
            }
            else
            {

                if (_newPageAllocator != null)
                {
                    if (_isIndexTree == false)
                        Tree.ThrowAttemptToFreePageToNewPageAllocator(Name, pageNumber);

                    _newPageAllocator.FreePage(pageNumber);
                }
                else
                {
                    if (_isIndexTree)
                        Tree.ThrowAttemptToFreeIndexPageToFreeSpaceHandling(Name, pageNumber);

                    _tx.FreePage(pageNumber);
                }
            }
        }

        private FixedSizeTreePage<TVal> ModifyPage(FixedSizeTreePage<TVal> page)
        {
            if (page.Dirty)
                return page;

            var writablePage = _tx.ModifyPage(page.PageNumber);
            var newPage = new FixedSizeTreePage<TVal>(writablePage.Pointer, _entrySize, Constants.Storage.PageSize)
            {
                LastSearchPosition = page.LastSearchPosition,
                LastMatch = page.LastMatch
            };

            return newPage;
        }

        private bool ShouldPromotePage(FixedSizeTreePage<TVal> page, FixedSizeTreePage<TVal> parentPage)
        {
            System.Diagnostics.Debug.Assert(parentPage.GetEntry(parentPage.LastSearchPosition)->PageNumber == page.PageNumber, 
                "the parent is not positioned at the page being split");

            if (page.CollapsedLevels > 0)
                return true;

            // Before RavenDB-27533 - we didn't have CollapsedLevels, so we need heuristics

            if (page.IsBranch)
                return false; // we cannot tell from a branch without the counter

            // heuristics - we probe the left & right siblings, a leaf splitting next to a branch sibling
            // would add leaf pointers next to branch pointers
            int count = parentPage.NumberOfEntries;
            int position = parentPage.LastSearchPosition;
            return IsBranchPage((position - 1 + count) % count) || IsBranchPage((position + 1) % count);

            bool IsBranchPage(int pos)
            {
                var sibling = GetReadOnlyPage(parentPage.GetEntry(pos)->PageNumber);
                return sibling.PageNumber != page.PageNumber && sibling.IsBranch;
            }
        }

        private FixedSizeTreePage<TVal> WrapPageInBranch(FixedSizeTreePage<TVal> page, FixedSizeTreePage<TVal> parentPage)
        {
            var wrapper = NewPage(FixedSizeTreePageFlags.Branch, page.PageNumber);
            wrapper.NumberOfEntries = 1;
            wrapper.StartPosition = (ushort)Constants.FixedSizeTree.PageHeaderSize;
            wrapper.ValueSize = _valSize;
            wrapper.LastSearchPosition = 0;

            // the wrapper takes the place of the page it wraps, covering the same range
            var parentEntry = parentPage.GetEntry(parentPage.LastSearchPosition);
            var wrapperEntry = wrapper.GetEntry(0);
            wrapperEntry->SetKey(parentEntry->GetKey<TVal>());
            wrapperEntry->PageNumber = page.PageNumber;

            parentEntry->PageNumber = wrapper.PageNumber;
            wrapper.CollapsedLevels = page.CollapsedLevels - 1;
            page.CollapsedLevels = 0;

            using (ModifyLargeHeader(out var largePtr))
            {
                largePtr->PageCount++;
            }

            return wrapper;
        }

        private FixedSizeTreePage<TVal> PageSplit(FixedSizeTreePage<TVal>page, TVal key)
        {
            _rightmostLeafPageNumber = -1; // structure is changing; the append fast-path cache is no longer trustworthy

            FixedSizeTreePage<TVal> parentPage = _cursor.Count > 0 ? _cursor.Pop() : default;
            if (parentPage.IsValid == false) // root split
            {
                parentPage = NewPage(FixedSizeTreePageFlags.Branch, page.PageNumber);
                parentPage.NumberOfEntries = 1;

                using (ModifyLargeHeader(out var largePtr))
                {
                    largePtr->RootPageNumber = parentPage.PageNumber;
                    largePtr->Depth++;
                    largePtr->PageCount++;
                }

                var entry = parentPage.GetEntry(0);
                entry->SetKey(TVal.MinValue);
                entry->PageNumber = page.PageNumber;
            }

            parentPage = ModifyPage(parentPage);

            if (ShouldPromotePage(page, parentPage))
                parentPage = WrapPageInBranch(page, parentPage);

            if (page.IsLeaf) // simple case of splitting a leaf pageNum
            {
                System.Diagnostics.Debug.Assert(page.NumberOfTombstones == 0,
                    "A leaf page is compacted before it is split, so the entries we copy out have no tombstones to carry over");

                var newPage = NewPage(FixedSizeTreePageFlags.Leaf, page.PageNumber);

                TVal separatorKey;
                using (ModifyLargeHeader(out FixedSizeTreeHeader.Large* largePtr))
                {
                    largePtr->PageCount++;

                    // need to add past end of pageNum, optimized
                    if (page.LastSearchPosition >= page.NumberOfEntries)
                    {
                        AddLeafKey(newPage, 0, key);
                        largePtr->NumberOfEntries++;

                        separatorKey = key;
                    }
                    else // not at end, random inserts, split page 3/4 to 1/4
                    {
                        var entriesToMove = (ushort)(page.NumberOfEntries / 4);
                        newPage.NumberOfEntries = entriesToMove;
                        page.NumberOfEntries -= entriesToMove;
                        Memory.Copy(newPage.Pointer + newPage.StartPosition,
                            page.Pointer + page.StartPosition + (page.NumberOfEntries * _entrySize),
                            newPage.NumberOfEntries * _entrySize
                        );

                        separatorKey = newPage.GetKey(0);
                    }
                }

                AddSeparatorToParentPage(parentPage, parentPage.LastSearchPosition + 1, separatorKey, newPage.PageNumber);
                return default; // we don't care about it for leaf pages
            }
            else // branch page
            {
                var newPage = NewPage(FixedSizeTreePageFlags.Branch, page.PageNumber);

                using (ModifyLargeHeader(out FixedSizeTreeHeader.Large* largePtr))
                {
                    largePtr->PageCount++;
                }

                if (page.LastMatch > 0)
                    page.LastSearchPosition++;

                // need to add past end of pageNum, optimized
                if (page.LastSearchPosition >= page.NumberOfEntries)
                {
                    // here we steal the last entry from the current page so we maintain the implicit null left entry
                    var entry = newPage.GetEntry(0);
                    *entry = *page.GetEntry(page.NumberOfEntries - 1);

                    newPage.NumberOfEntries++;
                    page.NumberOfEntries--;

                    AddSeparatorToParentPage(parentPage, parentPage.LastSearchPosition + 1, entry->GetKey<TVal>(),
                        newPage.PageNumber);

                    return newPage; // this is where the new entry needs to go
                }
                // not at end, random inserts, split page 3/4 to 1/4

                var entriesToMove = (ushort)(page.NumberOfEntries / 4);
                newPage.NumberOfEntries = entriesToMove;
                page.NumberOfEntries -= entriesToMove;
                Memory.Copy(newPage.Pointer + newPage.StartPosition,
                    page.Pointer + page.StartPosition + (page.NumberOfEntries * BranchEntrySize),
                    newPage.NumberOfEntries * BranchEntrySize
                    );

                var newKey = newPage.GetKey(0);

                AddSeparatorToParentPage(parentPage, parentPage.LastSearchPosition + 1, newKey, newPage.PageNumber);

                return (newKey > key) ? page : newPage;
            }
        }

        private void AddLeafKey(FixedSizeTreePage<TVal> page, int position, TVal key)
        {
            page.SetKey(key, position);
            page.NumberOfEntries++;
        }

        private void AddSeparatorToParentPage(FixedSizeTreePage<TVal> parentPage, int position, TVal key, long pageNum)
        {
            if ((parentPage.NumberOfEntries + 1) * BranchEntrySize > parentPage.PageMaxSpace)
            {
                parentPage = PageSplit(parentPage, key);
                System.Diagnostics.Debug.Assert(parentPage.IsValid);
                BinarySearch(ref parentPage, key);
                position = parentPage.LastSearchPosition;
                if (parentPage.LastMatch > 0)
                    position++;
            }

            var entriesToMove = parentPage.NumberOfEntries - (position);
            parentPage.ResetStartPosition();
            var newEntryPos = parentPage.Pointer + parentPage.StartPosition + (position * BranchEntrySize);
            if (entriesToMove > 0)
            {
                Memory.Move(newEntryPos + BranchEntrySize,
                    newEntryPos,
                    entriesToMove * BranchEntrySize);
            }
            parentPage.NumberOfEntries++;

            var newEntry = (FixedSizeTreeEntry*)newEntryPos;
            newEntry->SetKey(key);
            newEntry->PageNumber = pageNum;
        }

        private byte* AddEmbeddedEntry(TVal key, out bool isNew)
        {
            using (_tx.Allocator.Allocate(Constants.Storage.PageSize, out ByteString tmp))
            {
                tmp.Clear();
                byte* tmpPtr = tmp.Ptr;
                var newEntriesCount = CopyEmbeddedContentToTempPage(key, tmpPtr, out isNew, out int newSize, out int srcCopyStart);

                if (newEntriesCount > _maxEmbeddedEntries)
                {
                    // convert to large database

                    var allocatePage = NewPage(FixedSizeTreePageFlags.Leaf, 0);

                    using (ModifyLargeHeader(out FixedSizeTreeHeader.Large* largeHeader))
                    {
                        largeHeader->NumberOfEntries = newEntriesCount;
                        largeHeader->ValueSize = _valSize;
                        largeHeader->Depth = 1;
                        largeHeader->RootObjectType = RootObjectType.FixedSizeTree;
                        largeHeader->RootPageNumber = allocatePage.PageNumber;
                        largeHeader->PageCount = 1;
                        allocatePage.NumberOfEntries = newEntriesCount;
                        Memory.Copy(allocatePage.Pointer + allocatePage.StartPosition, tmpPtr,
                            newSize);

                        return allocatePage.Pointer + allocatePage.StartPosition + srcCopyStart + sizeof(long);
                    }
                }

                using (_parent.DirectAdd(_treeName, sizeof(FixedSizeTreeHeader.Embedded) + newSize, out byte* newData))
                {
                    var header = (FixedSizeTreeHeader.Embedded*)newData;
                    header->ValueSize = _valSize;
                    header->RootObjectType = RootObjectType.EmbeddedFixedSizeTree;
                    header->NumberOfEntries = newEntriesCount;

                    Memory.Copy(newData + sizeof(FixedSizeTreeHeader.Embedded), tmpPtr,
                        newSize);

                    return newData + sizeof(FixedSizeTreeHeader.Embedded) + srcCopyStart + sizeof(long);
                }
            }
        }

        private ushort CopyEmbeddedContentToTempPage(TVal key, byte* tmpPtr, out bool isNew, out int newSize, out int srcCopyStart)
        {
            var ptr = _parent.DirectRead(_treeName);
            if (ptr == null)
            {
                // we called NewPage and emptied this completed, then called CopyEmbeddedContentToTempPage() on effectively empty
                isNew = true;
                newSize = _entrySize;
                srcCopyStart = 0;
                *((TVal*)tmpPtr) = key;

                return 1;
            }
            var dataStart = ptr + sizeof(FixedSizeTreeHeader.Embedded);
            var header = (FixedSizeTreeHeader.Embedded*)ptr;
            var startingEntryCount = header->NumberOfEntries;
            var pos = BinarySearch(dataStart, startingEntryCount, key, _entrySize);
            var newEntriesCount = startingEntryCount;
            isNew = _lastMatch != 0;
            if (isNew)
            {
                newEntriesCount++; // new entry, need more space
            }
            if (_lastMatch > 0)
                pos++; // we need to put this _after_ the previous one
            newSize = (newEntriesCount * _entrySize);

            srcCopyStart = pos * _entrySize;

            if (_lastMatch == 0)
            {
                // can just copy as is
                Memory.Copy(tmpPtr, dataStart, startingEntryCount * _entrySize);
            }
            else
            {
                // copy with a gap
                Memory.Copy(tmpPtr, dataStart, srcCopyStart);
                var sizeLeftToCopy = (startingEntryCount - pos) * _entrySize;
                if (sizeLeftToCopy > 0)
                {
                    Memory.Copy(tmpPtr + srcCopyStart + _entrySize,
                        dataStart + srcCopyStart, sizeLeftToCopy);
                }
            }


            var newEntryStart = tmpPtr + srcCopyStart;
            *((TVal*)newEntryStart) = key;

            return newEntriesCount;
        }

        private byte* AddNewEntry(TVal key)
        {
            // new, just create it & go
            using (_parent.DirectAdd(_treeName, sizeof(FixedSizeTreeHeader.Embedded) + _entrySize, out byte* ptr))
            {
                var header = (FixedSizeTreeHeader.Embedded*)ptr;
                header->RootObjectType = RootObjectType.EmbeddedFixedSizeTree;
                header->ValueSize = _valSize;
                header->NumberOfEntries = 1;

                byte* dataStart = ptr + sizeof(FixedSizeTreeHeader.Embedded);
                *(TVal*)(dataStart) = key;
                return (dataStart + sizeof(long));
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void BinarySearch(ref FixedSizeTreePage<TVal> page, TVal val)
        {
            page.LastSearchPosition = (short)BinarySearch(page.Pointer + page.StartPosition, page.NumberOfEntries, val, page.IsLeaf ? _entrySize : BranchEntrySize);
            page.LastMatch = (sbyte)Math.Sign(_lastMatch);
        }

        private int _lastMatch;
        private int _directAddUsage;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int BinarySearch(byte* p, int len, TVal val, int size)
        {
            int low = 0;
            int high = len - 1;

            int position = 0;
            int lastMatch = _lastMatch;
            while (low <= high)
            {
                position = (low + high) >> 1;
                var curKey = FixedSizeTreePage<TVal>.GetEntry(p, position, size)->GetKey<TVal>();
                lastMatch = val.CompareTo(curKey);
                if (lastMatch == 0)
                    break;

                if (lastMatch > 0)
                    low = position + 1;
                else
                    high = position - 1;
            }
            _lastMatch = lastMatch;
            return position;
        }


        public List<long> AllPages()
        {
            var results = new List<long>();
            switch (Type)
            {
                case null:
                    break;
                case RootObjectType.EmbeddedFixedSizeTree:
                    break;
                case RootObjectType.FixedSizeTree:
                    var largePtr = (FixedSizeTreeHeader.Large*)_parent.DirectRead(_treeName);
                    var root = GetReadOnlyPage(largePtr->RootPageNumber);

                    var stack = new Stack<FixedSizeTreePage<TVal>>();
                    stack.Push(root);

                    while (stack.Count > 0)
                    {
                        var p = stack.Pop();
                        results.Add(p.PageNumber);

                        if (p.IsBranch)
                        {
                            for (int j= p.NumberOfEntries - 1; j >= 0; j--)
                            {
                                var childNumber = p.GetEntry(j)->PageNumber;
                                stack.Push(GetReadOnlyPage(childNumber));
                            }
                        }
                    }

                    break;
                default:
                    throw new ArgumentOutOfRangeException(Type?.ToString());
            }

            return results;
        }

        public bool Contains(TVal key)
        {
            switch (Type)
            {
                case null:
                    return false;
                case RootObjectType.EmbeddedFixedSizeTree:
                    var embeddedPtr = _parent.DirectRead(_treeName);
                    var header = (FixedSizeTreeHeader.Embedded*)embeddedPtr;
                    byte* dataStart = embeddedPtr + sizeof(FixedSizeTreeHeader.Embedded);
                    BinarySearch(dataStart, header->NumberOfEntries, key, _entrySize);
                    return _lastMatch == 0;
                case RootObjectType.FixedSizeTree:
                    var largePtr = (FixedSizeTreeHeader.Large*)_parent.DirectRead(_treeName);
                    var page = GetReadOnlyPage(largePtr->RootPageNumber);

                    while (page.IsLeaf == false)
                    {
                        BinarySearch(ref page, key);
                        if (page.LastMatch < 0 && page.LastSearchPosition > 0)
                            page.LastSearchPosition--;
                        
                        var childPageNumber = page.GetEntry(page.LastSearchPosition)->PageNumber;
                        page = GetReadOnlyPage(childPageNumber);
                    }
                    dataStart = page.Pointer + page.StartPosition;

                    var position = BinarySearch(dataStart, page.NumberOfEntries, key, _entrySize);
                    return _lastMatch == 0 && page.IsTombstoned(position) == false;
                default:
                    throw new ArgumentOutOfRangeException(Type?.ToString());
            }
        }

        /// <summary>True when the key was in the tree.</summary>
        public bool Delete(TVal key)
        {
            ThrowIfReadOnly(_tx, "Cannot delete a value in a read only transaction");

            _changes++;
            switch (Type)
            {
                case null:
                    // nothing to do
                    return false;
                case RootObjectType.EmbeddedFixedSizeTree:
                    return RemoveEmbeddedEntry(key);
                case RootObjectType.FixedSizeTree:
                    return RemoveLargeEntry(key);
            }

            Throw<ArgumentOutOfRangeException>(Type?.ToString());
            return default;
        }

        private bool RemoveLargeEntry(TVal key)
        {
            _rightmostLeafPageNumber = -1; // a delete can change the rightmost leaf / max key; drop the append cache

            var page = FindPageFor(key);
            if (page.LastMatch != 0)
                return false;

            page = ModifyPage(page);

            if (page.HasTombstonesBitmap)
            {
                if (page.IsTombstoned(page.LastSearchPosition))
                    return false; // the key is only physically there, it was already tombstoned
            }
            else if (page.NumberOfEntries > _tombstonesCapacity)
            {
                // the page comes from an older version of the format and holds more entries than fit next to
                // a tombstone bitmap, so make room by splitting it and delete from the smaller page instead
                System.Diagnostics.Debug.Assert(page.LastSearchPosition < page.NumberOfEntries);

                PageSplit(page, key);

                return RemoveLargeEntry(key);
            }
            else
            {
                page.InitializeTombstones();
            }

            using (ModifyLargeHeader(out FixedSizeTreeHeader.Large* largeHeader))
            {
                largeHeader->NumberOfEntries--;
            }

            page.AddTombstone(page.LastSearchPosition);

            while (page.IsValid)
            {
                page = RebalancePage(page);
            }

            ValidateTree();

            return true;
        }

        private FixedSizeTreePage<TVal> RebalancePage(FixedSizeTreePage<TVal> page)
        {
            if (_cursor.Count == 0)
            {
                return RebalanceRootPage(page);
            }

            var sizeOfEntryInPage = (page.IsLeaf ? _entrySize : BranchEntrySize);
            var minNumberOfEntriesBeforeRebalance = (Constants.Storage.PageSize / sizeOfEntryInPage) / 4;
            if (page.NumberOfActiveEntries > minNumberOfEntriesBeforeRebalance)
            {
                // if we have more than 25% of the entries that would fit in the page, there is nothing that needs to be done
                // so we are done
                return default;
            }

            // we determined that we require rebalancing...

            var parentPage = _cursor.Pop();
            parentPage = ModifyPage(parentPage);

            if (page.NumberOfActiveEntries == 0)// empty page, delete it and fix the parent
                return RemoveChild(page, parentPage);

            if (page.IsBranch && page.NumberOfEntries == 1)
            {
                // we can just collapse this to the parent
                // write the page value to the parent

                var entry = parentPage.GetEntry(parentPage.LastSearchPosition);
                // we don't fixup the key here because there is no need and the 
                // actual key used might be different between the current page
                // and its child
                entry->PageNumber = page.GetEntry(0)->PageNumber;

                var promotedChild = ModifyPage(GetReadOnlyPage(entry->PageNumber));
                promotedChild.CollapsedLevels += page.CollapsedLevels + 1; // next split of that page should wrap it in a branch

                // then delete the page
                FreePage(page.PageNumber);
                
                return parentPage;
            }

            if (page.IsLeaf && page.LastSearchPosition == 0)
            {
                // special handling for deleting from start of the page
                // we want to make this efficient, so we will not try to merge leaf pages
                // where all the deletions happen on the start. That way, they can be removed
                // without a lot of overhead.
                return default;
            }

            int oldNumberOfPages;
            System.Diagnostics.Debug.Assert(parentPage.NumberOfEntries >= 2);//otherwise this isn't a valid branch page

            if (page.NumberOfTombstones > 0)
                page.CompactTombstones(); // compacting, since tombstones will not help anymore

            if (parentPage.LastSearchPosition == 0)
            {
                // the current page is the leftmost one, so let us try steal some data
                // from the one on the right
                var siblingNum = parentPage.GetEntry(1)->PageNumber;
                var siblingPage = GetReadOnlyPage(siblingNum);
                if (siblingPage.PageType != page.PageType || (page.IsBranch && siblingPage.CollapsedLevels != page.CollapsedLevels))
                    return default; // we cannot steal from a leaf sibling if we are branch, or vice versa, or from a branch of a different height (sibling leaves always sit at the same depth)

                siblingPage = ModifyPage(siblingPage);

                if (siblingPage.NumberOfTombstones > 0)
                    siblingPage.CompactTombstones();

                if (siblingPage.NumberOfEntries <= minNumberOfEntriesBeforeRebalance * 2)
                {
                    // we can merge both pages into a single one and still have enough over
                    page.ResetStartPosition();
                    Memory.Copy(
                        page.Pointer + page.StartPosition + (page.NumberOfEntries * sizeOfEntryInPage),
                        siblingPage.Pointer + siblingPage.StartPosition,
                        siblingPage.NumberOfEntries * sizeOfEntryInPage
                        );
                    oldNumberOfPages = page.NumberOfEntries;
                    page.NumberOfEntries += siblingPage.NumberOfEntries;
                    // we need to set the leftmost key in the entries we
                    // moved to the key of the page we are going to remove
                    // to avoid the smallest being injected into the sibling
                    // page, see RavenDB-9916
                    if (page.IsBranch)
                    {
                        page.SetKey(
                            parentPage.GetKey(parentPage.LastSearchPosition + 1),
                            oldNumberOfPages);
                    }
                    page.CollapsedLevels = Math.Max(page.CollapsedLevels, siblingPage.CollapsedLevels);
                    FreePage(siblingNum);

                    // now fix parent ref, in this case, just removing it is enough
                    parentPage.RemoveEntry(1);

                    return parentPage;
                }
                // too big to just merge, let just take half of the sibling and move on
                var entriesToTake = (siblingPage.NumberOfEntries / 2);
                page.ResetStartPosition();
                Memory.Copy(
                    page.Pointer + page.StartPosition + (page.NumberOfEntries * sizeOfEntryInPage),
                    siblingPage.Pointer + siblingPage.StartPosition,
                    entriesToTake * sizeOfEntryInPage
                    );
                oldNumberOfPages = page.NumberOfEntries;
               
                page.NumberOfEntries += (ushort)entriesToTake;
                siblingPage.NumberOfEntries -= (ushort)entriesToTake;

                siblingPage.StartPosition += (ushort)(sizeOfEntryInPage * entriesToTake);

                if (siblingPage.HasTombstonesBitmap) 
                {
                    // we just stole entries from the sibling, the tombstone bitmap is now invalid, so we need to reset it
                    siblingPage.ResetStartPosition();
                }

                // we need to set the leftmost key in the entries we
                // moved to the key of the page we are going to remove
                // to avoid the smallest being injected into the sibling
                // page, see RavenDB-9916
                if (page.IsBranch)
                {
                    page.SetKey(
                        parentPage.GetKey(parentPage.LastSearchPosition + 1),
                        oldNumberOfPages);
                }
                // now update the new separator in the sibling position in the parent
                var newSeparator = siblingPage.GetKey(0);
                parentPage.SetKey(newSeparator, 1);

                return parentPage;
            }
            else // we aren't the leftmost item, so we will take from the page on our left
            {
                var siblingNum = parentPage.GetEntry(parentPage.LastSearchPosition - 1)->PageNumber;
                var siblingPage = GetReadOnlyPage(siblingNum);
                siblingPage = ModifyPage(siblingPage);
                if (siblingPage.PageType != page.PageType || (page.IsBranch && siblingPage.CollapsedLevels != page.CollapsedLevels))
                    return default; // we cannot steal from a leaf sibling if we are branch, or vice versa, or from a branch of a different height (sibling leaves always sit at the same depth)

                if (siblingPage.NumberOfTombstones > 0)
                    siblingPage.CompactTombstones();

                if (siblingPage.NumberOfEntries <= minNumberOfEntriesBeforeRebalance * 2)
                {
                    // we can merge both pages into a single one and still have enough over
                    siblingPage.ResetStartPosition();
                    Memory.Copy(
                        siblingPage.Pointer + siblingPage.StartPosition + (siblingPage.NumberOfEntries * sizeOfEntryInPage),
                        page.Pointer + page.StartPosition,
                        page.NumberOfEntries * sizeOfEntryInPage
                        );
                    oldNumberOfPages = siblingPage.NumberOfEntries;
                    siblingPage.NumberOfEntries += page.NumberOfEntries;
                    // we need to set the leftmost key in the entries we
                    // moved to the key of the page we are going to remove
                    // to avoid the smallest being injected into the sibling
                    // page, see RavenDB-9916
                    if (siblingPage.IsBranch)
                    {
                        siblingPage.SetKey(
                          parentPage.GetKey(parentPage.LastSearchPosition),
                          oldNumberOfPages);
                    }
                    siblingPage.CollapsedLevels = Math.Max(siblingPage.CollapsedLevels, page.CollapsedLevels);
                    FreePage(page.PageNumber);

                    // now fix parent ref, in this case, just removing it is enough
                    parentPage.RemoveEntry(parentPage.LastSearchPosition);

                    return parentPage;
                }
                // too big to just merge, let just take half of the sibling and move on
                var entriesToTake = (siblingPage.NumberOfEntries / 2);
                page.ResetStartPosition();

                if (page.IsBranch)
                {
                    // if we are a branch page, we copy items from our left we need to make
                    // sure that the implicit left entry is fixed. We do that by copying the
                    // entry our parent has for us as the leftmost entry for our current state,
                    // and then we copy the entries to our left
                    page.SetKey(parentPage.GetKey(parentPage.LastSearchPosition),0);
                }
                
                Memory.Move(page.Pointer + page.StartPosition + (entriesToTake * sizeOfEntryInPage),
                    page.Pointer + page.StartPosition,
                    entriesToTake * sizeOfEntryInPage);

                Memory.Copy(
                    page.Pointer + page.StartPosition,
                    siblingPage.Pointer + siblingPage.StartPosition + ((siblingPage.NumberOfEntries - entriesToTake) * sizeOfEntryInPage),
                    entriesToTake * sizeOfEntryInPage
                    );

                // we don't need to do any fix of the values themselves, because we take only the rightmost half
                // of the values from the left sibling and that doesn't include the [smallest] value by definition
                // RavenDB-9916

                page.NumberOfEntries += (ushort)entriesToTake;
                siblingPage.NumberOfEntries -= (ushort)entriesToTake;

                if (page.HasTombstonesBitmap)
                {
                    page.ClearTombstones();
                }

                // now update the new separator in the parent

                var newSeparator = page.GetKey(0);
                parentPage.SetKey(newSeparator, parentPage.LastSearchPosition);

                return parentPage;
            }
        }

        // parentPage is modifiable and positioned at page; page is freed
        private FixedSizeTreePage<TVal> RemoveChild(FixedSizeTreePage<TVal> page, FixedSizeTreePage<TVal> parentPage)
        {
            // fix the implicit less than ref
            if (parentPage.LastSearchPosition == 0
                // if we are 2 or less, we'll remove our entry and the parent page
                // will be rebalanced in turn, so we shouldn't modify the relevant
                // entry
                && parentPage.NumberOfEntries > 2) 
            {
                parentPage.NumberOfEntries--;
                // remove the first value
                parentPage.StartPosition += BranchEntrySize;
                // set the next value (now the first), to be smaller than everything
                parentPage.SetKey(TVal.MinValue, 0);
            }
            else
            {
                // need to remove from midway through. At any rate, we'll rebalance on next call
                parentPage.RemoveEntry(parentPage.LastSearchPosition);
            }
            FreePage(page.PageNumber);

            return parentPage;
        }

        /// <summary>
        /// The number of live keys from <paramref name="from"/> to <paramref name="to"/>, both included. A leaf inside the range
        /// adds its count from the page header; only the first and the last leaf are searched.
        /// </summary>
        internal long CountRange(TVal from, TVal to)
        {
            if (from > to)
                return 0;

            switch (Type)
            {
                case null:
                    return 0;
                case RootObjectType.EmbeddedFixedSizeTree:
                    var ptr = _parent.DirectRead(_treeName);
                    var embedded = (FixedSizeTreeHeader.Embedded*)ptr;
                    var data = ptr + sizeof(FixedSizeTreeHeader.Embedded);
                    return UpperBound(data, embedded->NumberOfEntries, to) - LowerBound(data, embedded->NumberOfEntries, from);
            }

            long count = 0;
            var lowerBound = from;
            var isLeafStart = false; // lowerBound is below every key of the leaf
            while (true)
            {
                LookupLeaf(lowerBound, out long pageNumber, out TVal nextLeafFirstKey);
                var leaf = GetReadOnlyPage(pageNumber);
                var isLastLeaf = nextLeafFirstKey == TVal.MaxValue || nextLeafFirstKey > to;

                if (isLeafStart && isLastLeaf == false)
                {
                    count += leaf.NumberOfActiveEntries;
                }
                else
                {
                    var entries = leaf.Pointer + leaf.StartPosition;
                    var first = isLeafStart ? 0 : LowerBound(entries, leaf.NumberOfEntries, lowerBound);
                    var last = isLastLeaf ? UpperBound(entries, leaf.NumberOfEntries, to) : leaf.NumberOfEntries;
                    count += leaf.CountActiveEntriesFrom(first) - leaf.CountActiveEntriesFrom(last);
                }

                if (isLastLeaf)
                    return count;

                lowerBound = nextLeafFirstKey;
                isLeafStart = true;
            }
        }

        // the position of the first entry that is not smaller than key
        private int LowerBound(byte* entries, int numberOfEntries, TVal key)
        {
            if (numberOfEntries == 0)
                return 0;
            var position = BinarySearch(entries, numberOfEntries, key, _entrySize);
            return _lastMatch > 0 ? position + 1 : position;
        }

        // the position of the first entry that is greater than key
        private int UpperBound(byte* entries, int numberOfEntries, TVal key)
        {
            if (numberOfEntries == 0)
                return 0;
            var position = BinarySearch(entries, numberOfEntries, key, _entrySize);
            return _lastMatch >= 0 ? position + 1 : position;
        }

        /// <summary>
        /// Removes the first leaf and all its entries in one step. 
        /// Fails when the tree is embedded or the root is the leaf.
        /// </summary>
        internal bool TryRemoveFirstLeaf()
        {
            ThrowIfReadOnly(_tx, "Cannot delete a value in a read only transaction");
            if (Type != RootObjectType.FixedSizeTree)
                return false;

            var page = FindPageFor(TVal.MinValue);
            if (_cursor.Count == 0)
                return false; // the root is the leaf

            _changes++;
            _rightmostLeafPageNumber = -1;
            using (ModifyLargeHeader(out FixedSizeTreeHeader.Large* header))
            {
                header->NumberOfEntries -= page.NumberOfActiveEntries;
            }

            page = RemoveChild(page, ModifyPage(_cursor.Pop()));
            while (page.IsValid)
            {
                page = RebalancePage(page);
            }

            ValidateTree();
            return true;
        }

        private FixedSizeTreePage<TVal> RebalanceRootPage(FixedSizeTreePage<TVal> page)
        {
            FixedSizeTreeHeader.Large* largeHeader;

            if (page.IsBranch)
            {
                // can't proceed here
                if (page.NumberOfEntries != 1)
                    return default;
                // can just replace the child and use my own page
                var childPage = page.GetEntry(0)->PageNumber;
                var rootPageNum = page.PageNumber;
                System.Diagnostics.Debug.Assert(_tx.IsDirty(page.PageNumber));
                Memory.Copy(page.Pointer, GetReadOnlyPage(childPage).Pointer, Constants.Storage.PageSize);
                page.PageNumber = rootPageNum; //overwritten by copy
                page.CollapsedLevels = 0; // levels are owed to siblings, the root has none

                // the root just turned from a branch into whatever the child was
                page.RefreshEntrySize();

                using (ModifyLargeHeader(out largeHeader))
                {
                    largeHeader->Depth--;
                }

                FreePage(childPage);
                return page;
            }

            // here we are a leaf root page
            largeHeader = (FixedSizeTreeHeader.Large*)_parent.DirectRead(_treeName);

            if (largeHeader->NumberOfEntries <= _maxEmbeddedEntries)
            {
                System.Diagnostics.Debug.Assert(page.IsLeaf);

                // the embedded layout has no room for tombstones, so the entries have to be moved together first
                if (page.NumberOfTombstones > 0)
                    page.CompactTombstones();

                System.Diagnostics.Debug.Assert(page.NumberOfEntries == largeHeader->NumberOfEntries);

                // and small enough to fit, converting to embedded
                using (_parent.DirectAdd(_treeName,
                    sizeof(FixedSizeTreeHeader.Embedded) + (_entrySize * page.NumberOfEntries),
                    out var ptr))
                {
                    var header = (FixedSizeTreeHeader.Embedded*)ptr;
                    header->RootObjectType = RootObjectType.EmbeddedFixedSizeTree;
                    header->ValueSize = _valSize;
                    header->NumberOfEntries = (byte)page.NumberOfEntries;

                    Memory.Copy(ptr + sizeof(FixedSizeTreeHeader.Embedded),
                        page.Pointer + page.StartPosition,
                        (_entrySize * page.NumberOfEntries));
                }

                // side effect, this updates the number of pages in the 
                // large fixed size tree header, so we disable this to avoid 
                // reverting to a large (and empty) fixed size tree
                FreePage(page.PageNumber, modifyPageCount: false);
            }
            return default;
        }

        private bool RemoveEmbeddedEntry(TVal key)
        {
            byte* ptr = _parent.DirectRead(_treeName);
            var header = (FixedSizeTreeHeader.Embedded*)ptr;
            var startingEntryCount = header->NumberOfEntries;
            var pos = BinarySearch(ptr + sizeof(FixedSizeTreeHeader.Embedded), startingEntryCount, key, _entrySize);
            if (_lastMatch != 0)
            {
                return false; // not here, nothing to do
            }
            if (startingEntryCount == 1)
            {
                // only single entry, just remove it
                _parent.Delete(_treeName);
                return true;
            }

            using (_tx.Allocator.Allocate(Constants.Storage.PageSize, out ByteString tmp))
            {
                tmp.Clear();
                int srcCopyStart = pos * _entrySize + sizeof(FixedSizeTreeHeader.Embedded);
                byte* tmpPtr = tmp.Ptr;
                Memory.Copy(tmpPtr, ptr, srcCopyStart);
                Memory.Copy(tmpPtr + srcCopyStart, ptr + srcCopyStart + _entrySize, (header->NumberOfEntries - pos - 1) * _entrySize);

                var newDataSize = sizeof(FixedSizeTreeHeader.Embedded) + ((startingEntryCount - 1) * _entrySize);

                using (_parent.DirectAdd(_treeName, newDataSize, out byte* addPtr))
                {
                    Memory.Copy(addPtr, tmpPtr, newDataSize);

                    header = (FixedSizeTreeHeader.Embedded*)addPtr;
                    header->NumberOfEntries--;
                    header->ValueSize = _valSize;
                    header->RootObjectType = RootObjectType.EmbeddedFixedSizeTree;
                }
                return true;
            }
        }

        public byte* ReadPtr(TVal key, out int size)
        {
            byte* ptr;
            switch (Type)
            {
                case null:
                    size = 0;
                    return null;

                case RootObjectType.EmbeddedFixedSizeTree:
                    ptr = _parent.DirectRead(_treeName);
                    var header = (FixedSizeTreeHeader.Embedded*)ptr;
                    var dataStart = ptr + sizeof(FixedSizeTreeHeader.Embedded);
                    var pos = BinarySearch(dataStart, header->NumberOfEntries, key, _entrySize);
                    if (_lastMatch != 0)
                        goto case null;
                    
                    ptr = dataStart + (pos * _entrySize) + sizeof(long);
                    break;

                case RootObjectType.FixedSizeTree:
                    var largePtr = (FixedSizeTreeHeader.Large*)_parent.DirectRead(_treeName);

                    var page = GetReadOnlyPage(largePtr->RootPageNumber);
                    while (page.IsLeaf == false)
                    {
                        BinarySearch(ref page, key);
                        if (page.LastMatch < 0 && page.LastSearchPosition > 0)
                            page.LastSearchPosition--;
                        var childPageNumber = page.GetEntry(page.LastSearchPosition)->PageNumber;
                        page = GetReadOnlyPage(childPageNumber);
                    }
                    dataStart = page.Pointer + page.StartPosition;

                    BinarySearch(ref page, key);
                    if (_lastMatch != 0 || page.IsTombstoned(page.LastSearchPosition))
                        goto case null;

                    ptr = dataStart + (page.LastSearchPosition * _entrySize) + sizeof(long);
                    break;

                default:
                    throw new ArgumentOutOfRangeException(Type?.ToString());
            }

            size = _valSize;
            return ptr;
        }

        public bool TryRead(TVal key, out ReadOnlySpan<byte> data)
        {
            var ptr = ReadPtr(key, out int size);
            if (ptr == null)
            {
                data = ReadOnlySpan<byte>.Empty;
                return false;
            }

            data = new ReadOnlySpan<byte>(ptr, size);
            return true;
        }

        public ByteStringContext.ExternalScope Read(TVal key, out Slice slice)
        {
            var ptr = ReadPtr(key, out int size);
            if (ptr == null)
            {
                slice = new Slice();
                return new ByteStringContext<ByteStringMemoryCache>.ExternalScope();
            }

            return Slice.External(_tx.Allocator, ptr, size, out slice);
        }

        public IFixedSizeIterator Iterate(bool prefetch = false)
        {
            switch (Type)
            {
                case null:
                    return NullIterator.Instance;
                case RootObjectType.EmbeddedFixedSizeTree:
                    return new EmbeddedIterator(this);
                case RootObjectType.FixedSizeTree:
                    return new LargeIterator(this, prefetch);
                default:
                    throw new ArgumentOutOfRangeException(Type?.ToString());
            }
        }

        public long NumberOfEntries
        {
            get
            {
                var header = _parent.DirectRead(_treeName);
                if (header == null)
                    return 0;

                var flags = ((FixedSizeTreeHeader.Embedded*)header)->RootObjectType;
                switch (flags)
                {
                    case RootObjectType.EmbeddedFixedSizeTree:
                        return ((FixedSizeTreeHeader.Embedded*)header)->NumberOfEntries;
                    case RootObjectType.FixedSizeTree:
                        return ((FixedSizeTreeHeader.Large*)header)->NumberOfEntries;
                }

                throw new ArgumentOutOfRangeException(Type?.ToString());
            }
        }


        public long PageCount
        {
            get
            {
                var header = _parent.DirectRead(_treeName);
                if (header == null)
                    return 0;

                var flags = ((FixedSizeTreeHeader.Embedded*)header)->RootObjectType;
                switch (flags)
                {
                    case RootObjectType.EmbeddedFixedSizeTree:
                        return 1;
                    case RootObjectType.FixedSizeTree:
                        return ((FixedSizeTreeHeader.Large*)header)->PageCount;
                }

                throw new ArgumentOutOfRangeException(Type?.ToString());
            }
        }

        public bool FreeSpaceTree { get; set; }
        public Tree Parent => _parent;
        public ushort ValueSize => _valSize;

        public int Depth
        {
            get
            {
                var header = _parent.DirectRead(_treeName);
                if (header == null)
                    return 0;

                var flags = ((FixedSizeTreeHeader.Embedded*)header)->RootObjectType;
                switch (flags)
                {
                    case RootObjectType.EmbeddedFixedSizeTree:
                        return 0;
                    case RootObjectType.FixedSizeTree:
                        return ((FixedSizeTreeHeader.Large*)header)->Depth;
                }
                
                throw new ArgumentOutOfRangeException(Type?.ToString());
            }
        }

        [Conditional("DEBUG")]
        public void DebugRenderAndShow()
        {
            DebugStuff.RenderAndShow_FixedSizeTree(_tx, this);
        }

        private FixedSizeTreeHeader.Large* _cachedLargeHeader;
        private long _cachedLargeHeaderVersion;

        private Tree.DirectAddScope ModifyLargeHeader(out FixedSizeTreeHeader.Large* largeHeader)
        {
            // in a write transaction, the pointer to the FST header is valid as long as the parent tree didn't change
            // this allows us to safe the cost of a DirectAdd calls on the parent tree each time
            if (_cachedLargeHeader != null && _cachedLargeHeaderVersion == _parent.StructureVersion)
            {
                largeHeader = _cachedLargeHeader;
                return new Tree.DirectAddScope(_parent);
            }

            var largeHeaderScope = _parent.DirectAdd(_treeName, sizeof(FixedSizeTreeHeader.Large), out var ptr);

            largeHeader = (FixedSizeTreeHeader.Large*)ptr;
            _cachedLargeHeader = largeHeader;
            _cachedLargeHeaderVersion = _parent.StructureVersion; 

            return largeHeaderScope;
        }

        public override string ToString()
        {
            return Name.ToString();
        }

        public long GetNumberOfEntriesAfter(TVal value, out long totalCount, Stopwatch overallDuration, EstimationAccuracy accuracy)
        {
            totalCount = NumberOfEntries;
            if (totalCount == 0)
                return 0;

            if (Type.HasValue == false)
                return 0;

            if (Type.Value == RootObjectType.EmbeddedFixedSizeTree)
            {
                using (var it = (EmbeddedIterator)Iterate())
                {
                    if (it.Seek(value) == false)
                        return 0;

                    return it.NumberOfEntriesLeft;
                }
            }

            var page = FindPageFor(value);
            if (page.LastMatch >= 0)
                page.LastSearchPosition++;

            var state = new RemainingNumberOfEntriesState { Start = overallDuration, EstimationAccuracy = accuracy };
            var maxDepth = _cursor.Count + 1;
            var count = GetRemainingNumberOfEntriesFor(page, maxDepth, maxDepth, ref state);
            while (_cursor.TryPop(out page))
            {
                System.Diagnostics.Debug.Assert(page.IsBranch);
                page.LastSearchPosition++;

                if (page.LastSearchPosition == page.NumberOfEntries)
                    continue;

                var depth = _cursor.Count + 1;
                long recursivePageCount = GetRemainingNumberOfEntriesFor(page, depth, maxDepth, ref state);
                count += recursivePageCount;
            }

            if (state.EstimatedAmount && count > NumberOfEntries)
            {
                // this can happen if the estimated amount is wildly off the actual amount 
                return NumberOfEntries - state.NonEstimatedAmount;
            }

            return count;
        }

        private struct RemainingNumberOfEntriesState
        {
            public bool EstimatedAmount;
            public long NonEstimatedAmount;
            public Stopwatch Start;
            public EstimationAccuracy EstimationAccuracy;
        }

        private long GetRemainingNumberOfEntriesFor(FixedSizeTreePage<TVal> page, int depth, int maxDepth, ref RemainingNumberOfEntriesState state)
        {
            if (page.IsLeaf)
            {
                int entries = page.CountActiveEntriesFrom(page.LastSearchPosition);
                state.NonEstimatedAmount += entries;
                return entries;
            }

            if (page.IsBranch == false) 
                throw new InvalidOperationException("Should not happen!");

            if ((state.EstimationAccuracy == EstimationAccuracy.EstimateIfLongRunning && state.Start.Elapsed > TimeSpan.FromSeconds(1)) 
                || state.EstimationAccuracy == EstimationAccuracy.Estimated)
            {
                state.EstimatedAmount = true;
                return EstimateRemainingEntriesFor(page, depth, maxDepth, ref state).Count;
            }

            long count = 0;
            while (page.LastSearchPosition < page.NumberOfEntries)
            {
                var entry = page.GetEntry(page.LastSearchPosition);
                var childPage = GetReadOnlyPage(entry->PageNumber);
                count += GetRemainingNumberOfEntriesFor(childPage, depth + 1, maxDepth, ref state);
                page.LastSearchPosition++;
            }

            return count;
        }

        private (long Count, int ReachedDepth) EstimateRemainingEntriesFor(FixedSizeTreePage<TVal> page, int currentDepth, int maxDepth, ref RemainingNumberOfEntriesState state)
        {
            if (page.IsLeaf)
            {
                // siblings can be leaves after a branch collapses
                var activeEntriesInPage = page.NumberOfActiveEntries;
                state.NonEstimatedAmount += activeEntriesInPage;
                return (activeEntriesInPage, currentDepth - 1);
            }

            var lastEntry = page.GetEntry(page.NumberOfEntries - 1);
            var lastPage = GetReadOnlyPage(lastEntry->PageNumber);

            long totalEstimate = 0;

            if (lastPage.IsLeaf)
            {
                var activeEntriesInLastPage = lastPage.NumberOfActiveEntries;
                totalEstimate += activeEntriesInLastPage;
                state.NonEstimatedAmount += activeEntriesInLastPage;
                var reachedDepth = currentDepth;

                if (page.LastSearchPosition >= page.NumberOfEntries - 1)
                    return (totalEstimate, currentDepth);

                var firstEntry = page.GetEntry(page.LastSearchPosition);
                var firstPage = GetPageHeader(firstEntry->PageNumber);
                if (firstPage.PageType == FixedSizeTreePageFlags.Leaf)
                {
                    // assuming that all entries are leafs
                    // apply this estimate to all previous leafs
                    totalEstimate += (long)firstPage.NumberOfActiveEntries * (page.NumberOfEntries - page.LastSearchPosition - 1);
                }
                else
                {
                    // mix of leafs and branches
                    while (page.LastSearchPosition < page.NumberOfEntries - 1)
                    {
                        var entry = page.GetEntry(page.LastSearchPosition);
                        var childPage = GetReadOnlyPage(entry->PageNumber);
                        var childEstimate = EstimateRemainingEntriesFor(childPage, currentDepth + 1, maxDepth, ref state);
                        totalEstimate += childEstimate.Count;
                        reachedDepth = Math.Max(reachedDepth, childEstimate.ReachedDepth);

                        page.LastSearchPosition++;
                    }
                }

                return (totalEstimate, reachedDepth);
            }

            int index;

            // iterate backwards from the last entry (right-to-left).
            // in a less balanced tree, the right-most branches might be shallower or 
            // contain fewer entries than the "steady" branches on the left.
            var currentPage = lastPage;
            for (index = page.NumberOfEntries - 1; index >= page.LastSearchPosition; index--)
            {
                var estimate = EstimateRemainingEntriesFor(currentPage, currentDepth + 1, maxDepth, ref state);
                totalEstimate += estimate.Count;

                // check if this branch reaches the full expected depth (maxDepth - 1).
                // if it does, we assume we have reached the "steady state" of the tree.
                // instead of iterating through the remaining (left-side) pages individually,
                // we can break here and use this "full" branch to extrapolate the count 
                // for all preceding branches, significantly improving performance.
                if (estimate.ReachedDepth == maxDepth - 1)
                {
                    // move to the left neighbor to use as sample
                    index--;

                    if (index >= page.LastSearchPosition)
                    {
                        var steadyEntry = page.GetEntry(index);
                        var steadyBranchPage = GetReadOnlyPage(steadyEntry->PageNumber);

                        var steadyBranchEstimate = EstimateRemainingEntriesFor(steadyBranchPage, currentDepth + 1, maxDepth, ref state);

                        // apply this estimate to itself and all previous branches
                        long remainingEntries = index - page.LastSearchPosition + 1;
                        totalEstimate += steadyBranchEstimate.Count * remainingEntries;
                    }
                    break;
                }

                if (index > page.LastSearchPosition)
                {
                    var nextEntry = page.GetEntry(index - 1);
                    currentPage = GetReadOnlyPage(nextEntry->PageNumber);
                }
            }

            return (totalEstimate, currentDepth);
        }

        internal void SetNewPageAllocator(NewPageAllocator newPageAllocator)
        {
            System.Diagnostics.Debug.Assert(newPageAllocator != null);

            _newPageAllocator = newPageAllocator;
        }
        
        void IDisposable.Dispose()
            {
                if (_cursor != null)
                {
                    var cursor = _cursor;
                    _cursor = null;
        
                    cursor.Clear();
                    CursorObjectPool.Free(cursor);
                }
            }
    }

    public enum EstimationAccuracy
    {
        EstimateIfLongRunning,
        Exact,
        Estimated
    }
}
