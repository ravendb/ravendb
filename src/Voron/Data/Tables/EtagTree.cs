using System;
using System.Collections;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Sparrow.Server;
using Sparrow.Server.Utils;
using Voron.Data.Fixed;
using Voron.Exceptions;
using Voron.Impl;

namespace Voron.Data.Tables
{
    /// <summary>
    /// A fixed size index whose keys only grow (etags), with a delete buffer. A delete of a key whose leaf is cold adds the key
    /// to the buffer instead of writing that leaf, and every read skips the keys in the buffer. Their entries stay in the index,
    /// with storage ids that may be stale, until a drain removes them in key order.
    /// Both trees are in the same transaction, so a reader always sees them consistently.
    /// </summary>
    public readonly unsafe struct EtagTree
    {
        internal const string DeleteBufferSuffix = "/DeleteBuffer";
        internal const string DeleteBufferAllocatorSuffix = "/DeleteBuffer/Allocation";

        private readonly FixedSizeTree _index;
        private readonly FixedSizeTree _buffer;
        private readonly Slice _allocatorName;

        internal EtagTree(FixedSizeTree index, FixedSizeTree buffer, Slice allocatorName)
        {
            Debug.Assert(buffer.ValueSize == 0);
            Debug.Assert(allocatorName.HasValue, "the index definition never went through DefineFixedSizeIndex");
            _index = index;
            _buffer = buffer;
            _allocatorName = allocatorName;
        }

        internal FixedSizeTree Index => _index;

        internal FixedSizeTree DeleteBuffer => _buffer;

        public Slice Name => _index.Name;

        public long NumberOfEntries => _index.NumberOfEntries - _buffer.NumberOfEntries;

        public long NumberOfBufferedDeletes => _buffer.NumberOfEntries;

        public FixedSizeTree.IFixedSizeIterator Iterate(bool prefetch = false)
        {
            var it = _index.Iterate(prefetch);
            if (_buffer.NumberOfEntries == 0)
                return it;
            return new MaskedIterator(it, _buffer);
        }

        public bool Contains(long key)
        {
            return _index.Contains(key) && IsBuffered(key) == false;
        }

        public ByteStringContext.ExternalScope Read(long key, out Slice slice)
        {
            if (IsBuffered(key))
            {
                slice = default;
                return default;
            }

            return _index.Read(key, out slice);
        }

        private bool IsBuffered(long key) => _buffer.NumberOfEntries != 0 && _buffer.Contains(key);

        public long GetNumberOfEntriesAfter(long value, out long totalCount, Stopwatch overallDuration, EstimationAccuracy accuracy)
        {
            var entries = _index.GetNumberOfEntriesAfter(value, out totalCount, overallDuration, accuracy);
            if (_buffer.NumberOfEntries == 0)
                return entries;

            entries -= _buffer.GetNumberOfEntriesAfter(value, out var buffered, overallDuration, accuracy);
            totalCount -= buffered;
            return Math.Max(0, entries);
        }

        /// <summary>Adds the key, or overwrites its value. True when the key was not in the index (or only in the buffer).</summary>
        public bool Add(long key, Slice value)
        {
            if (_index.Add(key, value))
                return true;

            // the entry was there: a live key we just overwrote, or a deleted key that comes back
            if (_buffer.NumberOfEntries == 0)
                return false;
            EnsureBufferAllocator(); // the delete may free a buffer page
            return _buffer.Delete(key);
        }

        /// <summary>
        /// Deletes the key. A buffered delete does not check that the key is in the index; the drain does.
        /// False when the key is known to be missing. A <paramref name="direct"/> delete never uses the buffer: a range delete in
        /// key order writes each leaf once anyway.
        /// </summary>
        public bool Delete(long key, bool direct = false)
        {
            if (direct ||
                _index.LookupLeaf(key, out long leaf, out _) != FixedSizeTree.LeafLookup.NotRead ||
                IsHot(_index.Llt, leaf))
            {
                return _index.Delete(key);
            }

            return Buffer(key);
        }

        /// <summary>The buffer allocates from, and frees to, its own sections.</summary>
        internal void EnsureBufferAllocator()
        {
            if (_buffer.HasNewPageAllocator == false)
                _buffer.SetNewPageAllocator(new NewPageAllocator(_index.Llt, _index.Parent, _allocatorName));
        }

        internal static bool IsHot(LowLevelTransaction llt, long page) => llt.IsDirty(page) || llt.IsInScratch(page);

        /// <summary>Removes all the buffered deletes from the index.</summary>
        public void Drain()
        {
            if (_buffer.NumberOfEntries == 0)
                return;

            Apply(long.MaxValue);
        }

        public void ValidateTree_Forced()
        {
            _index.ValidateTree_Forced();
            _buffer.ValidateTree_Forced();
        }

        public override string ToString() => $"{Name} ({NumberOfEntries:#,#;;0} entries, {NumberOfBufferedDeletes:#,#;;0} buffered deletes)";

        // about 16 buffered keys per index leaf
        internal const int IndexPagesPerBufferPage = 64;

        // growing the buffer writes about two pages, so applying keys in up to two cold leaves costs no more
        internal const int MaxColdLeavesToApplyInsteadOfGrowing = 2;

        [ThreadStatic]
        internal static long? MaxPagesForTesting;

        private long MaxPages => MaxPagesForTesting ?? Math.Max(NewPageAllocator.NumberOfPagesInSection, _index.PageCount / IndexPagesPerBufferPage);

        /// <summary>Adds the key to the buffer. False when it is already there.</summary>
        private bool Buffer(long key)
        {
            EnsureBufferAllocator();
            while (true)
            {
                switch (_buffer.TryAddWithoutGrowing(key, out long leafPageNumber))
                {
                    case FixedSizeTree.AddWithoutGrowingResult.Added:
                        return true;
                    case FixedSizeTree.AddWithoutGrowingResult.AlreadyExists:
                        return false;
                }

                // the buffer would grow: each pass that tries again removed keys, or cleared a drain that had none left
                if (MadeRoomBeforeGrowing(leafPageNumber) == false)
                    return _buffer.Add(key);
            }
        }

        /// <summary>True when the add should be tried again, false when the buffer should grow.</summary>
        private bool MadeRoomBeforeGrowing(long leafPageNumber)
        {
            if (ApplyHotKeys(leafPageNumber))
                return true;

            if (_buffer.Type == RootObjectType.EmbeddedFixedSizeTree)
                return false; // the buffer moves from embedded to its first page

            var tx = _index.Llt.Transaction;
            var pages = _buffer.PageCount;
            var maxPages = MaxPages;
            var hasUpTo = tx.TryGetPendingEtagDrain(_buffer, out long upTo);
            if (pages + 1 > maxPages) // a split needs a new page, and the buffer is full
            {
                if (hasUpTo == false)
                    upTo = PrepareDrain();
                // the drain includes at least one key; if the keys below it are already gone, it removes nothing and is
                // cleared, so the next pass scans the buffer again
                Apply(upTo);
                return true;
            }

            if (pages + 1 == maxPages && hasUpTo == false) // this split takes the last page
                PrepareDrain();

            return false;
        }

        // a buffer leaf holds 1,000 keys next to its tombstone bitmap, the embedded buffer 128
        private const int MaxKeysInBufferLeaf = 1024;

        /// <summary>
        /// Applies the keys of the buffer leaf (or of the embedded buffer) whose index leaves are hot. If there are none, and the
        /// keys are in at most <see cref="MaxColdLeavesToApplyInsteadOfGrowing"/> index leaves, applies them all instead of
        /// growing. True when it applied any.
        /// </summary>
        [SkipLocalsInit]
        private bool ApplyHotKeys(long leafPageNumber)
        {
            // a copy, because removing keys from the buffer changes the leaf
            Span<long> keys = stackalloc long[MaxKeysInBufferLeaf];
            var count = _buffer.CopyLeafKeys(leafPageNumber, keys);
            keys = keys[..count];

            var llt = _index.Llt;
            bool applied = false;
            int coldLeaves = 0;
            long nextLeafFirstKey = long.MinValue;
            bool isHot = false;
            foreach (long key in keys)
            {
                if (key >= nextLeafFirstKey) // the keys are sorted, so the keys of an index leaf are next to each other
                {
                    isHot = // here we try to get the leaf page number *without* touching it
                            _index.LookupLeaf(key, out long indexLeaf, out nextLeafFirstKey) != FixedSizeTree.LeafLookup.NotRead ||
                            IsHot(llt, indexLeaf); // check if the leaf is hot without reading it
                    if (isHot == false)
                        coldLeaves++;
                }

                if (isHot)
                {
                    RemoveFromIndexAndBuffer(key);
                    applied = true;
                }
            }

            // the hot keys made room, so the cold leaves stay buffered and collect more deletes
            if (applied || coldLeaves > MaxColdLeavesToApplyInsteadOfGrowing)
                return applied;

            // no key was hot, so none was removed: all of them are cold
            foreach (long key in keys)
            {
                RemoveFromIndexAndBuffer(key);
            }

            return true;
        }

        /// <summary>
        /// Finds the index leaves of the lowest buffered keys, up to half of the buffer (at least one key), and starts reading
        /// them. Whole index leaves are taken, so a drain writes each of them once. Returns the drain's exclusive upper bound,
        /// which stays pending in the transaction until the drain is applied.
        /// </summary>
        [SkipLocalsInit]
        internal long PrepareDrain()
        {
            const int PrefetchBatchSize = 1024;

            var llt = _index.Llt;
            var half = _buffer.NumberOfEntries / 2;
            long* leaves = stackalloc long[PrefetchBatchSize];
            int leavesCount = 0;
            long covered = 0;
            long nextLeafFirstKey = long.MinValue;
            long upTo = long.MaxValue;

            using (var it = _buffer.Iterate())
            {
                if (it.Seek(long.MinValue))
                {
                    do
                    {
                        long key = it.CurrentKey;
                        if (key >= nextLeafFirstKey)
                        {
                            if (covered > 0 && covered >= half)
                            {
                                upTo = key;
                                break;
                            }

                            // a hot leaf is read from scratch, prefetching its data file copy is wasted
                            if (_index.LookupLeaf(key, out long indexLeaf, out nextLeafFirstKey) == FixedSizeTree.LeafLookup.NotRead &&
                                IsHot(llt, indexLeaf) == false)
                            {
                                leaves[leavesCount++] = indexLeaf;
                                if (leavesCount == PrefetchBatchSize)
                                {
                                    Prefetch(llt, leaves, leavesCount);
                                    leavesCount = 0;
                                }
                            }
                        }

                        covered++;
                    } while (it.MoveNext());
                }
            }

            Prefetch(llt, leaves, leavesCount);
            llt.Transaction.SetPendingEtagDrain(this, upTo);
            return upTo;

            static void Prefetch(LowLevelTransaction llt, long* pages, int count)
            {
                if (count == 0)
                    return;
                count = Sorting.SortAndRemoveDuplicates(pages, count); // the pager merges adjacent pages into one read
                llt.DataPager.MaybePrefetchMemory(llt.DataPagerState, new PagesEnumerator(pages, count));
            }
        }

        /// <summary>Removes the buffered keys below <paramref name="upTo"/> from the index and the buffer, in key order.</summary>
         [SkipLocalsInit]
         internal int Apply(long upTo)
        {
            _index.Llt.Transaction.ClearPendingEtagDrain(_buffer);
            EnsureBufferAllocator();

            // one buffer leaf at a time: the removed keys are the lowest, so the first leaf is always the next one
            Span<long> keys = stackalloc long[MaxKeysInBufferLeaf];
            int removed = 0;
            while (_buffer.NumberOfEntries != 0)
            {
                _buffer.LookupLeaf(long.MinValue, out long firstLeaf, out _);
                var count = _buffer.CopyLeafKeys(firstLeaf, keys);

                int inRange = 0;
                while (inRange < count && keys[inRange] < upTo)
                {
                    if (_index.Delete(keys[inRange]) == false)
                        ThrowBufferedKeyNotInIndex(keys[inRange]);
                    inRange++;
                }

                removed += inRange;
                if (inRange == 0)
                    break;

                if (inRange == count && _buffer.TryRemoveFirstLeaf())
                    continue; // the whole leaf is applied, dropped in one step

                // the leaf holds upTo, or it is the only one
                foreach (long key in keys[..inRange])
                    _buffer.Delete(key);

                if (inRange < count)
                    break;
            }

            return removed;
        }

        private void RemoveFromIndexAndBuffer(long key)
        {
            if (_index.Delete(key) == false)
                ThrowBufferedKeyNotInIndex(key);
            _buffer.Delete(key);
        }

        [DoesNotReturn]
        private void ThrowBufferedKeyNotInIndex(long key)
        {
            throw new VoronErrorException($"Invalid index {_index.Name}: the delete buffer has the key {key}, but the index does not");
        }

        private struct PagesEnumerator(long* pages, int count) : IEnumerator<long>
        {
            private int _index = -1;

            public bool MoveNext() => ++_index < count;

            public long Current => pages[_index];

            object IEnumerator.Current => Current;

            public void Reset() => _index = -1;

            public void Dispose()
            {
            }
        }

        /// <summary>
        /// Steps through the index and skips the keys that are in the buffer. The buffer iterator follows the index iterator in
        /// the same direction, so a step costs O(1) more; a change of direction seeks the buffer again.
        /// </summary>
        private sealed class MaskedIterator : FixedSizeTree.IFixedSizeIterator
        {
            private readonly FixedSizeTree.IFixedSizeIterator _index;
            private readonly FixedSizeTree _bufferTree;
            private FixedSizeTree.IFixedSizeIterator _buffer;
            private Direction _direction;
            private bool _bufferHasCurrent;

            private enum Direction
            {
                None,
                Forward,
                Backward
            }

            public MaskedIterator(FixedSizeTree.IFixedSizeIterator index, FixedSizeTree bufferTree)
            {
                _index = index;
                _bufferTree = bufferTree;
            }

            private FixedSizeTree.IFixedSizeIterator BufferIterator => _buffer ??= _bufferTree.Iterate();

            private bool IsBufferedGoingForward(long key)
            {
                if (_direction != Direction.Forward)
                {
                    _direction = Direction.Forward;
                    _bufferHasCurrent = BufferIterator.Seek(key);
                }
                else if (_bufferHasCurrent && _buffer.CurrentKey < key)
                {
                    _bufferHasCurrent = _buffer.MoveNext();
                    if (_bufferHasCurrent && _buffer.CurrentKey < key)
                        _bufferHasCurrent = _buffer.Seek(key);
                }

                return _bufferHasCurrent && _buffer.CurrentKey == key;
            }

            private bool IsBufferedGoingBackward(long key)
            {
                if (_direction != Direction.Backward)
                {
                    _direction = Direction.Backward;
                    _bufferHasCurrent = BufferIterator.SeekBackward(key);
                }
                else if (_bufferHasCurrent && _buffer.CurrentKey > key)
                {
                    _bufferHasCurrent = _buffer.MovePrev();
                    if (_bufferHasCurrent && _buffer.CurrentKey > key)
                        _bufferHasCurrent = _buffer.SeekBackward(key);
                }

                return _bufferHasCurrent && _buffer.CurrentKey == key;
            }

            private bool SkipBufferedForward()
            {
                while (IsBufferedGoingForward(_index.CurrentKey))
                {
                    if (_index.MoveNext() == false)
                        return false;
                }

                return true;
            }

            private bool SkipBufferedBackward()
            {
                while (IsBufferedGoingBackward(_index.CurrentKey))
                {
                    if (_index.MovePrev() == false)
                        return false;
                }

                return true;
            }

            public bool Seek(long key) => _index.Seek(key) && SkipBufferedForward();

            public bool SeekBackward(long key) => _index.SeekBackward(key) && SkipBufferedBackward();

            public bool SeekToLast() => _index.SeekToLast() && SkipBufferedBackward();

            public bool MoveNext() => _index.MoveNext() && SkipBufferedForward();

            public bool MovePrev() => _index.MovePrev() && SkipBufferedBackward();

            public long CurrentKey => _index.CurrentKey;

            public byte* ValuePtr(out int valueSize) => _index.ValuePtr(out valueSize);

            public ByteStringContext.Scope Value(out Slice slice) => _index.Value(out slice);

            public ValueReader CreateReaderForCurrent() => _index.CreateReaderForCurrent();

            /// <summary>
            /// Skips <paramref name="count"/> entries that are not buffered. The index skips quickly over whole pages; then the
            /// buffered keys in the range it passed are counted, and skipped as well.
            /// </summary>
            public bool Skip(long count)
            {
                while (count != 0)
                {
                    long from = _index.CurrentKey;
                    if (_index.Skip(count) == false)
                        return false;
                    long to = _index.CurrentKey;
                    count = count > 0 ? CountBuffered(from + 1, to) : -CountBuffered(to, from - 1);
                }

                return true;
            }

            private long CountBuffered(long from, long to)
            {
                _direction = Direction.None; // the index jumped, so the buffer iterator seeks again on the next step
                return _bufferTree.CountRange(from, to);
            }

            public void Dispose()
            {
                _index.Dispose();
                _buffer?.Dispose();
            }
        }
    }
}
