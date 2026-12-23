using System;
using System.Collections;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using Sparrow;
using Sparrow.Server;
using Sparrow.Utils;

namespace Voron.Data.Fixed
{
    public unsafe partial class FixedSizeTree<TVal>
    {
        public interface IFixedSizeIterator : IDisposable
        {
            bool SeekToLast();
            bool Seek(TVal key);
            bool SeekBackward(TVal key);
            TVal CurrentKey { get; }
            byte* ValuePtr(out int valueSize);
            ByteStringContext.Scope Value(out Slice slice);
            bool MoveNext();
            bool MovePrev();

            ValueReader CreateReaderForCurrent();

            bool Skip(long count);
        }

        public sealed class NullIterator : IFixedSizeIterator
        {
            public static readonly NullIterator Instance = new ();
            public bool SeekToLast()
            {
                return false;
            }

            public bool Seek(TVal key)
            {
                return false;
            }

            public bool SeekBackward(TVal key)
            {
                return false;
            }

            public TVal CurrentKey { get { throw new InvalidOperationException("Invalid position, cannot read past end of tree"); } }
            public Slice Value { get { throw new InvalidOperationException("Invalid position, cannot read past end of tree"); } }

            ByteStringContext.Scope IFixedSizeIterator.Value(out Slice slice)
            {
                slice = new Slice();
                return new ByteStringContext<ByteStringMemoryCache>.Scope();
            }

            byte* IFixedSizeIterator.ValuePtr(out int valueSize)
            {
                valueSize = 0;
                return null;
            }

            public bool MoveNext()
            {
                return false;
            }

            public bool MovePrev()
            {
                return false;
            }

            public void Dispose()
            {
            }

            public ValueReader CreateReaderForCurrent()
            {
                throw new InvalidOperationException("No current page");
            }

            public bool Skip(long count)
            {
                return false;
            }
        }

        public sealed class EmbeddedIterator : IFixedSizeIterator
        {
            private readonly FixedSizeTree<TVal> _fst;
            private readonly ByteStringContext _allocator;
            private long _pos;
            private FixedSizeTreeHeader.Embedded* _header;
            private byte* _dataStart;
            private int _changesAtStart;
            private int _parentChangesAtStart;
            private bool _disposed;

            public EmbeddedIterator(FixedSizeTree<TVal> fst)
            {
                _fst = fst;
                _allocator = fst._tx.Allocator;
                Reuse(_fst._parent.DirectRead(_fst._treeName));
            }

            internal void Reuse(byte* header)
            {
                _disposed = false;
                _changesAtStart = _fst._changes;
                _parentChangesAtStart = _fst._parent.Changes;
                _pos = 0;
                _header = (FixedSizeTreeHeader.Embedded*)header;
                _dataStart = header + sizeof(FixedSizeTreeHeader.Embedded);
            }

            public bool SeekToLast()
            {
                System.Diagnostics.Debug.Assert(_disposed == false, "The iterator was disposed");
                if (_header == null)
                    return false;
                AssertParentNotModified();
                _pos = _header->NumberOfEntries - 1;
                return true;
            }

            public bool Seek(TVal key)
            {
                System.Diagnostics.Debug.Assert(_disposed == false, "The iterator was disposed");
                if (_header == null)
                    return false;
                AssertParentNotModified();
                _pos = _fst.BinarySearch(_dataStart, _header->NumberOfEntries, key, _fst._entrySize);
                if (_fst._lastMatch > 0)
                    _pos++; // We didn't find the key.
                return _pos != _header->NumberOfEntries;
            }

            public bool SeekBackward(TVal key)
            {
                if (_header == null)
                    return false;
                AssertParentNotModified();
                _pos = _fst.BinarySearch(_dataStart, _header->NumberOfEntries, key, _fst._entrySize);
                if (_fst._lastMatch < 0)
                    _pos--; // We didn't find the key.

                return _pos != -1;
            }

            public TVal CurrentKey
            {
                get
                {
                    AssertParentNotModified();
                    if (_pos >= _header->NumberOfEntries)
                        throw new InvalidOperationException("Invalid position, cannot read past end of tree");
                    return FixedSizeTreePage<TVal>.GetEntry(_dataStart, (int)_pos, _fst._entrySize)->GetKey<TVal>();
                }
            }

            public long NumberOfEntriesLeft
            {
                get
                {
                    AssertParentNotModified();
                    if (_fst._lastMatch == 0)
                        return _header->NumberOfEntries - _pos - 1;

                    return _header->NumberOfEntries - _pos;
                }
            }

            public ByteStringContext.Scope Value(out Slice slice)
            {
                AssertParentNotModified();
                if (_pos == _header->NumberOfEntries)
                    throw new InvalidOperationException("Invalid position, cannot read past end of tree");

                return Slice.External(_allocator, _dataStart + (_pos*_fst._entrySize) + sizeof(long), _fst._valSize, out slice);
            }

            public byte* ValuePtr(out int valueSize)
            {
                AssertParentNotModified();
                if (_pos == _header->NumberOfEntries)
                    throw new InvalidOperationException("Invalid position, cannot read past end of tree");

                valueSize = _fst._valSize;
                return _dataStart + (_pos * _fst._entrySize) + sizeof(long);
            }

            public bool MovePrev()
            {
                AssertNoChanges();
                return --_pos >= 0;
            }

            private void AssertNoChanges()
            {
                if (_changesAtStart != _fst._changes)
                    throw new InvalidOperationException("You cannot perform modifications to tree when iterator is opened.");
                AssertParentNotModified();
            }

            // the entries are inside a page of the parent tree, which any write to it can move or zero, only Dispose is valid after it
            private void AssertParentNotModified()
            {
                if (_parentChangesAtStart != _fst._parent.Changes)
                    ThrowParentModified();
            }

            [DoesNotReturn]
            private void ThrowParentModified()
            {
                throw new InvalidOperationException($"The tree '{_fst._parent.Name}' that holds '{_fst.Name}' was modified while an iterator over it was open.");
            }

            public bool MoveNext()
            {
                System.Diagnostics.Debug.Assert(_disposed == false, "The iterator was disposed");
                AssertNoChanges();
                return ++_pos < _header->NumberOfEntries;
            }

            public ValueReader CreateReaderForCurrent()
            {
                AssertParentNotModified();
                return new ValueReader(_dataStart + (_pos * _fst._entrySize) + sizeof(long), _fst._valSize);
            }

            public bool Skip(long count)
            {
                AssertParentNotModified();
                if (count != 0)
                    _pos += count;

                if (_pos < 0)
                    return false;

                return _pos < _header->NumberOfEntries;
            }

            internal bool IsDisposed => _disposed;

            public void Dispose()
            {
                _disposed = true;
            }
        }

        public sealed class LargeIterator : IFixedSizeIterator
        {
            private readonly FixedSizeTree<TVal> _parent;
            private readonly ByteStringContext _allocator;
            private bool _prefetch;
            private FixedSizeTreePage<TVal> _currentPage;
            private int _changesAtStart;
            private bool _disposed;

            private PagesByLevel _pagesByLevel;
            private int _depth;

            public LargeIterator(FixedSizeTree<TVal> parent, bool prefetch = false)
            {
                _parent = parent;
                _allocator = parent._tx.Allocator;
                Reuse(prefetch);
            }

            internal void Reuse(bool prefetch)
            {
                _disposed = false;
                _changesAtStart = _parent._changes;
                _prefetch = prefetch;
                _currentPage = null;
                _depth = 0;
            }

            private void AssertNoChanges()
            {
                if (_changesAtStart != _parent._changes)
                    throw new InvalidOperationException("You cannot perform modifications to tree when iterator is opened.");
            }

            internal bool IsDisposed => _disposed;

            public void Dispose()
            {
                _disposed = true;
                _currentPage = null;
            }

            public bool Seek(TVal key)
            {
                System.Diagnostics.Debug.Assert(_disposed == false, "The iterator was disposed");
                _currentPage = _parent.FindPageFor(key, ref _pagesByLevel, out _depth);
                return _currentPage.LastMatch <= 0 || MoveNext();
            }

            public bool SeekBackward(TVal key)
            {
                System.Diagnostics.Debug.Assert(_disposed == false, "The iterator was disposed");
                _currentPage = _parent.FindPageFor(key, ref _pagesByLevel, out _depth);
                return _currentPage.LastMatch >= 0 || MovePrev();
            }

            public bool SeekToLast()
            {
                System.Diagnostics.Debug.Assert(_disposed == false, "The iterator was disposed");
                _currentPage = _parent.FindPageFor(TVal.MaxValue, ref _pagesByLevel, out _depth);
                return true;
            }

            public TVal CurrentKey
            {
                get
                {
                    if (_currentPage == null)
                        throw new InvalidOperationException("No current page was set");

                    return _currentPage.GetKey(_currentPage.LastSearchPosition);
                }
            }

            public ByteStringContext.Scope Value(out Slice slice)
            {
                if (_currentPage == null)
                    throw new InvalidOperationException("No current page was set");

                return Slice.External(_allocator,
                    _currentPage.Pointer + _currentPage.StartPosition +
                    (_parent._entrySize*_currentPage.LastSearchPosition) + sizeof(long), _parent._valSize,
                    out slice);
            }

            public byte* ValuePtr(out int valueSize)
            {
                if (_currentPage == null)
                    throw new InvalidOperationException("No current page was set");

                valueSize = _parent._valSize;
                return _currentPage.Pointer + _currentPage.StartPosition + (_parent._entrySize * _currentPage.LastSearchPosition) + sizeof(long);
            }

            private struct TreePagePrefetcher : IEnumerator<long>
            {
                private readonly FixedSizeTreePage<TVal> _page;
                private int _idx;

                public TreePagePrefetcher(FixedSizeTreePage<TVal> page)
                {
                    System.Diagnostics.Debug.Assert(page.IsBranch);

                    _page = page;
                    _idx = -1;
                }

                long IEnumerator<long>.Current => _page.GetEntry(_idx)->PageNumber;

                object IEnumerator.Current => _page.GetEntry(_idx)->PageNumber;

                void IDisposable.Dispose() { }

                bool IEnumerator.MoveNext()
                {
                    _idx++;
                    return _idx < _page.NumberOfEntries;
                }

                void IEnumerator.Reset()
                {
                    _idx = -1;
                }
            }

            public bool MoveNext()
            {
                System.Diagnostics.Debug.Assert(_disposed == false, "The iterator was disposed");
                AssertNoChanges();

                while (_currentPage != null)
                {
                    _currentPage.LastSearchPosition++;
                    if (_currentPage.LastSearchPosition < _currentPage.NumberOfEntries)
                    {
                        // run out of entries, need to select the next page...
                        while (_currentPage.IsBranch)
                        {
                            if (_prefetch)
                            {
                                var pager = _parent._tx.DataPager;
                                pager.MaybePrefetchMemory(new TreePagePrefetcher(_currentPage));
                            }

                            var childParentNumber = _currentPage.GetEntry(_currentPage.LastSearchPosition)->PageNumber;
                            _currentPage = _parent.PageAtLevel(ref _pagesByLevel, childParentNumber, ++_depth);

                            _currentPage.LastSearchPosition = 0;
                        }
                        return true;// there is another entry in this page
                    }
                    if (_depth == 0)
                        break;
                    _currentPage = _pagesByLevel[--_depth];
                }
                _currentPage = null;

                return false;
            }

            private bool MovePrev(long skip)
            {
                AssertNoChanges();

                if (_currentPage == null || _currentPage.IsLeaf == false)
                    throw new InvalidOperationException("No current page was set or is wasn't a leaf!");

                var currentPageHeader = _currentPage.PageHeader;
                var lastSearchPosition = _currentPage.LastSearchPosition;

                while (skip >= 0)
                {
                    var skipInPage = (int)Math.Min(lastSearchPosition, skip);
                    skip -= skipInPage;
                    lastSearchPosition -= skipInPage;
                    if (skip == 0)
                    {
                        // We've completed skipping the requested number of entries. Now we need to:
                        // 1. Set the _currentPage to the appropriate page based on the current page info
                        // 2. Update its LastSearchPosition to point to the correct entry

                        if (_currentPage.PageNumber != currentPageHeader.PageNumber)
                            _currentPage = _parent.PageAtLevel(ref _pagesByLevel, currentPageHeader.PageNumber, _depth);

                        _currentPage.LastSearchPosition = lastSearchPosition;

                        return true;
                    }
                    
                    while (true)
                    {
                        if (_depth == 0)
                            return false;

                        var parent = _pagesByLevel[_depth - 1];
                        parent.LastSearchPosition--;
                        
                        if (parent.LastSearchPosition < 0)
                        {
                            _depth--;
                            continue;
                        }
                        
                        var nextChildPageNumber = parent.GetEntry(parent.LastSearchPosition)->PageNumber;
                        var childPageHeader = _parent.GetPageHeader(nextChildPageNumber);
                        if ((childPageHeader.TreeFlags & FixedSizeTreePageFlags.Branch) == FixedSizeTreePageFlags.Branch)
                        {
                            var childPage = _parent.PageAtLevel(ref _pagesByLevel, nextChildPageNumber, _depth++);

                            // we move one beyond the end of elements because in both cases
                            // (branch and leaf) we first decrement and then run it
                            childPage.LastSearchPosition = childPage.NumberOfEntries;
                            continue;
                        }

                        currentPageHeader = childPageHeader;
                        lastSearchPosition = childPageHeader.NumberOfEntries;
                        break;
                    }
                }
                _currentPage = null;

                return false;
            }
            
            private bool MoveNext(long skip)
            {
                AssertNoChanges();

                if (_currentPage == null || _currentPage.IsLeaf == false)
                    throw new InvalidOperationException("No current page was set or is wasn't a leaf!");

                var currentPageHeader = _currentPage.PageHeader;
                var lastSearchPosition = _currentPage.LastSearchPosition;

                while (skip >= 0)
                {
                    var skipInPage = (int)Math.Min(currentPageHeader.NumberOfEntries - lastSearchPosition, skip);
                    skip -= skipInPage;
                    lastSearchPosition += skipInPage;

                    if (skip == 0)
                    {
                        // We've completed skipping the requested number of entries. Now we need to:
                        // 1. Set the _currentPage to the appropriate page based on the current page info
                        // 2. Update its LastSearchPosition to point to the correct entry
                        // 3. Check if we've reached the end of the current page, and if so, move to the next page

                        if (_currentPage.PageNumber != currentPageHeader.PageNumber)
                            _currentPage = _parent.PageAtLevel(ref _pagesByLevel, currentPageHeader.PageNumber, _depth);

                        _currentPage.LastSearchPosition = lastSearchPosition;

                        if (_currentPage.LastSearchPosition >= _currentPage.NumberOfEntries)
                            return MoveNext();
                        return true;
                    }
                    
                    while (true)
                    {
                        if (_depth == 0)
                            return false;

                        var parent = _pagesByLevel[_depth - 1];
                        parent.LastSearchPosition++;
                        
                        if (parent.LastSearchPosition >= parent.NumberOfEntries)
                        {
                            _depth--;
                            continue;
                        }
                        
                        var nextChildPageNumber = parent.GetEntry(parent.LastSearchPosition)->PageNumber;
                        var childPageHeader = _parent.GetPageHeader(nextChildPageNumber);
                        if ((childPageHeader.TreeFlags & FixedSizeTreePageFlags.Branch) == FixedSizeTreePageFlags.Branch)
                        {
                            var childPage = _parent.PageAtLevel(ref _pagesByLevel, nextChildPageNumber, _depth++);

                            // we set it to negative one so the first
                            // call will increment that to zero
                            childPage.LastSearchPosition = -1;
                            continue;
                        }

                        currentPageHeader = childPageHeader;
                        lastSearchPosition = 0;
                        break;
                    }
                }
                _currentPage = null;

                return false;
            }

            public bool MovePrev()
            {
                System.Diagnostics.Debug.Assert(_disposed == false, "The iterator was disposed");
                AssertNoChanges();

                if (_currentPage == null)
                    throw new InvalidOperationException("No current page was set");

                while (_currentPage != null)
                {
                    _currentPage.LastSearchPosition--;
                    if (_currentPage.LastSearchPosition >= 0)
                    {
                        // run out of entries, need to select the next page...
                        while (_currentPage.IsBranch)
                        {
                            var childParentNumber = _currentPage.GetEntry(_currentPage.LastSearchPosition)->PageNumber;
                            _currentPage = _parent.PageAtLevel(ref _pagesByLevel, childParentNumber, ++_depth);

                            _currentPage.LastSearchPosition = _currentPage.NumberOfEntries - 1;
                        }
                        return true;// there is another entry in this page
                    }
                    if (_depth == 0)
                        break;
                    _currentPage = _pagesByLevel[--_depth];
                }
                _currentPage = null;

                return false;
            }

            public ValueReader CreateReaderForCurrent()
            {
                if (_currentPage == null)
                    throw new InvalidOperationException("No current page was set");

                return new ValueReader(_currentPage.Pointer + _currentPage.StartPosition + (_parent._entrySize * _currentPage.LastSearchPosition) + sizeof(long), _parent._valSize);
            }

            public bool Skip(long count)
            {
                if (count > 0)
                {
                    if (MoveNext(count) == false)
                        return false;
                }
                else if (count < 0)
                {
                    if (MovePrev(-count) == false)
                        return false;
                }

                var seek = _currentPage != null && _currentPage.LastSearchPosition != _currentPage.NumberOfEntries;
                if (seek == false)
                    _currentPage = null;
                return seek;
            }
        }
    }
}