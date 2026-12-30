using System;
using System.Diagnostics.CodeAnalysis;
using Sparrow.Server;
using Voron.Impl;
using Constants = Voron.Global.Constants;

namespace Voron.Data.BTrees
{
    public sealed unsafe class TreePageIterator : IIterator
    {
        private readonly Slice _treeKey;
        private readonly Tree _parent;
        private readonly TreePage _page;
        private readonly LowLevelTransaction _tx;

        private Slice _currentKey = default(Slice);
        private Slice _currentInternalKey = default(Slice);

        private ByteStringContext.ExternalScope _prevScopeDispose = default(ByteStringContext.ExternalScope);
        private readonly int _parentChanges; // the nested page is inside a leaf of the parent tree, which a write can change

        private bool _disposed;

        public TreePageIterator(LowLevelTransaction tx, Slice treeKey, Tree parent, TreePage page)
        {
            _tx = tx;
            _treeKey = treeKey;
            _parent = parent;
            _page = page;
            _parentChanges = parent.Changes;
        }

        public void Dispose()
        {
            _disposed = true;
            _prevScopeDispose.Dispose();

            if (RequiredPrefix.HasValue)
                RequiredPrefix.Release(_tx.Allocator);

            OnDisposal?.Invoke(this);
        }

        public bool SeekBackward(Slice key)
        {
            return SeekInternal(key, backward: true);
        }

        public bool Seek(Slice key)
        {
            return SeekInternal(key, backward: false);
        }

        private bool SeekInternal(Slice key, bool backward)
        {
            if (_disposed)
                throw new ObjectDisposedException("PageIterator");
            if (_parentChanges != _parent.Changes)
                ThrowTreeModified();
            var current = _page.Search(_tx, key, backward);
            if (current == null)
                return false;

            _prevScopeDispose.Dispose();
            _prevScopeDispose = TreeNodeHeader.ToSlicePtr(_tx.Allocator, current, out _currentInternalKey);
            _currentKey = _currentInternalKey;

            if (DoRequireValidation)
                return this.ValidateCurrentKey(_tx, current);

            return true;
        }

        public TreeNodeHeader* Current
        {
            get
            {

                if (_disposed)
                    throw new ObjectDisposedException("PageIterator");
                if (_parentChanges != _parent.Changes)
                    ThrowTreeModified();
                if (_page.LastSearchPosition < 0 || _page.LastSearchPosition >= _page.NumberOfEntries)
                    throw new InvalidOperationException("No current page was set");
                return _page.GetNode(_page.LastSearchPosition);
            }
        }


        public Slice CurrentKey
        {
            get
            {

                if (_disposed)
                    throw new ObjectDisposedException("PageIterator");
                if (_parentChanges != _parent.Changes)
                    ThrowTreeModified();
                if (_page.LastSearchPosition < 0 || _page.LastSearchPosition >= _page.NumberOfEntries)
                    throw new InvalidOperationException("No current page was set");
                return _currentKey;
            }
        }
        public int GetCurrentDataSize()
        {
            if (_disposed)
                throw new ObjectDisposedException("PageIterator");
            return Current->DataSize;
        }


        private bool _requireValidation;
        public bool DoRequireValidation
        {
            get { return _requireValidation; }
        }

        private Slice _requiredPrefix;
        public Slice RequiredPrefix
        {
            get { return _requiredPrefix; }

        }

        public void SetRequiredPrefix(Slice prefix)
        {
            _requiredPrefix = prefix.Clone(_tx.Allocator); // make sure the prefix slice won't become invalid during iterator usage
            _requireValidation = _maxKey.HasValue || _requiredPrefix.HasValue;
        }

        private Slice _maxKey;
        public Slice MaxKey
        {
            get { return _maxKey; }
            set
            {
                _maxKey = value;
                _requireValidation = _maxKey.HasValue || _requiredPrefix.HasValue;
            }
        }

        public bool MoveNext()
        {
            _page.LastSearchPosition++;
            return TrySetPosition();
        }

        public bool MovePrev()
        {
            _page.LastSearchPosition--;

            return TrySetPosition();

        }

        public bool Skip(long count)
        {
            if (count > int.MaxValue)
                ThrowSkipTooBig(count);

            _page.LastSearchPosition += (int)count;

            return TrySetPosition();
        }

        [DoesNotReturn]
        private static void ThrowSkipTooBig(long count)
        {
            throw new InvalidOperationException($"Cannot skip by '{count}' because it is more than int.MaxValue");
        }

        private bool TrySetPosition()
        {

            if (_disposed)
                throw new ObjectDisposedException("PageIterator");
            if (_parentChanges != _parent.Changes)
                ThrowTreeModified();
            if (_page.LastSearchPosition < 0 || _page.LastSearchPosition >= _page.NumberOfEntries)
                return false;

            var current = _page.GetNode(_page.LastSearchPosition);
            if (DoRequireValidation && this.ValidateCurrentKey(_tx, current) == false)
            {
                return false;
            }

            _prevScopeDispose.Dispose();
            _prevScopeDispose = TreeNodeHeader.ToSlicePtr(_tx.Allocator, current, out _currentInternalKey);

            _currentKey = _currentInternalKey;
            return true;
        }

        // a write to the parent tree can move or zero the nested page that the iterator was created over, only Dispose is valid after it
        [DoesNotReturn]
        private void ThrowTreeModified()
        {
            throw new InvalidOperationException($"The tree '{_parent.Name}' was modified while an iterator over its nested values was open.");
        }

        public ValueReader CreateReaderForCurrent()
        {
            var node = Current;
            return new ValueReader((byte*)node + node->KeySize + Constants.Tree.NodeHeaderSize, node->DataSize);
        }

        public event Action<IIterator> OnDisposal;
    }
}
