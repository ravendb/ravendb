using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Diagnostics;
using System.Runtime.InteropServices;
using Sparrow;
using Sparrow.Json;
using Sparrow.Server;
using Voron.Data;
using Voron.Data.BTrees;
using Voron.Data.Fixed;
using Voron.Data.Tables;
using Voron.Data.CompactTrees;
using Voron.Data.Containers;
using Voron.Data.Lookups;
using Voron.Data.RawData;
using Voron.Data.PostingLists;
using Constants = Voron.Global.Constants;
using System.Diagnostics.CodeAnalysis;
using Voron.Impl.Paging;
using static Sparrow.PortableExceptions;
using static Voron.VoronExceptions;

namespace Voron.Impl
{
    public sealed unsafe class Transaction : IDisposable, IDisposableQueryable
    {
        public LowLevelTransaction LowLevelTransaction
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get { return _lowLevelTransaction; }
        }

        public object Owner;

        public ByteStringContext Allocator => _lowLevelTransaction.Allocator;

        private Dictionary<ContainerId, Container.TransactionState> _containers;
        
        private Dictionary<Slice, PostingList> _postingLists;
        
        private Dictionary<Slice, Table> _tables;

        private Dictionary<Slice, Tree> _trees;

        private Dictionary<Slice, FixedSizeTree> _globalFixedSizeTree;
        private Dictionary<Tuple<Tree, Slice>, FixedSizeTree> _nestedFixedSizeTrees;

        public IEnumerable<Tree> Trees => _trees?.Values ?? Enumerable.Empty<Tree>();
        
        public IEnumerable<Table> Tables => _tables?.Values ?? Enumerable.Empty<Table>();

        public bool IsWriteTransaction => _lowLevelTransaction.Flags == TransactionFlags.ReadWrite;

        public event Action<Transaction> OnBeforeCommit;

        internal Dictionary<long, ByteString> CachedDecompressedBuffersByStorageId =>
            _cachedDecompressedBuffersByStorageId ??= new Dictionary<long, ByteString>();

        private LowLevelTransaction _lowLevelTransaction;
        private Dictionary<Tuple<Tree, Slice>, Tree> _multiValueTrees;
        private Dictionary<long, ByteString> _cachedDecompressedBuffersByStorageId;
        
        private StreamBufferAllocator.Buffer _streamBuffer;

        public StreamBufferAllocator.Buffer StreamBuffer
        {
            get
            {
                if (_streamBuffer != null)
                    return _streamBuffer;

                return _streamBuffer = StreamBufferAllocator.Instance.Rent();
            }
        }

        public Transaction(LowLevelTransaction lowLevelTransaction)
        {
            _lowLevelTransaction = lowLevelTransaction;
            _lowLevelTransaction.Transaction = this;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool EnsureTrees()
        {
            if (_trees != null)
                return false;

            // PERF: By initializing with 11, we are trying to avoid resizes which are expensive and since
            // most transactions will always use more than 2 items, the probability of resize is too big. 
            _trees = new Dictionary<Slice, Tree>(11, SliceStructComparer.Instance);
            return true;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        public Tree ReadTree(string treeName, RootObjectType type = RootObjectType.VariableSizeTree, bool isIndexTree = false, NewPageAllocator newPageAllocator = null)
        {
            Slice.From(Allocator, treeName, ByteStringType.Immutable, out var treeNameSlice);
            return ReadTree(treeNameSlice, type, isIndexTree, newPageAllocator);
        }

        public Tree ReadTree(Slice treeName, RootObjectType type = RootObjectType.VariableSizeTree, bool isIndexTree = false, NewPageAllocator newPageAllocator = null)
        {
            if (EnsureTrees() == false && _trees.TryGetValue(treeName, out var tree))
            {
                if (newPageAllocator != null && tree?.HasNewPageAllocator == false)
                    tree.SetNewPageAllocator(newPageAllocator);

                return tree;
            }

            var header = (TreeRootHeader*)_lowLevelTransaction.RootObjects.DirectRead(treeName);
            if (header != null)
            {
                ThrowIf<InvalidOperationException>(header->RootObjectType != type, $"Tried to open {treeName} as a {type}, but it is actually a {header->RootObjectType}");
                    
                tree = Tree.Open(_lowLevelTransaction, this, treeName, *header, isIndexTree, newPageAllocator);

                _trees.Add(treeName, tree);
                return tree;
            }

            _trees.Add(treeName, null);
            return null;
        }

        public void Commit()
        {
            if (_lowLevelTransaction.Flags != TransactionFlags.ReadWrite)
                return; // nothing to do

            PrepareForCommit();
                      
            _lowLevelTransaction.Commit();
        }

        public Transaction BeginAsyncCommitAndStartNewTransaction(TransactionPersistentContext persistentContext)
        {
            ThrowIfReadOnly(_lowLevelTransaction, "Cannot call begin async commit on read tx");

            PrepareForCommit();
            
            var tx = _lowLevelTransaction.BeginAsyncCommitAndStartNewTransaction(persistentContext);
            return new Transaction(tx);
        }


        public void EndAsyncCommit()
        {
            _lowLevelTransaction.EndAsyncCommit();
        }

        public ContainerId OpenContainer(string name)
        {
            using (Slice.From(Allocator, name, ByteStringType.Immutable, out Slice nameSlice))
            {
                return OpenContainer(nameSlice);
            }
        }

        public Lookup<TKey> LookupFor<TKey>(string name) where TKey : struct, ILookupKey
        {
            using (Slice.From(Allocator, name, ByteStringType.Immutable, out Slice nameSlice))
            {
                return LookupFor<TKey>(nameSlice);
            }
        }
        
        public Lookup<TKey> LookupFor<TKey>(Slice name) where TKey : struct, ILookupKey
        {
            return LowLevelTransaction.RootObjects.LookupFor<TKey>(name);
        }

        public bool TryGetLookupFor<TKey>(Slice name, out Lookup<TKey> lookup) where TKey : struct, ILookupKey
        {
            return LowLevelTransaction.RootObjects.TryGetLookupFor(name, out lookup);
        }
        
        public ContainerId OpenContainer(Slice name)
        {
            var exists = LowLevelTransaction.RootObjects.DirectRead(name);
            if (exists != null)
            {
                return new ContainerId(((ContainerRootHeader*)exists)->ContainerId);
            }
            var id = Container.Create(LowLevelTransaction);

            using (LowLevelTransaction.RootObjects.DirectAdd(name, sizeof(ContainerRootHeader), out var ptr))
                *((ContainerRootHeader*)ptr) = new ContainerRootHeader
                {
                    RootObjectType = RootObjectType.Container,
                    ContainerId = (long)id
                };
            
            
            return id;
        }

        public PostingList OpenPostingList(string name)
        {
            using (Slice.From(Allocator, name, ByteStringType.Immutable, out Slice nameSlice))
            {
                return OpenPostingList(nameSlice);
            }
        }

        public PostingList OpenPostingList(Slice name)
        {
            _postingLists ??= new Dictionary<Slice, PostingList>(SliceStructComparer.Instance);
            if (_postingLists.TryGetValue(name, out var set))
                return set;

            var clonedName = name.Clone(Allocator);

            if (LowLevelTransaction.RootObjects.TryRead(name, out var reader) == false)
            {
                var state = new PostingListState();
                PostingList.Create(this.LowLevelTransaction, ref state);
                using (LowLevelTransaction.RootObjects.DirectAdd(name, sizeof(PostingListState), out var p))
                {
                    Unsafe.Copy(p, ref state);
                }
                
                bool exists = LowLevelTransaction.RootObjects.TryRead(name, out reader);
                ThrowIfOnDebug<InvalidOperationException>(exists == false, "This is not possible, since we already added it in DirectAdd.");
            }
 
            set = new PostingList(LowLevelTransaction, clonedName,
                MemoryMarshal.AsRef<PostingListState>(reader.AsSpan())
            );
            _postingLists[clonedName] = set;
            return set;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        public Table OpenTable(TableSchema schema, string name, bool prefetch = false)
        {
            using (Slice.From(Allocator, name, ByteStringType.Immutable, out Slice nameSlice))
            {
                return OpenTable(schema, nameSlice, prefetch);
            }
        }

        public Table OpenTable(TableSchema schema, Slice name, bool prefetch = false)
        {
            _tables ??= new Dictionary<Slice, Table>(SliceComparer.Instance);

            if (_tables.TryGetValue(name, out Table value))
                return value;

            var clonedName = name.Clone(Allocator);

            var tableTree = ReadTree(clonedName, RootObjectType.Table);

            if (tableTree == null)
                return null;

            value = new Table(schema, clonedName, this, tableTree, schema.TableType, prefetch: prefetch);
            _tables[clonedName] = value;
            return value;
        }

        // the etag delete buffer drains that were prepared and not applied yet, by delete buffer
        private Dictionary<FixedSizeTree, (EtagTree Tree, long UpTo)> _pendingEtagDrains;

        internal bool TryGetPendingEtagDrain(FixedSizeTree buffer, out long upTo)
        {
            upTo = default;
            if (_pendingEtagDrains == null || _pendingEtagDrains.TryGetValue(buffer, out var pending) == false)
                return false;
            upTo = pending.UpTo;
            return true;
        }

        internal void SetPendingEtagDrain(EtagTree tree, long upTo)
        {
            _pendingEtagDrains ??= [];
            _pendingEtagDrains[tree.DeleteBuffer] = (tree, upTo);
        }

        internal void ClearPendingEtagDrain(FixedSizeTree buffer) => _pendingEtagDrains?.Remove(buffer);

        internal void PrepareForCommit()
        {
            OnBeforeCommit?.Invoke(this);

            if (_pendingEtagDrains != null)
            {
                // the drains modify trees, so they run before the tree headers are written
                var pending = _pendingEtagDrains;
                _pendingEtagDrains = null;
                foreach (var (tree, upTo) in pending.Values)
                    tree.Apply(upTo);
            }

            if (_multiValueTrees != null)
            {
                foreach (var multiValueTree in _multiValueTrees)
                {
                    var parentTree = multiValueTree.Key.Item1;
                    var key = multiValueTree.Key.Item2;
                    var childTree = multiValueTree.Value;

                    using (parentTree.DirectAdd(key, sizeof(TreeRootHeader), TreeNodeFlags.MultiValuePageRef, out byte* ptr))
                        *(TreeRootHeader*)ptr = childTree.ReadHeader();
                }
            }
            
            if (_postingLists != null)
            {
                foreach (PostingList set in _postingLists.Values)
                {
                    set.PrepareForCommit();
                    using (_lowLevelTransaction.RootObjects.DirectAdd(set.Name, sizeof(PostingListState), out byte* ptr))
                    {
                        Span<byte> span = new Span<byte>(ptr, sizeof(PostingListState));
                        ref var savedState = ref MemoryMarshal.AsRef<PostingListState>(span);
                        savedState = set.State;
                    }
                }
            }

            if (_containers != null)
            {
                foreach (var (_, containerState) in _containers)
                {
                    containerState.PrepareForCommit(this);
                }
            }

            foreach (var tree in Trees)
            {
                if (tree == null)
                    continue;

                tree.PrepareForCommit();

                if (tree.HeaderModified)
                {
                    using (_lowLevelTransaction.RootObjects.DirectAdd(tree.Name, sizeof(TreeRootHeader), out byte* ptr))
                        *(TreeRootHeader*)ptr = tree.ReadHeader();
                }
            }

            if (_tables != null)
            {
                foreach (var participant in _tables.Values)
                {
                    participant.PrepareForCommit();
                }
            }

            _lowLevelTransaction.PrepareForCommit();
        }

        internal void AddMultiValueTree(Tree tree, Slice key, Tree mvTree)
        {
            _multiValueTrees ??= new Dictionary<Tuple<Tree, Slice>, Tree>(TreeAndSliceComparer.Instance);

            var keyOwnedByTransaction = key.Clone(_lowLevelTransaction.Allocator, ByteStringType.Immutable);

            mvTree.IsMultiValueTree = true;
            mvTree.SetNameOwnedByTransaction(keyOwnedByTransaction);

            _multiValueTrees.Add(Tuple.Create(tree, keyOwnedByTransaction), mvTree);
        }

        internal bool TryGetMultiValueTree(Tree tree, Slice key, out Tree mvTree)
        {
            mvTree = null;
            return _multiValueTrees != null && _multiValueTrees.TryGetValue(Tuple.Create(tree, key), out mvTree);
        }

        internal bool TryRemoveMultiValueTree(Tree parentTree, Slice key)
        {
            var keyToRemove = Tuple.Create(parentTree, key);
            
            if (_multiValueTrees == null)
                return false;

            return _multiValueTrees.Remove(keyToRemove);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        internal void AddTree(string name, Tree tree)
        {
            Slice.From(Allocator, name, ByteStringType.Immutable, out Slice treeName);
            AddTree(treeName, tree);
        }

        internal void AddTree(Slice name, Tree tree)
        {
            // Either we haven't added this tree, or we added it as null (meaning it didn't exist)
            if (EnsureTrees() || _trees.TryGetValue(name, out Tree value) == false || value == null)
            {
                _trees[name] = tree;
                return;
            }

            throw new InvalidOperationException("Tree already exists: " + name);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        public void DeleteTree(string name)
        {
            Slice.From(Allocator, name, ByteStringType.Immutable, out Slice nameSlice);
            DeleteTree(nameSlice);
        }

        public void DeleteFixedTree(string name)
        {
            var tree = FixedTreeFor(name);

            DeleteFixedTree(tree);
        }

        public void DeleteFixedTree(FixedSizeTree tree, bool isInRoot = true)
        {
            while (true)
            {
                using (var it = tree.Iterate())
                {
                    if (it.Seek(long.MinValue) == false)
                        break;

                    var currentKey = it.CurrentKey;
                    tree.Delete(currentKey);
                }
            }

            if (isInRoot)
                _lowLevelTransaction.RootObjects.Delete(tree.Name);
        }

        public void DeleteTree(Slice name)
        {
            ThrowIfReadOnly(_lowLevelTransaction, "Cannot create a new newRootTree with a read only transaction");

            Tree tree = ReadTree(name);
            if (tree == null)
                return;

            DeleteTree(tree);

            if (_multiValueTrees != null)
            {
                var toRemove = new List<Tuple<Tree, Slice>>();

                foreach (var valueTree in _multiValueTrees)
                {
                    var multiTree = valueTree.Key.Item1;

                    if (SliceComparer.Equals(multiTree.Name, name))
                    {
                        toRemove.Add(valueTree.Key);
                    }
                }

                foreach (var recordToRemove in toRemove)
                {
                    _multiValueTrees.Remove(recordToRemove);
                }
            }
            // already created in ReadTree
            _trees.Remove(name);
        }

        private void DeleteTree(Tree tree, bool isInRoot = true)
        {
            foreach (var page in tree.AllPages())
            {
                _lowLevelTransaction.FreePage(page);
            }

            if (isInRoot)
                _lowLevelTransaction.RootObjects.Delete(tree.Name);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        public void RenameTree(string fromName, string toName)
        {
            Slice.From(Allocator, fromName, ByteStringType.Immutable, out Slice fromNameSlice);
            Slice.From(Allocator, toName, ByteStringType.Immutable, out Slice toNameSlice);
            RenameTree(fromNameSlice, toNameSlice);
        }

        public void RenameTree(Slice fromName, Slice toName)
        {
            ThrowIfReadOnly(_lowLevelTransaction, "Cannot rename a new tree with a read only transaction");

            if (SliceComparer.Equals(toName, Constants.RootTreeNameSlice))
                Throw<InvalidOperationException>($"Cannot create a tree with reserved name: {toName}");

            var existingTree = ReadTree(toName);
            ThrowIfNotNull<ArgumentException>(existingTree,$"Cannot rename a tree with the name of an existing tree: {toName}");

            Tree fromTree = ReadTree(fromName);
            ThrowIfNull<ArgumentException>(fromTree, $"Tree {fromName} does not exists");

            _lowLevelTransaction.RootObjects.Delete(fromName);

            using (_lowLevelTransaction.RootObjects.DirectAdd(toName, sizeof(TreeRootHeader), out byte* ptr))
                *(TreeRootHeader*)ptr = fromTree.ReadHeader();

            fromTree.Rename(toName);

            // _trees already ensured created in ReadTree
            _trees.Remove(fromName);
            _trees.Remove(toName);

            AddTree(toName, fromTree);
        }

        public Tree CreateTree(string name, RootObjectType type = RootObjectType.VariableSizeTree, TreeFlags flags = TreeFlags.None, bool isIndexTree = false, NewPageAllocator newPageAllocator = null)
        {
            Slice.From(Allocator, name, ByteStringType.Immutable, out var treeNameSlice);
            return CreateTree(treeNameSlice, type, flags, isIndexTree, newPageAllocator);
        }

        public Tree CreateTree(Slice name, RootObjectType type = RootObjectType.VariableSizeTree, TreeFlags flags = TreeFlags.None, bool isIndexTree = false, NewPageAllocator newPageAllocator = null)
        {
            Tree tree = ReadTree(name, type, isIndexTree, newPageAllocator);
            if (tree != null)
                return tree;

            ThrowIfReadOnly(_lowLevelTransaction, $"No such tree: '{name}' and cannot create trees in read transactions");

            tree = Tree.Create(_lowLevelTransaction, this, name, flags, type, isIndexTree, newPageAllocator);
            ref var state = ref tree.ModifyHeader();
            state.RootObjectType = type;

            using (_lowLevelTransaction.RootObjects.DirectAdd(name, sizeof(TreeRootHeader), out byte* ptr))
                *(TreeRootHeader*)ptr = state;

            AddTree(name, tree);

            return tree;
        }

        bool IDisposableQueryable.IsDisposed => _lowLevelTransaction == null || _lowLevelTransaction.IsDisposed;
        
        public void DisposeStreamBuffer()
        {
            _streamBuffer?.Dispose();
            _streamBuffer = null;
        }

        public void Dispose()
        {
            DisposeStreamBuffer();

            _lowLevelTransaction?.Dispose();
            _lowLevelTransaction = null;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        public CompactTree CompactTreeFor(string treeName)
        {
            using var _ = Slice.From(Allocator, treeName, ByteStringType.Immutable, out var treeNameSlice);
            return CompactTreeFor(treeNameSlice);
        }

        public bool TryGetCompactTreeFor(Slice treeName, out CompactTree tree)
        {
            return _lowLevelTransaction.RootObjects.TryGetCompactTreeFor(treeName, out tree);
        }
        
        public CompactTree CompactTreeFor(Slice treeName)
        {
            return _lowLevelTransaction.RootObjects.CompactTreeFor(treeName);
        }

        public FixedSizeTree FixedTreeFor(string treeName)
        {
            Slice.From(Allocator, treeName, ByteStringType.Immutable, out var treeNameSlice);
            return FixedTreeFor(treeNameSlice);
        }

        public FixedSizeTree FixedTreeFor(string treeName, ushort valSize)
        {
            Slice.From(Allocator, treeName, ByteStringType.Immutable, out var treeNameSlice);
            return FixedTreeFor(treeNameSlice, valSize);
        }

        public FixedSizeTree FixedTreeFor(Slice treeName)
        {
            var valueSize = FixedSizeTree.GetValueSize(LowLevelTransaction, LowLevelTransaction.RootObjects, treeName);
            return FixedTreeFor(treeName, valueSize);
        }

        public FixedSizeTree FixedTreeFor(Slice treeName, ushort valSize)
        {
            return new FixedSizeTree(LowLevelTransaction, LowLevelTransaction.RootObjects, treeName, valSize);
        }

        public RootObjectType GetRootObjectType(Slice name)
        {
            var val = (RootHeader*)_lowLevelTransaction.RootObjects.DirectRead(name);
            return val == null ? RootObjectType.None : val->RootObjectType;
        }

        /// <summary>An etag index of a table, for reading it without opening the table.</summary>
        public EtagTree EtagTreeFor(Tree tableTree, TableSchema.FixedSizeKeyIndexDef indexDef)
        {
            Debug.Assert(indexDef.IsGlobal == false, $"{indexDef.Name} is global");
            return new EtagTree(
                tableTree.FixedTreeFor(indexDef.Name, valSize: sizeof(long)),
                tableTree.FixedTreeFor(indexDef.DeleteBufferName, valSize: 0),
                indexDef.DeleteBufferAllocatorName);
        }

        /// <summary>A global etag index, for reading it outside of its tables.</summary>
        public EtagTree EtagTreeFor(TableSchema.FixedSizeKeyIndexDef indexDef)
        {
            Debug.Assert(indexDef.IsGlobal, $"{indexDef.Name} is not global, read it through its table");
            return new EtagTree(
                GetGlobalFixedSizeTree(indexDef.Name, sizeof(long), isIndexTree: true),
                GetGlobalFixedSizeTree(indexDef.DeleteBufferName, 0, isIndexTree: true),
                indexDef.DeleteBufferAllocatorName);
        }

        public FixedSizeTree GetGlobalFixedSizeTree(Slice name, ushort valSize, bool isIndexTree = false, NewPageAllocator newPageAllocator = null)
        {
            _globalFixedSizeTree ??= new Dictionary<Slice, FixedSizeTree>(SliceStructComparer.Instance);

            if (_globalFixedSizeTree.TryGetValue(name, out FixedSizeTree tree) == false)
            {
                tree = new FixedSizeTree(LowLevelTransaction, LowLevelTransaction.RootObjects, name, valSize, isIndexTree: isIndexTree, newPageAllocator: newPageAllocator);
                _globalFixedSizeTree[tree.Name] = tree;
            }
            else if (newPageAllocator != null && tree.HasNewPageAllocator == false)
            {
                tree.SetNewPageAllocator(newPageAllocator);
            }

            return tree;
        }

        // This is used for table local index trees, which are nested under the table tree. The parent tree is the table tree, and the name is the name of the index.
        internal FixedSizeTree GetNestedFixedSizeTree(Tree parent, Slice name, ushort valSize, bool isIndexTree, NewPageAllocator newPageAllocator)
        {
            _nestedFixedSizeTrees ??= new Dictionary<Tuple<Tree, Slice>, FixedSizeTree>(TreeAndSliceComparer.Instance);

            var key = Tuple.Create(parent, name);

            if (_nestedFixedSizeTrees.TryGetValue(key, out FixedSizeTree tree) == false)
            {
                tree = new FixedSizeTree(LowLevelTransaction, parent, name, valSize, isIndexTree: isIndexTree, newPageAllocator: newPageAllocator);
                _nestedFixedSizeTrees[Tuple.Create(parent, tree.Name)] = tree;
                return tree;
            }

            if (newPageAllocator != null && tree.HasNewPageAllocator == false)
                tree.SetNewPageAllocator(newPageAllocator);

            return tree;
        }

        [Conditional("DEBUG")]
        public static void DebugDisposeReaderAfterTransaction(Transaction tx, BlittableJsonReaderObject reader)
        {
            if (reader == null)
                return;

            Debug.Assert(tx != null);
            // this method is called to ensure that after the transaction is completed, all the readers are disposed
            // so we won't have read-after-tx use scenario, which can in rare case corrupt memory. This is a debug
            // helper that is used across the board, but it is meant to assert stuff during debug only
            tx.LowLevelTransaction.OnDispose += state => reader.Dispose();
        }

        public void DeleteTable(string name)
        {
            var tableTree = ReadTree(name, RootObjectType.Table);
            if (tableTree == null)
                return;

            var writtenSchemaData = tableTree.DirectRead(TableSchema.SchemasSlice);
            var writtenSchemaDataSize = tableTree.GetDataSize(TableSchema.SchemasSlice);
            var schema = TableSchema.ReadFrom(Allocator, writtenSchemaData, writtenSchemaDataSize);

            var table = OpenTable(schema, name);

            // delete table data

            table.DeleteByPrimaryKey(Slices.BeforeAllKeys, (in TableValueReader reader) =>
            {
                if (schema.Key.IsGlobal)
                {
                    return table.IsOwned(reader.Id);
                }

                return true;
            });

            if (schema.Key.IsGlobal == false)
            {
                var pkTree = table.GetTree(schema.Key);

                DeleteTree(pkTree, isInRoot: false);

                tableTree.Delete(pkTree.Name);
            }

            // index trees should be already removed but just in case let's go over them and ensure they're really deleted

            foreach (var indexDef in schema.Indexes.Values)
            {
                if (indexDef.IsGlobal) // must not delete global indexes
                    continue;

                if (tableTree.TryRead(indexDef.Name, out _) == false)
                    continue;

                var indexTree = table.GetTree(indexDef);

                DeleteTree(indexTree, isInRoot: false);

                tableTree.Delete(indexTree.Name);
            }

            foreach (var indexDef in schema.FixedSizeIndexes.Values)
            {
                if (indexDef.IsGlobal)  // must not delete global indexes
                    continue;

                if (tableTree.TryRead(indexDef.Name, out _) == false)
                    continue;

                var etagTree = table.GetEtagTree(indexDef);

                DeleteFixedTree(etagTree.Index, isInRoot: false);
                tableTree.Delete(etagTree.Index.Name);

                if (etagTree.DeleteBuffer.NumberOfEntries != 0)
                {
                    etagTree.EnsureBufferAllocator(); // the buffer frees its pages to its allocator
                    DeleteFixedTree(etagTree.DeleteBuffer, isInRoot: false);
                    tableTree.Delete(etagTree.DeleteBuffer.Name);
                }

                if (tableTree.TryRead(indexDef.DeleteBufferAllocatorName, out _))
                {
                    var allocator = new NewPageAllocator(LowLevelTransaction, tableTree, indexDef.DeleteBufferAllocatorName);
                    var sections = allocator.GetAllocationStorageFst();
                    using (var it = sections.Iterate())
                    {
                        if (it.Seek(long.MinValue))
                        {
                            do
                            {
                                for (int i = 0; i < NewPageAllocator.NumberOfPagesInSection; i++)
                                    LowLevelTransaction.FreePage(it.CurrentKey + i);
                            } while (it.MoveNext());
                        }
                    }
                    DeleteFixedTree(sections, isInRoot: false);
                }
            }

            // raw data sections

            table.ActiveDataSmallSection.FreeRawDataSectionPages();

            if (tableTree.TryRead(TableSchema.ActiveCandidateSectionSlice, out _))
            {
                using (var it = table.ActiveCandidateSection.Iterate())
                {
                    if (it.Seek(long.MinValue))
                    {
                        var sectionPageNumber = it.CurrentKey;
                        var section = new ActiveRawDataSmallSection(this, sectionPageNumber);

                        section.FreeRawDataSectionPages();
                    }
                }

                DeleteFixedTree(table.ActiveCandidateSection, isInRoot: false);
            }

            if (tableTree.TryRead(TableSchema.InactiveSectionSlice, out _))
                DeleteFixedTree(table.InactiveSections, isInRoot: false);

            // pre allocated pages

            table.TablePageAllocator.FreePreAllocatedFreePages();

            DeleteFixedTree(table.TablePageAllocator.GetAllocationStorageFst(), isInRoot: false);
            DeleteFixedTree(table.TablePageAllocator.GetAllocationStorageSizeFst(), isInRoot: false);

            DeleteTree(name);

            using (Slice.From(Allocator, name, ByteStringType.Immutable, out var nameSlice))
            {
                _tables.Remove(nameSlice);
            }
        }

        public void ForgetAbout(in long storageId)
        {
            if (_cachedDecompressedBuffersByStorageId == null)
                return;

            if (_cachedDecompressedBuffersByStorageId.Remove(storageId, out var t))
            {
                _lowLevelTransaction.DecompressedBufferBytes -= t.Length;
                Allocator.Release(ref t);
            }
        }

        public void Forget(Slice name)
        {
            LowLevelTransaction.RootObjects.Forget(name);
        }

        public Container.TransactionState GetContainerState(ContainerId containerId)
        {
            _containers ??= new Dictionary<ContainerId, Container.TransactionState>();
            if (_containers.TryGetValue(containerId, out var state))
                return state;
            state = new Container.TransactionState(containerId);
            _containers[containerId] = state;
            return state;
        }
    }
}
