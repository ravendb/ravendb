using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using Sparrow;
using Sparrow.Binary;
using Sparrow.Json;
using Sparrow.Server;
using Sparrow.Utils;
using Voron.Data.BTrees;
using Voron.Data.Fixed;
using Voron.Data.RawData;
using Voron.Debugging;
using Voron.Exceptions;
using Voron.Impl;
using Voron.Impl.Paging;
using Voron.Util;
using static Voron.Data.Tables.TableSchema;
using Constants = Voron.Global.Constants;

namespace Voron.Data.Tables
{
    public sealed unsafe class Table
    {
        private readonly bool _forGlobalReadsOnly;
        private readonly TableSchema _schema;
        internal readonly Transaction _tx;
        private readonly EventHandler<InvalidOperationException> _onCorruptedDataHandler;
        private readonly Tree _tableTree;
        private readonly bool _prefetch;

        private ActiveRawDataSmallSection _activeDataSmallSection;
        private FixedSizeTree _inactiveSections;
        private FixedSizeTree _activeCandidateSection;

        private Tree[] _resolvedIndexTrees;

        public readonly Slice Name;
        private readonly byte _tableType;
        private int? _currentCompressionDictionaryId;

        public long NumberOfEntries { get; private set; }

        private long _overflowPageCount;
        private NewPageAllocator _tablePageAllocator;
        private NewPageAllocator _globalPageAllocator;

        public NewPageAllocator TablePageAllocator
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get
            {
                if (_tablePageAllocator != null)
                    return _tablePageAllocator;
                
                if (_tx.LowLevelTransaction.Flags is TransactionFlags.Read)
                    return null;
                
                EnsureTablePageAllocator();
                return _tablePageAllocator;
            }
        }

        internal void EnsureTablePageAllocator()
        {
            _tablePageAllocator ??= new NewPageAllocator(_tx.LowLevelTransaction, _tableTree);
        }

        private NewPageAllocator GlobalPageAllocator
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get
            {
                if (_globalPageAllocator != null)
                    return _globalPageAllocator;
                if (_tx.LowLevelTransaction.Flags is TransactionFlags.Read)
                    return null;
                
                EnsureGlobalPageAllocator();
                return _globalPageAllocator;
            }
        }

        private void EnsureGlobalPageAllocator()
        {
            _globalPageAllocator ??= new NewPageAllocator(_tx.LowLevelTransaction, _tx.LowLevelTransaction.RootObjects);
        }

        public FixedSizeTree InactiveSections => _inactiveSections ??= GetFixedSizeTree(_tableTree, TableSchema.InactiveSectionSlice, 0, isGlobal: false, isIndexTree: true);

        public FixedSizeTree ActiveCandidateSection => _activeCandidateSection ??= GetFixedSizeTree(_tableTree, TableSchema.ActiveCandidateSectionSlice, 0, isGlobal: false, isIndexTree: true);

        internal int CurrentCompressionDictionaryId
        {
            get
            {
                return _currentCompressionDictionaryId ??=
                    _tableTree.ReadInt32(TableSchema.CurrentCompressionDictionaryIdSlice) ?? 0;
            }
            set
            {
                _currentCompressionDictionaryId = value;
                _tableTree.Add(TableSchema.CurrentCompressionDictionaryIdSlice, value);
            }
        }

        public ActiveRawDataSmallSection ActiveDataSmallSection
        {
            get
            {
                if (_activeDataSmallSection != null) 
                    return _activeDataSmallSection;
                
                if (_tableTree.TryRead(TableSchema.ActiveSectionSlice, out var reader) == false)
                    throw new VoronErrorException($"Could not find active sections for {Name}");

                long pageNumber = reader.Read<long>();

                _activeDataSmallSection = new ActiveRawDataSmallSection(_tx, pageNumber);
                _activeDataSmallSection.DataMoved += OnDataMoved;
                return _activeDataSmallSection;
            }
        }

        private void OnDataMoved(ReadOnlySpan<MovedValue> moved)
        {
#if DEBUG
            foreach (ref readonly var value in moved)
            {
                if (IsOwned(value.PreviousId) == false || IsOwned(value.NewId) == false)
                {
                    VoronUnrecoverableErrorException.Raise(_tx.LowLevelTransaction,
                        $"Cannot move data in section because the old ({value.PreviousId}) or new ({value.NewId}) belongs to a different owner");
                }
            }
#endif
            // all the old ids go first: a new id can be the old id of another value in the list
            foreach (ref readonly var value in moved)
            {
                DeleteValueFromIndex(value.PreviousId, new TableValueReader(value.Data, value.Size));
            }

            foreach (ref readonly var value in moved)
            {
                InsertIndexValuesFor(value.NewId, new TableValueReader(value.Data, value.Size));
                if (value.Compressed)
                    _tx.CachedDecompressedBuffersByStorageId.Remove(value.PreviousId);
            }
        }

        /// <summary>
        /// Tables should not be loaded using this function. The proper way to
        /// do this is to use the OpenTable method in the Transaction class.
        /// Using this constructor WILL NOT register the Table for commit in
        /// the Transaction, and hence changes WILL NOT be committed.
        /// </summary>
        public Table(TableSchema schema, Slice name, Transaction tx, Tree tableTree, byte tableType, bool doSchemaValidation = false, bool prefetch = false)
        {
            Name = name;

            _schema = schema;
            _tx = tx;
            _tableType = tableType;
            _prefetch = prefetch;

            _tableTree = tableTree;
            if (_tableTree == null)
                throw new ArgumentNullException(nameof(tableTree), "Cannot open table " + Name);

            var stats = (TableSchemaStats*)_tableTree.DirectRead(TableSchema.StatsSlice);
            if (stats == null)
                throw new InvalidDataException($"Cannot find stats value for table {name}");

            NumberOfEntries = stats->NumberOfEntries;
            _overflowPageCount = stats->OverflowPageCount;

            if (doSchemaValidation)
            {
                byte* writtenSchemaData = _tableTree.DirectRead(TableSchema.SchemasSlice);
                int writtenSchemaDataSize = _tableTree.GetDataSize(TableSchema.SchemasSlice);
                var actualSchema = TableSchema.ReadFrom(tx.Allocator, writtenSchemaData, writtenSchemaDataSize);
                actualSchema.Validate(schema);
            }
        }

        /// <summary>
        /// this overload is meant to be used for global reads only, when want to use
        /// a global index to find data, without touching the actual table.
        /// </summary>
        public Table(TableSchema schema, Transaction tx, EventHandler<InvalidOperationException> onCorruptedDataHandler = null, bool prefetch = false)
        {
            _schema = schema;
            _tx = tx;
            _forGlobalReadsOnly = true;
            _tableType = 0;
            _onCorruptedDataHandler = onCorruptedDataHandler;
            _prefetch = prefetch;
        }

        public bool ReadByKey(Slice key, out TableValueReader reader)
        {
            if (TryFindIdFromPrimaryKey(key, out long id) == false)
            {
                reader = default(TableValueReader);
                return false;
            }

            var rawData = DirectRead(id, out int size, out _);
            reader = new TableValueReader(id, rawData, size);
            return true;
        }

        public bool Read(ByteStringContext context, TableSchema.FixedSizeKeyIndexDef index, long value, out TableValueReader reader)
        {
            var fst = GetEtagTree(index);

            using (fst.Read(value, out var read))
            {
                if (read.HasValue == false)
                {
                    reader = default;
                    return false;
                }

                var storageId = read.CreateReader().Read<long>();

                ReadById(storageId, out reader);
                return true;
            }
        }

        public bool VerifyKeyExists(Slice key)
        {
            var pkTree = GetTree(_schema.Key);
            if (pkTree == null)
                return false;

            return pkTree.TryRead(key, out _);
        }

        internal bool TryFindIdFromPrimaryKey(Slice key, out long id)
        {
            id = -1;
            var pkTree = GetTree(_schema.Key);
            if (pkTree == null)
                return false;

            if (pkTree.TryRead(key, out var reader) == false)
                return false;
            
            id = reader.Read<long>();
            return true;
        }

        private byte* DirectReadRaw(long id, out int size, out bool compressed)
        {
            var posInPage = id % Constants.Storage.PageSize;
            if (posInPage == 0) // large
            {
                var page = _tx.LowLevelTransaction.GetPage(id / Constants.Storage.PageSize);
                size = page.OverflowSize;

                byte* ptr = page.Pointer + PageHeader.SizeOf;

                compressed = (page.Flags & PageFlags.Compressed) == PageFlags.Compressed;
                return ptr;
            }

            // here we rely on the fact that RawDataSmallSection can
            // read any RawDataSmallSection piece of data, not just something that
            // it exists in its own section, but anything from other sections as well
            return RawDataSection.DirectRead(_tx.LowLevelTransaction, id, out size, out compressed);
        }

        public void DirectRead(long id, out TableValueReader tvr)
        {
            var rawData = DirectRead(id, out int size, out _);
            tvr = new TableValueReader(id, rawData, size);
        }

        public byte* DirectRead(long id, out int size, out bool compressed)
        {
            var result = DirectReadRaw(id, out size, out compressed);
            if (compressed == false)
                return result;

            return DirectReadDecompress(id, result, ref size);
        }

        private byte* DirectReadDecompress(long id, byte* directRead, ref int size)
        {
            if (_tx.CachedDecompressedBuffersByStorageId.TryGetValue(id, out var t))
            {
                size = t.Length;
                return t.Ptr;
            }

            // we explicitly do *not* dispose the buffer, it lives as long as the tx
            var _ = DecompressValue(_tx, directRead, size, out ByteString buffer);
            _tx.LowLevelTransaction.DecompressedBufferBytes += buffer.Length;

            _tx.CachedDecompressedBuffersByStorageId[id] = buffer;

            size = buffer.Length;
            return buffer.Ptr;
        }

        public int GetSize(long id)
        {
            var ptr = DirectReadRaw(id, out var size, out var compressed);
            if (compressed == false)
                return size;

            if (_tx.CachedDecompressedBuffersByStorageId.TryGetValue(id, out var t))
                return t.Length;

            BlittableJsonReaderBase.ReadVariableSizeIntInReverse(ptr, size - 1, out var offset);
            int length = size - offset;

            int decompressedSize = GetDecompressedSize(new Span<byte>(ptr, length));
            return decompressedSize;
        }

        private static ReadOnlySpan<byte> LookupTable => new byte[] { 5, 6, 7, 9 };
        private static int GetDecompressedSize(Span<byte> buffer)
        {
            byte marker = buffer[4];
            int dicIdCode = marker & 3;
            bool singleElement = ((marker >> 5) & 1) == 1;
            int sizeId = marker >> 6;
            if (dicIdCode > 3)
                throw new ArgumentOutOfRangeException("DicId was: +" + dicIdCode, nameof(dicIdCode));

            var pos = (int)LookupTable[dicIdCode];
            if (singleElement == false)
                pos++;
       
            ulong decompressedSize = sizeId switch
            {
                0 => buffer[pos],
                1 => Unsafe.ReadUnaligned<ushort>(ref buffer[pos]) + 256UL,
                2 => Unsafe.ReadUnaligned<uint>(ref buffer[pos]),
                3 => Unsafe.ReadUnaligned<ulong>(ref buffer[pos]),
                _ => throw new ArgumentOutOfRangeException(nameof(sizeId))
            };
            if (decompressedSize > int.MaxValue)
                throw new ArgumentException("Decompress size cannot be " + decompressedSize, nameof(decompressedSize));
            return (int)decompressedSize;
        }

        internal static ByteStringContext<ByteStringMemoryCache>.InternalScope DecompressValue(
            Transaction tx,
            byte* ptr, int size, out ByteString buffer)
        {
            var dicId = BlittableJsonReaderBase.ReadVariableSizeIntInReverse(ptr, size - 1, out var offset);
            int length = size - offset;
            var dictionary = tx.LowLevelTransaction.Environment.CompressionDictionariesHolder
                .GetCompressionDictionaryFor(tx, dicId);

            int decompressedSize = GetDecompressedSize(new Span<byte>(ptr, length));
            var internalScope = tx.Allocator.Allocate(decompressedSize, out buffer);
            var actualSize = ZstdLib.Decompress(ptr, length, buffer.Ptr, buffer.Length, dictionary);
            if (actualSize != decompressedSize)
                throw new InvalidDataException($"Got decompressed size {actualSize} but expected {decompressedSize} in tx #{tx.LowLevelTransaction.Id}, dic id: {dictionary?.Id ?? 0}");
            return internalScope;
        }

        public (int AllocatedSize, bool IsCompressed) GetInfoFor(long id)
        {
            var posInPage = id % Constants.Storage.PageSize;
            if (posInPage == 0) // large value
            {
                var page = _tx.LowLevelTransaction.GetPage(id / Constants.Storage.PageSize);

                var allocated = Paging.GetNumberOfOverflowPages(page.OverflowSize);

                return (allocated * Constants.Storage.PageSize, page.Flags.HasFlag(PageFlags.Compressed));
            }

            // here we rely on the fact that RawDataSmallSection can
            // read any RawDataSmallSection piece of data, not just something that
            // it exists in its own section, but anything from other sections as well
            var entry = RawDataSection.GetEntry(_tx.LowLevelTransaction, id);
            return (entry.AllocatedSize, entry.IsCompressed);
        }

        public long Update(long id, TableValueBuilder builder, bool forceUpdate = false)
        {
            AssertWritableTable();

            if (_schema.Compressed && builder.CompressionTried == false)
                builder.TryCompression(this, _schema);

            int size = builder.Size;

            // We must read before we call TryWriteDirect, because it will modify the size

            var oldData = DirectReadRaw(id, out var oldDataSize, out var oldCompressed);
            AssertNoReferenceToOldData(builder, oldData, oldDataSize);

            ByteStringContext<ByteStringMemoryCache>.InternalScope oldDataDecompressedScope = default;
            if (oldCompressed)
            {
                oldDataDecompressedScope = DecompressValue(_tx, oldData, oldDataSize, out var buffer);
                oldData = buffer.Ptr;
                oldDataSize = buffer.Length;
            }

            // first, try to fit in place, either in small or large sections
            var prevIsSmall = id % Constants.Storage.PageSize != 0;
            if (size + sizeof(RawDataSection.RawDataEntrySizes) < RawDataSection.MaxItemSize)
            {
                if (prevIsSmall && ActiveDataSmallSection.TryWriteDirect(id, size, builder.Compressed, out byte* pos))
                {
                    var tvr = new TableValueReader(oldData, oldDataSize);
                    UpdateValuesFromIndex(id,
                        tvr,
                        builder,
                        forceUpdate);
                    if (oldCompressed)
                    {
                        oldDataDecompressedScope.Dispose();
                        _tx.ForgetAbout(id);
                    }

                    builder.CopyTo(pos);

                    return id;
                }

                // then, inside its page with the same id (an indirect page), so the other indexes stay as they are
                if (prevIsSmall && RawDataSection.IsInIndirectPage(_tx.LowLevelTransaction, id))
                {
                    // moving the value inside its page overwrites the old content, which the index update still reads
                    var oldValue = oldData;
                    ByteStringContext<ByteStringMemoryCache>.InternalScope oldValueCopyScope = default;
                    if (oldCompressed == false)
                    {
                        oldValueCopyScope = _tx.Allocator.Allocate(oldDataSize, out ByteString oldValueCopy);
                        Memory.Copy(oldValueCopy.Ptr, oldData, oldDataSize);
                        oldValue = oldValueCopy.Ptr;
                    }

                    if (ActiveDataSmallSection.TryUpdateInPage(id, size, builder.Compressed, out pos))
                    {
                        UpdateValuesFromIndex(id, new TableValueReader(oldValue, oldDataSize), builder, forceUpdate);
                        oldValueCopyScope.Dispose();
                        if (oldCompressed)
                        {
                            oldDataDecompressedScope.Dispose();
                            _tx.ForgetAbout(id);
                        }

                        builder.CopyTo(pos);
                        return id;
                    }

                    oldValueCopyScope.Dispose();
                }
            }
            else if (prevIsSmall == false)
            {
                var pageNumber = id / Constants.Storage.PageSize;
                var page = _tx.LowLevelTransaction.GetPage(pageNumber);
                var existingNumberOfPages = Paging.GetNumberOfOverflowPages(page.OverflowSize);
                var newNumberOfPages = Paging.GetNumberOfOverflowPages(builder.Size);

                if (existingNumberOfPages == newNumberOfPages)
                {
                    page = _tx.LowLevelTransaction.ModifyPage(pageNumber);

                    var pos = page.Pointer + PageHeader.SizeOf;

                    AssertNoReferenceToOldData(builder, pos, builder.Size);

                    var tvr = new TableValueReader(oldData, oldDataSize);
                    UpdateValuesFromIndex(id, tvr, builder, forceUpdate);

                    if (oldCompressed)
                    {
                    oldDataDecompressedScope.Dispose();
                        _tx.ForgetAbout(id);
                    }

                    // MemoryCopy into final position.
                    page.OverflowSize = builder.Size;

                    if (builder.Compressed)
                        page.Flags |= PageFlags.Compressed;
                    else if (page.Flags.HasFlag(PageFlags.Compressed))
                        page.Flags &= ~PageFlags.Compressed;

                    builder.CopyTo(pos);

                    return id;
                }
            }

            // can't fit in place, will just delete & insert instead
            Delete(id, oldData, oldDataSize, oldCompressed);
            oldDataDecompressedScope.Dispose();

            return Insert(builder);
        }

        [Conditional("DEBUG")]
        private void AssertNoReferenceToThisPage(TableValueBuilder builder, long id)
        {
            if (builder == null)
                return;

            var pageNumber = id / Constants.Storage.PageSize;
            var page = _tx.LowLevelTransaction.GetPage(pageNumber);
            for (int i = 0; i < builder.Count; i++)
            {
                Slice slice;
                using (builder.SliceFromLocation(_tx.Allocator, i, out slice))
                {
                    if (slice.Content.Ptr >= page.Pointer &&
                        slice.Content.Ptr < page.Pointer + Constants.Storage.PageSize)
                    {
                        throw new InvalidOperationException(
                            "Invalid attempt to insert data with the source equals to the range we are modifying. This is not permitted since it can cause data corruption when table defrag happens");
                    }
                }
            }
        }

        [Conditional("DEBUG")]
        private void AssertNoReferenceToOldData(TableValueBuilder builder, byte* oldData, int oldDataSize)
        {
            for (int i = 0; i < builder.Count; i++)
            {
                using (builder.SliceFromLocation(_tx.Allocator, i, out Slice slice))
                {
                    if (slice.Content.Ptr >= oldData &&
                        slice.Content.Ptr < oldData + oldDataSize)
                    {
                        throw new InvalidOperationException(
                            "Invalid attempt to update data with the source equals to the range we are modifying. This is not permitted since it can cause data corruption when table defrag happens. You probably should clone your data.");
                    }
                }
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool IsOwned(long id)
        {
            var posInPage = id % Constants.Storage.PageSize;

            if (posInPage != 0)
                return ActiveDataSmallSection.IsOwned(id);

            // large value

            var page = _tx.LowLevelTransaction.GetPage(id / Constants.Storage.PageSize);
            var header = (RawDataOverflowPageHeader*)page.Pointer;

            return header->SectionOwnerHash == ActiveDataSmallSection.SectionOwnerHash;
        }

        public void Delete(long id)
        {
            if (IsOwned(id) == false)
                ThrowNotOwned(id);

            AssertWritableTable();

            var ptr = DirectReadRaw(id, out int size, out bool compressed);

            if (compressed)
            {
                _tx.ForgetAbout(id);

                using (var decompressValue = DecompressValue(_tx, ptr, size, out ByteString buffer))
                {
                    ptr = buffer.Ptr;
                    size = buffer.Length;

                    var tvr = new TableValueReader(ptr, size);
                    DeleteValueFromIndex(id, tvr);
                }
            }
            else
            {
                var tvr = new TableValueReader(ptr, size);
                DeleteValueFromIndex(id, tvr);
            }

            DeleteInternal(id);
        }

        public void Delete(long id, byte* ptr, int size, bool compressed)
        {
            if (IsOwned(id) == false)
                ThrowNotOwned(id);

            AssertWritableTable();

            var tvr = new TableValueReader(ptr, size);
            DeleteValueFromIndex(id, tvr);
            if (compressed)
                _tx.ForgetAbout(id);
            DeleteInternal(id);
        }

        private void DeleteInternal(long id)
        {
            var largeValue = (id % Constants.Storage.PageSize) == 0;
            if (largeValue)
            {
                var pageNumber = id / Constants.Storage.PageSize;
                var page = _tx.LowLevelTransaction.GetPage(pageNumber);
                var numberOfPages = Paging.GetNumberOfOverflowPages(page.OverflowSize);

                for (var i = 0; i < numberOfPages; i++)
                {
                    _tx.LowLevelTransaction.FreePage(pageNumber + i);
                }
                _overflowPageCount -= numberOfPages;
            }

            NumberOfEntries--;

            using (_tableTree.DirectAdd(TableSchema.StatsSlice, sizeof(TableSchemaStats), out byte* updatePtr))
            {
                var stats = (TableSchemaStats*)updatePtr;

                stats->NumberOfEntries = NumberOfEntries;
                stats->OverflowPageCount = _overflowPageCount;
            }

            if (largeValue)
                return;

            var rawDataSection = ActiveDataSmallSection.Free(id);
            if (ActiveDataSmallSection.Contains(id))
            {
                if (ActiveDataSmallSection.NumberOfEntries is 0)
                {
                    // if we have _zero_ entries in the active section, we
                    // can immediately delete it...
                    DiscardEmptyActiveSection();
                }
                return;
            }

            var density = rawDataSection.Density;
            if (density > 0.5)
                return;

            var sectionPageNumber = RawDataSection.GetSectionPageNumber(_tx.LowLevelTransaction, id);
            if (density > 0.15)
            {
                ActiveCandidateSection.Add(sectionPageNumber);
                return;
            }

            ReleaseNearlyEmptySection(id, sectionPageNumber);
        }

        private void ReleaseNearlyEmptySection(long id, long sectionPageNumber)
        {
            // move all the data to the current active section (maybe creating a new one
            // if this is busy)

            // if this is in the active candidate list, remove it so it cannot be reused if the current
            // active is full and need a new one
            ActiveCandidateSection.Delete(sectionPageNumber);
            // need to remove it from the inactive tracking because it is going to be freed in a bit
            InactiveSections.Delete(sectionPageNumber);

            var idsInSection = ActiveDataSmallSection.GetAllIdsInSectionContaining(id);
            foreach (var idToMove in idsInSection)
            {
                var pos = ActiveDataSmallSection.DirectRead(idToMove, out int itemSize, out bool compressed);

                var dataPtr = pos;
                var dataSize = itemSize;
                ByteStringContext<ByteStringMemoryCache>.InternalScope decompressedScope = default;
                if (compressed)
                {
                    decompressedScope = DecompressValue(_tx, dataPtr, dataSize, out var buffer);
                    dataSize = buffer.Length;
                    dataPtr = buffer.Ptr;
                }

                Debug.Assert(itemSize + sizeof(RawDataSection.RawDataEntrySizes) < RawDataSection.MaxItemSize);
                if (ActiveDataSmallSection.TryAllocate(itemSize, out long newId) == false)
                {
                    newId = AllocateFromAnotherSection(itemSize);
                }

                if (ActiveDataSmallSection.TryWriteDirect(newId, itemSize, compressed, out byte* writePos) == false)
                    throw new VoronErrorException($"Cannot write to newly allocated size in {Name} during delete");

                Memory.Copy(writePos, pos, itemSize);

                var moved = new MovedValue(idToMove, newId, dataPtr, dataSize, compressed);
                OnDataMoved(new ReadOnlySpan<MovedValue>(in moved));

                // avoiding try / finally or using here for perf reasons
                // if we get an error, it will get cleaned up by the context anyway
                decompressedScope.Dispose();
            }

            ActiveDataSmallSection.DeleteSection(sectionPageNumber);
        }

        [DoesNotReturn]
        private void ThrowNotOwned(long id)
        {
            if (_forTestingPurposes?.DisableDebugAssertionForThrowNotOwned == false)
                Debug.Assert(false, $"Trying to delete a value (id:{id}) from the wrong table ('{Name}')");
            throw new VoronErrorException($"Trying to delete a value (id:{id}) from the wrong table ('{Name}')");
        }

        [DoesNotReturn]
        private void ThrowInvalidAttemptToRemoveValueFromIndexAndNotFindingIt(long id, Slice indexDefName)
        {
            throw new VoronErrorException(
                $"Invalid index {indexDefName} on {Name}, attempted to delete value but the value from {id} wasn\'t in the index");
        }

        private void DeleteValueFromIndex(long id, in TableValueReader value)
        {
            AssertWritableTable();

            if (_schema.Key != null)
            {
                using (_schema.Key.GetValue(_tx.Allocator, value, out Slice keySlice))
                {
                    var pkTree = GetTree(_schema.Key);
                    pkTree.Delete(keySlice);
                }
            }

            foreach (var indexDef in _schema.Indexes.Values)
            {
                // For now we wont create secondary indexes on Compact trees.
                var indexTree = GetTree(indexDef);
                using (indexDef.GetValue(_tx.Allocator, value, out Slice val))
                {
                    var fst = GetFixedSizeTree(indexTree, val.Clone(_tx.Allocator), 0, indexDef.IsGlobal);
                    if (fst.Delete(id) == false)
                    {
                        ThrowInvalidAttemptToRemoveValueFromIndexAndNotFindingIt(id, indexDef.Name);
                    }
                }
            }

            foreach (var dynamicKeyIndexDef in _schema.DynamicKeyIndexes.Values)
            {
                using (dynamicKeyIndexDef.GetValue(_tx, value, out Slice val))
                {
                    dynamicKeyIndexDef.OnIndexEntryChanged(_tx, val, oldValue: value, newValue: TableValueReaderUtils.EmptyReader);

                    var tree = GetTree(dynamicKeyIndexDef);
                    RemoveValueFromDynamicIndex(id, dynamicKeyIndexDef, tree, val);
                }
            }

            foreach (var indexDef in _schema.FixedSizeIndexes.Values)
            {
                var index = GetEtagTree(indexDef);
                var key = indexDef.GetValue(value);
                if (index.Delete(key, direct: _directEtagDeletes) == false)
                {
                    ThrowInvalidAttemptToRemoveValueFromIndexAndNotFindingIt(id, indexDef.Name);
                }
            }
        }

        
        /// <summary>
        /// Pages modified when updating the value with the given <paramref name="id"/>.
        /// </summary>
        /// <returns></returns>
        public int GetPagesToUpdate(long id, Span<long> pages)
        {
            var llt = _tx.LowLevelTransaction;
            var count = 0;
            count = Add(llt, pages, count, id / Constants.Storage.PageSize);
            if (id % Constants.Storage.PageSize != 0) // a small value: its section header page tracks its space
                count = Add(llt, pages, count, RawDataSection.GetSectionPageNumber(llt, id));
            return count;

            // a page in scratch is in memory, and its data file copy is stale
            static int Add(LowLevelTransaction llt, Span<long> pages, int count, long page)
            {
                if (llt.IsInScratch(page))
                    return count;
                pages[count] = page;
                return count + 1;
            }
        }

        /// <summary>
        /// Resource intensive function that validates fixed size trees in the table's schema
        /// </summary>
        public void AssertValidFixedSizeTrees()
        {
            foreach (var fsi in _schema.FixedSizeIndexes)
            {
                GetEtagTree(fsi.Value).ValidateTree_Forced();
            }
        }

        public long Insert(TableValueBuilder builder)
        {
            AssertWritableTable();

            if (_schema.Compressed
                // we may have tried compressing in the update, so no need to repeat it
                && builder.CompressionTried == false)
                builder.TryCompression(this, _schema);

            byte* pos;
            long id;

            if (builder.Size + sizeof(RawDataSection.RawDataEntrySizes) < RawDataSection.MaxItemSize)
            {
                if (ActiveDataSmallSection.TryAllocate(builder.Size, out id) == false)
                {
                    id = AllocateFromAnotherSection(builder.Size);
                }
                AssertNoReferenceToThisPage(builder, id);

                if (ActiveDataSmallSection.TryWriteDirect(id, builder.Size, builder.Compressed, out pos) == false)
                    ThrowBadWriter(builder.Size, id, builder.Compressed);

                // Memory Copy into final position.
                builder.CopyTo(pos);
            }
            else
            {
                var page = AllocatePageForLargeValue(builder.Size, builder.Compressed);

                pos = page.DataPointer;

                builder.CopyTo(pos);

                id = page.PageNumber * Constants.Storage.PageSize;
            }

            var tvr = builder.CreateReader(pos);
            InsertIndexValuesFor(id, tvr);

            NumberOfEntries++;

            using (_tableTree.DirectAdd(TableSchema.StatsSlice, sizeof(TableSchemaStats), out byte* ptr))
            {
                var stats = (TableSchemaStats*)ptr;

                stats->NumberOfEntries = NumberOfEntries;
                stats->OverflowPageCount = _overflowPageCount;
            }

            return id;
        }

        private Page AllocatePageForLargeValue(int size, bool compressed)
        {
            var numberOfOverflowPages = Paging.GetNumberOfOverflowPages(size);
            var page = _tx.LowLevelTransaction.AllocatePage(numberOfOverflowPages);
            _overflowPageCount += numberOfOverflowPages;

            page.Flags = PageFlags.Overflow | PageFlags.RawData;
            if (compressed)
                page.Flags |= PageFlags.Compressed;

            page.OverflowSize = size;

            ((RawDataOverflowPageHeader*)page.Pointer)->SectionOwnerHash = ActiveDataSmallSection.SectionOwnerHash;
            ((RawDataOverflowPageHeader*)page.Pointer)->TableType = _tableType;
            return page;
        }

        private long AllocateFromAnotherSection(int itemSize)
        {
            InactiveSections.Add(_activeDataSmallSection.PageNumber);

            if (TryFindMatchFromCandidateSections(itemSize, out long id))
                return id;

            CreateNewActiveSection();

            if (ActiveDataSmallSection.TryAllocate(itemSize, out id) == false)
                ThrowBadAllocation(itemSize);

            return id;
        }

        [DoesNotReturn]
        private void ThrowBadWriter(int size, long id, bool compressed)
        {
            throw new VoronErrorException(
                $"After successfully allocating {new Size(size, SizeUnit.Bytes)} bytes (id: {id} compressed: {compressed}), failed to write them on {Name}");
        }

        [DoesNotReturn]
        private void ThrowBadAllocation(int size)
        {
            throw new VoronErrorException(
                $"After changing active sections, failed to allocate {new Size(size, SizeUnit.Bytes)} bytes on {Name}");
        }

        internal sealed class CompressionDictionariesHolder : IDisposable
        {
            private readonly ConcurrentDictionary<int, ZstdLib.CompressionDictionary> _compressionDictionaries = new();
            public ConcurrentDictionary<int, ZstdLib.CompressionDictionary> CompressionDictionaries => _compressionDictionaries;

            public ZstdLib.CompressionDictionary GetCompressionDictionaryFor(Transaction tx, int id)
            {
                if (_compressionDictionaries.TryGetValue(id, out var current))
                    return current;

                current = CreateCompressionDictionary(tx, id);

                var result = _compressionDictionaries.GetOrAdd(id, current);
                if (result != current)
                    current.Dispose();
                return result;
            }

            public IEnumerable<ZstdLib.CompressionDictionary> GetInStorageDictionaries(Transaction tx)
            {
                var tree = tx.ReadTree(TableSchema.CompressionDictionariesSlice);
                if (tree == null)
                    yield break;

                using (var iterator = tree.Iterate(true))
                {
                    if (iterator.Seek(Slices.BeforeAllKeys) == false)
                        yield break;

                    do
                    {
                        var id = iterator.CurrentKey.CreateReader().ReadBigEndian<int>();
                        var dict = CreateCompressionDictionary(tx, id);
                        yield return dict;
                    } while (iterator.MoveNext());
                }
            }

            private ZstdLib.CompressionDictionary CreateCompressionDictionary(Transaction tx, int id)
            {
                var dictionariesTree = tx.ReadTree(TableSchema.CompressionDictionariesSlice);
                var rev = Bits.SwapBytes(id);
                using var _ = Slice.From(tx.Allocator, (byte*)&rev, sizeof(int), out var slice);
                var readResult = dictionariesTree?.Read(slice);
                if (readResult == null)
                {
                    // we may be checking an empty section, so let's return an empty
                    // dictionary there
                    if (id == 0)
                    {
                        return new ZstdLib.CompressionDictionary(0, null, 0, 3);
                    }

                    throw new InvalidOperationException("Trying to read dictionary: " + id + " but it was not found!");
                }

                var info = (CompressionDictionaryInfo*)readResult.Reader.Base;
                var dic = new ZstdLib.CompressionDictionary(id,
                    readResult.Reader.Base + sizeof(CompressionDictionaryInfo),
                    readResult.Reader.Length - sizeof(CompressionDictionaryInfo), 3)
                {
                    ExpectedCompressionRatio = info->ExpectedCompressionRatio
                };
                return dic;
            }

            private void ClearCompressionDictionaries()
            {
                _compressionDictionaries.Clear();
            }

            public void Dispose()
            {
                foreach (var (_, dic) in _compressionDictionaries)
                {
                    dic.Dispose();
                }
            }

            public bool Remove(int id)
            {
                // Intentionally orphaning the dictionary here, we'll let the 
                // GC's finalizer to clear it up, this is a *very* rare operation.
                return _compressionDictionaries.TryRemove(id, out _);
            }

            internal TestingStuff _forTestingPurposes;

            internal TestingStuff ForTestingPurposesOnly()
            {
                if (_forTestingPurposes != null)
                    return _forTestingPurposes;

                return _forTestingPurposes = new TestingStuff(ClearCompressionDictionaries);
            }

            internal class TestingStuff
            {
                private readonly Action _clearCompressionDictionaries;

                public TestingStuff(Action clearCompressionDictionaries)
                {
                    _clearCompressionDictionaries = clearCompressionDictionaries;
                }

                public void ClearCompressionDictionaries()
                {
                    _clearCompressionDictionaries.Invoke();
                }
            }
        }

        private void UpdateValuesFromIndex(long id, in TableValueReader oldVer, TableValueBuilder newVer, bool forceUpdate)
        {
            AssertWritableTable();

            using (Slice.External(_tx.Allocator, (byte*)&id, sizeof(long), out Slice idAsSlice))
            {
                if (_schema.Key != null)
                {
                    using (_schema.Key.GetValue(_tx.Allocator, oldVer, out Slice oldKeySlice))
                    using (_schema.Key.GetValue(_tx.Allocator, newVer, out Slice newKeySlice))
                    {
                        if (SliceComparer.AreEqual(oldKeySlice, newKeySlice) == false ||
                            forceUpdate)
                        {
                            var pkTree = GetTree(_schema.Key);
                            pkTree.Delete(oldKeySlice);
                            pkTree.Add(newKeySlice, idAsSlice);
                        }
                    }
                }

                foreach (var indexDef in _schema.Indexes.Values)
                {
                    // For now we wont create secondary indexes on Compact trees.
                    using (indexDef.GetValue(_tx.Allocator, oldVer, out Slice oldVal))
                    using (indexDef.GetValue(_tx.Allocator, newVer, out Slice newVal))
                    {
                        if (SliceComparer.AreEqual(oldVal, newVal) == false ||
                            forceUpdate)
                        {
                            var indexTree = GetTree(indexDef);
                            var fst = GetFixedSizeTree(indexTree, oldVal.Clone(_tx.Allocator), 0, indexDef.IsGlobal);
                            fst.Delete(id);
                            fst = GetFixedSizeTree(indexTree, newVal.Clone(_tx.Allocator), 0, indexDef.IsGlobal);
                            fst.Add(id);
                        }
                    }
                }

                foreach (var dynamicKeyIndexDef in _schema.DynamicKeyIndexes.Values)
                {
                    using (dynamicKeyIndexDef.GetValue(_tx, oldVer, out Slice oldVal))
                    using (dynamicKeyIndexDef.GetValue(_tx, newVer, out Slice newVal))
                    {
                        dynamicKeyIndexDef.OnIndexEntryChanged(_tx, key: newVal, oldValue: oldVer, newValue: newVer);

                        if (SliceComparer.AreEqual(oldVal, newVal) == false ||
                            forceUpdate)
                        {
                            var indexTree = GetTree(dynamicKeyIndexDef);
                            RemoveValueFromDynamicIndex(id, dynamicKeyIndexDef, indexTree, oldVal);

                            AddValueToDynamicIndex(id, dynamicKeyIndexDef, indexTree, newVal, TreeNodeFlags.Data);
                        }
                    }
                }

                foreach (var indexDef in _schema.FixedSizeIndexes.Values)
                {
                    var index = GetEtagTree(indexDef);
                    var oldKey = indexDef.GetValue(oldVer);
                    var newKey = indexDef.GetValue(_tx.Allocator, newVer);

                    if (oldKey == newKey)
                    {
                        if (forceUpdate)
                            index.Add(newKey, idAsSlice); // overwrites the entry in place
                    }
                    else
                    {
                        index.Delete(oldKey);
                        if (index.Add(newKey, idAsSlice) == false)
                            ThrowInvalidDuplicateFixedSizeTreeKey(newKey, indexDef);
                    }
                }
            }
        }

        internal void AddValueToDynamicIndex(long id, DynamicKeyIndexDef dynamicKeyIndexDef, Tree indexTree, Slice newVal, TreeNodeFlags flags)
        {
            if (dynamicKeyIndexDef.SupportDuplicateKeys == false)
            {
                using (indexTree.DirectAdd(newVal, sizeof(long), flags, out var ptr))
                {
                    *(long*)ptr = id;
                }
            }
            else
            {
                var index = GetFixedSizeTree(indexTree, newVal, 0, dynamicKeyIndexDef.IsGlobal);
                index.Add(id);
            }
        }

        private void RemoveValueFromDynamicIndex(long id, DynamicKeyIndexDef dynamicKeyIndexDef, Tree tree, Slice val)
        {
            if (dynamicKeyIndexDef.SupportDuplicateKeys == false)
            {
                tree.Delete(val);
            }
            else
            {
                var fst = GetFixedSizeTree(tree, val.Clone(_tx.Allocator), 0, dynamicKeyIndexDef.IsGlobal);
                if (fst.Delete(id) == false)
                {
                    ThrowInvalidAttemptToRemoveValueFromIndexAndNotFindingIt(id, dynamicKeyIndexDef.Name);
                }
            }
        }

        // Large values live on standalone overflow pages that belong to no section or page-set, so there is no
        // enumerator; we find them by walking every entry (via one local index) and taking the page-aligned ids.
        internal IEnumerable<long> GetAllLargeValuePageNumbers()
        {
            foreach (var id in EnumerateAllEntryIds())
            {
                // A page-aligned id means the value is stored on its own overflow page(s).
                if (id % Constants.Storage.PageSize == 0)
                    yield return id / Constants.Storage.PageSize;
            }

            IEnumerable<long> EnumerateAllEntryIds()
            {
                if (_schema.Key is { IsGlobal: false })
                {
                    var tree = GetTree(_schema.Key);
                    if (tree == null)
                        yield break;

                    using (var it = tree.Iterate(_prefetch))
                    {
                        if (it.Seek(Slices.BeforeAllKeys) == false)
                            yield break;

                        do
                        {
                            yield return it.CreateReaderForCurrent().Read<long>();
                        } while (it.MoveNext());
                    }

                    yield break;
                }

                var variableSizeIndex = _schema.Indexes.Values.FirstOrDefault(x => x.IsGlobal == false);
                if (variableSizeIndex != null)
                {
                    var tree = GetTree(variableSizeIndex);
                    if (tree == null)
                        yield break;

                    using (var it = tree.Iterate(_prefetch))
                    {
                        if (it.Seek(Slices.BeforeAllKeys) == false)
                            yield break;

                        do
                        {
                            var value = it.CurrentKey.Clone(_tx.Allocator);
                            try
                            {
                                var fstIndex = GetFixedSizeTree(tree, value, 0, variableSizeIndex.IsGlobal);
                                using (var entryIt = fstIndex.Iterate())
                                {
                                    if (entryIt.Seek(long.MinValue) == false)
                                        continue;

                                    do
                                    {
                                        yield return entryIt.CurrentKey;
                                    } while (entryIt.MoveNext());
                                }
                            }
                            finally
                            {
                                value.Release(_tx.Allocator);
                            }
                        } while (it.MoveNext());
                    }

                    yield break;
                }

                var fixedSizeIndex = _schema.FixedSizeIndexes.Values.FirstOrDefault(x => x.IsGlobal == false);
                if (fixedSizeIndex != null)
                {
                    var fst = GetEtagTree(fixedSizeIndex);
                    using (var it = fst.Iterate(_prefetch))
                    {
                        if (it.Seek(long.MinValue) == false)
                            yield break;

                        do
                        {
                            yield return ReadFixedSizeIndexEntryId(it);
                        } while (it.MoveNext());
                    }
                }

                // A table with only global indexes cannot be enumerated locally (StorageCompaction throws in
                // that case); we simply skip it here
            }
        }

        internal long Insert(in TableValueReader reader)
        {
            AssertWritableTable();

            using var __ = Allocate(out var builder);

            byte* dataPtr = reader.Pointer;
            int dataSize = reader.Size;
            bool compressed = false;

            if (_schema.Compressed)
            {
                compressed = builder.TryCompression(this, _schema, ref dataPtr, ref dataSize);
            }

            long id;
            if (dataSize + sizeof(RawDataSection.RawDataEntrySizes) < RawDataSection.MaxItemSize)
            {
                if (ActiveDataSmallSection.TryAllocate(dataSize, out id) == false)
                {
                    id = AllocateFromAnotherSection(dataSize);
                }

                if (ActiveDataSmallSection.TryWriteDirect(id, dataSize, compressed, out var pos) == false)
                    ThrowBadWriter(dataSize, id, compressed);

                Memory.Copy(pos, dataPtr, dataSize);
            }
            else
            {
                var numberOfOverflowPages = Paging.GetNumberOfOverflowPages(dataSize);
                var page = _tx.LowLevelTransaction.AllocatePage(numberOfOverflowPages);
                _overflowPageCount += numberOfOverflowPages;

                page.Flags = PageFlags.Overflow | PageFlags.RawData;
                page.OverflowSize = dataSize;

                ((RawDataOverflowPageHeader*)page.Pointer)->SectionOwnerHash = ActiveDataSmallSection.SectionOwnerHash;
                ((RawDataOverflowPageHeader*)page.Pointer)->TableType = _tableType;

                if (compressed)
                {
                    page.Flags |= PageFlags.Compressed;
                }

                Memory.Copy(page.DataPointer, dataPtr, dataSize);

                id = page.PageNumber * Constants.Storage.PageSize;
            }

            InsertIndexValuesFor(id, reader);

            NumberOfEntries++;

            using (_tableTree.DirectAdd(TableSchema.StatsSlice, sizeof(TableSchemaStats), out byte* ptr))
            {
                var stats = (TableSchemaStats*)ptr;

                stats->NumberOfEntries = NumberOfEntries;
                stats->OverflowPageCount = _overflowPageCount;
            }

            return id;
        }

        private void InsertIndexValuesFor(long id, in TableValueReader value)
        {
            AssertWritableTable();

            var pk = _schema.Key;
            using (Slice.External(_tx.Allocator, (byte*)&id, sizeof(long), out Slice idAsSlice))
            {
                if (pk != null)
                {
                    using (pk.GetValue(_tx.Allocator, value, out Slice pkVal))
                    {
                        var pkIndex = GetTree(pk);

                        using (pkIndex.DirectAdd(pkVal, idAsSlice.Size, TreeNodeFlags.Data | TreeNodeFlags.NewOnly, out var ptr))
                        {
                            idAsSlice.CopyTo(ptr);
                        }
                    }
                }

                foreach (var indexDef in _schema.Indexes.Values)
                {
                    // For now we wont create secondary indexes on Compact trees.
                    using (indexDef.GetValue(_tx.Allocator, value, out Slice val))
                    {
                        var indexTree = GetTree(indexDef);
                        var index = GetFixedSizeTree(indexTree, val, 0, indexDef.IsGlobal);
                        index.Add(id);
                    }
                }

                foreach (var dynamicKeyIndexDef in _schema.DynamicKeyIndexes.Values)
                {
                    using (dynamicKeyIndexDef.GetValue(_tx, value, out Slice dynamicKey))
                    {
                        dynamicKeyIndexDef.OnIndexEntryChanged(_tx, dynamicKey, oldValue: TableValueReaderUtils.EmptyReader, newValue: value);
                        
                        var dynamicIndex = GetTree(dynamicKeyIndexDef);
                        AddValueToDynamicIndex(id, dynamicKeyIndexDef, dynamicIndex, dynamicKey, TreeNodeFlags.Data | TreeNodeFlags.NewOnly);
                    }
                }

                foreach (var indexDef in _schema.FixedSizeIndexes.Values)
                {
                    var index = GetEtagTree(indexDef);
                    var key = indexDef.GetValue(value);
                    if (index.Add(key, idAsSlice) == false)
                        ThrowInvalidDuplicateFixedSizeTreeKey(key, indexDef);
                }
            }
        }

        [DoesNotReturn]
        private void ThrowInvalidDuplicateFixedSizeTreeKey(long key, TableSchema.FixedSizeKeyIndexDef indexDef)
        {
            throw new VoronErrorException("Attempt to add duplicate value " + key + " to " + indexDef.Name + " on " + Name);
        }

        private EtagTree[] _resolvedEtagTrees;

        public EtagTree GetEtagTree(TableSchema.FixedSizeKeyIndexDef indexDef)
        {
            Debug.Assert(indexDef.CachePosition >= 0, $"fixed size index {indexDef.Name} has no cache position - it never went through DefineFixedSizeIndex");
            var trees = _resolvedEtagTrees ??= new EtagTree[_schema.FixedSizeIndexes.Count];
            ref EtagTree tree = ref trees[indexDef.CachePosition];
            if (tree.Index != null)
            {
                Debug.Assert(SliceComparer.Equals(tree.Name, indexDef.Name),
                    $"fixed size tree cache position {indexDef.CachePosition} holds '{tree.Name}' but was asked for '{indexDef.Name}' on table {Name}");
                return tree;
            }

            if (indexDef.IsGlobal)
            {
                return tree = new EtagTree(
                    _tx.GetGlobalFixedSizeTree(indexDef.Name, sizeof(long), isIndexTree: true, newPageAllocator: GlobalPageAllocator),
                    _tx.GetGlobalFixedSizeTree(indexDef.DeleteBufferName, 0, isIndexTree: true),
                    indexDef.DeleteBufferAllocatorName);
            }

            var parent = _tx.ReadTree(Name);
            return tree = new EtagTree(
                GetFixedSizeTree(parent, indexDef.Name, sizeof(long), isGlobal: false, isIndexTree: true),
                _tx.GetNestedFixedSizeTree(parent, indexDef.DeleteBufferName, 0, isIndexTree: true, newPageAllocator: null),
                indexDef.DeleteBufferAllocatorName);
        }

        internal FixedSizeTree GetFixedSizeTree(Tree parent, Slice name, ushort valSize, bool isGlobal, bool isIndexTree = false)
        {
            NewPageAllocator allocator = isGlobal ? GlobalPageAllocator : TablePageAllocator;

            return _tx.GetNestedFixedSizeTree(parent, name, valSize, isIndexTree | parent.IsIndexTree, allocator);
        }

        private void CreateNewActiveSection()
        {
            ushort maxSectionSizeInPages =
                _tx.LowLevelTransaction.Environment.Options.RunningOn32Bits
                    ? (ushort)((1 * Constants.Size.Megabyte) / Constants.Storage.PageSize)
                    : (ushort)((32 * Constants.Size.Megabyte) / Constants.Storage.PageSize);

            var newNumberOfPages = Math.Min(maxSectionSizeInPages,
                (ushort)(ActiveDataSmallSection.NumberOfPages * 2));

            _activeDataSmallSection = ActiveRawDataSmallSection.Create(_tx, Name, _tableType, newNumberOfPages);
            _activeDataSmallSection.DataMoved += OnDataMoved;
            var val = _activeDataSmallSection.PageNumber;
            using (Slice.External(_tx.Allocator, (byte*)&val, sizeof(long), out Slice pageNumber))
            {
                _tableTree.Add(TableSchema.ActiveSectionSlice, pageNumber);
            }
        }

        private void DiscardEmptyActiveSection()
        {
            long oldActiveSectionPageNumber = ActiveDataSmallSection.PageNumber;
            InactiveSections.Delete(oldActiveSectionPageNumber);
            ActiveCandidateSection.Delete(oldActiveSectionPageNumber);
            ActiveDataSmallSection.DeleteSection(oldActiveSectionPageNumber);

            using (var it = ActiveCandidateSection.Iterate())
            {
                // we try to find an active candidate section to use
                if (it.Seek(long.MinValue))
                {
                    var sectionPageNumber = it.CurrentKey;

                    _activeDataSmallSection = new ActiveRawDataSmallSection(_tx, sectionPageNumber);
                    ActiveCandidateSection.Delete(sectionPageNumber);
                }
                else
                {
                    // there are no candidates, so we'll scan to find the size of the previous sections
                    using (var itInactive = InactiveSections.Iterate())
                    {
                        // let's find the biggest section that we previously created...
                        ushort numberOfPages = 16;
                        if (itInactive.Seek(long.MinValue))
                        {
                            do
                            {
                                var sectionPages = new RawDataSection(_tx.LowLevelTransaction, itInactive.CurrentKey).NumberOfPages;
                                numberOfPages = Math.Max(numberOfPages, (ushort)sectionPages);
                            } while (itInactive.MoveNext());
                        }
                        _activeDataSmallSection = ActiveRawDataSmallSection.Create(_tx, Name, _tableType, numberOfPages);
                    }
                }
            }

            _activeDataSmallSection.DataMoved += OnDataMoved;
            var candidatePage = _activeDataSmallSection.PageNumber;
            using (Slice.External(_tx.Allocator, (byte*)&candidatePage, sizeof(long), out Slice pageNumber))
            {
                _tableTree.Add(TableSchema.ActiveSectionSlice, pageNumber);
            }
        }


        private bool TryFindMatchFromCandidateSections(int size, out long id)
        {
            using (var it = ActiveCandidateSection.Iterate())
            {
                if (it.Seek(long.MinValue))
                {
                    do
                    {
                        var sectionPageNumber = it.CurrentKey;

                        _activeDataSmallSection = new ActiveRawDataSmallSection(_tx, sectionPageNumber);

                        _activeDataSmallSection.DataMoved += OnDataMoved;
                        if (_activeDataSmallSection.TryAllocate(size, out id))
                        {
                            var candidatePage = _activeDataSmallSection.PageNumber;
                            using (Slice.External(_tx.Allocator, (byte*)&candidatePage, sizeof(long), out Slice pageNumber))
                            {
                                _tableTree.Add(TableSchema.ActiveSectionSlice, pageNumber);
                            }

                            ActiveCandidateSection.Delete(sectionPageNumber);
                            return true;
                        }
                    } while (it.MoveNext());
                }
            }
            id = 0;
            return false;
        }

        internal Tree GetTree(AbstractTreeIndexDef idx)
        {
            DisposableExceptions.ThrowIfDisposedOnDebug(_tx);

            // a global index lives in the transaction's root, where the transaction already caches it
            if (idx.IsGlobal)
                return _tx.ReadTree(idx.Name, isIndexTree: true, newPageAllocator: GlobalPageAllocator);

            Debug.Assert(idx.CachePosition >= 0, $"tree index {idx.Name} has no cache position - it never went through TableSchema.DefineIndex/DefineKey");

            var trees = _resolvedIndexTrees ??= new Tree[_schema.TreeIndexCount];
            ref Tree tree = ref trees[idx.CachePosition];
            if (tree != null)
            {
                Debug.Assert(SliceComparer.Equals(tree.Name, idx.Name),
                    $"index tree cache position {idx.CachePosition} holds '{tree.Name}' but was asked for '{idx.Name}' on table {Name}");
                return tree;
            }

            var treeHeader = (TreeRootHeader*)_tableTree.DirectRead(idx.Name);
            if (treeHeader == null)
                throw new VoronErrorException($"Cannot find tree {idx.Name} in table {Name}");

            return tree = Tree.Open(_tx.LowLevelTransaction, _tx, idx.Name, *treeHeader, isIndexTree: true, newPageAllocator: TablePageAllocator);
        }

        public bool DeleteByKey(Slice key)
        {
            AssertWritableTable();

            var pkTree = GetTree(_schema.Key);
            if (pkTree.TryRead(key, out var reader) == false)
                return false;

            // This is an implementation detail. We read the absolute location pointer (absolute offset on the file)
            var id = reader.Read<long>();

            // And delete the element accordingly.
            Delete(id);

            return true;
        }

        private IEnumerable<TableValueReader> GetSecondaryIndexForValue(Tree tree, Slice value, TableSchema.AbstractTreeIndexDef index, bool pullTvr = true)
        {
            try
            {
                var fstIndex = GetFixedSizeTree(tree, value, 0, index.IsGlobal);
                using (var it = fstIndex.Iterate())
                {
                    if (it.Seek(long.MinValue) == false)
                        yield break;

                    TableValueReader reader = default;
                    do
                    {
                        if (pullTvr)
                        {
                            ReadById(it.CurrentKey, out reader);
                        }

                        yield return reader;

                    } while (it.MoveNext());
                }
            }
            finally
            {
                value.Release(_tx.Allocator);
            }
        }

        private IEnumerable<TableValueReader> GetBackwardSecondaryIndexForValue(Tree tree, Slice value, TableSchema.AbstractTreeIndexDef index)
        {
            try
            {
                var fstIndex = GetFixedSizeTree(tree, value, 0, index.IsGlobal);
                using (var it = fstIndex.Iterate(_prefetch))
                {
                    if (it.SeekToLast() == false)
                        yield break;

                    do
                    {
                        ReadById(it.CurrentKey, out var reader);
                        yield return reader;
                    } while (it.MovePrev());
                }
            }
            finally
            {
                value.Release(_tx.Allocator);
            }
        }

        private void ReadById(long id, out TableValueReader reader)
        {
            var ptr = DirectRead(id, out int size, out _);
            reader = new TableValueReader(id, ptr, size);
        }


        public long GetNumberOfEntriesAfter(TableSchema.FixedSizeKeyIndexDef index, long afterValue, out long totalCount, Stopwatch overallDuration)
        {
            var fst = GetEtagTree(index);

            return fst.GetNumberOfEntriesAfter(afterValue, out totalCount, overallDuration, EstimationAccuracy.EstimateIfLongRunning);
        }

        public long GetNumberOfEntriesFor(TableSchema.FixedSizeKeyIndexDef index)
        {
            var fst = GetEtagTree(index);
            return fst.NumberOfEntries;
        }

        public IEnumerable<SeekResult> SeekForwardFrom(TableSchema.AbstractTreeIndexDef index, Slice value, long skip, bool startsWith = false)
        {
            var tree = GetTree(index);
            if (tree == null)
                yield break;

            using (var it = tree.Iterate(_prefetch))
            {
                if (startsWith)
                    it.SetRequiredPrefix(value);

                if (it.Seek(value) == false)
                    yield break;

                do
                {
                    foreach (var result in GetSecondaryIndexForValue(tree, it.CurrentKey.Clone(_tx.Allocator), index))
                    {
                        if (skip > 0)
                        {
                            skip--;
                            continue;
                        }

                        yield return new SeekResult
                        {
                            Key = it.CurrentKey,
                            Result = result
                        };
                    }
                } while (it.MoveNext());
            }
        }

        public IEnumerable<SeekResult> SeekForwardFromPrefix(TableSchema.AbstractTreeIndexDef index, Slice start, Slice prefix, long skip)
        {
            var tree = GetTree(index);
            if (tree == null)
                yield break;

            using (var it = tree.Iterate(_prefetch))
            {
                it.SetRequiredPrefix(prefix);

                if (it.Seek(start) == false)
                    yield break;

                do
                {
                    foreach (var result in GetSecondaryIndexForValue(tree, it.CurrentKey.Clone(_tx.Allocator), index))
                    {
                        if (skip > 0)
                        {
                            skip--;
                            continue;
                        }

                        yield return new SeekResult
                        {
                            Key = it.CurrentKey,
                            Result = result
                        };
                    }
                } while (it.MoveNext());
            }
        }

        public bool SeekOneForwardFromPrefix(TableSchema.AbstractTreeIndexDef index, Slice value, out TableValueReader reader)
        {
            reader = default;

            var tree = GetTree(index);
            if (tree == null)
                return false;

            using (var it = tree.Iterate(_prefetch))
            {
                it.SetRequiredPrefix(value);

                if (it.Seek(value) == false)
                    return false;

                do
                {
                    foreach (var result in GetSecondaryIndexForValue(tree, it.CurrentKey.Clone(_tx.Allocator), index))
                    {
                        reader = result;
                        return true;
                    }
                } while (it.MoveNext());
            }

            return false;
        }

        public IEnumerable<SeekResult> SeekBackwardFrom(TableSchema.AbstractTreeIndexDef index, Slice? prefix, Slice last, long skip)
        {
            var tree = GetTree(index);
            if (tree == null)
                yield break;

            using (var it = tree.Iterate(_prefetch))
            {
                if (it.SeekBackward(last) == false)
                    yield break;

                if (prefix != null)
                {
                    it.SetRequiredPrefix(prefix.Value);

                    if (SliceComparer.StartWith(it.CurrentKey, it.RequiredPrefix) == false)
                    {
                        if (it.MovePrev() == false)
                            yield break;
                    }
                }

                do
                {
                    foreach (var result in GetBackwardSecondaryIndexForValue(tree, it.CurrentKey.Clone(_tx.Allocator), index))
                    {
                        if (skip > 0)
                        {
                            skip--;
                            continue;
                        }

                        yield return new SeekResult
                        {
                            Key = it.CurrentKey,
                            Result = result
                        };
                    }
                } while (it.MovePrev());
            }
        }

        public IEnumerable<SeekResult> SeekBackwardFrom(TableSchema.AbstractTreeIndexDef index, Slice prefix, Slice last)
        {
            var tree = GetTree(index);
            if (tree == null)
                yield break;

            using (var it = tree.Iterate(_prefetch))
            {
                if (it.SeekBackward(last) == false)
                    yield break;

                it.SetRequiredPrefix(prefix);
                if (SliceComparer.StartWith(it.CurrentKey, it.RequiredPrefix) == false)
                {
                    if (it.MovePrev() == false)
                        yield break;
                }

                do
                {
                    foreach (var result in GetBackwardSecondaryIndexForValue(tree, it.CurrentKey.Clone(_tx.Allocator), index))
                    {
                        yield return new SeekResult
                        {
                            Key = it.CurrentKey,
                            Result = result
                        };
                    }
                } while (it.MovePrev());
            }
        }

        public bool SeekOneBackwardFrom(TableSchema.AbstractTreeIndexDef index, Slice prefix, Slice last, out TableValueReader reader)
        {
            reader = default;

            var tree = GetTree(index);
            if (tree == null)
                return false;

            using (var it = tree.Iterate(_prefetch))
            {
                if (it.SeekBackward(last) == false)
                    return false;

                it.SetRequiredPrefix(prefix);
                if (SliceComparer.StartWith(it.CurrentKey, it.RequiredPrefix) == false)
                {
                    if (it.MovePrev() == false)
                        return false;
                }

                do
                {
                    foreach (var result in GetBackwardSecondaryIndexForValue(tree, it.CurrentKey.Clone(_tx.Allocator), index))
                    {
                        reader = result;
                        return true;
                    }
                } while (it.MovePrev());
            }

            return false;
        }

        public long GetCountOfMatchesFor(TableSchema.AbstractTreeIndexDef index, Slice value)
        {
            var tree = GetTree(index);

            var fstIndex = GetFixedSizeTree(tree, value, 0, index.IsGlobal);

            return fstIndex.NumberOfEntries;
        }

        public long GetCountOfMatchesForPrefix(DynamicKeyIndexDef index, Slice prefix)
        {
            return SeekByPrefix(index, prefix, Slices.Empty, 0, pullTvr: false).Count();
        }

        public IEnumerable<SeekResult> SeekByPrefix(DynamicKeyIndexDef def, Slice requiredPrefix, Slice startAfter, long skip, bool pullTvr = true)
        {
            var isStartAfter = startAfter.Equals(Slices.Empty) == false;

            var tree = GetTree(def);
            if (tree == null)
                yield break;

            if (def.SupportDuplicateKeys == false)
            {
                using (var it = tree.Iterate(_prefetch))
                {
                    it.SetRequiredPrefix(requiredPrefix);

                    var seekValue = isStartAfter ? startAfter : requiredPrefix;
                    if (it.Seek(seekValue) == false)
                        yield break;

                    if (it.Skip(skip) == false)
                        yield break;

                    do
                    {
                        if (pullTvr)
                        {
                            GetTableValueReader(it, out var reader);

                            yield return new SeekResult
                            {
                                Key = it.CurrentKey,
                                Result = reader
                            };
                        }
                        else
                        {
                            yield return default;
                        }
                    }
                    while (it.MoveNext());
                }
            }
            else
            {
                using (var it = tree.Iterate(true))
                {
                    it.SetRequiredPrefix(requiredPrefix);

                    var seekValue = isStartAfter ? startAfter : requiredPrefix;
                    if (it.Seek(seekValue) == false)
                        yield break;

                    if (it.Skip(skip) == false)
                        yield break;

                    do
                    {
                        foreach (var result in GetSecondaryIndexForValue(tree, it.CurrentKey.Clone(_tx.Allocator), def, pullTvr))
                        {
                            if (skip > 0)
                            {
                                skip--;
                                continue;
                            }

                            if (pullTvr)
                            {
                                yield return new SeekResult
                                {
                                    Key = it.CurrentKey,
                                    Result = result
                                };
                            }
                            else
                            {
                                yield return default;
                            }
                        }
                    } while (it.MoveNext());
                }
            }
        }

        public IEnumerable<(Slice Key, TableValueReader Value)> SeekByPrimaryKeyPrefix(Slice requiredPrefix, Slice startAfter, long skip)
        {
            var isStartAfter = startAfter.Equals(Slices.Empty) == false;

            var pk = _schema.Key;
            var tree = GetTree(pk);
            using (var it = tree.Iterate(_prefetch))
            {
                it.SetRequiredPrefix(requiredPrefix);

                var seekValue = isStartAfter ? startAfter : requiredPrefix;
                if (it.Seek(seekValue) == false)
                    yield break;

                if (isStartAfter && SliceComparer.Equals(it.CurrentKey, startAfter) && it.MoveNext() == false)
                    yield break;

                if (it.Skip(skip) == false)
                    yield break;

                do
                {
                    GetTableValueReader(it, out var reader);
                    yield return (it.CurrentKey, reader);
                }
                while (it.MoveNext());
            }
        }

        public IEnumerable<TableValueReader> SeekByPrimaryKey(Slice value, long skip)
        {
            var pk = _schema.Key;
            var tree = GetTree(pk);
            if (tree == null)
                yield break;

            using (var it = tree.Iterate(_prefetch))
            {
                if (it.Seek(value) == false)
                    yield break;

                if (it.Skip(skip) == false)
                    yield break;

                do
                {
                    GetTableValueReader(it, out var reader);
                    yield return reader;
                }
                while (it.MoveNext());
            }
        }

        public IEnumerable<TableValueReader> SeekBackwardByPrimaryKey(Slice value, long skip)
        {
            var pk = _schema.Key;
            var tree = GetTree(pk);
            using (var it = tree.Iterate(_prefetch))
            {
                if (it.Seek(value) == false)
                    yield break;

                if (it.Skip(-skip) == false)
                    yield break;

                do
                {
                    GetTableValueReader(it, out var reader);
                    yield return reader;
                }
                while (it.MovePrev());
            }
        }

        public bool SeekOneBackwardByPrimaryKeyPrefix(Slice prefix, Slice value, out TableValueReader reader, bool excludeValueFromSeek = false)
        {
            reader = default;
            var pk = _schema.Key;
            var tree = GetTree(pk);
            using (var it = tree.Iterate(_prefetch))
            {
                if (it.Seek(value) == false)
                {
                    if (it.Seek(Slices.AfterAllKeys) == false)
                        return false;

                    if (SliceComparer.StartWith(it.CurrentKey, prefix) == false)
                    {
                        it.SetRequiredPrefix(prefix);
                        if (it.MovePrev() == false)
                            return false;
                    }
                }
                else if (SliceComparer.AreEqual(it.CurrentKey, value) == excludeValueFromSeek)
                {
                    it.SetRequiredPrefix(prefix);
                    if (it.MovePrev() == false)
                        return false;
                }

                GetTableValueReader(it, out reader);
                return true;
            }
        }

        public void DeleteByPrimaryKey(Slice value, DeletePredicateFunc deletePredicate)
        {
            AssertWritableTable();

            var pk = _schema.Key;
            var tree = GetTree(pk);
            value = value.Clone(_tx.Allocator);
            try
            {
                while (true)
                {
                    using (var it = tree.Iterate(_prefetch))
                    {
                        if (it.Seek(value) == false)
                            return;

                        while (true)
                        {
                            var id = it.CreateReaderForCurrent().Read<long>();
                            var ptr = DirectRead(id, out int size, out bool compressed);

                            var reader = new TableValueReader(id, ptr, size);
                            if (deletePredicate(reader))
                            {
                                value.Release(_tx.Allocator);
                                value = it.CurrentKey.Clone(_tx.Allocator);
                                Delete(id, ptr, size, compressed);
                                break;
                            }

                            if (it.MoveNext() == false)
                                return;
                        }
                    }
                }
            }
            finally
            {
                value.Release(_tx.Allocator);
            }
        }

        public bool ReadFirst(TableSchema.FixedSizeKeyIndexDef index, out TableValueReader reader)
        {
            var fst = GetEtagTree(index);

            using (var it = fst.Iterate(_prefetch))
            {
                if (it.Seek(0) == false)
                {
                    reader = default;
                    return false;
                }

                GetTableValueReader(it, out reader);
                return true;
            }
        }

        public bool SeekOnePrimaryKey(Slice slice, out TableValueReader reader)
        {
            Debug.Assert(slice.Options != SliceOptions.Key, "Should be called with only AfterAllKeys or BeforeAllKeys");

            var pk = _schema.Key;
            var tree = GetTree(pk);
            using (var it = tree.Iterate(_prefetch))
            {
                if (it.Seek(slice) == false)
                {
                    reader = default(TableValueReader);
                    return false;
                }

                GetTableValueReader(it, out reader);
                return true;
            }
        }

        public bool SeekOnePrimaryKeyPrefix(Slice slice, out TableValueReader reader)
        {
            Debug.Assert(slice.Options == SliceOptions.Key, "Should be called with Key only");

            var pk = _schema.Key;
            var tree = GetTree(pk);
            using (var it = tree.Iterate(_prefetch))
            {
                it.SetRequiredPrefix(slice);

                if (it.Seek(slice) == false)
                {
                    reader = default(TableValueReader);
                    return false;
                }

                GetTableValueReader(it, out reader);
                return true;
            }
        }

        public bool SeekOnePrimaryKeyWithPrefix(Slice prefix, Slice value, out TableValueReader reader)
        {
            var pk = _schema.Key;
            var tree = GetTree(pk);
            using (var it = tree.Iterate(_prefetch))
            {
                it.SetRequiredPrefix(prefix);

                if (it.Seek(value) == false)
                {
                    reader = default(TableValueReader);
                    return false;
                }

                GetTableValueReader(it, out reader);
                return true;
            }
        }

        private struct PagePrefetcherIterator : IEnumerator<long>
        {
            private readonly ByteString _locations;
            private readonly int _documents;
            private int _idx;

            public PagePrefetcherIterator(ByteString locations, int documents)
            {
                Debug.Assert(locations.Length >= documents);

                _locations = locations;
                _documents = documents;
                _idx = -1;
            }

            long IEnumerator<long>.Current => ((long*)_locations.Ptr)[_idx] / Constants.Storage.PageSize;

            object IEnumerator.Current => ((long*)_locations.Ptr)[_idx] / Constants.Storage.PageSize;

            void IDisposable.Dispose() { }

            bool IEnumerator.MoveNext()
            {
                _idx++;
                return _idx < _documents;
            }

            void IEnumerator.Reset()
            {
                _idx = -1;
            }
        }

        public IEnumerable<(long Key, TableValueReader Reader)> IterateForDictionaryTraining(FixedSizeKeyIndexDef index, long skip = 1, long seek = 0)
        {
            if (skip < 1)
                throw new ArgumentOutOfRangeException(nameof(skip), "The skip must be positive and non zero.");

            var fst = GetEtagTree(index);

            // Dictionary training can be extremely IO intensive, therefore as illustrated in RavenDB-21106 we need to have
            // an heuristic that allows us to get good dictionaries but at the same time minimizing the IO usage specially
            // in IO deprived setups.
            // https://issues.hibernatingrhinos.com/issue/RavenDB-21106

            // If we page fault on every page (specially in cold scenarios) we would be wasting a lot. Therefore, we should
            // iterate with prefetching enabled.
            using var it = fst.Iterate(prefetch: true);
            if (it.Seek(seek) == false)
                yield break;

            // Considering that in big collections the max amount of documents has been defined to be in the order of 100K 
            // If we have to big skips we should get as many documents as possible to obtain as high locality as data allows.
            int ChunkSize = 1024 * 16;

            unsafe int ReadChunked(FixedSizeTree<long>.IFixedSizeIterator it, ByteString chunk, out bool hasMore)
            {
                // We will fill the buffer with the chunk expecting to have many documents in the chunk that end up 
                // being stored in segments that are close to each other.
                var chunkSpan = new Span<long>(chunk.Ptr, ChunkSize);
                var keySpan = new Span<long>(chunk.Ptr + ChunkSize * sizeof(long), ChunkSize);
                Debug.Assert((chunkSpan.Length + keySpan.Length) * sizeof(long) == chunk.Length);
                Debug.Assert(chunkSpan.Length == ChunkSize);
                Debug.Assert(keySpan.Length == ChunkSize);

                int readDocuments = 0;

                do
                {
                    keySpan[readDocuments] = it.CurrentKey;
                    chunkSpan[readDocuments] = *(long*)it.ValuePtr(out int _);

                    readDocuments++;

                    hasMore = it.MoveNext();
                }
                while (readDocuments < chunkSpan.Length && hasMore);

                if (readDocuments == 0)
                    return 0;

                Debug.Assert(readDocuments <= ChunkSize, "We cannot have more than ChunkSize because that is a buffer overflow.");

                // We will divide the whole set into chunks of at least 128 skips (could be bigger if collection is small).
                // Less than that and the tradeoff will be bad for IO (which we are trying to limit as much as possible). 
                int localChunkSize = Math.Max(128, ChunkSize / ((int)skip + 1));
                if (readDocuments < localChunkSize)
                    return readDocuments;

                // We will sort the memory locations and try to maximize locality by sampling in chunks. 
                chunkSpan = chunkSpan.Slice(0, readDocuments);
                keySpan = keySpan.Slice(0, readDocuments);
                chunkSpan.Sort(keySpan);

                // We select a random start location to get documents.
                int selectedLocation = Random.Shared.Next(readDocuments - localChunkSize);

                // PERF: We copy with the costly version with overlapping handling. 
                // https://learn.microsoft.com/en-us/dotnet/api/system.memoryextensions.copyto?view=net-7.0
                chunkSpan.Slice(selectedLocation, localChunkSize).CopyTo(chunkSpan);
                keySpan.Slice(selectedLocation, localChunkSize).CopyTo(keySpan);

                return localChunkSize;
            }

            unsafe long GetTableValueReader(ByteString chunk, long index, out TableValueReader reader)
            {
                // We will load from the actual memory location.
                long location = ((long*)chunk.Ptr)[index];
                var ptr = DirectRead(location, out int size, out _);
                reader = new TableValueReader(location, ptr, size);
                
                // We will return the document etag.
                return ((long*)chunk.Ptr)[ChunkSize + index];
            }

            using (_tx.Allocator.Allocate(2 * ChunkSize * sizeof(long), out ByteString chunk))
            {
                // Since we are in an enumerator using yield return, no method with pointers is accepted therefore
                // all logic that requires the usage of the ByteString pointers will be encapsulated into a 
                // local function, no matter how simple it is. 

                var pager = _tx.LowLevelTransaction.DataPager;
                var dataPagerState = _tx.LowLevelTransaction.DataPagerState;

                bool hasMore;
                do
                {
                    // Read and filter the documents based on locality.
                    int readDocuments = ReadChunked(it, chunk, out hasMore);
                    if (readDocuments == 0)
                        break;

                    // Prefetch the read documents in order to ensure we will be able to read the data immediately.
                    pager.MaybePrefetchMemory(dataPagerState,new PagePrefetcherIterator(chunk, readDocuments));

                    // Do the actual processing to train by yielding the reader.
                    for (int i = 0; i < readDocuments; i++)
                    {
                        long currentKey = GetTableValueReader(chunk, i, out TableValueReader reader);
                        yield return (currentKey, reader);
                    }
                }
                while (hasMore);
            }
        }


        public IEnumerable<TableValueReader> SeekForwardFrom(FixedSizeKeyIndexDef index, long key, long skip)
        {
            var fst = GetEtagTree(index);

            using (var it = fst.Iterate(_prefetch))
            {
                if (it.Seek(key) == false)
                    yield break;

                if (it.Skip(skip) == false)
                    yield break;

                if (_onCorruptedDataHandler == null)
                {
                    do
                    {
                        GetTableValueReader(it, out var reader);
                        yield return reader;
                    } while (it.MoveNext());
                }
                else
                {
                    do
                    {
                        bool successfully = true;
                        TableValueReader reader = default;
                        try
                        {
                            GetTableValueReader(it, out reader);
                        }
                        catch (InvalidOperationException e)
                        {
                            _onCorruptedDataHandler.Invoke(this, e);
                            successfully = false;
                        }

                        if (successfully)
                            yield return reader;

                    } while (it.MoveNext());
                }
            }
        }

        public bool ReadLast(TableSchema.FixedSizeKeyIndexDef index, out TableValueReader reader)
        {
            var fst = GetEtagTree(index);

            using (var it = fst.Iterate(_prefetch))
            {
                if (it.SeekToLast() == false)
                {
                    reader = default;
                    return false;
                }

                GetTableValueReader(it, out reader);
                return true;
            }
        }
        
        public IEnumerable<TableValueReader> SeekBackwardFromLast(TableSchema.FixedSizeKeyIndexDef index, long skip = 0)
        {
            var fst = GetEtagTree(index);
            using (var it = fst.Iterate(_prefetch))
            {
                if (it.SeekToLast() == false)
                    yield break;

                if (it.Skip(-skip) == false)
                    yield break;

                do
                {
                    GetTableValueReader(it, out var reader);
                    yield return reader;
                } while (it.MovePrev());
            }
        }

        public IEnumerable<TableValueReader> SeekBackwardFrom(TableSchema.FixedSizeKeyIndexDef index, long key, long skip = 0)
        {
            var fst = GetEtagTree(index);
            using (var it = fst.Iterate(_prefetch))
            {
                if (it.SeekBackward(key) == false)
                    yield break;

                if (it.Skip(-skip) == false)
                    yield break;

                do
                {
                    GetTableValueReader(it, out var reader);
                    yield return reader;
                } while (it.MovePrev());
            }
        }

        public bool HasEntriesGreaterThanStartAndLowerThanOrEqualToEnd(TableSchema.FixedSizeKeyIndexDef index, long start, long end)
        {
            var fst = GetEtagTree(index);

            using (var it = fst.Iterate(_prefetch))
            {
                if (it.Seek(start) == false)
                    return false;

                if (it.CurrentKey <= start && it.MoveNext() == false)
                    return false;

                return it.CurrentKey <= end;
            }
        }

        private void GetTableValueReader(FixedSizeTree.IFixedSizeIterator it, out TableValueReader reader)
        {
            long id = *(long*)it.ValuePtr(out int _);
            var ptr = DirectRead(id, out int size, out _);
            reader = new TableValueReader(id, ptr, size);
        }

        // Extracted because a pointer deref cannot appear inside an iterator block (see EnumerateAllEntryIds).
        private long ReadFixedSizeIndexEntryId(FixedSizeTree.IFixedSizeIterator it) => *(long*)it.ValuePtr(out int _);

        private void GetTableValueReader(IIterator it, out TableValueReader reader)
        {
            var id = it.CreateReaderForCurrent().Read<long>();
            var ptr = DirectRead(id, out int size, out _);
            reader = new TableValueReader(id, ptr, size);
        }

        public bool Set(TableValueBuilder builder, bool forceUpdate = false)
        {
            AssertWritableTable();

            // The ids returned from this function MUST NOT be stored outside of the transaction.
            // These are merely for manipulation within the same transaction, and WILL CHANGE afterwards.
            long id;
            bool exists;

            using (builder.SliceFromLocation(_tx.Allocator, _schema.Key.StartIndex, out Slice key))
            {
                exists = TryFindIdFromPrimaryKey(key, out id);
            }

            if (exists)
            {
                Update(id, builder, forceUpdate);
                return false;
            }

            Insert(builder);
            return true;
        }

        // a range delete in etag order writes each index leaf once, so it does not use the delete buffers
        private bool _directEtagDeletes;

        public long DeleteBackwardFrom(FixedSizeKeyIndexDef index, long value, long numberOfEntriesToDelete, BeforeDeleteAction beforeDelete = null)
        {
            AssertWritableTable();

            if (numberOfEntriesToDelete < 0)
                ThrowNonNegativeNumberOfEntriesToDelete();

            var directEtagDeletes = _directEtagDeletes;
            _directEtagDeletes = true;
            try
            {
                return DeleteBackwardFromInternal(index, value, numberOfEntriesToDelete, beforeDelete);
            }
            finally
            {
                _directEtagDeletes = directEtagDeletes;
            }
        }

        private long DeleteBackwardFromInternal(FixedSizeKeyIndexDef index, long value, long numberOfEntriesToDelete, BeforeDeleteAction beforeDelete)
        {
            long deleted = 0;
            long seekFrom = long.MinValue;
            var fst = GetEtagTree(index);
            // deleting from a table can shift things around, so we delete 
            // them one at a time
            while (deleted < numberOfEntriesToDelete)
            {
                using (var it = fst.Iterate(_prefetch))
                {
                    // the keys before seekFrom are deleted, start after them so we do not step over the buffered ones again
                    if (it.Seek(seekFrom) == false)
                        return deleted;

                    if (it.CurrentKey > value)
                        return deleted;

                    seekFrom = it.CurrentKey;

                    var id = it.CreateReaderForCurrent().Read<long>();

                    if (beforeDelete != null)
                    {
                        var ptr = DirectRead(id, out int size, out bool compressed);
                        var reader = new TableValueReader(id, ptr, size);
                        beforeDelete(reader);
                        Delete(id, ptr, size, compressed);
                    }
                    else
                    {
                        Delete(id);
                    }


                    deleted++;
                }
            }

            return deleted;
        }

        public bool FindByIndex(TableSchema.FixedSizeKeyIndexDef index, long value, out TableValueReader reader)
        {
            reader = default;
            var fst = GetEtagTree(index);

            using (var it = fst.Iterate(_prefetch))
            {
                if (it.Seek(value) == false)
                    return false;

                if (it.CurrentKey != value)
                    return false;

                GetTableValueReader(it, out reader);
                return true;
            }
        }

        public bool DeleteByIndex(TableSchema.FixedSizeKeyIndexDef index, long value)
        {
            AssertWritableTable();

            var fst = GetEtagTree(index);

            using (var it = fst.Iterate(_prefetch))
            {
                if (it.Seek(value) == false)
                    return false;

                if (it.CurrentKey != value)
                    return false;

                Delete(it.CreateReaderForCurrent().Read<long>());
                return true;
            }
        }

        public bool DeleteByPrimaryKeyPrefix(Slice startSlice, BeforeDeleteAction beforeDelete = null, DeletePredicateFunc shouldAbort = null)
        {
            AssertWritableTable();

            bool deleted = false;
            var pk = _schema.Key;
            var tree = GetTree(pk);
            while (true)
            {
                using (var it = tree.Iterate(_prefetch))
                {
                    it.SetRequiredPrefix(startSlice);
                    if (it.Seek(it.RequiredPrefix) == false)
                        return deleted;

                    long id = it.CreateReaderForCurrent().Read<long>();

                    if (beforeDelete != null || shouldAbort != null)
                    {
                        var ptr = DirectRead(id, out int size, out bool compressed);
                        var reader = new TableValueReader(id, ptr, size);
                        if (shouldAbort != null && shouldAbort(reader))
                        {
                            return deleted;
                        }
                        beforeDelete?.Invoke(reader);

                        Delete(id, ptr, size, compressed);
                    }
                    else
                    {
                        Delete(id);
                    }

                    deleted = true;
                }
            }
        }

        public long DeleteForwardFrom(TableSchema.AbstractTreeIndexDef index, Slice value, bool startsWith, long numberOfEntriesToDelete,
            BeforeDeleteAction beforeDelete = null, DeletePredicateFunc shouldAbort = null)
        {
            AssertWritableTable();

            if (numberOfEntriesToDelete < 0)
                ThrowNonNegativeNumberOfEntriesToDelete();

            long deleted = 0;
            var tree = GetTree(index);
            while (deleted < numberOfEntriesToDelete)
            {
                // deleting from a table can shift things around, so we delete 
                // them one at a time
                using (var it = tree.Iterate(_prefetch))
                {
                    if (startsWith)
                        it.SetRequiredPrefix(value);
                    if (it.Seek(value) == false)
                        return deleted;

                    var fst = GetFixedSizeTree(tree, it.CurrentKey.Clone(_tx.Allocator), 0, index.IsGlobal);
                    using (var fstIt = fst.Iterate())
                    {
                        if (fstIt.Seek(long.MinValue) == false)
                            break;

                        if (beforeDelete != null || shouldAbort != null)
                        {
                            var ptr = DirectRead(fstIt.CurrentKey, out int size, out bool compressed);
                            var reader = new TableValueReader(fstIt.CurrentKey, ptr, size);
                            if (shouldAbort != null && shouldAbort(reader))
                            {
                                return deleted;
                            }
                            beforeDelete?.Invoke(reader);
                            Delete(fstIt.CurrentKey, ptr, size, compressed);
                        }
                        else
                        {
                            Delete(fstIt.CurrentKey);
                        }

                        deleted++;
                    }
                }
            }
            return deleted;
        }

        public bool DeleteForwardUpToPrefix(Slice startSlice, long upToIndex, long numberOfEntriesToDelete)
        {
            AssertWritableTable();

            if (numberOfEntriesToDelete < 0)
                ThrowNonNegativeNumberOfEntriesToDelete();

            var deleted = 0;
            var pk = _schema.Key;
            var pkTree = GetTree(pk);
            while (deleted < numberOfEntriesToDelete)
            {
                using (var it = pkTree.Iterate(_prefetch))
                {
                    it.SetRequiredPrefix(startSlice);
                    if (it.Seek(it.RequiredPrefix) == false)
                        return false;

                    var id = it.CreateReaderForCurrent().Read<long>();
                    var ptr = DirectRead(id, out int size, out bool compressed);

                    var reader = new TableValueReader(id, ptr, size);
                    var currentIndex = *(long*)reader.Read(1, out _);

                    if (currentIndex > upToIndex)
                        return false;

                    Delete(id, ptr, size, compressed);
                    deleted++;
                }
            }

            return true;
        }

        [DoesNotReturn]
        private static void ThrowNonNegativeNumberOfEntriesToDelete()
        {
            throw new VoronErrorException("Number of entries should not be negative");
        }

        public void PrepareForCommit()
        {
            AssertValidTable();

            AssertValidIndexes();

            if (_resolvedIndexTrees == null)
                return;

            foreach (var tree in _resolvedIndexTrees)
            {
                if (tree == null || tree.HeaderModified is false)
                    continue;

                using (_tableTree.DirectAdd(tree.Name, sizeof(TreeRootHeader), out byte* ptr))
                {
                    *(TreeRootHeader*)ptr = tree.ReadHeader();
                }
            }
        }

        [Conditional("DEBUG")]
        private void AssertValidIndexes()
        {
            var pk = _schema.Key;
            if (pk != null && pk.IsGlobal == false)
            {
                var tree = GetTree(pk);
                var header = tree.ReadHeader();
                if (header.NumberOfEntries != NumberOfEntries)
                    throw new InvalidDataException($"Mismatch in primary key size to table size: {header.NumberOfEntries} != {NumberOfEntries}");
            }

            foreach (var fst in _schema.FixedSizeIndexes)
            {
                if (fst.Value.IsGlobal)
                    continue;

                var tree = GetEtagTree(fst.Value);
                if (tree.NumberOfEntries != NumberOfEntries)
                    throw new InvalidDataException($"Mismatch in fixed sized tree {fst.Key} size to table size: {tree.NumberOfEntries} != {NumberOfEntries}");
            }
        }

        [DoesNotReturn]
        private void ThrowInconsistentItemsCountInIndexes(string indexName, long expectedSize, long actualSize)
        {
            throw new InvalidOperationException($"Inconsistent index items count detected! Index name: {indexName} expected size: {expectedSize} actual size: {actualSize}");
        }

        /// <summary>
        /// validate all globals indexes has the same number
        /// validate all local indexes has the same number as the table itself
        /// </summary>
        [Conditional("VALIDATE")]
        internal void AssertValidTable()
        {
            long globalDocsCount = -1;

            foreach (var fsi in _schema.FixedSizeIndexes)
            {
                var indexNumberOfEntries = GetEtagTree(fsi.Value).NumberOfEntries;
                if (fsi.Value.IsGlobal == false)
                {
                    if (NumberOfEntries != indexNumberOfEntries)
                        ThrowInconsistentItemsCountInIndexes(fsi.Key.ToString(), NumberOfEntries, indexNumberOfEntries);

                }
                else
                {
                    if (globalDocsCount == -1)
                        globalDocsCount = indexNumberOfEntries;
                    else if (globalDocsCount != indexNumberOfEntries)
                        ThrowInconsistentItemsCountInIndexes(fsi.Key.ToString(), NumberOfEntries, indexNumberOfEntries);
                }
            }

            if (_schema.Key == null)
                return;

            var pkIndexNumberOfEntries = GetTree(_schema.Key).ReadHeader().NumberOfEntries;
            if (_schema.Key.IsGlobal == false)
            {
                if (NumberOfEntries != pkIndexNumberOfEntries)
                    ThrowInconsistentItemsCountInIndexes(_schema.Key.Name.ToString(), NumberOfEntries, pkIndexNumberOfEntries);
            }
            else
            {
                if (globalDocsCount == -1)
                    globalDocsCount = pkIndexNumberOfEntries;
                else if (globalDocsCount != pkIndexNumberOfEntries)
                    ThrowInconsistentItemsCountInIndexes(_schema.Key.Name.ToString(), NumberOfEntries, pkIndexNumberOfEntries);
            }
        }

        public TableReport GetReport(bool includeDetails, StorageReportGenerator generatorInstance = null)
        {
            generatorInstance ??= new StorageReportGenerator(_tx.LowLevelTransaction);

            EnsureGlobalPageAllocator();
            EnsureTablePageAllocator();

            var overflowSize = _overflowPageCount * Constants.Storage.PageSize;
            var report = new TableReport(overflowSize, overflowSize, includeDetails, generatorInstance)
            {
                Name = Name.ToString(),
                NumberOfEntries = NumberOfEntries
            };

            report.AddStructure(_tableTree, includeDetails);

            if (_schema.Key != null && _schema.Key.IsGlobal == false)
            {
                var pkTree = GetTree(_schema.Key);
                report.AddIndex(pkTree, includeDetails);
            }

            foreach (var index in _schema.FixedSizeIndexes)
            {
                if (index.Value.IsGlobal)
                    continue;

                var etagTree = GetEtagTree(index.Value);
                report.AddIndex(etagTree.Index, includeDetails);
                report.AddIndex(etagTree.DeleteBuffer, includeDetails);
            }

            foreach (var index in _schema.Indexes)
            {
                if (index.Value.IsGlobal)
                    continue;

                var tree = GetTree(index.Value);
                report.AddIndex(tree, includeDetails);
            }

            var activeCandidateSection = ActiveCandidateSection;
            report.AddStructure(activeCandidateSection, includeDetails);

            var inactiveSections = InactiveSections;
            report.AddStructure(inactiveSections, includeDetails);

            HashSet<long> alreadyAdded =
            [
                ActiveDataSmallSection.PageNumber
            ];
            report.AddData(ActiveDataSmallSection, includeDetails);

            foreach (var section in new[] { inactiveSections, activeCandidateSection })
            {
                using (var it = section.Iterate(_prefetch))
                {
                    if (it.Seek(0))
                    {
                        do
                        {
                            if(alreadyAdded.Add(it.CurrentKey) is false)
                                continue;
                            
                            var referencedSection = new RawDataSection(_tx.LowLevelTransaction, it.CurrentKey);
                            report.AddData(referencedSection, includeDetails);
                        } while (it.MoveNext());
                    }
                }
            }

            EnsureTablePageAllocator();
            report.AddPreAllocatedBuffers(TablePageAllocator, includeDetails);

            return report;
        }

        [Conditional("DEBUG")]
        private void AssertWritableTable()
        {
            if (_forGlobalReadsOnly)
                throw new InvalidOperationException("Table is meant to be used for global reads only while it attempted to modify the data");
        }

        public struct SeekResult
        {
            public Slice Key;
            public TableValueReader Result;
        }

        public delegate void BeforeDeleteAction(in TableValueReader reader);

        public delegate bool DeletePredicateFunc(in TableValueReader reader);

        public ReturnTableValueBuilderToCache Allocate(out TableValueBuilder builder)
        {
            var builderToCache = new ReturnTableValueBuilderToCache(_tx);
            builder = builderToCache.Builder;
            return builderToCache;
        }

        public readonly struct ReturnTableValueBuilderToCache : IDisposable
        {
#if DEBUG
            private readonly Transaction _tx;
#endif

            public ReturnTableValueBuilderToCache(Transaction tx)
            {
                var environmentWriteTransactionPool = tx.LowLevelTransaction.Environment.WriteTransactionPool;
#if DEBUG
                _tx = tx;
                Debug.Assert(tx.LowLevelTransaction.Flags == TransactionFlags.ReadWrite);
                if (environmentWriteTransactionPool.BuilderUsages++ != 0)
                    throw new InvalidOperationException("Cannot use a cached table value builder when it is already in use");
#endif
                Builder = environmentWriteTransactionPool.TableValueBuilder;
            }

            public TableValueBuilder Builder { get; }

            public void Dispose()
            {
                Builder.Reset();
#if DEBUG
                Debug.Assert(_tx.LowLevelTransaction.IsDisposed == false);
                if (_tx.LowLevelTransaction.Environment.WriteTransactionPool.BuilderUsages-- != 1)
                    throw new InvalidOperationException("Cannot use a cached table value builder when it is already removed");
#endif
            }
        }

        private TestingStuff _forTestingPurposes;

        internal TestingStuff ForTestingPurposesOnly()
        {
            if (_forTestingPurposes != null)
                return _forTestingPurposes;

            return _forTestingPurposes = new TestingStuff(this);
        }

        internal class TestingStuff(Table table)
        {
            internal bool DisableDebugAssertionForThrowNotOwned;

            public bool? IsTableValueCompressed(Slice key, out bool? isLargeValue)
            {
                if (table.TryFindIdFromPrimaryKey(key, out long id) == false)
                {
                    isLargeValue = default;
                    return default;
                }

                isLargeValue = id % Constants.Storage.PageSize == 0;

                if (isLargeValue.Value)
                {
                    var page = table._tx.LowLevelTransaction.GetPage(id / Constants.Storage.PageSize);
                    return page.Flags.HasFlag(PageFlags.Compressed);
                }

                var entry = RawDataSection.GetEntry(table._tx.LowLevelTransaction, id);
                return entry.IsCompressed;
            }
        }
    }
}
