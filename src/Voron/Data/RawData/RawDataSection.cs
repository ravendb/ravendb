using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Sparrow;
using Voron.Exceptions;
using Voron.Global;
using Voron.Impl;

namespace Voron.Data.RawData
{
    public unsafe class RawDataSection
    {
        protected const ushort ReservedHeaderSpace = 96;


        protected readonly LowLevelTransaction _llt;

        public const int MaxItemSize = (Constants.Storage.PageSize - RawDataSmallPageHeader.SizeOf) / 2;

        protected RawDataSmallSectionPageHeader* _sectionHeader;

        [StructLayout(LayoutKind.Sequential)]
        public struct RawDataEntrySizes
        {
            public short AllocatedSize;
            public short UsedSize_Buffer;

            public const short CompressedFlagMask = unchecked((short)(1 << 15));
            public const short ValueOnlyMask = ~CompressedFlagMask;

            public void SetFreed()
            {
                UsedSize_Buffer = -1;
            }

            public bool IsFreed => UsedSize_Buffer == -1;

            public bool IsCompressed
            {
                get => (UsedSize_Buffer & CompressedFlagMask) != 0;
                set
                {
                    if (value)
                        UsedSize_Buffer |= CompressedFlagMask;
                    else
                        UsedSize_Buffer &= ~CompressedFlagMask;
                }
            }

            public short UsedSize
            {
                get
                {
                    Debug.Assert(IsFreed == false, "Should not try to get size of freed instance");
                    return (short)(UsedSize_Buffer & ValueOnlyMask);
                }
                set => UsedSize_Buffer = (short)(value & ValueOnlyMask);
            }
        }

        public RawDataSection(LowLevelTransaction tx, long pageNumber)
        {
            PageNumber = pageNumber;
            _llt = tx;

            _sectionHeader = (RawDataSmallSectionPageHeader*)_llt.GetPage(pageNumber).Pointer;
        }

        public long PageNumber { get; }


        public int AllocatedSize => _sectionHeader->AllocatedSize;

        public ulong SectionOwnerHash => _sectionHeader->SectionOwnerHash;

        public int Size => _sectionHeader->NumberOfPages * Constants.Storage.PageSize;

        public int NumberOfPages => _sectionHeader->NumberOfPages;

        public ushort* AvailableSpace
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get
            {
                return AvailableSpaceOf(_sectionHeader);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static ushort* AvailableSpaceOf(RawDataSmallSectionPageHeader* sectionHeader) => (ushort*)((byte*)sectionHeader + ReservedHeaderSpace);

        public List<long> GetAllIdsInSectionContaining(long id)
        {
            if (Contains(id) == false)
            {
                var posInPage = (int)(id % Constants.Storage.PageSize);
                var pageNumberInSection = (id - posInPage) / Constants.Storage.PageSize;
                var pageHeaderForId = PageHeaderFor(_llt, pageNumberInSection);

                // this is in another section, cannot free it directly, so we'll forward to the right section
                var sectionPageNumber = pageHeaderForId->PageNumber - pageHeaderForId->PageNumberInSection - 1;
                var actualSection = new RawDataSection(_llt, sectionPageNumber);
                if (actualSection._sectionHeader->SectionOwnerHash != _sectionHeader->SectionOwnerHash)
                {
                    VoronUnrecoverableErrorException.Raise(_llt,
                        $"Cannot get all ids in section containing {id} because the raw data section starting in {sectionPageNumber} belongs to a different owner");
                }
                return actualSection.GetAllIdsInSectionContaining(id);
            }

            return GetAllIdsInSection();
        }

        public List<long> GetAllIdsInSection()
        {
            var ids = new List<long>(_sectionHeader->NumberOfEntries);
            for (int i = 0; i < _sectionHeader->NumberOfPages && ids.Count < _sectionHeader->NumberOfEntries; i++)
            {
                FillAllIdsInPage(_sectionHeader->PageNumber + i, ids);
            }

            return ids;
        }

        public void FillAllIdsInPage(long pageNumber, List<long> ids)
        {
            var pageHeader = PageHeaderFor(_llt, pageNumber + 1);
            if (IndirectRawDataPage.IsIndirect(pageHeader) == false)
            {
                LegacyFillAllIdsInPageWithPositions(pageHeader, ids, _sectionHeader->NumberOfEntries);
                return;
            }

            var slots = IndirectRawDataPage.Slots(pageHeader);
            for (int slot = 0; slot < pageHeader->NumberOfSlots && ids.Count < _sectionHeader->NumberOfEntries; slot++)
            {
                if (slots[slot].IsFree == false)
                    ids.Add(IndirectRawDataPage.IdFor(pageHeader, slot));
            }

            // legacy: a page written before indirect pages, where an id is the position of its entry
            static void LegacyFillAllIdsInPageWithPositions(RawDataSmallPageHeader* pageHeader, List<long> ids, int numberOfEntries)
            {
                var offset = sizeof(RawDataSmallPageHeader);
                while (offset + sizeof(RawDataEntrySizes) < Constants.Storage.PageSize)
                {
                    var sizes = (RawDataEntrySizes*)((byte*)pageHeader + offset);
                    if (sizes->IsFreed == false)
                    {
                        var currentId = (pageHeader->PageNumber * Constants.Storage.PageSize) + offset;

                        var posInPage = (int)(currentId % Constants.Storage.PageSize);

                        if (posInPage >= pageHeader->NextAllocation)
                            break;

                        ids.Add(currentId);

                        if (ids.Count == numberOfEntries)
                            break;
                    }
                    offset += sizeof(short) * 2 + sizes->AllocatedSize;
                }
            }
        }

        public int NumberOfEntries => _sectionHeader->NumberOfEntries;

        public int OverheadSize
            => Constants.Storage.PageSize /* header page*/+
               _sectionHeader->NumberOfEntries * (sizeof(ushort) * 2) /*per entry*/+
               _sectionHeader->NumberOfPages * sizeof(RawDataSmallPageHeader);

        public double Density
        {
            get
            {
                var total = 0;
                for (var i = 0; i < _sectionHeader->NumberOfPages; i++)
                {
                    total += AvailableSpace[i];
                }
                return 1 - (total / (double)(_sectionHeader->NumberOfPages * Constants.Storage.PageSize));
            }
        }

        public bool Contains(long id)
        {
            var posInPage = (int)(id % Constants.Storage.PageSize);
            var pageNumberInSection = (id - posInPage) / Constants.Storage.PageSize;

            return (pageNumberInSection > _sectionHeader->PageNumber &&
                    pageNumberInSection <= _sectionHeader->PageNumber + _sectionHeader->NumberOfPages);
        }

        public bool TryWrite(long id, byte* data, int size, bool compressed)
        {
            if (TryWriteDirect(id, size, compressed, out var writePos) == false)
                return false;
            Memory.Copy(writePos, data, size);
            return true;
        }

        public bool TryWriteDirect(long id, int size, bool compressed, out byte* writePos)
        {
            VoronExceptions.ThrowIfReadOnly(_llt, $"Attempted to modify page {id} in a read only transaction");

            var entry = GetEntry(_llt, id, out var pageHeader, out var dataOffset);
            if (entry.AllocatedSize < size)
            {
                writePos = (byte*)0;
                return false; // can't write here
            }

            pageHeader = ModifyPage(pageHeader);
            writePos = (byte*)pageHeader + dataOffset;
            if (IndirectRawDataPage.IsIndirect(pageHeader) == false)
            {
                LegacyWriteDirectWithPositions(pageHeader, dataOffset, size, compressed);
                return true;
            }

            IndirectRawDataPage.Slots(pageHeader)[IndirectRawDataPage.SlotOf(id)].Set(size, compressed);
            if (size < entry.Size)
            {
                var sectionHeader = ModifySectionHeader(OwningSectionHeader(pageHeader));
                AvailableSpaceOf(sectionHeader)[pageHeader->PageNumberInSection] += (ushort)(entry.Size - size);
                sectionHeader->AllocatedSize -= entry.Size - size;
            }
            return true;

            // legacy: a page written before indirect pages, where an id is the position of its entry
            static void LegacyWriteDirectWithPositions(RawDataSmallPageHeader* pageHeader, int dataOffset, int size, bool compressed)
            {
                var sizes = (RawDataEntrySizes*)((byte*)pageHeader + dataOffset - sizeof(RawDataEntrySizes));
                sizes->UsedSize_Buffer = (short)size;
                sizes->IsCompressed = compressed;
            }
        }

        // the value's page can be in another section of the same owner, and the header of that section tracks the space of the page
        private RawDataSmallSectionPageHeader* OwningSectionHeader(RawDataSmallPageHeader* pageHeader)
        {
            var sectionPageNumber = pageHeader->PageNumber - pageHeader->PageNumberInSection - 1;
            if (sectionPageNumber == _sectionHeader->PageNumber)
                return _sectionHeader;

            var sectionHeader = (RawDataSmallSectionPageHeader*)_llt.GetPage(sectionPageNumber).Pointer;
            if (sectionHeader->SectionOwnerHash != _sectionHeader->SectionOwnerHash)
                VoronUnrecoverableErrorException.Raise(_llt,
                    $"Cannot change page {pageHeader->PageNumber} because the raw data section starting in {sectionPageNumber} belongs to a different owner");
            return sectionHeader;
        }

        private RawDataSmallSectionPageHeader* ModifySectionHeader(RawDataSmallSectionPageHeader* sectionHeader)
        {
            if (sectionHeader->PageNumber != _sectionHeader->PageNumber)
                return (RawDataSmallSectionPageHeader*)_llt.ModifyPage(sectionHeader->PageNumber).Pointer;

            EnsureHeaderModified(); // keeps _sectionHeader on the modified page
            return _sectionHeader;
        }

        public byte* DirectRead(long id, out int size, out bool compressed)
        {
            return DirectRead(_llt, id, out size, out compressed);
        }

        public static byte* DirectRead(LowLevelTransaction tx, long id, out int size, out bool compressed)
        {
            var entry = GetEntry(tx, id);
            size = entry.Size;
            compressed = entry.IsCompressed;
            return entry.Data;
        }

        public readonly struct RawDataEntry(byte* data, int size, int allocatedSize, bool isCompressed)
        {
            public readonly byte* Data = data;
            public readonly int Size = size;
            public readonly int AllocatedSize = allocatedSize;
            public readonly bool IsCompressed = isCompressed;
        }

        public static RawDataEntry GetEntry(LowLevelTransaction tx, long id) => GetEntry(tx, id, out _, out _);

        // dataOffset is where the value's data is in the page
        private static RawDataEntry GetEntry(LowLevelTransaction tx, long id, out RawDataSmallPageHeader* pageHeader, out int dataOffset)
        {
            var posInPage = (int)(id % Constants.Storage.PageSize);
            var pageNumberInSection = (id - posInPage) / Constants.Storage.PageSize;
            pageHeader = PageHeaderFor(tx, pageNumberInSection);

            if (posInPage == 0)
                VoronUnrecoverableErrorException.Raise(tx,
                    $"Asked to load a large value from a raw data section page {pageHeader->PageNumber}, this is a bug");

            if (IndirectRawDataPage.IsIndirect(pageHeader) == false)
                return LegacyGetEntryWithPositions(tx, id, posInPage, pageHeader, out dataOffset);

            var slotIndex = posInPage - 1;
            if (slotIndex >= pageHeader->NumberOfSlots)
                VoronUnrecoverableErrorException.Raise(tx,
                    $"Asked to load a value past the slots of the page: {id} from page {pageHeader->PageNumber}");

            var slot = IndirectRawDataPage.Slots(pageHeader)[slotIndex];
            if (slot.IsFree)
                VoronUnrecoverableErrorException.Raise(tx,
                    $"Asked to load a value that was already freed: {id} from page {pageHeader->PageNumber}");

            if (slot.Offset < pageHeader->FloorOfData)
                VoronUnrecoverableErrorException.Raise(tx,
                    $"Asked to load a value whose slot points below the entries: {id} from page {pageHeader->PageNumber}");

            if (slot.Offset + slot.Size > Constants.Storage.PageSize)
                VoronUnrecoverableErrorException.Raise(tx,
                    $"Asked to load a value that runs past the end of the page: {id} from page {pageHeader->PageNumber}");

            dataOffset = slot.Offset;
            return new RawDataEntry((byte*)pageHeader + dataOffset, slot.Size, slot.Size, slot.IsCompressed);

            // legacy: a page written before indirect pages, where an id is the position of its entry
            static RawDataEntry LegacyGetEntryWithPositions(LowLevelTransaction tx, long id, int posInPage, RawDataSmallPageHeader* pageHeader, out int dataOffset)
            {
                if (posInPage >= pageHeader->NextAllocation)
                    VoronUnrecoverableErrorException.Raise(tx,
                        $"Asked to load a past the allocated values: {id} from page {pageHeader->PageNumber}");

                if (posInPage + sizeof(RawDataEntrySizes) > Constants.Storage.PageSize)
                    VoronUnrecoverableErrorException.Raise(tx,
                        $"Asked to load a value whose header runs past the end of the page: {id} from page {pageHeader->PageNumber}");

                var sizes = (RawDataEntrySizes*)((byte*)pageHeader + posInPage);
                if (sizes->IsFreed)
                    VoronUnrecoverableErrorException.Raise(tx,
                        $"Asked to load a value that was already freed: {id} from page {pageHeader->PageNumber}");

                if (sizes->AllocatedSize < sizes->UsedSize)
                    VoronUnrecoverableErrorException.Raise(tx,
                        $"Asked to load a value that where the allocated size is smaller than the used size: {id} from page {pageHeader->PageNumber}");

                if (posInPage + sizeof(RawDataEntrySizes) + sizes->AllocatedSize > Constants.Storage.PageSize)
                    VoronUnrecoverableErrorException.Raise(tx,
                        $"Asked to load a value that runs past the end of the page: {id} from page {pageHeader->PageNumber}");

                dataOffset = posInPage + sizeof(RawDataEntrySizes);
                return new RawDataEntry((byte*)pageHeader + dataOffset, sizes->UsedSize, sizes->AllocatedSize, sizes->IsCompressed);
            }
        }

        /// <summary>The owner hash that a table named <paramref name="tableName"/> writes in the headers of its data pages.</summary>
        public static ulong GetOwnerHash(Slice tableName) => Hashing.XXHash64.Calculate(tableName.Content.Ptr, (ulong)tableName.Content.Length);

        /// <summary>The owner hash of the table that holds the value <paramref name="id"/>, from the header of the value's page.</summary>
        public static ulong GetOwnerHash(LowLevelTransaction tx, long id)
        {
            var page = tx.GetPage(id / Constants.Storage.PageSize);
            return id % Constants.Storage.PageSize == 0
                ? ((RawDataOverflowPageHeader*)page.Pointer)->SectionOwnerHash // a large value starts its own overflow pages
                : ((RawDataSmallPageHeader*)page.Pointer)->SectionOwnerHash;
        }

        public static bool IsInIndirectPage(LowLevelTransaction tx, long id) => IndirectRawDataPage.IsIndirect(PageHeaderFor(tx, id / Constants.Storage.PageSize));

        public static long GetSectionPageNumber(LowLevelTransaction tx, long id)
        {
            var posInPage = (int)(id % Constants.Storage.PageSize);
            var pageNumberInSection = (id - posInPage) / Constants.Storage.PageSize;
            var pageHeader = PageHeaderFor(tx, pageNumberInSection);
            var sectionPageNumber = pageHeader->PageNumber - pageHeader->PageNumberInSection - 1;
            return sectionPageNumber;
        }


        public void DeleteSection(long sectionPageNumber)
        {
            VoronExceptions.ThrowIfReadOnly(_llt, $"Attempted to modify page {sectionPageNumber} in a read only transaction");

            if (sectionPageNumber != _sectionHeader->PageNumber)
            {
                // this is in another section, cannot delete it directly, so we'll forward to the right section
                var actualSection = new RawDataSection(_llt, sectionPageNumber);
                if (actualSection._sectionHeader->SectionOwnerHash != _sectionHeader->SectionOwnerHash)
                {
                    VoronUnrecoverableErrorException.Raise(_llt,
                        $"Cannot delete section because the raw data section starting in {sectionPageNumber} belongs to a different owner");
                }
                actualSection.DeleteSection(sectionPageNumber);
                return;
            }

            for (int i = 0; i < _sectionHeader->NumberOfPages; i++)
            {
                _llt.FreePage(_sectionHeader->PageNumber + i + 1);
            }
            _llt.FreePage(_sectionHeader->PageNumber);
        }

        public RawDataSection Free(long id)
        {
            VoronExceptions.ThrowIfReadOnly(_llt, $"Attempted to modify page {id} in a read only transaction");

            var posInPage = (int)(id % Constants.Storage.PageSize);
            var pageNumberInSection = (id - posInPage) / Constants.Storage.PageSize;
            var pageHeader = PageHeaderFor(_llt, pageNumberInSection);

            if (Contains(id) == false)
            {
                // this is in another section, cannot free it directly, so we'll forward to the right section
                var sectionPageNumber = pageHeader->PageNumber - pageHeader->PageNumberInSection - 1;
                var actualSection = new RawDataSection(_llt, sectionPageNumber);
                if (actualSection.Contains(id) == false)
                    VoronUnrecoverableErrorException.Raise(_llt, $"Cannot delete {id} because the raw data section starting in {sectionPageNumber} with size {actualSection.AllocatedSize} doesn't own it. Possible data corruption?");

                if (actualSection._sectionHeader->SectionOwnerHash != _sectionHeader->SectionOwnerHash)
                {
                    VoronUnrecoverableErrorException.Raise(_llt,
                        $"Cannot delete {id} because the raw data section starting in {sectionPageNumber} belongs to a different owner");
                }

                return actualSection.Free(id);
            }

            if (IndirectRawDataPage.IsIndirect(pageHeader) == false)
            {
                LegacyFreeWithPositions(pageHeader, posInPage);
                return this;
            }

            var size = GetEntry(_llt, id).Size; // validates the id
            pageHeader = ModifyPage(pageHeader);
            var freedInPage = IndirectRawDataPage.Free(pageHeader, IndirectRawDataPage.SlotOf(id));
            pageHeader->NumberOfEntries--;

            EnsureHeaderModified();
            _sectionHeader->NumberOfEntries--;
            _sectionHeader->AllocatedSize -= size + sizeof(IndirectRawDataPage.Slot);
            AvailableSpace[pageHeader->PageNumberInSection] += (ushort)freedInPage;
            return this;

            // legacy: a page written before indirect pages, where an id is the position of its entry
            void LegacyFreeWithPositions(RawDataSmallPageHeader* pageHeader, int posInPage)
            {
                pageHeader = ModifyPage(pageHeader);
                if (posInPage >= pageHeader->NextAllocation)
                    VoronUnrecoverableErrorException.Raise(_llt, $"Asked to load a past the allocated values: {id} from page {pageHeader->PageNumber}");

                var sizes = (RawDataEntrySizes*)((byte*)pageHeader + posInPage);
                if (sizes->IsFreed)
                    VoronUnrecoverableErrorException.Raise(_llt, $"Asked to free a value that was already freed: {id} from page {pageHeader->PageNumber}");

                sizes->SetFreed();
                Memory.Set((byte*)pageHeader + posInPage + sizeof(RawDataEntrySizes), 0, sizes->AllocatedSize);
                pageHeader->NumberOfEntries--;

                EnsureHeaderModified();
                _sectionHeader->NumberOfEntries--;
                var sizeFreed = sizes->AllocatedSize + (sizeof(short) * 2);
                _sectionHeader->AllocatedSize -= sizeFreed;
                AvailableSpace[pageHeader->PageNumberInSection] += (ushort)sizeFreed;
            }
        }

        public event DataMovedDelegate DataMoved;

        public override string ToString()
        {
            return $"PageNumber: {PageNumber}; " +
                   $"AllocatedSize: {AllocatedSize:#,#;;0}; " +
                   $"Size: {Size:#,#;;0}; " +
                   $"Entries: {NumberOfEntries:#,#;;0}; " +
                   $"Overhead: {OverheadSize:#,#;;0}; " +
                   $"Density: {Density:P}";
        }


        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        protected void EnsureHeaderModified()
        {
            var page = _llt.ModifyPage(_sectionHeader->PageNumber);
            _sectionHeader = (RawDataSmallSectionPageHeader*)page.Pointer;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        protected RawDataSmallPageHeader* ModifyPage(RawDataSmallPageHeader* pageHeader)
        {
            var page = _llt.ModifyPage(pageHeader->PageNumber);
            return (RawDataSmallPageHeader*)page.Pointer;
        }

        [DoesNotReturn]
        private static void ThrowReadOnlyTransaction(long id)
        {
            throw new InvalidOperationException($"Attempted to modify page {id} in a read only transaction");
        }

        [DoesNotReturn]
        protected static void ThrowInvalidPage(long id)
        {
            throw new InvalidOperationException($"Page {id} is not a raw data section page");
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        protected static RawDataSmallPageHeader* PageHeaderFor(LowLevelTransaction tx, long pageNumber)
        {
            var pageHeader = (RawDataSmallPageHeader*)(tx.GetPage(pageNumber).Pointer);
            if ((pageHeader->Flags & PageFlags.RawData) != PageFlags.RawData)
                ThrowInvalidPage(pageNumber);
            return pageHeader;
        }

        protected void OnDataMoved(ReadOnlySpan<MovedValue> moved)
        {
            var onDataMoved = DataMoved;
            if (onDataMoved == null)
                throw new InvalidOperationException("Trying to move data, but no one is listening to the move!");
            onDataMoved(moved);
        }

        /// <summary>
        /// Writes a value that no longer fits its entry inside the same page, with the same id: into the page's free space, or
        /// after compacting the page. Only an indirect page can do that. The old content of the entry is gone afterward, so the
        /// caller copies it first. False, and nothing changes, when the page has no room.
        /// </summary>
        public bool TryUpdateInPage(long id, int size, bool compressed, out byte* writePos)
        {
            VoronExceptions.ThrowIfReadOnly(_llt, $"Attempted to modify page {id} in a read only transaction");

            var oldSize = GetEntry(_llt, id, out var pageHeader, out var oldOffset).Size;
            writePos = null;
            if (IndirectRawDataPage.IsIndirect(pageHeader) == false)
                return false;

            var sectionHeader = OwningSectionHeader(pageHeader);
            var pageInSection = pageHeader->PageNumberInSection;
            bool fitsInFreeSpace = IndirectRawDataPage.ContiguousFreeSpace(pageHeader) >= size;
            if (fitsInFreeSpace == false && AvailableSpaceOf(sectionHeader)[pageInSection] + oldSize < size)
                return false;

            var slot = IndirectRawDataPage.SlotOf(id);
            pageHeader = ModifyPage(pageHeader);
            sectionHeader = ModifySectionHeader(sectionHeader);
            var availableSpace = AvailableSpaceOf(sectionHeader);
            if (fitsInFreeSpace)
            {
                Memory.Set((byte*)pageHeader + oldOffset, 0, oldSize); // the old data becomes free space inside the page
                availableSpace[pageInSection] = (ushort)(availableSpace[pageInSection] + oldSize - size);
                IndirectRawDataPage.Allocate(pageHeader, slot, size, compressed, out writePos);
            }
            else
            {
                IndirectRawDataPage.Compact(_llt, pageHeader, skipSlot: slot);
                if (IndirectRawDataPage.ContiguousFreeSpace(pageHeader) < size)
                    VoronUnrecoverableErrorException.Raise(_llt,
                        $"Page {pageHeader->PageNumber} was counted with {availableSpace[pageInSection]} free bytes, but has only {IndirectRawDataPage.ContiguousFreeSpace(pageHeader)} after compaction");
                IndirectRawDataPage.Allocate(pageHeader, slot, size, compressed, out writePos);
                availableSpace[pageInSection] = (ushort)IndirectRawDataPage.ContiguousFreeSpace(pageHeader);
            }

            sectionHeader->AllocatedSize += size - oldSize;
            return true;
        }

        internal void FreeRawDataSectionPages()
        {
            var rawDataSectionPageHeader = (RawDataSmallSectionPageHeader*)PageHeaderFor(_llt, PageNumber);
            // we must copy to local var, because FreePage destroys the page, and we cannot read it afterward
            var firstPage = rawDataSectionPageHeader->PageNumber;
            var numberOfPages = rawDataSectionPageHeader->NumberOfPages;

            for (var i = 0; i < numberOfPages + 1; i++) // +1 for the header page
            {
                _llt.FreePage(firstPage + i);
            }
        }
    }
}
