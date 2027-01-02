using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text;
using Sparrow;
using Sparrow.Server;
using Voron.Data.Tables;
using Voron.Exceptions;
using Voron.Impl;
using Constants = Voron.Global.Constants;

namespace Voron.Data.RawData
{
    /// <summary>
    ///     Handles small values (lt 2Kb) by packing them into pages
    ///     It will allocate 512 pages (2MB in using 4KB pages) and work with them.
    ///     It can grow up to 2,000 pages (7.8 MB in size using 4KB pages), the section size
    ///     is dependent on the size of the database file.
    ///     All attempts are made to reduce the number of times that we need to move data, even
    ///     at the cost of fragmentation.
    /// </summary>
    public sealed unsafe class ActiveRawDataSmallSection(Transaction tx, long pageNumber) : RawDataSection(tx.LowLevelTransaction, pageNumber)
    {
        /// <summary>
        ///     Try allocating some space in the section, defrag if needed (including moving other valid entries)
        ///     Once a section returned false for try allocation, it should be retired as an actively allocating
        ///     section, and a new one will be generated for new values.
        /// </summary>
        public bool TryAllocate(int size, out long id)
        {
            var allocatedSize = (short)size;
            size += sizeof(RawDataEntrySizes);

            // we need to have the size value here, so we add that
            if (allocatedSize <= 0)
                throw new ArgumentException($"Size must be greater than zero, but was {allocatedSize}");

            if (size > MaxItemSize || size > short.MaxValue)
                throw new ArgumentException($"Cannot allocate an item of {size} bytes in a small data section. Maximum is: {MaxItemSize}");

            // from the last used page, to skip full pages, then around to the pages before it
            var numberOfPages = _sectionHeader->NumberOfPages;
            var lastUsedPage = _sectionHeader->LastUsedPage;
            for (int n = 0; n < numberOfPages; n++)
            {
                var i = lastUsedPage + n;
                if (i >= numberOfPages)
                    i -= numberOfPages;

                if (AvailableSpace[i] < size)
                    continue;

                var pageHeader = PageHeaderFor(_llt, _sectionHeader->PageNumber + i + 1);
                if (IndirectRawDataPage.IsIndirect(pageHeader) == false)
                    ConvertToIndirect(i, ref pageHeader); // converting also compacts

                var needed = IndirectRawDataPage.SpaceNeeded(pageHeader, allocatedSize, out var freeSlot);
                if (AvailableSpace[i] < needed)
                    continue;

                if (IndirectRawDataPage.ContiguousFreeSpace(pageHeader) < needed)
                {
                    pageHeader = ModifyPage(pageHeader);
                    EnsureHeaderModified();
                    IndirectRawDataPage.Compact(_llt, pageHeader);
                    AvailableSpace[i] = (ushort)IndirectRawDataPage.ContiguousFreeSpace(pageHeader);

                    needed = IndirectRawDataPage.SpaceNeeded(pageHeader, allocatedSize, out freeSlot); // compacting trims free slots at the end
                    if (AvailableSpace[i] < needed)
                        continue;
                }

                id = AllocateInIndirectPage(i, pageHeader, freeSlot, allocatedSize, needed);
                return true;
            }

            // we don't have space, caller need to allocate new small section?
            id = -1;
            return false;
        }

        private long AllocateInIndirectPage(int pageInSection, RawDataSmallPageHeader* pageHeader, int freeSlot, int size, int needed)
        {
            pageHeader = ModifyPage(pageHeader);
            var slot = IndirectRawDataPage.Allocate(pageHeader, freeSlot, size, compressed: false, out _);
            pageHeader->NumberOfEntries++;

            EnsureHeaderModified();
            AvailableSpace[pageInSection] -= (ushort)needed;
            _sectionHeader->NumberOfEntries++;
            _sectionHeader->LastUsedPage = (ushort)pageInSection;
            _sectionHeader->AllocatedSize += size + sizeof(IndirectRawDataPage.Slot);
            return IndirectRawDataPage.IdFor(pageHeader, slot);
        }

        private void ConvertToIndirect(int pageInSection, ref RawDataSmallPageHeader* pageHeader)
        {
            var maxUsedPos = pageHeader->NextAllocation;
            if (maxUsedPos > Constants.Storage.PageSize)
                VoronUnrecoverableErrorException.Raise(_llt, $"Page {pageHeader->PageNumber} allocated up to {maxUsedPos}, past the end of the page");

            int required = RawDataSmallPageHeader.SizeOf;
            for (int pos = RawDataSmallPageHeader.SizeOf; pos < maxUsedPos;)
            {
                var entry = ValidatedEntry(pageHeader, pos, maxUsedPos);
                if (entry->IsFreed == false)
                    required += entry->UsedSize + sizeof(IndirectRawDataPage.Slot);
                pos += entry->AllocatedSize + sizeof(RawDataEntrySizes);
            }

            if (required > Constants.Storage.PageSize)
                VoronUnrecoverableErrorException.Raise(_llt, $"Page {pageHeader->PageNumber} holds {required} bytes of entries and slots, more than a page");

            pageHeader = ModifyPage(pageHeader);
            EnsureHeaderModified();

            var moved = new MovedValue[pageHeader->NumberOfEntries];
            List<ByteStringContext<ByteStringMemoryCache>.InternalScope> decompressed = null;
            int movedCount = 0;
            int trimmed = 0;
            using (_llt.Allocator.Allocate(Constants.Storage.PageSize, out ByteString copy))
            {
                Memory.Copy(copy.Ptr, (byte*)pageHeader, Constants.Storage.PageSize);
                var copyHeader = (RawDataSmallPageHeader*)copy.Ptr;

                Memory.Set((byte*)pageHeader + RawDataSmallPageHeader.SizeOf, 0, Constants.Storage.PageSize - RawDataSmallPageHeader.SizeOf);
                IndirectRawDataPage.Initialize(pageHeader);

                for (int pos = RawDataSmallPageHeader.SizeOf; pos < maxUsedPos;)
                {
                    var old = (RawDataEntrySizes*)(copy.Ptr + pos);
                    var oldAllocated = old->AllocatedSize;
                    if (old->IsFreed == false)
                    {
                        if (pageHeader->NumberOfSlots == moved.Length)
                            VoronUnrecoverableErrorException.Raise(_llt, $"Page {pageHeader->PageNumber} has more live entries than the {moved.Length} its header counts");

                        var used = old->UsedSize;
                        var slot = IndirectRawDataPage.Allocate(pageHeader, -1, used, old->IsCompressed, out var writePos);
                        byte* data = (byte*)old + sizeof(RawDataEntrySizes);
                        Memory.Copy(writePos, data, used);
                        trimmed += oldAllocated - used;

                        var previousId = copyHeader->PageNumber * Constants.Storage.PageSize + pos;
                        var newId = IndirectRawDataPage.IdFor(pageHeader, slot);
                        if (previousId != newId)
                        {
                            int size = used;
                            if (old->IsCompressed)
                            {
                                (decompressed ??= []).Add(Table.DecompressValue(tx, data, used, out var buffer));
                                data = buffer.Ptr;
                                size = buffer.Length;
                            }
                            moved[movedCount++] = new MovedValue(previousId, newId, data, size, old->IsCompressed);
                        }
                    }

                    pos += oldAllocated + sizeof(RawDataEntrySizes);
                }

                if (pageHeader->NumberOfSlots != pageHeader->NumberOfEntries)
                    VoronUnrecoverableErrorException.Raise(_llt, $"Page {pageHeader->PageNumber} says it has {pageHeader->NumberOfEntries} entries, but {pageHeader->NumberOfSlots} were found");

                _sectionHeader->AllocatedSize -= trimmed;
                AvailableSpace[pageInSection] = (ushort)IndirectRawDataPage.ContiguousFreeSpace(pageHeader);
                if (movedCount > 0)
                    OnDataMoved(new ReadOnlySpan<MovedValue>(moved, 0, movedCount));
            }

            foreach (var scope in decompressed ?? [])
            {
                scope.Dispose();
            }
        }

        private RawDataEntrySizes* ValidatedEntry(RawDataSmallPageHeader* pageHeader, int pos, int maxUsedPos)
        {
            if (pos + sizeof(RawDataEntrySizes) > maxUsedPos)
                VoronUnrecoverableErrorException.Raise(_llt, $"Entry header at {pos} in page {pageHeader->PageNumber} runs past the allocated area ({maxUsedPos})");

            var entry = (RawDataEntrySizes*)((byte*)pageHeader + pos);
            if (entry->AllocatedSize <= 0)
                VoronUnrecoverableErrorException.Raise(_llt, $"Allocated size cannot be zero or negative, but was {entry->AllocatedSize} in page {pageHeader->PageNumber}");

            if (pos + sizeof(RawDataEntrySizes) + entry->AllocatedSize > maxUsedPos)
                VoronUnrecoverableErrorException.Raise(_llt, $"Entry at {pos} in page {pageHeader->PageNumber} runs past the allocated area ({maxUsedPos})");

            if (entry->IsFreed == false && entry->UsedSize > entry->AllocatedSize)
                VoronUnrecoverableErrorException.Raise(_llt, $"Entry at {pos} in page {pageHeader->PageNumber} uses {entry->UsedSize} bytes of {entry->AllocatedSize} allocated");

            return entry;
        }

        public string DebugDump(RawDataSmallPageHeader* pageHeader)
        {
            if (IndirectRawDataPage.IsIndirect(pageHeader) == false)
                return LegacyDumpWithPositions(pageHeader);

            var sb = new StringBuilder(
                    $"Page {pageHeader->PageNumber}, {pageHeader->NumberOfEntries} entries, {pageHeader->NumberOfSlots} slots, floor of data: {pageHeader->FloorOfData}")
                .AppendLine();
            var slots = IndirectRawDataPage.Slots(pageHeader);
            for (int slot = 0; slot < pageHeader->NumberOfSlots; slot++)
            {
                sb.Append($"slot {slot} - ");
                if (slots[slot].IsFree)
                {
                    sb.AppendLine("free");
                    continue;
                }

                sb.AppendLine($"{slots[slot].Offset} - {slots[slot].Size}{(slots[slot].IsCompressed ? " compressed" : "")}");
            }

            return sb.ToString();

            // legacy: a page written before indirect pages, where an id is the position of its entry
            static string LegacyDumpWithPositions(RawDataSmallPageHeader* pageHeader)
            {
                var sb = new StringBuilder(
                        $"Page {pageHeader->PageNumber}, {pageHeader->NumberOfEntries} entries, next allocation: {pageHeader->NextAllocation}")
                    .AppendLine();

                for (int i = sizeof(RawDataSmallPageHeader); i < pageHeader->NextAllocation;)
                {
                    var oldSize = (RawDataEntrySizes*)((byte*)pageHeader + i);
                    sb.Append($"{i} - {oldSize->AllocatedSize} / {oldSize->UsedSize} - ");

                    if (oldSize->IsFreed == false)
                    {
                        var tvr = new TableValueReader((byte*)pageHeader + i + sizeof(RawDataEntrySizes),
                            oldSize->UsedSize);

                        sb.Append(tvr.Count);
                    }

                    sb.AppendLine();
                    i += oldSize->AllocatedSize + sizeof(RawDataEntrySizes);
                }

                return sb.ToString();
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        public static ActiveRawDataSmallSection Create(Transaction tx, string owner, byte tableType, ushort? sizeInPages = null)
        {
            Slice.From(tx.Allocator, owner, ByteStringType.Immutable, out Slice ownerSlice);
            return Create(tx, ownerSlice, tableType, sizeInPages);
        }

        public static ActiveRawDataSmallSection Create(Transaction transaction, Slice owner, byte tableType, ushort? sizeInPages)
        {
            var llt = transaction.LowLevelTransaction;
            var dbPagesInSmallSection = GetNumberOfPagesInSmallSection(llt);
            var numberOfPagesInSmallSection = Math.Min(sizeInPages ?? dbPagesInSmallSection, dbPagesInSmallSection);
            Debug.Assert((numberOfPagesInSmallSection * 2) + ReservedHeaderSpace <= Constants.Storage.PageSize);

            var sectionStart = llt.AllocateMultiplePageAndReturnFirst(numberOfPagesInSmallSection);
            numberOfPagesInSmallSection--; // we take one page for the active section header
            Debug.Assert(numberOfPagesInSmallSection > 0);

            var sectionHeader = (RawDataSmallSectionPageHeader*)sectionStart.Pointer;
            sectionHeader->RawDataFlags = RawDataPageFlags.Header;
            sectionHeader->Flags = PageFlags.RawData | PageFlags.Single;
            sectionHeader->NumberOfEntries = 0;
            sectionHeader->NumberOfPages = numberOfPagesInSmallSection;
            sectionHeader->LastUsedPage = 0;
            sectionHeader->SectionOwnerHash = GetOwnerHash(owner);
            sectionHeader->TableType = tableType;

            var availableSpace = (ushort*)((byte*)sectionHeader + ReservedHeaderSpace);

            for (ushort i = 0; i < numberOfPagesInSmallSection; i++)
            {
                var curPage = llt.ModifyPage(sectionStart.PageNumber + 1 + i);
                var pageHeader = (RawDataSmallPageHeader*)curPage.Pointer;

                Debug.Assert(pageHeader->PageNumber == sectionStart.PageNumber + i + 1);
                pageHeader->NumberOfEntries = 0;
                pageHeader->PageNumberInSection = i;
                pageHeader->RawDataFlags = RawDataPageFlags.Small;
                pageHeader->Flags = PageFlags.RawData | PageFlags.Single;
                pageHeader->SectionOwnerHash = sectionHeader->SectionOwnerHash;
                pageHeader->TableType = tableType;
                IndirectRawDataPage.Initialize(pageHeader);
                availableSpace[i] = (ushort)(Constants.Storage.PageSize - sizeof(RawDataSmallPageHeader));
            }

            return new ActiveRawDataSmallSection(transaction, sectionStart.PageNumber);
        }

        /// <summary>
        /// We choose the length of the section based on the overall db size.
        /// The idea is that we want to avoid pre-allocating a lot of data all at once when we are small, which
        /// can blow up our file size
        /// </summary>
        private static ushort GetNumberOfPagesInSmallSection(LowLevelTransaction tx)
        {
            return tx.DataPagerState.NumberOfAllocatedPages switch
            {
                // all sizes are with 8 Kb page size
                // 256 MB 
                > 1024 * 32 => (Constants.Storage.PageSize - ReservedHeaderSpace) / 2,
                // 64 MB
                > 1024 * 16 => 1024,
                // 32 MB
                > 1024 * 8 => 512,
                // 16 MB
                > 1024 * 4 => 128,
                // we are less than 16 MB
                // 512 KB
                _ => 32
            };
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool IsOwned(long id)
        {
            var posInPage = (int)(id % Constants.Storage.PageSize);
            var pageNumberInSection = (id - posInPage) / Constants.Storage.PageSize;

            // same section, obviously owned
            if (pageNumberInSection > _sectionHeader->PageNumber &&
                pageNumberInSection <= _sectionHeader->PageNumber + _sectionHeader->NumberOfPages)
                return true;

            var pageHeader = PageHeaderFor(_llt, pageNumberInSection);
            var sectionPageNumber = pageHeader->PageNumber - pageHeader->PageNumberInSection - 1;
            var idSectionHeader = (RawDataSmallSectionPageHeader*)_llt.GetPage(sectionPageNumber).Pointer;

            return idSectionHeader->SectionOwnerHash == _sectionHeader->SectionOwnerHash;
        }
    }
}
