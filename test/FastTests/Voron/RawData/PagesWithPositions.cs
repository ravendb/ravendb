using System;
using Voron.Data.RawData;
using Voron.Impl;
using Constants = Voron.Global.Constants;

namespace FastTests.Voron.RawData
{
    /// <summary>
    /// Writes raw data pages as a version before indirect pages did, where an id is the position of its entry in the page.
    /// Voron itself no longer writes them, it only reads and converts them.
    /// </summary>
    public static unsafe class PagesWithPositions
    {
        /// <summary>Turns the empty pages of a new section into empty pages with positions.</summary>
        public static void Make(LowLevelTransaction llt, long sectionPageNumber)
        {
            var sectionHeader = (RawDataSmallSectionPageHeader*)llt.GetPage(sectionPageNumber).Pointer;
            for (int i = 0; i < sectionHeader->NumberOfPages; i++)
            {
                var page = (RawDataSmallPageHeader*)llt.ModifyPage(sectionPageNumber + i + 1).Pointer;
                if (page->NumberOfEntries != 0)
                    throw new InvalidOperationException($"Page {page->PageNumber} is not empty");
                page->RawDataFlags = RawDataPageFlags.Small;
                page->NextAllocation = RawDataSmallPageHeader.SizeOf;
                page->NumberOfSlots = 0;
                page->FloorOfData = 0;
            }
        }

        /// <summary>Appends a value to a page with positions, and returns its id.</summary>
        public static long Write(LowLevelTransaction llt, long sectionPageNumber, int pageInSection, ReadOnlySpan<byte> value)
        {
            llt.ModifyPage(sectionPageNumber);
            var section = new RawDataSection(llt, sectionPageNumber);
            var sectionHeader = (RawDataSmallSectionPageHeader*)llt.GetPage(sectionPageNumber).Pointer;
            var page = (RawDataSmallPageHeader*)llt.ModifyPage(sectionPageNumber + pageInSection + 1).Pointer;

            var entrySize = value.Length + sizeof(RawDataSection.RawDataEntrySizes);
            int position = page->NextAllocation;
            if (position + entrySize > Constants.Storage.PageSize)
                throw new InvalidOperationException($"Page {page->PageNumber} has no room for {value.Length} bytes");

            var sizes = (RawDataSection.RawDataEntrySizes*)((byte*)page + position);
            sizes->AllocatedSize = (short)value.Length;
            sizes->UsedSize = (short)value.Length;
            value.CopyTo(new Span<byte>((byte*)sizes + sizeof(RawDataSection.RawDataEntrySizes), value.Length));

            page->NextAllocation += (ushort)entrySize;
            page->NumberOfEntries++;
            sectionHeader->NumberOfEntries++;
            sectionHeader->AllocatedSize += entrySize;
            section.AvailableSpace[pageInSection] -= (ushort)entrySize;
            return page->PageNumber * Constants.Storage.PageSize + position;
        }
    }
}
