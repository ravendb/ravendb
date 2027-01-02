using System.Diagnostics;
using System.Runtime.InteropServices;
using Sparrow;
using Voron.Impl;
using Constants = Voron.Global.Constants;

namespace Voron.Data.RawData
{
    /// <summary>
    /// A small data page where an id names a slot: the slots follow the header, each holding the offset, the size and the
    /// compressed flag of its entry, and the entries (only their data) are at the end of the page. An entry can move inside
    /// its page, or the page can be compacted, and the ids stay the same. The id of slot <c>s</c> is <c>page * PageSize + s + 1</c>,
    /// so it is never a multiple of the page size. Ids that are divisible by the page size indicate a value stored in its own page.
    /// </summary>
    internal static unsafe class IndirectRawDataPage
    {
        [StructLayout(LayoutKind.Sequential, Pack = 1)]
        public struct Slot
        {
            /// <summary>Where the entry's data starts in the page, 0 for a free slot.</summary>
            public ushort Offset;

            public short SizeAndFlags;

            public bool IsFree => Offset == 0;

            public int Size => SizeAndFlags & RawDataSection.RawDataEntrySizes.ValueOnlyMask;

            public bool IsCompressed => (SizeAndFlags & RawDataSection.RawDataEntrySizes.CompressedFlagMask) != 0;

            public void Set(int size, bool compressed) =>
                SizeAndFlags = (short)(size | (compressed ? RawDataSection.RawDataEntrySizes.CompressedFlagMask : 0));
        }

        public static bool IsIndirect(RawDataSmallPageHeader* page) => (page->RawDataFlags & RawDataPageFlags.Indirect) != 0;

        public static Slot* Slots(RawDataSmallPageHeader* page) => (Slot*)((byte*)page + RawDataSmallPageHeader.SizeOf);

        private static int SlotsEnd(RawDataSmallPageHeader* page) => RawDataSmallPageHeader.SizeOf + page->NumberOfSlots * sizeof(Slot);

        public static int ContiguousFreeSpace(RawDataSmallPageHeader* page) => page->FloorOfData - SlotsEnd(page);

        public static long IdFor(RawDataSmallPageHeader* page, int slot) => page->PageNumber * Constants.Storage.PageSize + slot + 1;

        public static int SlotOf(long id) => (int)(id % Constants.Storage.PageSize) - 1;

        public static void Initialize(RawDataSmallPageHeader* page)
        {
            page->RawDataFlags |= RawDataPageFlags.Indirect;
            page->NextAllocation = 0; // positions do not apply: a position-based read finds nothing allocated
            page->NumberOfSlots = 0;
            page->FloorOfData = Constants.Storage.PageSize;
        }

        public static int SpaceNeeded(RawDataSmallPageHeader* page, int size, out int freeSlot)
        {
            var slots = Slots(page);
            freeSlot = -1;
            for (int slot = 0; slot < page->NumberOfSlots; slot++)
            {
                if (slots[slot].IsFree)
                {
                    freeSlot = slot;
                    break;
                }
            }
            return size + (freeSlot == -1 ? sizeof(Slot) : 0);
        }

        public static int Allocate(RawDataSmallPageHeader* page, int slot, int size, bool compressed, out byte* writePos)
        {
            Debug.Assert(ContiguousFreeSpace(page) >= size + (slot == -1 ? sizeof(Slot) : 0),
                $"page {page->PageNumber} has {ContiguousFreeSpace(page)} free bytes in one piece, not enough for an entry of {size} bytes");
            if (slot == -1)
                slot = page->NumberOfSlots++;
            page->FloorOfData -= (ushort)size;
            ref var allocated = ref Slots(page)[slot];
            allocated.Offset = page->FloorOfData;
            allocated.Set(size, compressed);
            writePos = (byte*)page + allocated.Offset;
            return slot;
        }

        public static int Free(RawDataSmallPageHeader* page, int slot)
        {
            ref var freed = ref Slots(page)[slot];
            var offset = freed.Offset;
            var size = freed.Size;
            Memory.Set((byte*)page + offset, 0, size);
            freed = default;
            if (offset == page->FloorOfData)
                page->FloorOfData += (ushort)size; // the lowest entry: its space joins the free gap

            return size + TrimFreeSlots(page, keep: 0) * sizeof(Slot);
        }

        private static int TrimFreeSlots(RawDataSmallPageHeader* page, int keep)
        {
            int trimmed = 0;
            while (page->NumberOfSlots > keep && Slots(page)[page->NumberOfSlots - 1].IsFree)
            {
                page->NumberOfSlots--;
                trimmed++;
            }
            return trimmed;
        }

        public static void Compact(LowLevelTransaction llt, RawDataSmallPageHeader* page, int skipSlot = -1)
        {
            using (llt.Allocator.Allocate(Constants.Storage.PageSize, out var copy))
            {
                Memory.Copy(copy.Ptr, (byte*)page, Constants.Storage.PageSize);
                var copySlots = Slots((RawDataSmallPageHeader*)copy.Ptr);
                var slots = Slots(page);
                int floor = Constants.Storage.PageSize;
                for (int slot = 0; slot < page->NumberOfSlots; slot++)
                {
                    if (copySlots[slot].IsFree)
                        continue;
                    if (slot == skipSlot)
                    {
                        slots[slot] = default;
                        continue;
                    }

                    var size = copySlots[slot].Size;
                    floor -= size;
                    Memory.Copy((byte*)page + floor, copy.Ptr + copySlots[slot].Offset, size);
                    slots[slot].Offset = (ushort)floor;
                }

                TrimFreeSlots(page, keep: skipSlot + 1);
                page->FloorOfData = (ushort)floor;
                Memory.Set((byte*)page + SlotsEnd(page), 0, floor - SlotsEnd(page));
            }
        }
    }
}
