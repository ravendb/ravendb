using System;
using System.Collections.Generic;
using Sparrow.Binary;
using Sparrow.Server;
using FastTests.Voron;
using FastTests.Voron.RawData;
using Tests.Infrastructure;
using Voron;
using Voron.Data.RawData;
using Voron.Data.Tables;
using Voron.Exceptions;
using Voron.Global;
using Voron.Impl;
using Xunit;

namespace SlowTests.Voron.Issues
{
    public unsafe class RavenDB_27558_LowLevel : StorageTest
    {
        public RavenDB_27558_LowLevel(ITestOutputHelper output) : base(output)
        {
        }

        // the ledger says a page has room, the page does not: this is what a second Table object over the same section
        // (with a stale copy of the section header) used to see, and it then allocated past the end of the page
        [RavenFact(RavenTestCategory.Voron)]
        public void Ledger_claiming_more_space_than_the_page_has_must_not_allocate_past_the_end_of_the_page()
        {
            var expected = new Dictionary<string, byte[]>();
            var random = new Random(27558);
            long sectionPage;

            using (var tx = Env.WriteTransaction())
            {
                CreateSchemas(tx, out _, out var plain);
                plain.Create(tx, "Items", 16);
                var table = tx.OpenTable(plain, "Items");
                sectionPage = table.ActiveDataSmallSection.PageNumber;

                // four 1900 byte entries per page, no page has room for a fifth
                for (var i = 0; i < 4 * table.ActiveDataSmallSection.NumberOfPages; i++)
                    Insert(tx, table, $"filler/{i:D4}", 1900, random, expected);

                Assert.Equal(sectionPage, table.ActiveDataSmallSection.PageNumber);
                tx.Commit();
            }

            using (var tx = Env.WriteTransaction())
            {
                tx.LowLevelTransaction.ModifyPage(sectionPage);
                var section = new RawDataSection(tx.LowLevelTransaction, sectionPage);
                var firstPage = (RawDataSmallPageHeader*)tx.LowLevelTransaction.GetPage(sectionPage + 1).Pointer;
                Assert.Equal(IndirectRawDataPage.ContiguousFreeSpace(firstPage), section.AvailableSpace[0]);
                Assert.True(section.AvailableSpace[0] < 3000);
                section.AvailableSpace[0] = 4000; // the first page is full, but the ledger says otherwise
                tx.Commit();
            }

            using (var tx = Env.WriteTransaction())
            {
                Assert.Equal(4000, new RawDataSection(tx.LowLevelTransaction, sectionPage).AvailableSpace[0]);
                CreateSchemas(tx, out _, out var plain);
                Insert(tx, tx.OpenTable(plain, "Items"), "big", 3000, random, expected);
                tx.Commit();
            }

            using (var tx = Env.ReadTransaction())
            {
                var numberOfPages = ((RawDataSmallSectionPageHeader*)tx.LowLevelTransaction.GetPage(sectionPage).Pointer)->NumberOfPages;
                for (var i = 1; i <= numberOfPages; i++)
                {
                    var page = (RawDataSmallPageHeader*)tx.LowLevelTransaction.GetPage(sectionPage + i).Pointer;
                    Assert.True(IndirectRawDataPage.ContiguousFreeSpace(page) >= 0,
                        $"page {page->PageNumber} has {page->NumberOfSlots} slots and entries from {page->FloorOfData}");
                }

                CreateSchemas(tx, out _, out var plain);
                var table = tx.OpenTable(plain, "Items");
                foreach (var (key, value) in expected)
                {
                    using (Slice.From(tx.Allocator, key, out var keySlice))
                    {
                        Assert.True(table.ReadByKey(keySlice, out var reader), key);
                        var ptr = reader.Read(2, out var size);
                        Assert.Equal(value, new ReadOnlySpan<byte>(ptr, size).ToArray());
                    }
                }
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void Entry_running_past_the_end_of_the_page_is_reported_as_corruption()
        {
            long id;
            using (var tx = Env.WriteTransaction())
            {
                CreateSchemas(tx, out _, out var plain);
                plain.Create(tx, "Items", 16);
                id = Insert(tx, tx.OpenTable(plain, "Items"), "item", 100, new Random(27558), new Dictionary<string, byte[]>());
                tx.Commit();
            }

            using (var tx = Env.WriteTransaction())
            {
                var page = (RawDataSmallPageHeader*)tx.LowLevelTransaction.ModifyPage(id / Constants.Storage.PageSize).Pointer;
                IndirectRawDataPage.Slots(page)[IndirectRawDataPage.SlotOf(id)].Set(8190, compressed: false); // runs past the 8192 byte page
                tx.Commit();
            }

            using (var tx = Env.ReadTransaction())
            {
                CreateSchemas(tx, out _, out var plain);
                var table = tx.OpenTable(plain, "Items");
                using (Slice.From(tx.Allocator, "item", out var key))
                {
                    Assert.Throws<VoronUnrecoverableErrorException>(() => table.ReadByKey(key, out _));
                }
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void Page_already_allocated_past_its_end_is_reported_as_corruption_instead_of_being_defragged()
        {
            long sectionPage;
            using (var tx = Env.WriteTransaction())
            {
                CreateSchemas(tx, out _, out var plain);
                plain.Create(tx, "Items", 16);
                sectionPage = tx.OpenTable(plain, "Items").ActiveDataSmallSection.PageNumber;
                // this test is about pages written before indirect pages
                PagesWithPositions.Make(tx.LowLevelTransaction, sectionPage);
                PagesWithPositions.Write(tx.LowLevelTransaction, sectionPage, 0, new byte[100]);
                tx.Commit();
            }

            using (var tx = Env.WriteTransaction())
            {
                // the state a pre-fix overflow leaves behind: NextAllocation past the page, ledger wrapped to ~64K free
                tx.LowLevelTransaction.ModifyPage(sectionPage);
                var section = new RawDataSection(tx.LowLevelTransaction, sectionPage);
                var page = (RawDataSmallPageHeader*)tx.LowLevelTransaction.ModifyPage(sectionPage + 1).Pointer;
                page->NextAllocation = Constants.Storage.PageSize + 2943;
                section.AvailableSpace[0] = (ushort)(Constants.Storage.PageSize - page->NextAllocation);
                for (var i = 1; i < section.NumberOfPages; i++)
                    section.AvailableSpace[i] = 0; // force the defrag loop, where the wrapped ledger makes the corrupt page look free
                tx.Commit();
            }

            using (var tx = Env.WriteTransaction())
            {
                CreateSchemas(tx, out _, out var plain);
                var table = tx.OpenTable(plain, "Items");
                var e = Assert.Throws<VoronUnrecoverableErrorException>(() => Insert(tx, table, "item/2", 100, new Random(27558), new Dictionary<string, byte[]>()));
                // the old DefragPage threw too, after modifying the page and running off its copy of it
                Assert.Contains("past the end of the page", e.Message);
                Assert.False(tx.LowLevelTransaction.IsDirty(sectionPage + 1));
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void Entry_header_running_past_the_end_of_the_page_is_reported_as_corruption()
        {
            long id;
            using (var tx = Env.WriteTransaction())
            {
                CreateSchemas(tx, out _, out var plain);
                plain.Create(tx, "Items", 16);
                var sectionPage = tx.OpenTable(plain, "Items").ActiveDataSmallSection.PageNumber;
                // this test is about pages written before indirect pages
                PagesWithPositions.Make(tx.LowLevelTransaction, sectionPage);
                id = PagesWithPositions.Write(tx.LowLevelTransaction, sectionPage, 0, new byte[100]);
                tx.Commit();
            }

            var pageNumber = id / Constants.Storage.PageSize;
            using (var tx = Env.WriteTransaction())
            {
                // an already overrun page lets ids near the end of the page through the NextAllocation check
                ((RawDataSmallPageHeader*)tx.LowLevelTransaction.ModifyPage(pageNumber).Pointer)->NextAllocation = Constants.Storage.PageSize + 100;
                tx.Commit();
            }

            using (var tx = Env.ReadTransaction())
            {
                var idOfEntryWithHeaderPastTheEnd = pageNumber * Constants.Storage.PageSize + Constants.Storage.PageSize - 2;
                var e = Assert.Throws<VoronUnrecoverableErrorException>(() => RawDataSection.GetEntry(tx.LowLevelTransaction, idOfEntryWithHeaderPastTheEnd));
                Assert.Contains("header runs past the end of the page", e.Message);
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void Entry_running_past_the_allocated_area_of_the_page_is_not_defragged()
        {
            var e = CorruptFirstEntryAndInsertThroughTheDefragPass((sizes, pageHeader) =>
                sizes->AllocatedSize = AllocatedAreaEnd); // fits the page, not the allocated area
            Assert.Contains("runs past the allocated area", e.Message);
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void Entry_header_running_past_the_allocated_area_of_the_page_is_not_defragged()
        {
            // the first entry ends 2 bytes short of the allocated area, so the next header would be read past it
            var e = CorruptFirstEntryAndInsertThroughTheDefragPass((sizes, pageHeader) =>
                sizes->AllocatedSize = (short)(AllocatedAreaEnd - RawDataSmallPageHeader.SizeOf - sizeof(RawDataSection.RawDataEntrySizes) - 2));
            Assert.Contains("Entry header at", e.Message);
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void Entry_using_more_than_it_allocated_is_not_defragged()
        {
            var e = CorruptFirstEntryAndInsertThroughTheDefragPass((sizes, pageHeader) =>
                sizes->UsedSize = (short)(sizes->AllocatedSize + 10));
            Assert.Contains("bytes of", e.Message);
        }

        private delegate void CorruptEntry(RawDataSection.RawDataEntrySizes* sizes, RawDataSmallPageHeader* pageHeader);

        // less than one entry of room left, so the first pass of TryAllocate skips the page and only the defrag pass touches it
        private const int AllocatedAreaEnd = Constants.Storage.PageSize - 100;

        private VoronUnrecoverableErrorException CorruptFirstEntryAndInsertThroughTheDefragPass(CorruptEntry corrupt)
        {
            long sectionPage, id;
            using (var tx = Env.WriteTransaction())
            {
                CreateSchemas(tx, out _, out var plain);
                plain.Create(tx, "Items", 16);
                sectionPage = tx.OpenTable(plain, "Items").ActiveDataSmallSection.PageNumber;
                // these tests are about pages written before indirect pages
                PagesWithPositions.Make(tx.LowLevelTransaction, sectionPage);
                id = PagesWithPositions.Write(tx.LowLevelTransaction, sectionPage, 0, new byte[100]);
                tx.Commit();
            }

            using (var tx = Env.WriteTransaction())
            {
                var page = (RawDataSmallPageHeader*)tx.LowLevelTransaction.ModifyPage(id / Constants.Storage.PageSize).Pointer;
                corrupt((RawDataSection.RawDataEntrySizes*)((byte*)page + id % Constants.Storage.PageSize), page);

                page->NextAllocation = AllocatedAreaEnd;
                tx.LowLevelTransaction.ModifyPage(sectionPage);
                var section = new RawDataSection(tx.LowLevelTransaction, sectionPage);
                for (var i = 0; i < section.NumberOfPages; i++)
                    section.AvailableSpace[i] = 0;
                section.AvailableSpace[page->PageNumberInSection] = 4000;
                tx.Commit();
            }

            using (var tx = Env.WriteTransaction())
            {
                CreateSchemas(tx, out _, out var plain);
                var table = tx.OpenTable(plain, "Items");
                return Assert.Throws<VoronUnrecoverableErrorException>(() => Insert(tx, table, "item/2", 100, new Random(27558), new Dictionary<string, byte[]>()));
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void A_transaction_holds_one_table_per_name_whatever_the_schema()
        {
            using (var tx = Env.WriteTransaction())
            {
                CreateSchemas(tx, out _, out var plain);
                plain.Create(tx, "Items", 16);
                tx.Commit();
            }

            using (var tx = Env.WriteTransaction())
            {
                CreateSchemas(tx, out var compressed, out var plain);
                var table = tx.OpenTable(plain, "Items");
                Assert.Same(table, tx.OpenTable(compressed, "Items"));

                Insert(tx, table, "item", 100, new Random(27563), new Dictionary<string, byte[]>());
                Assert.Equal(1, tx.OpenTable(compressed, "Items").NumberOfEntries);

                tx.DeleteTable("Items");
                Assert.Null(tx.OpenTable(plain, "Items"));
            }
        }

        private static long Insert(Transaction tx, Table table, string key, int valueSize, Random random, Dictionary<string, byte[]> expected)
        {
            var value = new byte[valueSize];
            random.NextBytes(value);
            expected[key] = value;

            using (table.Allocate(out var builder))
            using (Slice.From(tx.Allocator, key, out var keySlice))
            using (Slice.From(tx.Allocator, value.AsSpan(), out var valueSlice))
            {
                builder.Add(keySlice);
                builder.Add(Bits.SwapBytes((long)expected.Count));
                builder.Add(valueSlice);
                return table.Insert(builder);
            }
        }

        private static void CreateSchemas(Transaction tx, out TableSchema compressed, out TableSchema plain)
        {
            // same shape as the documents table: global pk tree, per-table etag fixed size tree
            Slice.From(tx.Allocator, "PK", ByteStringType.Immutable, out var pkName);
            Slice.From(tx.Allocator, "Etags", ByteStringType.Immutable, out var etagsName);
            var etags = new TableSchema.FixedSizeKeyIndexDef { Name = etagsName, IsGlobal = false, StartIndex = 1 };
            var key = new TableSchema.IndexDef { Name = pkName, IsGlobal = true, StartIndex = 0, Count = 1 };

            compressed = new TableSchema().CompressValues(etags, true).DefineFixedSizeIndex(etags).DefineKey(key);
            plain = new TableSchema().CompressValues(etags, false).DefineFixedSizeIndex(etags).DefineKey(key);
        }
    }
}
