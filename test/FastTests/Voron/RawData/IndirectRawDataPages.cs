using System;
using System.Collections.Generic;
using System.Linq;
using Tests.Infrastructure;
using Voron;
using Voron.Data.RawData;
using Voron.Data.Tables;
using Xunit;
using Raven.Server.Documents;
using Constants = Voron.Global.Constants;

namespace FastTests.Voron.RawData
{
    public class IndirectRawDataPages(ITestOutputHelper output) : StorageTest(output)
    {
        private const string TableName = "docs";

        [RavenFact(RavenTestCategory.Voron)]
        public void AGrowingValueStaysInItsPageWithItsId()
        {
            var (schema, typeIndex) = CreateSchema();
            using (var tx = Env.WriteTransaction())
            {
                schema.Create(tx, TableName, 16);
                var table = tx.OpenTable(schema, TableName);
                for (int i = 0; i < 10; i++)
                    Write(table, i, "type", 300);

                var before = IdOf(table, 3);
                Write(table, 3, "type", 700); // larger than its entry, the page has room

                Assert.Equal(before, IdOf(table, 3));
                AssertDocuments(table, typeIndex, Enumerable.Range(0, 10).ToDictionary(i => i, i => i == 3 ? 700 : 300));
                tx.Commit();
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void AGrowingValueCompactsItsPageAndKeepsAllTheIds()
        {
            var (schema, typeIndex) = CreateSchema();
            using (var tx = Env.WriteTransaction())
            {
                schema.Create(tx, TableName, 16);
                var table = tx.OpenTable(schema, TableName);

                // fill the first page with values of about 380 bytes
                var sizes = new Dictionary<int, int>();
                Write(table, 0, "type", 380);
                sizes[0] = 380;
                var page = IdOf(table, 0) / Constants.Storage.PageSize;
                for (int i = 1; ; i++)
                {
                    Write(table, i, "type", 380);
                    if (IdOf(table, i) / Constants.Storage.PageSize != page)
                    {
                        Delete(table, i);
                        break;
                    }
                    sizes[i] = 380;
                }
                Assert.True(sizes.Count > 11);

                // holes, but no free space at the end of the page
                foreach (var i in sizes.Keys.Where(k => k % 2 == 1).ToList())
                {
                    Delete(table, i);
                    sizes.Remove(i);
                }

                var ids = sizes.Keys.ToDictionary(i => i, i => IdOf(table, i));
                Write(table, 10, "type", 1500); // fits only after the page is compacted
                sizes[10] = 1500;

                Assert.All(ids, kvp => Assert.Equal(kvp.Value, IdOf(table, kvp.Key)));
                AssertDocuments(table, typeIndex, sizes);
                tx.Commit();
            }

            using (var tx = Env.ReadTransaction())
            {
                var table = tx.OpenTable(schema, TableName);
                Assert.Equal(1500, ReadSize(table, 10));
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public unsafe void AllocatingInAFragmentedPageMovesNoValue()
        {
            long sectionPageNumber;
            using (var tx = Env.WriteTransaction())
            {
                sectionPageNumber = ActiveRawDataSmallSection.Create(tx, "test", (byte)TableType.None).PageNumber;
                tx.Commit();
            }

            using (var tx = Env.WriteTransaction())
            {
                var section = new ActiveRawDataSmallSection(tx, sectionPageNumber);
                section.DataMoved += moved => throw new InvalidOperationException($"{moved.Length} values moved in an indirect page");

                var values = new Dictionary<long, byte>();
                byte next = 1;
                while (section.TryAllocate(1000, out var id))
                {
                    WriteValue(section, id, 1000, next);
                    values[id] = next++;
                }

                // free every other value, so the pages have room only in holes
                foreach (var id in values.Keys.Where((_, i) => i % 2 == 0).ToList())
                {
                    section.Free(id);
                    values.Remove(id);
                }

                Assert.True(section.TryAllocate(1500, out var newId)); // compacts a page
                WriteValue(section, newId, 1500, 0xEE);

                foreach (var (id, fill) in values)
                    AssertValue(section, id, 1000, fill);
                AssertValue(section, newId, 1500, 0xEE);
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public unsafe void APageWithPositionsBecomesIndirectWhenTheAllocatorUsesIt()
        {
            long sectionPageNumber;
            var values = new Dictionary<long, byte>();
            using (var tx = Env.WriteTransaction())
            {
                sectionPageNumber = ActiveRawDataSmallSection.Create(tx, "test", (byte)TableType.None, sizeInPages: 2).PageNumber;
                PagesWithPositions.Make(tx.LowLevelTransaction, sectionPageNumber);
                for (byte fill = 1; fill <= 7; fill++)
                    values[PagesWithPositions.Write(tx.LowLevelTransaction, sectionPageNumber, 0, Fill(1000, fill))] = fill;
                tx.Commit();
            }

            using (var tx = Env.WriteTransaction())
            {
                var section = new ActiveRawDataSmallSection(tx, sectionPageNumber);
                var moves = new List<(long PreviousId, long NewId, byte Fill)>();
                section.DataMoved += moved =>
                {
                    foreach (var value in moved)
                        moves.Add((value.PreviousId, value.NewId, *value.Data));
                };

                foreach (var id in values.Keys.Where((_, i) => i % 2 == 0).ToList())
                {
                    section.Free(id);
                    values.Remove(id);
                }

                Assert.True(section.TryAllocate(2000, out var newId)); // converts the page
                WriteValue(section, newId, 2000, 0xEE);

                Assert.Equal(values.Count, moves.Count);
                foreach (var (previousId, movedTo, fill) in moves)
                {
                    Assert.Equal(values[previousId], fill);
                    Assert.True(movedTo % Constants.Storage.PageSize < RawDataSmallPageHeader.SizeOf); // a slot
                    AssertValue(section, movedTo, 1000, fill);
                }
                AssertValue(section, newId, 2000, 0xEE);
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public unsafe void AFullPageOfTinyValuesConvertsBecauseASlotTakesThePlaceOfTheEntryHeader()
        {
            long sectionPageNumber;
            var values = new Dictionary<long, byte>();
            using (var tx = Env.WriteTransaction())
            {
                sectionPageNumber = ActiveRawDataSmallSection.Create(tx, "test", (byte)TableType.None, sizeInPages: 2).PageNumber;
                PagesWithPositions.Make(tx.LowLevelTransaction, sectionPageNumber);
                byte fill = 0;
                while (new RawDataSection(tx.LowLevelTransaction, sectionPageNumber).AvailableSpace[0] >= 24 + 14)
                {
                    fill++;
                    values[PagesWithPositions.Write(tx.LowLevelTransaction, sectionPageNumber, 0, Fill(20, fill))] = fill;
                }
                tx.Commit();
            }

            using (var tx = Env.WriteTransaction())
            {
                var section = new ActiveRawDataSmallSection(tx, sectionPageNumber);
                var moves = new Dictionary<long, long>();
                section.DataMoved += moved =>
                {
                    foreach (var value in moved)
                        moves[value.PreviousId] = value.NewId;
                };

                Assert.True(section.TryAllocate(10, out var id));
                Assert.Equal(sectionPageNumber + 1, id / Constants.Storage.PageSize); // in the converted page

                Assert.Equal(values.Count, moves.Count);
                foreach (var (previousId, fill) in values)
                    AssertValue(section, moves[previousId], 20, fill);
            }
        }

        private (TableSchema Schema, TableSchema.IndexDef TypeIndex) CreateSchema()
        {
            Slice.From(Allocator, "ByType", out var typeIndexName);
            var typeIndex = new TableSchema.IndexDef { StartIndex = 1, Count = 1, Name = typeIndexName };
            var schema = new TableSchema()
                .DefineKey(new TableSchema.IndexDef { StartIndex = 0, Count = 1 })
                .DefineIndex(typeIndex);
            return (schema, typeIndex);
        }

        private unsafe void Write(Table table, int key, string type, int payloadSize)
        {
            var payload = Fill(payloadSize, (byte)key);
            using (Slice.From(Allocator, $"docs/{key:D5}", out var id))
            using (Slice.From(Allocator, type, out var typeSlice))
            using (table.Allocate(out TableValueBuilder builder))
            {
                builder.Add(id);
                builder.Add(typeSlice);
                fixed (byte* p = payload)
                {
                    builder.Add(p, payload.Length);
                    table.Set(builder);
                }
            }
        }

        private void Delete(Table table, int key)
        {
            using (Slice.From(Allocator, $"docs/{key:D5}", out var id))
                Assert.True(table.DeleteByKey(id));
        }

        private long IdOf(Table table, int key)
        {
            using (Slice.From(Allocator, $"docs/{key:D5}", out var id))
            {
                Assert.True(table.ReadByKey(id, out var reader));
                return reader.Id;
            }
        }

        private unsafe int ReadSize(Table table, int key)
        {
            using (Slice.From(Allocator, $"docs/{key:D5}", out var id))
            {
                Assert.True(table.ReadByKey(id, out var reader));
                var payload = reader.Read(2, out int size);
                for (int i = 0; i < size; i++)
                    Assert.Equal((byte)key, payload[i]);
                return size;
            }
        }

        private void AssertDocuments(Table table, TableSchema.IndexDef typeIndex, Dictionary<int, int> sizes)
        {
            foreach (var (key, size) in sizes)
                Assert.Equal(size, ReadSize(table, key));

            Assert.Equal(sizes.Count, table.NumberOfEntries);

            // the secondary index holds the ids under one value, and every id reads back a live document
            using (Slice.From(Allocator, "type", out var type))
            {
                var fromIndex = table.SeekForwardFrom(typeIndex, type, 0)
                    .Select(r => r.Result.Id)
                    .ToList();
                Assert.Equal(sizes.Count, fromIndex.Count);
                Assert.Equal(sizes.Count, fromIndex.Distinct().Count());
                var expectedIds = sizes.Keys.Select(k => IdOf(table, k)).OrderBy(x => x).ToList();
                Assert.Equal(expectedIds, fromIndex.OrderBy(x => x).ToList());
            }
        }

        private static byte[] Fill(int size, byte value)
        {
            var bytes = new byte[size];
            Array.Fill(bytes, value);
            return bytes;
        }

        private static unsafe void WriteValue(RawDataSection section, long id, int size, byte fill)
        {
            fixed (byte* p = Fill(size, fill))
                Assert.True(section.TryWrite(id, p, size, compressed: false));
        }

        private static unsafe void AssertValue(RawDataSection section, long id, int expectedSize, byte fill)
        {
            var ptr = section.DirectRead(id, out int size, out _);
            Assert.Equal(expectedSize, size);
            for (int i = 0; i < size; i++)
                Assert.Equal(fill, ptr[i]);
        }
    }
}
