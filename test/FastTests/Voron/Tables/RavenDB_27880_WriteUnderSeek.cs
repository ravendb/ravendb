using System;
using System.Collections.Generic;
using Sparrow.Binary;
using Sparrow.Server;
using Tests.Infrastructure;
using Voron;
using Voron.Data.RawData;
using Voron.Data.Tables;
using Voron.Global;
using Voron.Impl;
using Xunit;

namespace FastTests.Voron.Tables
{
    public class RavenDB_27880_WriteUnderSeek : TableStorageTest
    {
        private static readonly Slice ByValue;
        private static readonly Slice ByEtag;

        static RavenDB_27880_WriteUnderSeek()
        {
            using (StorageEnvironment.GetStaticContext(out var ctx))
            {
                Slice.From(ctx, "ByValue", ByteStringType.Immutable, out ByValue);
                Slice.From(ctx, "ByEtag", ByteStringType.Immutable, out ByEtag);
            }
        }

        public RavenDB_27880_WriteUnderSeek(ITestOutputHelper output) : base(output)
        {
        }

        [RavenTheory(RavenTestCategory.Voron)]
        [InlineData(1, false)]
        [InlineData(2, false)]
        [InlineData(1, true)]
        [InlineData(2, true)]
        public void DeletingTheCurrentRowUnderAnIndexSeekThrows(int idsPerValue, bool backward)
        {
            const int rows = 20;
            using Transaction tx = Env.WriteTransaction();
            (Table table, TableSchema.IndexDef byValue) = CreateTable(tx, rows, idsPerValue);

            Exception e = Record.Exception(() =>
            {
                Table.IndexSeek seek = backward
                    ? table.SeekBackwardFrom(byValue, prefix: null, Slices.AfterAllKeys, skip: 0)
                    : table.SeekForwardFrom(byValue, Slices.BeforeAllKeys, skip: 0);

                foreach (Table.SeekResult result in seek)
                    table.Delete(result.Result.Reader.Id);
            });

            Output.WriteLine($"ids per value: {idsPerValue}, backward: {backward}, rows left: {table.NumberOfEntries}, exception: {e?.GetType().Name}: {e?.Message}");
            Assert.IsType<InvalidOperationException>(e);
        }

        [RavenTheory(RavenTestCategory.Voron)]
        [InlineData(1)]
        [InlineData(2)]
        public void InsertingAnotherValueUnderAnIndexSeekThrows(int idsPerValue)
        {
            const int rows = 20;
            using Transaction tx = Env.WriteTransaction();
            (Table table, TableSchema.IndexDef byValue) = CreateTable(tx, rows, idsPerValue);

            int seen = 0;
            Exception e = Record.Exception(() =>
            {
                foreach (Table.SeekResult _ in table.SeekForwardFrom(byValue, Slices.BeforeAllKeys, skip: 0))
                {
                    // the inserted values are ahead of the seek, without a check it would not stop
                    if (++seen > rows)
                        break;

                    Insert(table, rows + seen, rows + seen);
                }
            });

            Output.WriteLine($"ids per value: {idsPerValue}, rows seen: {seen}, exception: {e?.GetType().Name}: {e?.Message}");

            Assert.IsType<InvalidOperationException>(e);
        }

        // The ids of a value come from the fixed size tree instance of the table that seeks. A write through another table that shares the
        // global index changes the ids through its own instance, on a copy of the page that the seek reads. Without a check of the index tree,
        // the seek reads the id of the deleted row from the old page, and that fails the environment.
        [RavenFact(RavenTestCategory.Voron)]
        public void WritingThroughAnotherTableUnderASeekOfAGlobalIndexThrowsBeforeTheNextId()
        {
            TableSchema.IndexDef byValue = new TableSchema.IndexDef { StartIndex = 1, Count = 1, Name = ByValue, IsGlobal = true };
            TableSchema schema = new TableSchema().DefineKey(new TableSchema.IndexDef { StartIndex = 0, Count = 1 });
            schema.DefineIndex(byValue);

            using (Transaction tx = Env.WriteTransaction())
            {
                schema.Create(tx, "first", 16);
                schema.Create(tx, "second", 16);
                Insert(tx.OpenTable(schema, "first"), 0, 0);
                Insert(tx.OpenTable(schema, "second"), 1, 0);
                tx.Commit();
            }

            using (Transaction tx = Env.WriteTransaction())
            {
                Table first = tx.OpenTable(schema, "first");
                Table second = tx.OpenTable(schema, "second");

                using IEnumerator<Table.SeekResult> seek = ((IEnumerable<Table.SeekResult>)first.SeekForwardFrom(byValue, Slices.BeforeAllKeys, skip: 0)).GetEnumerator();
                Assert.True(seek.MoveNext());
                Assert.Equal(0, Bits.SwapBytes(seek.Current.Result.Reader.ReadLong(0)));

                DeleteByKey(tx, second, 1);

                Assert.Throws<InvalidOperationException>(() => seek.MoveNext());
            }
        }

        // An allocation from a candidate section whose free space is overstated defrags a page and then fails. The defrag moves rows, and their
        // entries in the local fixed size index are written to the table tree, which also holds the candidate sections.
        [RavenFact(RavenTestCategory.Voron)]
        public unsafe void AnAllocationThatDefragsACandidateSectionAndFailsGoesOnToTheNextCandidate()
        {
            using Transaction tx = Env.WriteTransaction();
            TableSchema.FixedSizeKeyIndexDef byEtag = new TableSchema.FixedSizeKeyIndexDef { StartIndex = 1, IsGlobal = false, Name = ByEtag };
            TableSchema schema = new TableSchema()
                .DefineKey(new TableSchema.IndexDef { StartIndex = 0, Count = 1 })
                .DefineFixedSizeIndex(byEtag);
            schema.Create(tx, "rows", 16);
            Table table = tx.OpenTable(schema, "rows");

            const int largeSize = 1950;
            long nextKey = 0;
            long Put(int size)
            {
                long key = nextKey++;
                using (table.Allocate(out TableValueBuilder builder))
                {
                    builder.Add(Bits.SwapBytes(key));
                    builder.Add(Bits.SwapBytes(key));
                    byte* payload = stackalloc byte[size];
                    builder.Add(payload, size);
                    return table.Insert(builder);
                }
            }

            // the first row of the section is small, so a defrag of its page after it is deleted moves the rows that follow it
            long firstSection = table.ActiveDataSmallSection.PageNumber;
            long firstRow = Put(10);
            while (table.ActiveDataSmallSection.PageNumber == firstSection)
                Put(largeSize);

            table.Delete(firstRow);
            ActiveRawDataSmallSection section = new ActiveRawDataSmallSection(tx, firstSection);
            Assert.True(section.AvailableSpace[0] < largeSize, "the page has room for a large row after a defrag");
            section.AvailableSpace[0] = Constants.Storage.PageSize / 2;
            table.ActiveCandidateSection.Add(firstSection);

            long secondSection = table.ActiveDataSmallSection.PageNumber;
            while (table.ActiveDataSmallSection.PageNumber == secondSection)
                Put(largeSize);

            Assert.NotEqual(firstSection, table.ActiveDataSmallSection.PageNumber);
            for (long key = 1; key < nextKey; key++)
            {
                Assert.True(table.Read(tx.Allocator, byEtag, key, out TableValueReader reader));
                Assert.Equal(key, Bits.SwapBytes(reader.ReadLong(0)));
            }
        }

        private static (Table Table, TableSchema.IndexDef ByValue) CreateTable(Transaction tx, int rows, int idsPerValue)
        {
            TableSchema.IndexDef byValue = new TableSchema.IndexDef { StartIndex = 1, Count = 1, Name = ByValue };
            TableSchema schema = new TableSchema().DefineKey(new TableSchema.IndexDef { StartIndex = 0, Count = 1 });
            schema.DefineIndex(byValue);
            schema.Create(tx, "rows", 16);
            Table table = tx.OpenTable(schema, "rows");

            for (long id = 0; id < rows; id++)
                Insert(table, id, id / idsPerValue);

            return (table, byValue);
        }

        private static unsafe void DeleteByKey(Transaction tx, Table table, long id)
        {
            long key = Bits.SwapBytes(id);
            using (Slice.External(tx.Allocator, (byte*)&key, sizeof(long), out Slice slice))
                table.DeleteByKey(slice);
        }

        private static void Insert(Table table, long id, long value)
        {
            using (table.Allocate(out TableValueBuilder builder))
            {
                builder.Add(Bits.SwapBytes(id));
                builder.Add(Bits.SwapBytes(value));
                table.Insert(builder);
            }
        }
    }
}
