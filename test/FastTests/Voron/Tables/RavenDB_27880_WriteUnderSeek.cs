using System;
using Sparrow.Binary;
using Sparrow.Server;
using Tests.Infrastructure;
using Voron;
using Voron.Data.Tables;
using Voron.Impl;
using Xunit;

namespace FastTests.Voron.Tables
{
    public class RavenDB_27880_WriteUnderSeek : TableStorageTest
    {
        private static readonly Slice ByValue;

        static RavenDB_27880_WriteUnderSeek()
        {
            using (StorageEnvironment.GetStaticContext(out var ctx))
            {
                Slice.From(ctx, "ByValue", ByteStringType.Immutable, out ByValue);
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
