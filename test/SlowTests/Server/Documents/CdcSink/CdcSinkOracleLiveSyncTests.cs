using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using FastTests;
using Oracle.ManagedDataAccess.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Server.Documents.CdcSink;
using Raven.Server.Documents.CdcSink.Schema;
using Raven.Server.Documents.TasksErrors;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.CdcSink
{
    /// <summary>
    /// Live sync from Oracle through LogMiner. A test with the same name as one in <see cref="CdcSinkPostgresIntegrationTests"/>
    /// covers the same scenario. Each test creates its schema before its store, so the store and its CDC Sink task are
    /// disposed first and the schema is dropped after them.
    /// </summary>
    [Collection(nameof(CdcSinkOracleTests))]
    public class CdcSinkOracleLiveSyncTests : CdcSinkOracleTestBase
    {
        public CdcSinkOracleLiveSyncTests(ITestOutputHelper output) : base(output)
        {
        }

        /// <summary>
        /// A row inserted after the initial load arrives through LogMiner.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task CdcStreaming_Insert()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE people (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50), city VARCHAR2(50))", "people",
                "INSERT INTO people VALUES (1, 'Ada', 'London')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-insert", sqlCs.Name, schemaName, "PEOPLE", "People", new List<string> { "ID" }, "ID", "NAME", "CITY");
            AddCdcSink(store, config);
            await WaitForSinkDocumentAsync<PersonDoc>(store, config.Name, "People/1");
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, "INSERT INTO people VALUES (2, 'Grace', 'Arlington')");
            var grace = await WaitForSinkDocumentAsync<PersonDoc>(store, config.Name, "People/2");
            Assert.Equal("Grace", grace.NAME);
            Assert.Equal("Arlington", grace.CITY);
        }

        /// <summary>
        /// Two updates after the initial load. The first changes one column and the document keeps the others, which relies on
        /// supplemental logging of all columns. The second sets a column to NULL, and the document holds null for it.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task CdcStreaming_Update()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE people (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50), city VARCHAR2(50))", "people",
                "INSERT INTO people VALUES (1, 'Ada', 'London')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-update", sqlCs.Name, schemaName, "PEOPLE", "People", new List<string> { "ID" }, "ID", "NAME", "CITY");
            AddCdcSink(store, config);
            await WaitForSinkDocumentAsync<PersonDoc>(store, config.Name, "People/1");
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, "UPDATE people SET city = 'Haifa' WHERE id = 1");
            await AssertWaitForValueAsync(async () =>
            {
                using var session = store.OpenAsyncSession();
                var ada = await session.LoadAsync<PersonDoc>("People/1");
                return $"{ada?.NAME}|{ada?.CITY}";
            }, "Ada|Haifa", timeout: 60_000);

            ExecuteOracle(ownerConnectionString, "UPDATE people SET name = NULL WHERE id = 1");
            await AssertWaitForValueAsync(async () =>
            {
                using var session = store.OpenAsyncSession();
                var ada = await session.LoadAsync<PersonDoc>("People/1");
                return $"{ada?.NAME ?? "(null)"}|{ada?.CITY}";
            }, "(null)|Haifa", timeout: 60_000);
        }

        /// <summary>
        /// A row deleted after the initial load removes its document and leaves the other documents of the table alone.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task CdcStreaming_Delete()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE people (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50), city VARCHAR2(50))", "people",
                "INSERT INTO people VALUES (1, 'Ada', 'London')",
                "INSERT INTO people VALUES (2, 'Grace', 'Arlington')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-delete", sqlCs.Name, schemaName, "PEOPLE", "People", new List<string> { "ID" }, "ID", "NAME", "CITY");
            AddCdcSink(store, config);
            await WaitForSinkDocumentAsync<PersonDoc>(store, config.Name, "People/1");
            await WaitForSinkDocumentAsync<PersonDoc>(store, config.Name, "People/2");
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, "DELETE FROM people WHERE id = 2");
            Assert.True(await WaitForDocumentDeletionAsync(store, "People/2", timeoutMs: 60_000));

            using (var session = store.OpenAsyncSession())
                Assert.NotNull(await session.LoadAsync<PersonDoc>("People/1"));
        }

        /// <summary>
        /// Row 1 comes from the initial load and row 2, with the same values, from LogMiner. Each column must give the same
        /// value and type on both paths, because the live path parses MINE_VALUE's text instead of reading the driver's value.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_EachTypeGivesTheSameValueAsTheFirstCopy()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, @"
                CREATE TABLE types (
                    id       NUMBER(10) PRIMARY KEY,
                    n10      NUMBER(10),
                    n12_2    NUMBER(12,2),
                    nplain   NUMBER,
                    nthird   NUMBER,
                    nneg     NUMBER(5,-2),
                    nint     INTEGER,
                    f        FLOAT,
                    f10      FLOAT(10),
                    bf       BINARY_FLOAT,
                    bd       BINARY_DOUBLE,
                    d        DATE,
                    ts       TIMESTAMP(9),
                    tstz     TIMESTAMP(9) WITH TIME ZONE,
                    tstzr    TIMESTAMP(6) WITH TIME ZONE,
                    tsltz    TIMESTAMP(9) WITH LOCAL TIME ZONE,
                    c        CHAR(5),
                    nc       NCHAR(3),
                    v        VARCHAR2(40),
                    nv       NVARCHAR2(20),
                    r        RAW(4),
                    ids      INTERVAL DAY(2) TO SECOND(9),
                    idsneg   INTERVAL DAY(2) TO SECOND(9),
                    iym      INTERVAL YEAR(2) TO MONTH,
                    iymneg   INTERVAL YEAR(2) TO MONTH,
                    nothing  VARCHAR2(10)
                )", "types", TypesRow(1));

            var columns = new[]
            {
                "ID", "N10", "N12_2", "NPLAIN", "NTHIRD", "NNEG", "NINT", "F", "F10", "BF", "BD", "D", "TS", "TSTZ", "TSTZR", "TSLTZ",
                "C", "NC", "V", "NV", "R", "IDS", "IDSNEG", "IYM", "IYMNEG", "NOTHING"
            };

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-live-types", sqlCs.Name, schemaName, "TYPES", "Types", new List<string> { "ID" }, columns);
            AddCdcSink(store, config);
            await WaitForSinkDocumentAsync<object>(store, config.Name, "Types/1");
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, TypesRow(2));
            await WaitForSinkDocumentAsync<object>(store, config.Name, "Types/2");

            using var commands = store.Commands();
            var firstCopy = (await commands.GetAsync("Types/1")).BlittableJson;
            var live = (await commands.GetAsync("Types/2")).BlittableJson;

            var differences = new List<string>();
            foreach (var column in columns)
            {
                if (column == "ID")
                    continue;

                firstCopy.TryGet(column, out object fromCopy);
                live.TryGet(column, out object fromLog);
                var copyText = fromCopy == null ? "null" : $"{fromCopy.GetType().Name} {fromCopy}";
                var logText = fromLog == null ? "null" : $"{fromLog.GetType().Name} {fromLog}";
                if (copyText != logText)
                    differences.Add($"{column}: first copy [{copyText}], live [{logText}]");
            }

            Assert.True(differences.Count == 0, string.Join(Environment.NewLine, differences));
        }

        private static string TypesRow(int id) => $@"
            INSERT INTO types VALUES ({id}, 1234567890, 1234.56, 7.25, 2/3, 12345, 12345678901234567890, 1/3, 1/3,
                TO_BINARY_FLOAT(1/3), TO_BINARY_DOUBLE(1/3),
                TO_DATE('2026-12-14 10:11:12', 'YYYY-MM-DD HH24:MI:SS'),
                TO_TIMESTAMP('2026-12-14 10:11:12.123456789', 'YYYY-MM-DD HH24:MI:SS.FF9'),
                TO_TIMESTAMP_TZ('2026-12-14 10:11:12.123456789 +02:00', 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM'),
                TO_TIMESTAMP_TZ('2026-07-14 10:11:12.123456 Europe/Paris', 'YYYY-MM-DD HH24:MI:SS.FF6 TZR'),
                TO_TIMESTAMP_TZ('2026-12-14 10:11:12.123456789 +00:00', 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM'),
                'ab', UNISTR('\05D0'), 'it''s ' || UNISTR('\00E9'), UNISTR('\05E9\05DC\05D5\05DD'), HEXTORAW('CAFEBABE'),
                INTERVAL '1 02:03:04.123456789' DAY TO SECOND(9), INTERVAL '-1 02:03:04.123456789' DAY TO SECOND(9),
                INTERVAL '1-2' YEAR TO MONTH, INTERVAL '-1-2' YEAR TO MONTH, NULL)";

        /// <summary>
        /// A transaction left open holds the checkpoint SCN back, so every poll mines the transactions committed after it again.
        /// Those must be applied once, and the open one must arrive when it commits.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_LongOpenTransaction_OthersAreAppliedOnce()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))", "items");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-open-tx", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            using var openConnection = new OracleConnection(ownerConnectionString);
            openConnection.Open();
            using var openTransaction = openConnection.BeginTransaction();
            using (var cmd = openConnection.CreateCommand())
            {
                cmd.Transaction = openTransaction;
                cmd.CommandText = "INSERT INTO items VALUES (10, 'open')";
                cmd.ExecuteNonQuery();
            }

            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (20, 'saved')");
            var row20At = DateTime.UtcNow;
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/20");

            // the batch is counted before its documents become visible
            var process = await GetProcessAsync(store, config.Name);
            var countAfterRow20 = process.Statistics.ConsumeSuccesses;

            // A poll that begins after StartingPointLag mines row 20's transaction again only because the open transaction holds
            // the checkpoint SCN back. One more poll after it lets a change that poll applied be counted.
            var testing = ((OracleCdcSinkProcess)process).ForTestingPurposesOnly();
            var lagPassedAt = row20At + OracleCdcSinkProcess.StartingPointLag;
            await AssertWaitForTrueAsync(() => Task.FromResult(testing.LastCompletedPollStartedAt > lagPassedAt), timeout: 60_000);
            var firstPollAfterLag = testing.LastCompletedPollStartedAt;
            await AssertWaitForTrueAsync(() => Task.FromResult(testing.LastCompletedPollStartedAt > firstPollAfterLag), timeout: 60_000);
            Assert.Equal(countAfterRow20, process.Statistics.ConsumeSuccesses);

            using (var session = store.OpenAsyncSession())
                Assert.Null(await session.LoadAsync<ItemDoc>("Items/10"));

            openTransaction.Commit();
            var opened = await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/10");
            Assert.Equal("open", opened.NAME);
        }

        /// <summary>
        /// LogMiner reports a direct-path insert as OPERATION 'DIRECT INSERT' with the insert's OPERATION_CODE, so it must
        /// arrive like any other insert.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_DirectPathInsert()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))", "items");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-direct-path", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, "INSERT /*+ APPEND */ INTO items SELECT 30, 'direct-path' FROM dual");
            var doc = await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/30");
            Assert.Equal("direct-path", doc.NAME);
        }

        /// <summary>
        /// Quoted mixed-case table and column names. MINE_VALUE returns an empty value, with no error, for such a column
        /// unless its path is quoted.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_MixedCaseNames()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE \"Mixed\" (\"Id\" NUMBER(10) PRIMARY KEY, \"Label\" VARCHAR2(50))", "\"Mixed\"",
                "INSERT INTO \"Mixed\" VALUES (1, 'copied')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-mixed-case", sqlCs.Name, schemaName, "Mixed", "Mixed", new List<string> { "Id" }, "Id", "Label");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);
            await WaitForSinkDocumentAsync<MixedDoc>(store, config.Name, "Mixed/1");

            ExecuteOracle(ownerConnectionString, "INSERT INTO \"Mixed\" VALUES (2, 'streamed')");
            var doc = await WaitForSinkDocumentAsync<MixedDoc>(store, config.Name, "Mixed/2");
            Assert.Equal("streamed", doc.Label);
        }

        /// <summary>
        /// An update of an embedded row's join column moves the row to another parent. The reader needs the old join value
        /// from UNDO_VALUE to remove the row from its old parent.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task EmbeddedArray_Reparent_OnJoinColumnChange()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, customer_name VARCHAR2(200) NOT NULL)", "orders",
                "INSERT INTO orders VALUES (1, 'Alice')",
                "INSERT INTO orders VALUES (2, 'Bob')");
            CreateTable(ownerConnectionString, @"
                CREATE TABLE order_lines (
                    id NUMBER(10) PRIMARY KEY,
                    order_id NUMBER(10) NOT NULL REFERENCES orders(id),
                    product VARCHAR2(200) NOT NULL,
                    quantity NUMBER(10) NOT NULL
                )", "order_lines",
                "INSERT INTO order_lines VALUES (10, 1, 'Apples', 7)");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = new CdcSinkConfiguration
            {
                Name = "oracle-embedded-reparent",
                ConnectionStringName = sqlCs.Name,
                Tables = new List<CdcSinkTableConfig>
                {
                    new CdcSinkTableConfig
                    {
                        CollectionName = "Orders",
                        SourceTableSchema = schemaName,
                        SourceTableName = "ORDERS",
                        PrimaryKeyColumns = new List<string> { "ID" },
                        Columns = new List<CdcColumnMapping>
                        {
                            new CdcColumnMapping { Column = "ID", Name = "DbId" },
                            new CdcColumnMapping { Column = "CUSTOMER_NAME", Name = "CustomerName" }
                        },
                        EmbeddedTables = new List<CdcSinkEmbeddedTableConfig>
                        {
                            new CdcSinkEmbeddedTableConfig
                            {
                                SourceTableSchema = schemaName,
                                SourceTableName = "ORDER_LINES",
                                PropertyName = "Lines",
                                Type = CdcSinkRelationType.Array,
                                JoinColumns = new List<string> { "ORDER_ID" },
                                PrimaryKeyColumns = new List<string> { "ID" },
                                Columns = new List<CdcColumnMapping>
                                {
                                    new CdcColumnMapping { Column = "ID", Name = "LineId" },
                                    new CdcColumnMapping { Column = "PRODUCT", Name = "Product" },
                                    new CdcColumnMapping { Column = "QUANTITY", Name = "Quantity" }
                                }
                            }
                        }
                    }
                }
            };
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            await AssertWaitForValueAsync(async () =>
            {
                using var session = store.OpenAsyncSession();
                var order1 = await session.LoadAsync<OrderDoc>("Orders/1");
                return order1?.Lines?.Count ?? 0;
            }, 1, timeout: 60_000);

            ExecuteOracle(ownerConnectionString, "UPDATE order_lines SET order_id = 2 WHERE id = 10");

            await AssertWaitForValueAsync(async () =>
            {
                using var session = store.OpenAsyncSession();
                var order1 = await session.LoadAsync<OrderDoc>("Orders/1");
                return order1?.Lines?.Count ?? 0;
            }, 0, timeout: 60_000);

            await AssertWaitForValueAsync(async () =>
            {
                using var session = store.OpenAsyncSession();
                var order2 = await session.LoadAsync<OrderDoc>("Orders/2");
                return order2?.Lines?.Count ?? 0;
            }, 1, timeout: 60_000);

            using (var session = store.OpenAsyncSession())
            {
                var order2 = await session.LoadAsync<OrderDoc>("Orders/2");
                Assert.Equal("Apples", order2.Lines[0].Product);
            }
        }

        /// <summary>
        /// An embedded row with a CLOB moves to another parent and is then deleted, both before the reader gets to the move. The
        /// move leaves the CLOB out of the redo and the row is no longer there to fetch, but it must still leave its old parent,
        /// because the delete names the new one.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task EmbeddedArray_WithLob_MovedThenDeleted_LeavesItsOldParent()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, customer_name VARCHAR2(200) NOT NULL)", "orders",
                "INSERT INTO orders VALUES (1, 'Alice')",
                "INSERT INTO orders VALUES (2, 'Bob')");
            CreateTable(ownerConnectionString, "CREATE TABLE order_lines (id NUMBER(10) PRIMARY KEY, order_id NUMBER(10) NOT NULL REFERENCES orders(id), product VARCHAR2(200), note CLOB)",
                "order_lines",
                "INSERT INTO order_lines VALUES (10, 1, 'Apples', 'moved, then deleted')",
                "INSERT INTO order_lines VALUES (11, 1, 'Pears', 'stays')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-embedded-lob-gone", sqlCs.Name, schemaName, "ORDERS", "Orders", new List<string> { "ID" }, "ID", "CUSTOMER_NAME");
            config.Tables[0].EmbeddedTables = new List<CdcSinkEmbeddedTableConfig>
            {
                new CdcSinkEmbeddedTableConfig
                {
                    SourceTableSchema = schemaName,
                    SourceTableName = "ORDER_LINES",
                    PropertyName = "Lines",
                    Type = CdcSinkRelationType.Array,
                    JoinColumns = new List<string> { "ORDER_ID" },
                    PrimaryKeyColumns = new List<string> { "ID" },
                    Columns = new List<CdcColumnMapping>
                    {
                        new CdcColumnMapping { Column = "ID", Name = "LineId" },
                        new CdcColumnMapping { Column = "PRODUCT", Name = "Product" },
                        new CdcColumnMapping { Column = "NOTE", Name = "Note" }
                    }
                }
            };
            var added = AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);
            await AssertWaitForValueAsync(async () => await ProductsOf(store, "Orders/1"), "Apples,Pears", timeout: 60_000);

            await DisableTaskAndWaitAsync(store, added.TaskId, config.Name);
            ExecuteOracle(ownerConnectionString, "UPDATE order_lines SET order_id = 2 WHERE id = 10");
            ExecuteOracle(ownerConnectionString, "DELETE FROM order_lines WHERE id = 10");
            ExecuteOracle(ownerConnectionString, "INSERT INTO orders VALUES (3, 'committed last')");
            store.Maintenance.Send(new ToggleOngoingTaskStateOperation(added.TaskId, OngoingTaskType.CdcSink, disable: false));

            await WaitForSinkDocumentAsync<OrderDoc>(store, config.Name, "Orders/3");
            Assert.Equal("Pears", await ProductsOf(store, "Orders/1"));
            Assert.Equal("", await ProductsOf(store, "Orders/2"));
        }

        private static async Task<string> ProductsOf(IDocumentStore store, string id)
        {
            using var session = store.OpenAsyncSession();
            var order = await session.LoadAsync<OrderDoc>(id);
            var products = new List<string>();
            if (order?.Lines != null)
            {
                foreach (var line in order.Lines)
                    products.Add(line.Product);
            }
            products.Sort(StringComparer.Ordinal);
            return string.Join(",", products);
        }

        /// <summary>
        /// A patch script reads unmapped columns ($row) in live changes too, so the reader has to mine them although no mapping
        /// uses them. An unmapped CLOB is left out because rebuilding it costs a row fetch, so the script sees it only in the
        /// initial load.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_PatchScript_ReadsUnmappedColumns()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, @"
                CREATE TABLE products (
                    id NUMBER(10) PRIMARY KEY,
                    name VARCHAR2(200) NOT NULL,
                    base_price NUMBER(10,2) NOT NULL,
                    tax_rate NUMBER(5,2) NOT NULL,
                    notes CLOB
                )", "products",
                "INSERT INTO products VALUES (1, 'Widget', 100.00, 0.20, 'in the first copy')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-patch-unmapped", sqlCs.Name, schemaName, "PRODUCTS", "Products", new List<string> { "ID" }, "ID", "NAME");
            config.Tables[0].Patch = "this.TotalPrice = $row.BASE_PRICE * (1 + $row.TAX_RATE); this.HasNotes = $row.NOTES != null;";
            AddCdcSink(store, config);

            // Initial load, 100.00 * (1 + 0.20)
            var widget = await WaitForSinkDocumentAsync<ProductDoc>(store, config.Name, "Products/1");
            Assert.Equal(120.00, widget.TotalPrice, 2);
            Assert.True(widget.HasNotes);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            // A live insert, 50.00 * (1 + 0.10). Its unmapped CLOB is not mined, so HasNotes is false.
            ExecuteOracle(ownerConnectionString, "INSERT INTO products VALUES (2, 'Gadget', 50.00, 0.10, 'in a live change')");
            var gadget = await WaitForSinkDocumentAsync<ProductDoc>(store, config.Name, "Products/2");
            Assert.Equal(55.00, gadget.TotalPrice, 2);
            Assert.False(gadget.HasNotes);

            // This update changes a mapped column only, but the script still gets both unmapped prices.
            ExecuteOracle(ownerConnectionString, "UPDATE products SET name = 'Widget v2' WHERE id = 1");
            await AssertWaitForValueAsync(async () =>
            {
                using var session = store.OpenAsyncSession();
                var product = await session.LoadAsync<ProductDoc>("Products/1");
                return product == null ? "(none)" : $"{product.NAME}|{Math.Round(product.TotalPrice, 2) == 120.00}";
            }, "Widget v2|True", timeout: 60_000);
        }

        /// <summary>
        /// A table embedded two levels down (companies, departments, employees). An employee row finds its document by
        /// COMPANY_ID and its department by DEPT_ID, and neither is mapped, so the reader must mine both anyway.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_EmbeddedTwoLevels_JoinColumnsNotMapped()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE companies (id NUMBER(10) PRIMARY KEY, name VARCHAR2(100) NOT NULL)", "companies",
                "INSERT INTO companies VALUES (1, 'Acme')");
            CreateTable(ownerConnectionString, "CREATE TABLE departments (id NUMBER(10) PRIMARY KEY, company_id NUMBER(10) NOT NULL, name VARCHAR2(100) NOT NULL)",
                "departments",
                "INSERT INTO departments VALUES (10, 1, 'Sales')",
                "INSERT INTO departments VALUES (20, 1, 'Dev')");
            CreateTable(ownerConnectionString, @"
                CREATE TABLE employees (
                    id NUMBER(10) PRIMARY KEY,
                    dept_id NUMBER(10) NOT NULL,
                    company_id NUMBER(10) NOT NULL,
                    name VARCHAR2(100) NOT NULL
                )", "employees",
                "INSERT INTO employees VALUES (100, 10, 1, 'Ann')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = new CdcSinkConfiguration
            {
                Name = "oracle-embedded-two-levels",
                ConnectionStringName = sqlCs.Name,
                Tables = new List<CdcSinkTableConfig>
                {
                    new CdcSinkTableConfig
                    {
                        CollectionName = "Companies",
                        SourceTableSchema = schemaName,
                        SourceTableName = "COMPANIES",
                        PrimaryKeyColumns = new List<string> { "ID" },
                        Columns = new List<CdcColumnMapping>
                        {
                            new CdcColumnMapping { Column = "ID", Name = "DbId" },
                            new CdcColumnMapping { Column = "NAME", Name = "Name" }
                        },
                        EmbeddedTables = new List<CdcSinkEmbeddedTableConfig>
                        {
                            new CdcSinkEmbeddedTableConfig
                            {
                                SourceTableSchema = schemaName,
                                SourceTableName = "DEPARTMENTS",
                                PropertyName = "Departments",
                                Type = CdcSinkRelationType.Array,
                                JoinColumns = new List<string> { "COMPANY_ID" },
                                PrimaryKeyColumns = new List<string> { "ID" },
                                Columns = new List<CdcColumnMapping>
                                {
                                    new CdcColumnMapping { Column = "ID", Name = "DeptId" },
                                    new CdcColumnMapping { Column = "NAME", Name = "Name" }
                                },
                                EmbeddedTables = new List<CdcSinkEmbeddedTableConfig>
                                {
                                    new CdcSinkEmbeddedTableConfig
                                    {
                                        SourceTableSchema = schemaName,
                                        SourceTableName = "EMPLOYEES",
                                        PropertyName = "Employees",
                                        Type = CdcSinkRelationType.Array,
                                        JoinColumns = new List<string> { "DEPT_ID" },
                                        PrimaryKeyColumns = new List<string> { "ID" },
                                        Columns = new List<CdcColumnMapping>
                                        {
                                            new CdcColumnMapping { Column = "ID", Name = "EmpId" },
                                            new CdcColumnMapping { Column = "NAME", Name = "Name" }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            };
            AddCdcSink(store, config);

            async Task<string> EmployeesByDepartment()
            {
                using var session = store.OpenAsyncSession();
                var company = await session.LoadAsync<CompanyDoc>("Companies/1");
                if (company?.Departments == null)
                    return "(none)";

                var parts = new List<string>();
                foreach (var department in company.Departments)
                {
                    var names = new List<string>();
                    foreach (var employee in department.Employees ?? new List<EmployeeDoc>())
                        names.Add(employee.Name);
                    names.Sort(StringComparer.Ordinal);
                    parts.Add($"{department.Name}:{string.Join(",", names)}");
                }

                parts.Sort(StringComparer.Ordinal);
                return string.Join(" ", parts);
            }

            // Initial load
            await AssertWaitForValueAsync(EmployeesByDepartment, "Dev: Sales:Ann", timeout: 60_000);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            // A live insert lands in the department its DEPT_ID names.
            ExecuteOracle(ownerConnectionString, "INSERT INTO employees VALUES (101, 20, 1, 'Bob')");
            await AssertWaitForValueAsync(EmployeesByDepartment, "Dev:Bob Sales:Ann", timeout: 60_000);

            // An update that leaves DEPT_ID alone keeps it there.
            ExecuteOracle(ownerConnectionString, "UPDATE employees SET name = 'Bobby' WHERE id = 101");
            await AssertWaitForValueAsync(EmployeesByDepartment, "Dev:Bobby Sales:Ann", timeout: 60_000);
        }

        /// <summary>
        /// Changes committed while the task is disabled arrive when it is enabled again, mined from the stored checkpoint SCN.
        /// The delete of row 4 shows it, because a repeated initial load would bring rows 1 and 3 too but never deletes a
        /// document.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_ResumesFromTheSavedStartingPoint()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))", "items",
                "INSERT INTO items VALUES (1, 'copied')",
                "INSERT INTO items VALUES (4, 'deleted while stopped')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-resume", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            var added = AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/1");
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/4");

            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (2, 'before the stop')");
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/2");

            // A disabled task is reloaded as a process that is never started.
            await DisableTaskAndWaitAsync(store, added.TaskId, config.Name);

            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (3, 'while stopped')");
            ExecuteOracle(ownerConnectionString, "UPDATE items SET name = 'changed while stopped' WHERE id = 1");
            ExecuteOracle(ownerConnectionString, "DELETE FROM items WHERE id = 4");

            store.Maintenance.Send(new ToggleOngoingTaskStateOperation(added.TaskId, OngoingTaskType.CdcSink, disable: false));

            var row3 = await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/3");
            Assert.Equal("while stopped", row3.NAME);
            await AssertWaitForValueAsync(async () =>
            {
                using var session = store.OpenAsyncSession();
                return (await session.LoadAsync<ItemDoc>("Items/1"))?.NAME;
            }, "changed while stopped", timeout: 60_000);
            Assert.True(await WaitForDocumentDeletionAsync(store, "Items/4", timeoutMs: 60_000));
        }

        /// <summary>
        /// CLOB, NCLOB and BLOB values from LogMiner must match the initial load. Large values come as LOB_WRITE pieces placed
        /// by offset and small ones in an update's SQL_REDO, so we cover both, plus a multi-row INSERT ... SELECT.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_Lobs_SameValuesAsTheFirstCopy()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE lobs (id NUMBER(10) PRIMARY KEY, title VARCHAR2(50), body CLOB, nbody NCLOB, pic BLOB)", "lobs",
                LargeLobRow(1));

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-lobs", sqlCs.Name, schemaName, "LOBS", "Lobs", new List<string> { "ID" }, "ID", "TITLE", "BODY", "NBODY", "PIC");
            AddCdcSink(store, config);
            await WaitForSinkDocumentAsync<LobDoc>(store, config.Name, "Lobs/1");
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, LargeLobRow(2));
            ExecuteOracle(ownerConnectionString, @"INSERT INTO lobs VALUES (3, 'small', 'short body', UNISTR('\05E7\05E6\05E8'), HEXTORAW('CAFE'))");
            ExecuteOracle(ownerConnectionString, "INSERT INTO lobs (id, title, body) SELECT 10 + LEVEL, 'bulk', 'bulk ' || LEVEL FROM dual CONNECT BY LEVEL <= 3");

            await WaitForSinkDocumentAsync<LobDoc>(store, config.Name, "Lobs/2");
            using (var commands = store.Commands())
            {
                var firstCopy = (await commands.GetAsync("Lobs/1")).BlittableJson;
                var live = (await commands.GetAsync("Lobs/2")).BlittableJson;
                foreach (var column in new[] { "TITLE", "BODY", "NBODY", "PIC" })
                {
                    firstCopy.TryGet(column, out object fromCopy);
                    live.TryGet(column, out object fromLog);
                    Assert.Equal($"{fromCopy?.GetType().Name} {fromCopy}", $"{fromLog?.GetType().Name} {fromLog}");
                }
            }

            var small = await WaitForSinkDocumentAsync<LobDoc>(store, config.Name, "Lobs/3");
            Assert.Equal("short body", small.BODY);
            Assert.Equal("קצר", small.NBODY);
            Assert.Equal(Convert.ToBase64String(new byte[] { 0xCA, 0xFE }), small.PIC);

            Assert.Equal("bulk 3", (await WaitForSinkDocumentAsync<LobDoc>(store, config.Name, "Lobs/13")).BODY);
        }

        private static string LargeLobRow(int id) => $@"
            DECLARE b CLOB; n NCLOB; p BLOB;
            BEGIN
                b := RPAD('a', 10000, 'abcdefghij');
                n := RPAD(UNISTR('\05D0'), 3000, UNISTR('\05D1'));
                p := UTL_RAW.COPIES(HEXTORAW('0102030405'), 1000);
                INSERT INTO lobs VALUES ({id}, 'large', b, n, p);
                COMMIT;
            END;";

        /// <summary>
        /// One CLOB put through each kind of change. An update of another column, a large CLOB set alone, an append, an
        /// overwrite and a trim leave the value incomplete in the redo, so the reader fetches the row. A large CLOB set
        /// together with the title, NULL and a delete come whole.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_Lobs_ChangesTheLogLeavesIncomplete()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE notes (id NUMBER(10) PRIMARY KEY, title VARCHAR2(50), body CLOB)", "notes");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-lob-changes", sqlCs.Name, schemaName, "NOTES", "Notes", new List<string> { "ID" }, "ID", "TITLE", "BODY");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            async Task Expect(string sql, string expected)
            {
                ExecuteOracle(ownerConnectionString, sql);
                await AssertWaitForValueAsync(async () =>
                {
                    using var session = store.OpenAsyncSession();
                    var note = await session.LoadAsync<LobDoc>("Notes/1");
                    return note == null ? "(none)" : $"{note.TITLE}|{Describe(note.BODY)}";
                }, expected, timeout: 60_000);
            }

            await Expect("INSERT INTO notes VALUES (1, 't1', 'start')", "t1|5 s..t");
            await Expect("UPDATE notes SET title = 't2' WHERE id = 1", "t2|5 s..t");
            await Expect("DECLARE b CLOB; BEGIN b := RPAD('L', 8000, 'L'); UPDATE notes SET body = b WHERE id = 1; COMMIT; END;", "t2|8000 L..L");
            await Expect("DECLARE loc CLOB; BEGIN SELECT body INTO loc FROM notes WHERE id = 1 FOR UPDATE; DBMS_LOB.WRITEAPPEND(loc, 500, RPAD('+', 500, '+')); COMMIT; END;",
                "t2|8500 L..+");
            await Expect("DECLARE loc CLOB; BEGIN SELECT body INTO loc FROM notes WHERE id = 1 FOR UPDATE; DBMS_LOB.WRITE(loc, 100, 1, RPAD('W', 100, 'W')); COMMIT; END;",
                "t2|8500 W..+");
            await Expect("DECLARE loc CLOB; BEGIN SELECT body INTO loc FROM notes WHERE id = 1 FOR UPDATE; DBMS_LOB.TRIM(loc, 100); COMMIT; END;",
                "t2|100 W..W");
            await Expect("DECLARE loc CLOB; BEGIN SELECT body INTO loc FROM notes WHERE id = 1 FOR UPDATE; DBMS_LOB.TRIM(loc, 50); DBMS_LOB.WRITEAPPEND(loc, 5, 'XXXXX'); COMMIT; END;",
                "t2|55 W..X");
            await Expect("DECLARE b CLOB; BEGIN b := RPAD('T', 6000, 'T'); UPDATE notes SET title = 't3', body = b WHERE id = 1; COMMIT; END;", "t3|6000 T..T");
            await Expect("UPDATE notes SET body = NULL WHERE id = 1", "t3|null");
            await Expect("DELETE FROM notes WHERE id = 1", "(none)");
        }

        /// <summary>
        /// SEL_LOB_LOCATOR names the row by the key's text, and a non-ASCII NVARCHAR2 key is written there as
        /// UNISTR('\05D0\05D1'). The reader must decode it, or the pieces of a large CLOB and a later append find no row.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_Lobs_RowWithANonAsciiNationalKey()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE docs (id NVARCHAR2(20) PRIMARY KEY, title VARCHAR2(50), body CLOB)", "docs");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-lob-national-key", sqlCs.Name, schemaName, "DOCS", "Docs", new List<string> { "ID" }, "ID", "TITLE", "BODY");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            // Two Hebrew letters, and a key with a quote, a space and a Hebrew letter
            var keys = new[]
            {
                (Sql: @"UNISTR('\05D0\05D1')", DocumentId: "Docs/אב"),
                (Sql: @"UNISTR('O''Neil \05D0')", DocumentId: "Docs/O'Neil א")
            };

            foreach (var (keySql, documentId) in keys)
            {
                // At 8,000 characters the value is stored out of line, so the redo gives it in pieces that each
                // name the row by its key.
                ExecuteOracle(ownerConnectionString, $"DECLARE b CLOB; BEGIN b := RPAD('L', 8000, 'L'); INSERT INTO docs VALUES ({keySql}, 't', b); COMMIT; END;");
                await AssertWaitForValueAsync(() => BodyOf(documentId), "8000 L..L", timeout: 60_000);

                ExecuteOracle(ownerConnectionString,
                    $"DECLARE loc CLOB; BEGIN SELECT body INTO loc FROM docs WHERE id = {keySql} FOR UPDATE; DBMS_LOB.WRITEAPPEND(loc, 3, 'xyz'); COMMIT; END;");
                await AssertWaitForValueAsync(() => BodyOf(documentId), "8003 L..z", timeout: 60_000);
            }

            async Task<string> BodyOf(string documentId)
            {
                using var session = store.OpenAsyncSession();
                var doc = await session.LoadAsync<LobDoc>(documentId);
                return string.IsNullOrEmpty(doc?.BODY) ? "(empty)" : $"{doc.BODY.Length} {doc.BODY[0]}..{doc.BODY[^1]}";
            }
        }

        /// <summary>
        /// A CLOB is appended to and its row deleted while the task is disabled, so the append is mined when the row is gone. The
        /// CLOB is too long to be kept in its row, so the log holds only what was appended. The reader skips the change without an
        /// error, because the delete that follows in the redo removes the document anyway. When the mapping ignores deletes the
        /// document stays without that change, so the task must say so.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks, Requires = RavenServiceRequirement.OracleSqlCdc)]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Streaming_LobChangeOfARowDeletedLater_IsSkipped(bool ignoreDeletes)
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE notes (id NUMBER(10) PRIMARY KEY, title VARCHAR2(50), body CLOB)", "notes",
                "INSERT INTO notes VALUES (1, 'kept', 'one')", "INSERT INTO notes VALUES (2, 'gone', TO_CLOB(RPAD('x', 4000, 'x')) || RPAD('x', 4000, 'x'))");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-lob-gone", sqlCs.Name, schemaName, "NOTES", "Notes", new List<string> { "ID" }, "ID", "TITLE", "BODY");
            if (ignoreDeletes)
                config.Tables[0].OnDelete = new CdcSinkOnDeleteConfig { IgnoreDeletes = true };
            var added = AddCdcSink(store, config);
            await WaitForSinkDocumentAsync<LobDoc>(store, config.Name, "Notes/2");
            await WaitForCdcInitialLoadAsync(store, config.Name);

            await DisableTaskAndWaitAsync(store, added.TaskId, config.Name);

            ExecuteOracle(ownerConnectionString, "DECLARE loc CLOB; BEGIN SELECT body INTO loc FROM notes WHERE id = 2 FOR UPDATE; DBMS_LOB.WRITEAPPEND(loc, 3, ' +2'); COMMIT; END;");
            ExecuteOracle(ownerConnectionString, "DELETE FROM notes WHERE id = 2");
            ExecuteOracle(ownerConnectionString, "UPDATE notes SET title = 'kept, updated' WHERE id = 1");

            store.Maintenance.Send(new ToggleOngoingTaskStateOperation(added.TaskId, OngoingTaskType.CdcSink, disable: false));

            await AssertWaitForValueAsync(async () =>
            {
                using var session = store.OpenAsyncSession();
                return (await session.LoadAsync<LobDoc>("Notes/1"))?.TITLE;
            }, "kept, updated", timeout: 60_000);
            Assert.Null((await GetProcessAsync(store, config.Name)).LastProcessException);

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            if (ignoreDeletes)
            {
                // changes are applied in order, so with the update of row 1 here the delete of row 2 was ignored before it
                using (var session = store.OpenAsyncSession())
                    Assert.Equal(new string('x', 8000), (await session.LoadAsync<LobDoc>("Notes/2")).BODY);
                var error = Assert.Single(db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name));
                Assert.Contains($"A change to the row with the key '2' of table {schemaName}.NOTES was skipped. ", error.Error);
                return;
            }

            Assert.True(await WaitForDocumentDeletionAsync(store, "Notes/2", timeoutMs: 60_000));
            Assert.Empty(db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name));
        }

        /// <summary>
        /// SQL_REDO over 4,000 characters is split across several rows that repeat the same values, so the change must still
        /// be applied once.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_LongRow_IsAppliedOnce()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE wide (id NUMBER(10) PRIMARY KEY, a VARCHAR2(4000), b VARCHAR2(4000))", "wide");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-long-row", sqlCs.Name, schemaName, "WIDE", "Wide", new List<string> { "ID" }, "ID", "A", "B");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            var process = await GetProcessAsync(store, config.Name);
            var before = process.Statistics.ConsumeSuccesses;

            ExecuteOracle(ownerConnectionString, "INSERT INTO wide VALUES (1, RPAD('x', 4000, 'x'), RPAD('y', 4000, 'y'))");
            await WaitForSinkDocumentAsync<object>(store, config.Name, "Wide/1");

            // the batch is counted before its documents become visible
            Assert.Equal(before + 1, process.Statistics.ConsumeSuccesses);
        }

        /// <summary>
        /// A value the reader cannot convert, here a NUMBER too big for a .NET decimal, stops the task on its row. The error names
        /// the table, column, transaction and commit SCN, so the row can be found.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_NumberTooBigForDecimal_ErrorNamesTheRow()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE nums (id NUMBER(10) PRIMARY KEY, n NUMBER)", "nums", "INSERT INTO nums VALUES (1, 1)");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-live-too-big", sqlCs.Name, schemaName, "NUMS", "Nums", new List<string> { "ID" }, "ID", "N");
            AddCdcSink(store, config);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO nums VALUES (2, 2)", "Nums/2");

            var nextError = await WaitForNextProcessError(store, config.Name);
            ExecuteOracle(ownerConnectionString, "INSERT INTO nums VALUES (3, 1e30)");
            var error = (await nextError.WaitAsync(TimeSpan.FromSeconds(60))).ToString();

            Assert.Contains("too big for a .NET decimal", error);
            Assert.Contains("NUMS", error);
            Assert.Contains("column 'N'", error);
            Assert.Contains("transaction", error);
            Assert.Contains("commit SCN", error);
        }

        /// <summary>
        /// LogMiner cannot decode any change to a table that has a column name over 30 bytes, mapped or not. The wizard shows
        /// such a table as not supported, so a task created without it must fault with a clear error after the initial load.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_ColumnNameOver30Bytes_Faults()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE notes (id NUMBER(10) PRIMARY KEY, title VARCHAR2(50), a_column_name_of_thirty_one_xxx VARCHAR2(10))", "notes",
                "INSERT INTO notes VALUES (1, 'copied', 'x')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-long-name", sqlCs.Name, schemaName, "NOTES", "Notes", new List<string> { "ID" }, "ID", "TITLE");
            AddCdcSink(store, config);

            var fault = await WaitForProcessFaultAsync(store, config.Name, timeoutMs: 120_000);
            Assert.Contains("A_COLUMN_NAME_OF_THIRTY_ONE_XXX", fault.ToString());
            Assert.Contains("longer than 30 bytes", fault.ToString());
            Assert.Contains(OracleCdcSinkSchemaDiscovery.OtherLogReadersRequest, fault.ToString());
        }

        /// <summary>
        /// Changes made before a DDL and mined after it. With the online catalog LogMiner gives them as "Dictionary Mismatch"
        /// with no values, so the reader mines them again with the dictionary from the redo logs.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_TableChangedWhileTaskIsOff_EachRowKeepsItsShape()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE people (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))", "people",
                "INSERT INTO people VALUES (1, 'copied')");

            // The re-mine after the DDL starts from the newest dictionary build, so we make one just before the task starts.
            StoreOracleLogDefinitions();

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-shape-off", sqlCs.Name, schemaName, "PEOPLE", "People", new List<string> { "ID" }, "ID", "NAME");
            var added = AddCdcSink(store, config);
            await WaitForSinkDocumentAsync<PersonDoc>(store, config.Name, "People/1");
            await WaitForCdcInitialLoadAsync(store, config.Name);

            await DisableTaskAndWaitAsync(store, added.TaskId, config.Name);

            ExecuteOracle(ownerConnectionString, "INSERT INTO people VALUES (2, 'before the change')");
            ExecuteOracle(ownerConnectionString, "UPDATE people SET name = 'updated before the change' WHERE id = 1");
            ExecuteOracle(ownerConnectionString, "ALTER TABLE people ADD (city VARCHAR2(50))");
            ExecuteOracle(ownerConnectionString, "INSERT INTO people VALUES (3, 'after the change', 'Haifa')");

            store.Maintenance.Send(new ToggleOngoingTaskStateOperation(added.TaskId, OngoingTaskType.CdcSink, disable: false));

            var row2 = await WaitForSinkDocumentAsync<PersonDoc>(store, config.Name, "People/2");
            Assert.Equal("before the change", row2.NAME);
            var row3 = await WaitForSinkDocumentAsync<PersonDoc>(store, config.Name, "People/3");
            Assert.Equal("after the change", row3.NAME);
            await AssertWaitForValueAsync(async () =>
            {
                using var session = store.OpenAsyncSession();
                return (await session.LoadAsync<PersonDoc>("People/1"))?.NAME;
            }, "updated before the change", timeout: 60_000);
        }

        /// <summary>
        /// Three updates of one row in one transaction, each its own redo entry. The document must end with the last value.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task MultipleUpdates_SameRow_SameTransaction()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE counters (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, value NUMBER(10) NOT NULL)", "counters",
                "INSERT INTO counters VALUES (1, 'hits', 0)");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-multiple-updates", sqlCs.Name, schemaName, "COUNTERS", "Counters", new List<string> { "ID" }, "ID", "NAME", "VALUE");
            AddCdcSink(store, config);
            await WaitForSinkDocumentAsync<CounterDoc>(store, config.Name, "Counters/1");
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, @"
                BEGIN
                    UPDATE counters SET value = 1 WHERE id = 1;
                    UPDATE counters SET value = 2 WHERE id = 1;
                    UPDATE counters SET value = 3 WHERE id = 1;
                    COMMIT;
                END;");

            await AssertWaitForValueAsync(async () =>
            {
                using var session = store.OpenAsyncSession();
                return (await session.LoadAsync<CounterDoc>("Counters/1"))?.VALUE;
            }, 3, timeout: 60_000);
        }

        /// <summary>
        /// A row inserted, updated, deleted and inserted again in one transaction ends as the last insert.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Transaction_InsertUpdateDeleteInsert_SameRow()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL)", "items");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-insert-update-delete-insert", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, @"
                BEGIN
                    INSERT INTO items VALUES (1, 'First');
                    UPDATE items SET name = 'Second' WHERE id = 1;
                    DELETE FROM items WHERE id = 1;
                    INSERT INTO items VALUES (1, 'Final');
                    COMMIT;
                END;");

            await AssertWaitForValueAsync(() => ItemState(store, "Items/1"), "Final", timeout: 60_000);
        }

        /// <summary>
        /// A row inserted and deleted in one transaction never gets a document, even with an on-delete patch on the table.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task OnDelete_Root_InsertThenDeleteInSameTransaction()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL)", "items");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-on-delete-same-transaction", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            config.Tables[0].OnDelete = new CdcSinkOnDeleteConfig { Patch = "this.WasDeleted = true;" };
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, @"
                BEGIN
                    INSERT INTO items VALUES (1, 'Ephemeral');
                    DELETE FROM items WHERE id = 1;
                    COMMIT;
                END;");

            // A later row shows the reader went past the transaction, so row 1 is not just late.
            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (2, 'Permanent')");
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/2");
            Assert.Equal("(none)", await ItemState(store, "Items/1"));
        }

        /// <summary>
        /// Three rows inserted in one transaction become three documents, written in statement order.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Transaction_MultipleDistinctRootDocuments()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE products (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, price NUMBER(10,2) NOT NULL)", "products");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-distinct-roots", sqlCs.Name, schemaName, "PRODUCTS", "Products", new List<string> { "ID" }, "ID", "NAME", "PRICE");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, @"
                BEGIN
                    INSERT INTO products VALUES (1, 'Widget', 9.99);
                    INSERT INTO products VALUES (2, 'Gadget', 19.99);
                    INSERT INTO products VALUES (3, 'Doohickey', 29.99);
                    COMMIT;
                END;");

            Assert.Equal(3, await WaitForDocumentCountAsync(store, "Products", expectedCount: 3, timeoutMs: 60_000));

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            using var session = store.OpenAsyncSession();
            var p1 = await session.LoadAsync<ProductDoc>("Products/1");
            var p2 = await session.LoadAsync<ProductDoc>("Products/2");
            var p3 = await session.LoadAsync<ProductDoc>("Products/3");
            Assert.Equal("Widget", p1.NAME);
            Assert.Equal(19.99m, p2.PRICE);
            Assert.Equal("Doohickey", p3.NAME);

            var etag1 = Raven.Server.Utils.ChangeVectorUtils.GetEtagById(session.Advanced.GetChangeVectorFor(p1), db.DbBase64Id);
            var etag2 = Raven.Server.Utils.ChangeVectorUtils.GetEtagById(session.Advanced.GetChangeVectorFor(p2), db.DbBase64Id);
            var etag3 = Raven.Server.Utils.ChangeVectorUtils.GetEtagById(session.Advanced.GetChangeVectorFor(p3), db.DbBase64Id);
            Assert.True(etag1 < etag2, $"Products/1 etag ({etag1}) should be less than Products/2 etag ({etag2})");
            Assert.True(etag2 < etag3, $"Products/2 etag ({etag2}) should be less than Products/3 etag ({etag3})");
        }

        /// <summary>
        /// A row with a large CLOB is inserted, updated, appended to, deleted and inserted again in one transaction, next to a
        /// row inserted and deleted. The redo gives LOB pieces apart from the row's other columns, so the reader has to join
        /// them to the right version of the row.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Transaction_ClobInsertUpdateAppendDeleteInsert()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE notes (id NUMBER(10) PRIMARY KEY, title VARCHAR2(50), body CLOB)", "notes");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-clob-transaction-full", sqlCs.Name, schemaName, "NOTES", "Notes", new List<string> { "ID" }, "ID", "TITLE", "BODY");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, @"
                DECLARE b CLOB; loc CLOB;
                BEGIN
                    b := RPAD('A', 8000, 'A');
                    INSERT INTO notes VALUES (1, 't1', b);
                    UPDATE notes SET title = 't2' WHERE id = 1;
                    SELECT body INTO loc FROM notes WHERE id = 1 FOR UPDATE;
                    DBMS_LOB.WRITEAPPEND(loc, 3, 'xyz');
                    DELETE FROM notes WHERE id = 1;
                    b := RPAD('B', 8000, 'B');
                    INSERT INTO notes VALUES (1, 't3', b);
                    INSERT INTO notes VALUES (2, 'gone', 'two');
                    DELETE FROM notes WHERE id = 2;
                    COMMIT;
                END;");

            await AssertWaitForValueAsync(() => LobState(store, "Notes/1"), "t3|8000 B..B", timeout: 60_000);

            // A later row shows the reader went past the transaction, so row 2 is not just late.
            ExecuteOracle(ownerConnectionString, "INSERT INTO notes VALUES (3, 'later', 'x')");
            await WaitForSinkDocumentAsync<LobDoc>(store, config.Name, "Notes/3");
            Assert.Equal("(none)", await LobState(store, "Notes/2"));
            Assert.Equal("t3|8000 B..B", await LobState(store, "Notes/1"));
        }

        /// <summary>
        /// A large CLOB inserted, its title updated and the CLOB appended to in one transaction. The document must hold the
        /// new title and the whole CLOB, though the redo gives the LOB pieces apart from the row's other columns.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Transaction_ClobInsertUpdateAppend()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE notes (id NUMBER(10) PRIMARY KEY, title VARCHAR2(50), body CLOB)", "notes");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-clob-transaction-append", sqlCs.Name, schemaName, "NOTES", "Notes", new List<string> { "ID" }, "ID", "TITLE", "BODY");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, @"
                DECLARE b CLOB; loc CLOB;
                BEGIN
                    b := RPAD('A', 8000, 'A');
                    INSERT INTO notes VALUES (1, 't1', b);
                    UPDATE notes SET title = 't2' WHERE id = 1;
                    SELECT body INTO loc FROM notes WHERE id = 1 FOR UPDATE;
                    DBMS_LOB.WRITEAPPEND(loc, 3, 'xyz');
                    COMMIT;
                END;");

            await AssertWaitForValueAsync(() => LobState(store, "Notes/1"), "t2|8003 A..z", timeout: 60_000);
        }

        /// <summary>
        /// One transaction appends to the CLOB of 150 rows with a two-column key. An append leaves the value incomplete, so
        /// the reader fetches every row back by key, and 150 rows take more than one fetch query.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task LobAppendToManyRows_TwoColumnKey()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString,
                "CREATE TABLE many (a NUMBER(10) NOT NULL, b VARCHAR2(10) NOT NULL, title VARCHAR2(50), body CLOB, CONSTRAINT many_pk PRIMARY KEY (a, b))", "many",
                // At 8,000 characters the value is stored out of line, so an append to it is logged as LOB changes.
                @"DECLARE body CLOB := RPAD('b', 8000, 'b');
                  BEGIN
                      FOR i IN 1..150 LOOP
                          INSERT INTO many VALUES (i, 'k' || i, 'title ' || i, body);
                      END LOOP;
                      COMMIT;
                  END;");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-lob-append-many", sqlCs.Name, schemaName, "MANY", "Many", new List<string> { "A", "B" }, "A", "B", "TITLE", "BODY");
            AddCdcSink(store, config);
            Assert.Equal(150, await WaitForDocumentCountAsync(store, "Many", 150, timeoutMs: 90_000));
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, @"
                DECLARE loc CLOB;
                BEGIN
                    FOR r IN (SELECT a, b FROM many) LOOP
                        SELECT body INTO loc FROM many WHERE a = r.a AND b = r.b FOR UPDATE;
                        DBMS_LOB.WRITEAPPEND(loc, 3, 'xyz');
                    END LOOP;
                    COMMIT;
                END;");

            await AssertWaitForValueAsync(async () =>
            {
                using var session = store.OpenAsyncSession();
                var docs = (await session.Advanced.LoadStartingWithAsync<LobDoc>("Many/", pageSize: 500)).ToList();
                var appended = 0;
                foreach (var doc in docs)
                {
                    if (doc.BODY != null && doc.BODY.Length == 8003 && doc.BODY.EndsWith("xyz", StringComparison.Ordinal))
                        appended++;
                }
                return $"{docs.Count} docs, {appended} with the append";
            }, "150 docs, 150 with the append", timeout: 90_000);
        }

        private async Task LobAppendByKeyType(string keyDdl, string[] keyValuesSql, string[] ids)
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            var inserts = new List<string>();
            for (var i = 0; i < keyValuesSql.Length; i++)
                // At 8,000 characters the value is stored out of line, so an append to it is logged as LOB changes.
                inserts.Add($"DECLARE body CLOB := RPAD('b', 8000, 'b'); BEGIN INSERT INTO keyed VALUES ({i + 1}, {keyValuesSql[i]}, 'row {i + 1}', body); COMMIT; END;");

            CreateTable(ownerConnectionString,
                $"CREATE TABLE keyed (doc_id NUMBER(10) NOT NULL, k {keyDdl} NOT NULL, title VARCHAR2(50), body CLOB, CONSTRAINT keyed_uq UNIQUE (doc_id), CONSTRAINT keyed_pk PRIMARY KEY (k))",
                "keyed", inserts.ToArray());

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-lob-append-keyed", sqlCs.Name, schemaName, "KEYED", "Keyed", new List<string> { "DOC_ID" }, "DOC_ID", "K", "TITLE", "BODY");
            AddCdcSink(store, config);
            Assert.Equal(keyValuesSql.Length, await WaitForDocumentCountAsync(store, "Keyed", keyValuesSql.Length, timeoutMs: 60_000));
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, @"
                DECLARE loc CLOB;
                BEGIN
                    FOR r IN (SELECT doc_id FROM keyed) LOOP
                        SELECT body INTO loc FROM keyed WHERE doc_id = r.doc_id FOR UPDATE;
                        DBMS_LOB.WRITEAPPEND(loc, 3, 'xyz');
                    END LOOP;
                    COMMIT;
                END;");

            await AssertWaitForValueAsync(async () =>
            {
                var states = new List<string>();
                foreach (var id in ids)
                    states.Add(await LobState(store, id));
                return string.Join(" ", states);
            }, string.Join(" ", ids.Select((_, i) => $"row {i + 1}|8003 b..z")), timeout: 60_000);
        }

        private static string[] KeyedIds(int count)
        {
            var ids = new string[count];
            for (var i = 0; i < count; i++)
                ids[i] = $"Keyed/{i + 1}";
            return ids;
        }

        /// <summary>
        /// LOB appends in rows keyed by a DATE, which the redo names by a TO_DATE call. Keys a second and a day apart must each
        /// find their own row when the reader parses that text back.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task LobAppendToRows_DateKey() => await LobAppendByKeyType("DATE",
            new[] { DateLiteral("2026-01-01 10:00:00"), DateLiteral("2026-01-01 10:00:01"), DateLiteral("2026-02-03 04:05:06") }, KeyedIds(3));

        /// <summary>
        /// LOB appends in rows keyed by a CHAR(5) value shorter than 5 characters. Oracle pads it with spaces, and the key in
        /// the redo must still match the key fetched from the table.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task LobAppendToRows_CharKey() => await LobAppendByKeyType("CHAR(5)", new[] { "'a'", "'ab'", "'abcde'" }, KeyedIds(3));

        /// <summary>
        /// LOB appends in rows keyed by a NUMBER(10,2), such as 1.50, 2 or 300.25. The key's text in the redo must match the
        /// number fetched from the table.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task LobAppendToRows_ScaledNumberKey() => await LobAppendByKeyType("NUMBER(10,2)", new[] { "1.50", "2", "300.25" }, KeyedIds(3));

        /// <summary>
        /// LOB appends in rows keyed by a TIMESTAMP(6), two of them a microsecond apart. The key's text in the redo must match
        /// the value fetched from the table, down to the microsecond.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task LobAppendToRows_TimestampKey() => await LobAppendByKeyType("TIMESTAMP(6)", new[]
        {
            TimestampLiteral("2026-12-14 10:11:12.123456"), TimestampLiteral("2026-12-14 10:11:12.123457"), TimestampLiteral("2026-12-15 00:00:00.000001")
        }, KeyedIds(3));

        /// <summary>LOB appends in rows keyed by a TIMESTAMP(9) whose values use 7 fraction digits, which is all the reader keeps.</summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task LobAppendToRows_Timestamp9KeyWithSevenFractionDigits() => await LobAppendByKeyType("TIMESTAMP(9)", new[]
        {
            "TIMESTAMP '2026-12-14 10:11:12.1234567'", "TIMESTAMP '2026-12-14 10:11:12.1234568'", "TIMESTAMP '2026-12-15 00:00:00.0000001'"
        }, KeyedIds(3));

        /// <summary>LOB appends in rows keyed by an INTERVAL. The reader holds a year-to-month one as a number of months.</summary>
        [RavenTheory(RavenTestCategory.Sinks, Requires = RavenServiceRequirement.OracleSqlCdc)]
        [InlineData("INTERVAL DAY(2) TO SECOND(6)", "INTERVAL '1 02:03:04.5' DAY TO SECOND", "INTERVAL '-1 02:03:04.5' DAY TO SECOND")]
        [InlineData("INTERVAL YEAR(2) TO MONTH", "INTERVAL '1-2' YEAR TO MONTH", "INTERVAL '-1-2' YEAR TO MONTH")]
        public async Task LobAppendToRows_IntervalKey(string keyType, params string[] keysSql) => await LobAppendByKeyType(keyType, keysSql, KeyedIds(2));

        private const string UpdateTitleOfRow1 = "UPDATE keyed SET title = 'changed' WHERE doc_id = 1";
        private const string AppendToBodyOfRow1 =
            "DECLARE loc CLOB; BEGIN SELECT body INTO loc FROM keyed WHERE doc_id = 1 FOR UPDATE; DBMS_LOB.WRITEAPPEND(loc, 3, 'xyz'); COMMIT; END;";

        /// <summary>
        /// A change to a row whose key has more digits than the reader keeps, in a table with a CLOB. The reader fetches the row by
        /// that key, since the redo leaves the CLOB out, and would not find it, so the task must fault and name the key instead of
        /// losing the change. An update has a row of its own in the log. An append has only LOB rows.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks, Requires = RavenServiceRequirement.OracleSqlCdc)]
        [InlineData("TIMESTAMP(9)", "TIMESTAMP '2026-01-01 10:00:00.123456789'", "TIMESTAMP '2026-01-01 11:00:00.1234567'", UpdateTitleOfRow1, "2026-01-01 10:00:00.123456789")]
        [InlineData("TIMESTAMP(9)", "TIMESTAMP '2026-01-01 10:00:00.123456789'", "TIMESTAMP '2026-01-01 11:00:00.1234567'", AppendToBodyOfRow1, "2026-01-01 10:00:00.123456789")]
        [InlineData("INTERVAL DAY(2) TO SECOND(9)", "INTERVAL '1 02:03:04.123456789' DAY TO SECOND(9)", "INTERVAL '2 02:03:04.1234567' DAY TO SECOND(9)", UpdateTitleOfRow1,
            "+01 02:03:04.123456789")]
        [InlineData("NUMBER", "0.12345678901234567890123456789012", "0.1234567890123456789012345678", UpdateTitleOfRow1, ".12345678901234567890123456789012")]
        [InlineData("NUMBER", "0.12345678901234567890123456789012", "0.1234567890123456789012345678", AppendToBodyOfRow1, ".12345678901234567890123456789012")]
        public async Task Streaming_LobTableKeyWithMoreDigitsThanTheReaderKeeps_Faults(string keyType, string keySql, string otherKeySql, string change, string shownKey)
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, $"CREATE TABLE keyed (doc_id NUMBER(10) NOT NULL, k {keyType} PRIMARY KEY, title VARCHAR2(50), body CLOB)", "keyed",
                $"DECLARE body CLOB := RPAD('b', 8000, 'b'); BEGIN INSERT INTO keyed VALUES (1, {keySql}, 'row 1', body); COMMIT; END;");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-lob-too-precise-key", sqlCs.Name, schemaName, "KEYED", "Keyed", new List<string> { "DOC_ID" }, "DOC_ID", "TITLE", "BODY");
            config.SkipInitialLoad = true; // the initial load would refuse the row before the live reader meets it
            AddCdcSink(store, config);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString,
                $"INSERT INTO keyed VALUES (2, {otherKeySql}, 'row 2', 'short')", "Keyed/2");

            ExecuteOracle(ownerConnectionString, change);

            var fault = await WaitForProcessFaultAsync(store, config.Name, timeoutMs: 120_000);
            Assert.Contains($"Table {schemaName}.KEYED has a row whose key column 'K' is {shownKey}. ", fault.ToString());
        }

        /// <summary>
        /// LogMiner returns text in the database character set, up to 4,000 bytes. A Chinese character takes 2 bytes in an
        /// NVARCHAR2 and 3 in AL32UTF8, so 1,333 of them arrive, and one more makes every read of that change fail. The task
        /// must stop and name the column instead of retrying with Oracle's bare ORA-06502.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_NationalTextLongerThanLogMinerReturns_FaultsAndNamesTheColumn()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name NVARCHAR2(2000))", "items");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-long-national-text", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, $"INSERT INTO items VALUES (1, {ChineseText(1333)})");
            var item = await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/1");
            Assert.Equal(new string('\u6C49', 1333), item.NAME);

            ExecuteOracle(ownerConnectionString, $"INSERT INTO items VALUES (2, {ChineseText(1334)})");
            var fault = await WaitForProcessFaultAsync(store, config.Name, timeoutMs: 120_000);
            Assert.Contains($"The NVARCHAR2 columns it reads are {schemaName}.ITEMS.NAME. ", fault.ToString());

            static string ChineseText(int length) => $"REPLACE(RPAD(N'x', {length}, N'x'), N'x', NCHR(27721))";
        }

        /// <summary>
        /// A rolled-back transaction is not applied. LogMiner runs with COMMITTED_DATA_ONLY, which returns neither the
        /// rolled-back change nor the row that undoes it.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Rollback_WholeTransaction_IsNotApplied()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))", "items");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-rollback-whole", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, "BEGIN INSERT INTO items VALUES (10, 'rolled back'); ROLLBACK; END;");
            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (11, 'kept')");

            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/11");
            Assert.Equal("(none)", await ItemState(store, "Items/10"));
        }

        /// <summary>
        /// An insert and an update rolled back to a savepoint are not applied, while the insert before the savepoint and the
        /// one after the rollback are.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Rollback_ToSavepoint_InsertsAndUpdateAreNotApplied()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))", "items");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-rollback-savepoint-changes", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, @"
                BEGIN
                    INSERT INTO items VALUES (20, 'a');
                    SAVEPOINT s1;
                    INSERT INTO items VALUES (21, 'b');
                    UPDATE items SET name = 'changed' WHERE id = 20;
                    ROLLBACK TO SAVEPOINT s1;
                    INSERT INTO items VALUES (22, 'c');
                    COMMIT;
                END;");

            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/22");
            Assert.Equal("a", await ItemState(store, "Items/20"));
            Assert.Equal("(none)", await ItemState(store, "Items/21"));
        }

        /// <summary>
        /// A delete rolled back to a savepoint is not applied, while the updates before and after it are.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Rollback_ToSavepoint_DeleteIsNotApplied()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))", "items",
                "INSERT INTO items VALUES (30, 'thirty')", "INSERT INTO items VALUES (31, 'thirty-one')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-rollback-savepoint-delete", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/31");
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/30");
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, @"
                BEGIN
                    UPDATE items SET name = 'u1' WHERE id = 31;
                    SAVEPOINT s1;
                    DELETE FROM items WHERE id = 30;
                    ROLLBACK TO SAVEPOINT s1;
                    UPDATE items SET name = 'u2' WHERE id = 31;
                    COMMIT;
                END;");

            await AssertWaitForValueAsync(() => ItemState(store, "Items/31"), "u2", timeout: 60_000);
            Assert.Equal("thirty", await ItemState(store, "Items/30"));
        }

        private static string Describe(string text) => text == null ? "null" : text.Length == 0 ? "0" : $"{text.Length} {text[0]}..{text[^1]}";

        /// <summary>The document as "title|length first..last of body", or "(none)".</summary>
        private static async Task<string> LobState(IDocumentStore store, string id)
        {
            using var session = store.OpenAsyncSession();
            var doc = await session.LoadAsync<LobDoc>(id);
            return doc == null ? "(none)" : $"{doc.TITLE}|{Describe(doc.BODY)}";
        }

        private static async Task<string> ItemState(IDocumentStore store, string id)
        {
            using var session = store.OpenAsyncSession();
            var doc = await session.LoadAsync<ItemDoc>(id);
            return doc == null ? "(none)" : doc.NAME ?? "(null)";
        }

        private class LobDoc
        {
            public string TITLE { get; set; }
            public string BODY { get; set; }
            public string NBODY { get; set; }
            public string PIC { get; set; }
        }

        private class PersonDoc
        {
            public string NAME { get; set; }
            public string CITY { get; set; }
        }

        private class ItemDoc
        {
            public string NAME { get; set; }
        }

        private class MixedDoc
        {
            public string Label { get; set; }
        }

        private class OrderDoc
        {
            public string CustomerName { get; set; }
            public List<LineDoc> Lines { get; set; }
        }

        private class LineDoc
        {
            public string Product { get; set; }
        }

        private class ProductDoc
        {
            public string NAME { get; set; }
            public decimal PRICE { get; set; }
            public double TotalPrice { get; set; }
            public bool HasNotes { get; set; }
        }

        private class CounterDoc
        {
            public string NAME { get; set; }
            public int VALUE { get; set; }
        }

        private class CompanyDoc
        {
            public List<DepartmentDoc> Departments { get; set; }
        }

        private class DepartmentDoc
        {
            public string Name { get; set; }
            public List<EmployeeDoc> Employees { get; set; }
        }

        private class EmployeeDoc
        {
            public string Name { get; set; }
        }
    }
}
