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
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.CdcSink
{
    /// <summary>
    /// Oracle live changes (LogMiner). Each test creates its schema before its store, so the store (and the CDC Sink
    /// task) is disposed first and the schema is dropped after it.
    /// </summary>
    [Collection(nameof(CdcSinkOracleTests))]
    public class CdcSinkOracleLiveSyncTests : CdcSinkOracleTestBase
    {
        public CdcSinkOracleLiveSyncTests(ITestOutputHelper output) : base(output)
        {
        }

        /// <summary>
        /// A row inserted after the first copy arrives as a document, read from the redo log with LogMiner (PostgreSQL's
        /// <see cref="CdcSinkPostgresIntegrationTests.CdcStreaming_Insert"/> reads it from the replication slot). LogMiner needs the
        /// table definitions to turn a log entry into column values, so the test also checks that, once the first copy is done,
        /// the reader has written a set of definitions into the log that is less than a day old.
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
            Assert.True(OracleLogHoldsRecentDefinitions(),
                "The reader writes the table definitions into the Oracle log before a task's first copy, but the log lists no archived log that begins a set of definitions less than a day old.");

            ExecuteOracle(ownerConnectionString, "INSERT INTO people VALUES (2, 'Grace', 'Arlington')");
            var grace = await WaitForSinkDocumentAsync<PersonDoc>(store, config.Name, "People/2");
            Assert.Equal("Grace", grace.NAME);
            Assert.Equal("Arlington", grace.CITY);
        }

        /// <summary>
        /// Two updates after the first copy, each read from the redo log (PostgreSQL's
        /// <see cref="CdcSinkPostgresIntegrationTests.CdcStreaming_Update"/>). The first changes one column: the document holds the new
        /// value and keeps the others, because the log of an update carries the whole row, not only the changed column (Oracle's
        /// reader asks LogMiner for the row's columns). The second sets a column to NULL: the document holds null for it and keeps the rest.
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

            // an update writes the whole row, including the columns it did not change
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
        /// A row deleted after the first copy removes its document and leaves the other documents of the table alone, read from
        /// the redo log (PostgreSQL's <see cref="CdcSinkPostgresIntegrationTests.CdcStreaming_Delete"/>).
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
        /// Row 1 is copied by the first copy, row 2 (the same values) is read from the redo log: every column must come out
        /// the same, down to its JSON text.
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
                    tstz     TIMESTAMP(6) WITH TIME ZONE,
                    tstzr    TIMESTAMP(6) WITH TIME ZONE,
                    tsltz    TIMESTAMP(6) WITH LOCAL TIME ZONE,
                    c        CHAR(5),
                    nc       NCHAR(3),
                    v        VARCHAR2(40),
                    nv       NVARCHAR2(20),
                    r        RAW(4),
                    ids      INTERVAL DAY(2) TO SECOND(6),
                    idsneg   INTERVAL DAY(2) TO SECOND(6),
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
                TO_TIMESTAMP_TZ('2026-12-14 10:11:12.123456 +02:00', 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM'),
                TO_TIMESTAMP_TZ('2026-07-14 10:11:12.123456 Europe/Paris', 'YYYY-MM-DD HH24:MI:SS.FF6 TZR'),
                TO_TIMESTAMP_TZ('2026-12-14 10:11:12.123456 +00:00', 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM'),
                'ab', UNISTR('\05D0'), 'it''s ' || UNISTR('\00E9'), UNISTR('\05E9\05DC\05D5\05DD'), HEXTORAW('CAFEBABE'),
                INTERVAL '1 02:03:04.5' DAY TO SECOND, INTERVAL '-1 02:03:04.5' DAY TO SECOND,
                INTERVAL '1-2' YEAR TO MONTH, INTERVAL '-1-2' YEAR TO MONTH, NULL)";

        /// <summary>
        /// A transaction open longer than the starting point's lag holds the starting point back, so each poll reads the
        /// transactions saved after it again: they must not be applied again, and the open one must arrive when saved.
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
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/20");

            var process = await GetProcessAsync(store, config.Name);
            await Task.Delay(TimeSpan.FromSeconds(3)); // let the batch with row 20 be counted
            var countAfterRow20 = process.Statistics.ConsumeSuccesses;

            // 15 polls, past the 10-second lag; every one of them reads row 20's transaction again
            await Task.Delay(TimeSpan.FromSeconds(15));
            Assert.Equal(countAfterRow20, process.Statistics.ConsumeSuccesses);

            using (var session = store.OpenAsyncSession())
                Assert.Null(await session.LoadAsync<ItemDoc>("Items/10"));

            openTransaction.Commit();
            var opened = await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/10");
            Assert.Equal("open", opened.NAME);
        }

        /// <summary>
        /// A direct-path insert is OPERATION 'DIRECT INSERT' in LogMiner, with the insert's code.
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
        /// MINE_VALUE returns an empty value for a mixed-case name given without quotes.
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
        /// An update that moves an embedded row to another parent needs the row before the update.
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
        /// A patch script reads columns the mapping does not save, as in PostgreSQL's PatchScript_ModifiesMappedData. That
        /// test checks the first copy only, because PostgreSQL's change events carry the whole row. The Oracle reader asks
        /// LogMiner for chosen columns, so this also checks a row inserted and a row updated after the first copy. A CLOB the
        /// mapping does not save is the exception: rebuilding one from the log costs a read of the row from the table, so the
        /// reader does not do it for a script, and the script finds that column in the first copy only.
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

            // the first copy: 100.00 * (1 + 0.20)
            var widget = await WaitForSinkDocumentAsync<ProductDoc>(store, config.Name, "Products/1");
            Assert.Equal(120.00, widget.TotalPrice, 2);
            Assert.True(widget.HasNotes);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            // a row inserted after the first copy: 50.00 * (1 + 0.10); its CLOB is not read from the log for the script
            ExecuteOracle(ownerConnectionString, "INSERT INTO products VALUES (2, 'Gadget', 50.00, 0.10, 'in a live change')");
            var gadget = await WaitForSinkDocumentAsync<ProductDoc>(store, config.Name, "Products/2");
            Assert.Equal(55.00, gadget.TotalPrice, 2);
            Assert.False(gadget.HasNotes);

            // an update of a mapped column only: the script still gets the two prices
            ExecuteOracle(ownerConnectionString, "UPDATE products SET name = 'Widget v2' WHERE id = 1");
            await AssertWaitForValueAsync(async () =>
            {
                using var session = store.OpenAsyncSession();
                var product = await session.LoadAsync<ProductDoc>("Products/1");
                return product == null ? "(none)" : $"{product.NAME}|{Math.Round(product.TotalPrice, 2) == 120.00}";
            }, "Widget v2|True", timeout: 60_000);
        }

        /// <summary>
        /// A table embedded two levels down (company, its departments, their employees). An employee's row is placed by two
        /// columns of its own: COMPANY_ID finds the document, DEPT_ID finds the department inside it. The mapping saves
        /// neither, so the reader has to read both from the log anyway.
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

            // the first copy
            await AssertWaitForValueAsync(EmployeesByDepartment, "Dev: Sales:Ann", timeout: 60_000);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            // an employee added after the first copy lands in the department its DEPT_ID names
            ExecuteOracle(ownerConnectionString, "INSERT INTO employees VALUES (101, 20, 1, 'Bob')");
            await AssertWaitForValueAsync(EmployeesByDepartment, "Dev:Bob Sales:Ann", timeout: 60_000);

            // and an update that leaves DEPT_ID alone keeps it there
            ExecuteOracle(ownerConnectionString, "UPDATE employees SET name = 'Bobby' WHERE id = 101");
            await AssertWaitForValueAsync(EmployeesByDepartment, "Dev:Bobby Sales:Ann", timeout: 60_000);
        }

        /// <summary>
        /// Rows saved while the task is off arrive when it is turned back on: reading starts at the saved starting point. The
        /// first copy loaded rows 1 and 4, and while the task is off row 4 is deleted: the document of row 4 is deleted too. A
        /// first copy that ran again would load rows 1 and 3 (and the changes to them) just the same, but it never deletes a
        /// document, so only reading the log from the saved starting point deletes it.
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
        /// CLOB, NCLOB and BLOB values read from the log: row 1 by the first copy, row 2 (the same large values) and row 3
        /// (small values) from the log, then a bulk insert. Large values come as pieces placed by offset, small ones in an
        /// update's SQL text.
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
        /// The changes whose CLOB value the log leaves incomplete, so the reader reads the row from the table: an update of
        /// another column, a large CLOB replaced alone (no other values in the log), an append, an overwrite of the start,
        /// a cut to a shorter length (the log gives the new length, not the text that stays), a cut followed by an append;
        /// and the ones it carries whole: a title and a large CLOB together, NULL, a delete.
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
        /// A LOB row in the log names its row by the key's text, and an NVARCHAR2 key with a non-ASCII character is written
        /// there as UNISTR('\05D0\05D1'). The reader has to read that as the characters it stands for, or the pieces of a
        /// large CLOB find no row: here a row with such a key gets an 8,000-character CLOB, then an append to it, and the
        /// document must hold both.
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

            // two Hebrew letters; then a quote, a space and a Hebrew letter
            var keys = new[]
            {
                (Sql: @"UNISTR('\05D0\05D1')", DocumentId: "Docs/אב"),
                (Sql: @"UNISTR('O''Neil \05D0')", DocumentId: "Docs/O'Neil א")
            };

            foreach (var (keySql, documentId) in keys)
            {
                // 8,000 characters: the log holds the value in pieces, each naming the row by its key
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
        /// A CLOB appended to while the task is off, then its row deleted: when the reader reads the append, the row is gone
        /// from the table, so the change is skipped and the delete that follows removes the document, with no error.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_LobChangeOfARowDeletedLater_IsSkipped()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE notes (id NUMBER(10) PRIMARY KEY, title VARCHAR2(50), body CLOB)", "notes",
                "INSERT INTO notes VALUES (1, 'kept', 'one')", "INSERT INTO notes VALUES (2, 'gone', 'two')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-lob-gone", sqlCs.Name, schemaName, "NOTES", "Notes", new List<string> { "ID" }, "ID", "TITLE", "BODY");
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
            Assert.True(await WaitForDocumentDeletionAsync(store, "Notes/2", timeoutMs: 60_000));
            Assert.Null((await GetProcessAsync(store, config.Name)).LastProcessException);
        }

        /// <summary>
        /// A row whose SQL text passes 4,000 characters comes from LogMiner as several rows with the same values:
        /// it is applied once.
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
            await Task.Delay(TimeSpan.FromSeconds(3)); // let the batch be counted

            Assert.Equal(before + 1, process.Statistics.ConsumeSuccesses);
        }

        /// <summary>
        /// LogMiner cannot read a table with a name over 30 bytes, even of a column that is not mapped: a task created
        /// without the wizard (which shows such a table as not supported) stops with a clear error after the first copy.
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
        }

        /// <summary>
        /// A row written before its table changed shape, read after the change: with today's definitions LogMiner returns
        /// it as "Dictionary Mismatch" with no values, so the reader reads it again with the definitions written into the log.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Streaming_TableChangedWhileTaskIsOff_EachRowKeepsItsShape()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE people (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))", "people",
                "INSERT INTO people VALUES (1, 'copied')");

            // the re-read after the table change starts from these definitions (see StoreOracleLogDefinitions)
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
        /// Three updates of one row in one transaction: the document ends with the last value, as for PostgreSQL
        /// (<see cref="CdcSinkPostgresIntegrationTests.MultipleUpdates_SameRow_SameTransaction"/>). Oracle writes each update to the
        /// redo log as its own entry, and the reader reads them back as one transaction.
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
        /// A row inserted, updated, deleted and inserted again in one transaction ends as the last insert, as for PostgreSQL
        /// (<see cref="CdcSinkPostgresIntegrationTests.Transaction_InsertUpdateDeleteInsert_SameRow"/>).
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
        /// A row inserted and deleted in one transaction never gets a document, though the table has an on-delete patch, as for
        /// PostgreSQL (<see cref="CdcSinkPostgresIntegrationTests.OnDelete_Root_InsertThenDeleteInSameTransaction"/>). A row inserted
        /// after the transaction and read after it shows that the reader went past it.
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

            // a later row proves the reader went past the transaction
            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (2, 'Permanent')");
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/2");
            Assert.Equal("(none)", await ItemState(store, "Items/1"));
        }

        /// <summary>
        /// Three rows inserted in one transaction become three documents, written in the order of the statements (their etags
        /// increase), as for PostgreSQL (<see cref="CdcSinkPostgresIntegrationTests.Transaction_MultipleDistinctRootDocuments"/>).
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

            // the documents are written in the order of the statements: their etags increase
            var etag1 = Raven.Server.Utils.ChangeVectorUtils.GetEtagById(session.Advanced.GetChangeVectorFor(p1), db.DbBase64Id);
            var etag2 = Raven.Server.Utils.ChangeVectorUtils.GetEtagById(session.Advanced.GetChangeVectorFor(p2), db.DbBase64Id);
            var etag3 = Raven.Server.Utils.ChangeVectorUtils.GetEtagById(session.Advanced.GetChangeVectorFor(p3), db.DbBase64Id);
            Assert.True(etag1 < etag2, $"Products/1 etag ({etag1}) should be less than Products/2 etag ({etag2})");
            Assert.True(etag2 < etag3, $"Products/2 etag ({etag2}) should be less than Products/3 etag ({etag3})");
        }

        /// <summary>
        /// One transaction on a table with a CLOB: a row is inserted with a large CLOB (8,000 characters), its title is updated, the
        /// CLOB is appended to, and the row is deleted and inserted again with another large CLOB; another row is inserted and
        /// deleted. The document ends as the last insert, and the row that was inserted and deleted has none. Only Oracle has this
        /// case: its log carries a large CLOB in pieces placed by offset, apart from the row's other columns, so the reader has to
        /// join the pieces of the right version of the row.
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

            // a later row proves the reader went past the transaction, so row 2 is really not coming
            ExecuteOracle(ownerConnectionString, "INSERT INTO notes VALUES (3, 'later', 'x')");
            await WaitForSinkDocumentAsync<LobDoc>(store, config.Name, "Notes/3");
            Assert.Equal("(none)", await LobState(store, "Notes/2"));
            Assert.Equal("t3|8000 B..B", await LobState(store, "Notes/1"));
        }

        /// <summary>
        /// One transaction on a table with a CLOB where the row stays: it is inserted with a large CLOB (8,000 characters), its
        /// title is updated, and the CLOB is appended to. The document holds the new title and the whole CLOB with the append.
        /// Only Oracle has this case: its log carries a large CLOB in pieces apart from the row's other columns.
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
        /// A table with a two-column key and a CLOB: 150 rows come from the first copy, then one transaction appends 3 characters
        /// to every row's CLOB, and every document ends with the append. Each CLOB has 8,000 characters, so it is kept outside
        /// its row and the append comes as LOB rows that name the row by its key's text; the reader then reads each row back
        /// from the table to get the whole CLOB, 100 rows a query. So this runs that read for many rows of one transaction.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task LobAppendToManyRows_TwoColumnKey()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString,
                "CREATE TABLE many (a NUMBER(10) NOT NULL, b VARCHAR2(10) NOT NULL, title VARCHAR2(50), body CLOB, CONSTRAINT many_pk PRIMARY KEY (a, b))", "many",
                // 8,000 characters each: a value this long is kept outside the row, so an append to it comes as LOB rows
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
                // 8,000 characters each: a value this long is kept outside the row, so an append to it comes as LOB rows
                inserts.Add($"DECLARE body CLOB := RPAD('b', 8000, 'b'); BEGIN INSERT INTO keyed VALUES ({i + 1}, {keyValuesSql[i]}, 'row {i + 1}', body); COMMIT; END;");

            CreateTable(ownerConnectionString,
                $"CREATE TABLE keyed (doc_id NUMBER(10) NOT NULL, k {keyDdl} NOT NULL, title VARCHAR2(50), body CLOB, CONSTRAINT keyed_uq UNIQUE (doc_id), CONSTRAINT keyed_pk PRIMARY KEY (k))",
                "keyed", inserts.ToArray());

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-lob-append-keyed", sqlCs.Name, schemaName, "KEYED", "Keyed", new List<string> { "DOC_ID" }, "DOC_ID", "K", "TITLE", "BODY");
            AddCdcSink(store, config);
            Assert.Equal(keyValuesSql.Length, await WaitForDocumentCountAsync(store, "Keyed", keyValuesSql.Length, timeoutMs: 60_000));
            await WaitForCdcInitialLoadAsync(store, config.Name);

            // one transaction appends to every row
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
        /// A CLOB appended to in rows whose key is a DATE. The log names the row by its key's text (a TO_DATE call), which the
        /// reader turns back into a date to find the row in the table; keys that differ by a second and by a day must each
        /// find their own row.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task LobAppendToRows_DateKey() => await LobAppendByKeyType("DATE",
            new[] { DateLiteral("2026-01-01 10:00:00"), DateLiteral("2026-01-01 10:00:01"), DateLiteral("2026-02-03 04:05:06") }, KeyedIds(3));

        /// <summary>
        /// A CLOB appended to in rows whose key is a CHAR(5) shorter than 5 characters, which Oracle pads with spaces: the key
        /// the log names a row by and the key read back from the table must still be the same row.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task LobAppendToRows_CharKey() => await LobAppendByKeyType("CHAR(5)", new[] { "'a'", "'ab'", "'abcde'" }, KeyedIds(3));

        /// <summary>
        /// A CLOB appended to in rows whose key is a NUMBER(10,2), such as 1.50, 2 or 300.25: the key the log names a row by, as
        /// text, and the number read back from the table must still be the same row.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task LobAppendToRows_ScaledNumberKey() => await LobAppendByKeyType("NUMBER(10,2)", new[] { "1.50", "2", "300.25" }, KeyedIds(3));

        /// <summary>
        /// A CLOB appended to in rows whose key is a TIMESTAMP(6), two of them a microsecond apart: the key the log names a
        /// row by, as text, and the date and time read back from the table must still be the same row.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task LobAppendToRows_TimestampKey() => await LobAppendByKeyType("TIMESTAMP(6)", new[]
        {
            TimestampLiteral("2026-12-14 10:11:12.123456"), TimestampLiteral("2026-12-14 10:11:12.123457"), TimestampLiteral("2026-12-15 00:00:00.000001")
        }, KeyedIds(3));

        /// <summary>
        /// A transaction that is rolled back is not applied: row 10 is inserted and rolled back, then row 11 is inserted and kept,
        /// and only row 11 gets a document. LogMiner is started with COMMITTED_DATA_ONLY, which returns neither a rolled-back change
        /// nor the row that undoes it.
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
        /// Changes rolled back to a savepoint are not applied, the ones before it are: row 20 is inserted, a savepoint is set, row
        /// 21 is inserted and row 20 is updated, then the transaction rolls back to the savepoint, inserts row 22 and commits. The
        /// documents hold row 20 as inserted, no row 21, and row 22. LogMiner is started with COMMITTED_DATA_ONLY, which returns
        /// neither a rolled-back change nor the row that undoes it.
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
        /// A delete rolled back to a savepoint is not applied: row 31 is updated, a savepoint is set, row 30 is deleted, the
        /// transaction rolls back to the savepoint, updates row 31 again and commits. Row 30 keeps its document and row 31 holds the
        /// last update. LogMiner is started with COMMITTED_DATA_ONLY, which returns neither a rolled-back change nor the row that
        /// undoes it.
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
