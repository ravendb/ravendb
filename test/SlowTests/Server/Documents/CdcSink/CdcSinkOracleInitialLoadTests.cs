using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using FastTests;
using Oracle.ManagedDataAccess.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Server.Config;
using Tests.Infrastructure;
using Tests.Infrastructure.ConnectionString;
using Xunit;

namespace SlowTests.Server.Documents.CdcSink
{
    /// <summary>
    /// Oracle initial load. Each test creates its schema before its store, so the task is disposed before the schema is dropped.
    /// </summary>
    [Collection(nameof(CdcSinkOracleTests))]
    public class CdcSinkOracleInitialLoadTests : CdcSinkOracleTestBase
    {
        public CdcSinkOracleInitialLoadTests(ITestOutputHelper output) : base(output)
        {
        }

        /// <summary>
        /// The value the initial load stores for each Oracle type. The live reader must store the same values, which
        /// <see cref="CdcSinkOracleLiveSyncTests.Streaming_EachTypeGivesTheSameValueAsTheFirstCopy"/> checks.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_SettlesEachOracleTypeOnOneValue()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, @"
                CREATE TABLE types (
                    id     NUMBER(10) PRIMARY KEY,
                    n12_2  NUMBER(12,2),
                    nplain NUMBER,
                    bd     BINARY_DOUBLE,
                    d      DATE,
                    ts     TIMESTAMP(6),
                    tstz   TIMESTAMP(6) WITH TIME ZONE,
                    tsltz  TIMESTAMP(6) WITH LOCAL TIME ZONE,
                    c      CHAR(5),
                    v      VARCHAR2(20),
                    cl     CLOB,
                    r      RAW(4)
                )", "types",
                @"INSERT INTO types VALUES (1, 1234.56, 7.25, 3.25,
                    TO_DATE('2026-12-14 10:11:12', 'YYYY-MM-DD HH24:MI:SS'),
                    TO_TIMESTAMP('2026-12-14 10:11:12.123456', 'YYYY-MM-DD HH24:MI:SS.FF6'),
                    TO_TIMESTAMP_TZ('2026-12-14 10:11:12.123456 +02:00', 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM'),
                    TO_TIMESTAMP_TZ('2026-12-14 10:11:12.123456 +00:00', 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM'),
                    'ab', 'text', 'clob text', HEXTORAW('CAFEBABE'))");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-types", sqlCs.Name, schemaName, "TYPES", "Types", new List<string> { "ID" },
                "ID", "N12_2", "NPLAIN", "BD", "D", "TS", "TSTZ", "TSLTZ", "C", "V", "CL", "R");
            AddCdcSink(store, config);

            var doc = await WaitForSinkDocumentAsync<TypesDoc>(store, config.Name, "Types/1");

            // NUMBER(12,2) is a decimal, not the double the driver would return for it
            Assert.Equal(1234.56m, doc.N12_2);
            Assert.Equal(7.25m, doc.NPLAIN);
            Assert.Equal(3.25, doc.BD);
            Assert.Equal(new DateTime(2026, 12, 14, 10, 11, 12), doc.D);
            Assert.Equal(new DateTime(2026, 12, 14, 10, 11, 12).AddTicks(1234560), doc.TS);
            // TIMESTAMP WITH TIME ZONE is stored in UTC, so 10:11 at +02:00 becomes 08:11
            Assert.Equal(new DateTime(2026, 12, 14, 8, 11, 12, DateTimeKind.Utc).AddTicks(1234560), doc.TSTZ.ToUniversalTime());
            // WITH LOCAL TIME ZONE is in UTC too, not in this machine's time zone
            Assert.Equal(new DateTime(2026, 12, 14, 10, 11, 12, DateTimeKind.Utc).AddTicks(1234560), doc.TSLTZ.ToUniversalTime());
            // CHAR keeps its trailing spaces
            Assert.Equal("ab   ", doc.C);
            Assert.Equal("text", doc.V);
            Assert.Equal("clob text", doc.CL);
            Assert.Equal(Convert.ToBase64String(new byte[] { 0xCA, 0xFE, 0xBA, 0xBE }), doc.R);
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughATwoColumnKey()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore(new Options
            {
                // two rows per page, so the five rows take three pages and the keyset predicate is used
                ModifyDatabaseRecord = record => record.Settings[RavenConfiguration.GetKey(x => x.CdcSink.MaxBatchSize)] = "2"
            });

            CreateTable(ownerConnectionString,
                "CREATE TABLE keyed (a NUMBER(10) NOT NULL, b VARCHAR2(10) NOT NULL, x VARCHAR2(10), CONSTRAINT keyed_pk PRIMARY KEY (a, b))", "keyed",
                "INSERT INTO keyed VALUES (1, 'a', 'r1')",
                "INSERT INTO keyed VALUES (1, 'b', 'r2')",
                "INSERT INTO keyed VALUES (2, 'a', 'r3')",
                "INSERT INTO keyed VALUES (2, 'b', 'r4')",
                "INSERT INTO keyed VALUES (3, 'a', 'r5')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-keyset", sqlCs.Name, schemaName, "KEYED", "Keyed", new List<string> { "A", "B" }, "A", "B", "X");
            AddCdcSink(store, config);

            Assert.Equal(5, await WaitForDocumentCountAsync(store, "Keyed", 5));
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_NoPrimaryKey_UsesNotNullUniqueKey()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore(new Options
            {
                ModifyDatabaseRecord = record => record.Settings[RavenConfiguration.GetKey(x => x.CdcSink.MaxBatchSize)] = "2"
            });

            CreateTable(ownerConnectionString,
                "CREATE TABLE items (id NUMBER(10) NOT NULL, name VARCHAR2(50) NOT NULL, CONSTRAINT uq_items_id UNIQUE (id))", "items",
                "INSERT INTO items VALUES (1, 'Alpha')",
                "INSERT INTO items VALUES (2, 'Beta')",
                "INSERT INTO items VALUES (3, 'Gamma')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-unique-key", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);

            Assert.Equal("Alpha", (await WaitForSinkDocumentAsync<NamedDoc>(store, config.Name, "Items/1")).NAME);
            Assert.Equal("Gamma", (await WaitForSinkDocumentAsync<NamedDoc>(store, config.Name, "Items/3")).NAME);
        }

        /// <summary>
        /// A primary key declared RELY DISABLE NOVALIDATE, as data warehouses do, is not enforced, and here three rows share a
        /// value. Paging by it would skip a row at a page break, so the reader takes the NOT NULL unique key instead.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_DisabledPrimaryKey_UsesNotNullUniqueKey()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore(new Options
            {
                ModifyDatabaseRecord = record => record.Settings[RavenConfiguration.GetKey(x => x.CdcSink.MaxBatchSize)] = "2"
            });

            CreateTable(ownerConnectionString,
                "CREATE TABLE items (code NUMBER(10) NOT NULL, id NUMBER(10) NOT NULL, name VARCHAR2(50) NOT NULL, " +
                "CONSTRAINT pk_items PRIMARY KEY (code) RELY DISABLE NOVALIDATE, CONSTRAINT uq_items_id UNIQUE (id))", "items",
                "INSERT INTO items VALUES (1, 1, 'Alpha')",
                "INSERT INTO items VALUES (1, 2, 'Beta')",
                "INSERT INTO items VALUES (1, 3, 'Gamma')",
                "INSERT INTO items VALUES (2, 4, 'Delta')",
                "INSERT INTO items VALUES (2, 5, 'Epsilon')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-disabled-pk", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "CODE", "NAME");
            AddCdcSink(store, config);

            var count = await WaitForDocumentCountAsync(store, "Items", 5, timeoutMs: 60_000);
            Assert.True(count == 5, $"expected 5 documents after the first copy, found {count}");
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_NoPrimaryKeyOrNotNullUniqueKey_Faults()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            // Neither a unique key on a nullable column nor a function-based unique index is safe to page by. The index below
            // also lists a hidden column, and a reader that skipped it would take it for a unique key on NAME alone.
            CreateTable(ownerConnectionString,
                "CREATE TABLE items (id NUMBER(10) NOT NULL, name VARCHAR2(50) NOT NULL, code VARCHAR2(10), CONSTRAINT uq_items_code UNIQUE (code))", "items",
                "INSERT INTO items VALUES (1, 'Alpha', NULL)",
                "INSERT INTO items VALUES (2, 'Beta', NULL)");
            ExecuteOracle(ownerConnectionString, "CREATE UNIQUE INDEX items_fn_ix ON items (UPPER(name), name)");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-no-key", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);

            var fault = await WaitForProcessFaultAsync(store, config.Name);
            Assert.IsType<Raven.Server.Documents.CdcSink.CdcSinkFaultedException>(fault);
            Assert.Contains("neither a primary key nor a NOT-NULL unique key", fault.Message);
        }

        /// <summary>
        /// Paging by a key that is not a number or text. The key of a page's last row goes back to Oracle in the column's own type,
        /// negative intervals included, which come first.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks, Requires = RavenServiceRequirement.OracleSqlCdc)]
        [InlineData("DATE", "DATE '2026-01-01'", "TO_DATE('2026-01-01 00:00:01', 'YYYY-MM-DD HH24:MI:SS')", "DATE '2026-02-03'", "DATE '1999-12-31'", "DATE '2026-02-04'")]
        [InlineData("INTERVAL DAY(2) TO SECOND(6)", "INTERVAL '1 00:00:00' DAY TO SECOND", "INTERVAL '2 00:00:00' DAY TO SECOND",
            "INTERVAL '4 01:02:03.5' DAY TO SECOND", "INTERVAL '-1 00:00:00' DAY TO SECOND", "INTERVAL '-3 04:05:06.7' DAY TO SECOND")]
        [InlineData("INTERVAL YEAR(2) TO MONTH", "INTERVAL '0-1' YEAR TO MONTH", "INTERVAL '0-2' YEAR TO MONTH", "INTERVAL '1-2' YEAR TO MONTH",
            "INTERVAL '-1-0' YEAR TO MONTH", "INTERVAL '-2-3' YEAR TO MONTH")]
        public async Task InitialLoad_PagesThroughADateOrIntervalKey(string keyType, params string[] keysSql)
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore(new Options
            {
                ModifyDatabaseRecord = record => record.Settings[RavenConfiguration.GetKey(x => x.CdcSink.MaxBatchSize)] = "2"
            });

            var inserts = new string[keysSql.Length];
            for (var i = 0; i < keysSql.Length; i++)
                inserts[i] = $"INSERT INTO items VALUES ({i + 1}, 'row {i + 1}', {keysSql[i]})";
            CreateTable(ownerConnectionString, $"CREATE TABLE items (id NUMBER(10) NOT NULL, name VARCHAR2(50), k {keyType} PRIMARY KEY)", "items", inserts);

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-key-by-type", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);

            // ends only when the page after the last row comes back empty
            await WaitForCdcInitialLoadAsync(store, config.Name);
            using var session = store.OpenAsyncSession();
            for (var i = 1; i <= keysSql.Length; i++)
                Assert.Equal($"row {i}", (await session.LoadAsync<NamedDoc>($"Items/{i}"))?.NAME);
        }

        /// <summary>
        /// The reader keeps 7 digits of a second's fraction and 28 digits of a number. With more in the key, the last row would be
        /// read again without end, so the task must fault and name the key.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks, Requires = RavenServiceRequirement.OracleSqlCdc)]
        [InlineData("TIMESTAMP(9)", "TIMESTAMP '2026-01-01 10:00:00.123456789'", "2026-01-01 10:00:00.123456789")]
        [InlineData("TIMESTAMP(8) WITH LOCAL TIME ZONE", "TIMESTAMP '2026-01-01 10:00:00.12345678 +00:00'", "2026-01-01 10:00:00.123456780")]
        [InlineData("INTERVAL DAY(2) TO SECOND(9)", "INTERVAL '1 02:03:04.123456789' DAY TO SECOND(9)", "02:03:04.123456789")]
        [InlineData("NUMBER", "0.12345678901234567890123456789012", "0.12345678901234567890123456789012")]
        public async Task InitialLoad_KeyWithMoreDigitsThanTheReaderKeeps_Faults(string keyType, string keySql, string shownKey)
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, $"CREATE TABLE items (id NUMBER(10) NOT NULL, name VARCHAR2(50), k {keyType} PRIMARY KEY)", "items",
                $"INSERT INTO items VALUES (1, 'Alpha', {keySql})");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-too-precise-key", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);

            var fault = await WaitForProcessFaultAsync(store, config.Name);
            Assert.IsType<Raven.Server.Documents.CdcSink.CdcSinkFaultedException>(fault);
            Assert.Contains($"Table {schemaName}.ITEMS has a row whose key column 'K' is ", fault.Message);
            Assert.Contains($"{shownKey}. The CDC Sink reads rows by this key", fault.Message);

            using var session = store.OpenAsyncSession();
            Assert.Null(await session.LoadAsync<NamedDoc>("Items/1"));
        }

        /// <summary>
        /// The catalog hides a table the login cannot read, so it looks like a table with no key. The error must name the
        /// missing grant instead, and the table must load once the DBA grants it.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_TableTheLoginCannotRead_NamesTheGrant_AndCopiesItOnceGranted()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            // not CreateTable, which would grant SELECT to the CDC login
            ExecuteOracle(ownerConnectionString, "CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, total NUMBER(12,2))");
            ExecuteOracle(ownerConnectionString, "INSERT INTO orders VALUES (10, 9.99)");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-no-grant", sqlCs.Name, schemaName, "ORDERS", "Orders", new List<string> { "ID" }, "ID", "TOTAL");
            AddCdcSink(store, config);

            // the error repeats on every retry, so we still catch the next one though the task has already started
            var error = (await (await WaitForNextProcessError(store, config.Name)).WaitAsync(TimeSpan.FromSeconds(60))).ToString();
            Assert.Contains($"cannot read table '{schemaName}.ORDERS' (ORA-00942", error);
            Assert.Contains($"GRANT SELECT ON \"{schemaName}\".\"ORDERS\" TO \"{OracleCdcLoginName}\";", error);
            Assert.DoesNotContain("neither a primary key", error);

            ExecuteOracle(ownerConnectionString, $"GRANT SELECT ON orders TO {OracleCdcLoginName}");
            var order = await WaitForSinkDocumentAsync<TotalDoc>(store, config.Name, "Orders/10");
            Assert.Equal(9.99m, order.TOTAL);
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_TooPreciseNumberIsRoundedTo28Digits()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            // A plain NUMBER keeps 1/3 to 40 digits, but a .NET decimal holds 28 to 29
            CreateTable(ownerConnectionString, "CREATE TABLE nums (id NUMBER(10) PRIMARY KEY, n NUMBER)", "nums",
                "INSERT INTO nums VALUES (1, 1/3)",
                "INSERT INTO nums VALUES (2, 79228162514264337593543950335)");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-precise", sqlCs.Name, schemaName, "NUMS", "Nums", new List<string> { "ID" }, "ID", "N");
            AddCdcSink(store, config);

            Assert.Equal(0.3333333333333333333333333333m, (await WaitForSinkDocumentAsync<NumberDoc>(store, config.Name, "Nums/1")).N);
            // the largest decimal fits exactly, without rounding
            Assert.Equal(decimal.MaxValue, (await WaitForSinkDocumentAsync<NumberDoc>(store, config.Name, "Nums/2")).N);
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_NumberTooBigForDecimal_StopsWithAnError()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE nums (id NUMBER(10) PRIMARY KEY, n NUMBER)", "nums",
                "INSERT INTO nums VALUES (1, 1e30)");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-too-big", sqlCs.Name, schemaName, "NUMS", "Nums", new List<string> { "ID" }, "ID", "N");
            AddCdcSink(store, config);

            // the error repeats on every retry, so we still catch the next one though the task has already started
            var error = await (await WaitForNextProcessError(store, config.Name)).WaitAsync(TimeSpan.FromSeconds(60));
            Assert.Contains("too big for a .NET decimal", error.ToString());
        }

        /// <summary>
        /// A column the mapping leaves out is not converted, so a type the driver cannot give us, or a NUMBER too big for a
        /// decimal, does not fail the load of its table. The live reader does not read the column either.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks, Requires = RavenServiceRequirement.OracleSqlCdc)]
        [InlineData("MDSYS.SDO_GEOMETRY", "MDSYS.SDO_GEOMETRY(2001, NULL, MDSYS.SDO_POINT_TYPE(1, 2, NULL), NULL, NULL)")]
        [InlineData("NUMBER", "1e30")]
        public async Task InitialLoad_UnmappedColumnWeCannotRead_DoesNotFailTheTable(string columnType, string value)
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, $"CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50), extra {columnType})", "items",
                $"INSERT INTO items VALUES (1, 'copied', {value})");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-unmapped-unreadable", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);

            Assert.Equal("copied", (await WaitForSinkDocumentAsync<NamedDoc>(store, config.Name, "Items/1")).NAME);

            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, $"INSERT INTO items VALUES (2, 'live', {value})", "Items/2");
            Assert.Equal("live", (await WaitForSinkDocumentAsync<NamedDoc>(store, config.Name, "Items/2")).NAME);
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_StartingPointIsNotAfterAnOpenTransaction()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))", "items",
                "INSERT INTO items VALUES (1, 'committed')");

            // A transaction left open during the initial load. Its insert is already in the redo log but not committed, so
            // the initial load cannot see it, and the starting SCN must not be past its first change.
            await using var open = new OracleConnection(ownerConnectionString);
            await open.OpenAsync();
            var transaction = open.BeginTransaction();
            await using (var insert = new OracleCommand("INSERT INTO items VALUES (2, 'open')", open) { Transaction = transaction })
                await insert.ExecuteNonQueryAsync();

            string pdb;
            await using (var cmd = new OracleCommand("SELECT SYS_CONTEXT('USERENV', 'CON_NAME') FROM DUAL", open))
                pdb = Convert.ToString(await cmd.ExecuteScalarAsync());

            decimal openTransactionStart;
            await using (var admin = new OracleConnection(OracleConnectionString.Instance.VerifiedConnectionString.Value))
            {
                await admin.OpenAsync();
                await using (var cmd = new OracleCommand($"ALTER SESSION SET CONTAINER = \"{pdb}\"", admin))
                    await cmd.ExecuteNonQueryAsync();
                await using (var cmd = new OracleCommand(
                                 $"SELECT T.START_SCN FROM V$TRANSACTION T JOIN V$SESSION S ON S.TADDR = T.ADDR WHERE S.USERNAME = '{schemaName}'", admin))
                    openTransactionStart = Convert.ToDecimal(await cmd.ExecuteScalarAsync());
            }

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-open-transaction", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            using (var session = store.OpenSession())
            {
                Assert.Equal("committed", session.Load<NamedDoc>("Items/1").NAME);
                Assert.Null(session.Load<NamedDoc>("Items/2"));

                var state = session.Load<CdcSinkTaskState>(CdcSinkTaskState.GetDocumentId(config.Name));
                Assert.NotNull(state?.LastLsn);
                Assert.True(decimal.Parse(state.LastLsn) <= openTransactionStart,
                    $"starting point {state.LastLsn} is after the open transaction's first change {openTransactionStart}");
            }

            transaction.Rollback();
        }

        /// <summary>
        /// Loads seven rows two to a page, ordered by the given key, and checks that each arrives once. A repeated or skipped row
        /// means the keyset predicate compared the key wrongly. The document id comes from DOC_ID, a separate unique column.
        /// </summary>
        private async Task PagesThroughAKey(string keyColumnsDdl, string[] keyColumns, string[] keyValuesSql, bool mapTheKey = true)
        {
            Assert.Equal(7, keyValuesSql.Length);
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore(new Options
            {
                ModifyDatabaseRecord = record => record.Settings[RavenConfiguration.GetKey(x => x.CdcSink.MaxBatchSize)] = "2"
            });

            var inserts = new List<string>();
            for (var i = 0; i < keyValuesSql.Length; i++)
                inserts.Add($"INSERT INTO paged (doc_id, {string.Join(", ", keyColumns)}, label) VALUES ({i + 1}, {keyValuesSql[i]}, 'r{i + 1}')");

            CreateTable(ownerConnectionString,
                $"CREATE TABLE paged (doc_id NUMBER(10) NOT NULL, {keyColumnsDdl}, label VARCHAR2(20), CONSTRAINT paged_uq UNIQUE (doc_id), CONSTRAINT paged_pk PRIMARY KEY ({string.Join(", ", keyColumns)}))",
                "paged", inserts.ToArray());

            var mapped = new List<string> { "DOC_ID" };
            if (mapTheKey)
            {
                foreach (var column in keyColumns)
                    mapped.Add(column.ToUpperInvariant());
            }
            mapped.Add("LABEL");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-paging", sqlCs.Name, schemaName, "PAGED", "Paged", new List<string> { "DOC_ID" }, mapped.ToArray());
            AddCdcSink(store, config);

            var count = await WaitForDocumentCountAsync(store, "Paged", 7, timeoutMs: 90_000);
            var process = await GetProcessAsync(store, config.Name);
            var diagnostics = $"IsFaulted={process?.IsFaulted}, LastProcessException={process?.LastProcessException?.ToString() ?? "(none)"}";
            Assert.True(count == 7, $"expected 7 documents after the first copy, found {count}. {diagnostics}");

            // the initial load ends only when the page after the last row comes back empty
            await WaitForCdcInitialLoadAsync(store, config.Name);

            var keyTexts = new HashSet<string>();
            using var commands = store.Commands();
            for (var i = 1; i <= 7; i++)
            {
                var doc = (await commands.GetAsync($"Paged/{i}"))?.BlittableJson;
                Assert.True(doc != null, $"Paged/{i} is missing. {diagnostics}");
                doc.TryGet("LABEL", out string label);
                Assert.Equal($"r{i}", label);
                if (mapTheKey == false)
                {
                    foreach (var column in keyColumns)
                        Assert.False(doc.TryGet(column.ToUpperInvariant(), out object _), $"Paged/{i} holds the unmapped key column {column}");
                    continue;
                }

                var parts = new List<string>();
                foreach (var column in keyColumns)
                {
                    doc.TryGet(column.ToUpperInvariant(), out object value);
                    parts.Add(value?.ToString());
                }
                keyTexts.Add(string.Join("|", parts));
            }

            if (mapTheKey)
                Assert.Equal(7, keyTexts.Count);
        }

        /// <summary>The paging key is read for the next page even when the mapping leaves it out of the document.</summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughAKeyTheMappingLeavesOut() => await PagesThroughAKey("k NUMBER(10) NOT NULL", new[] { "k" }, new[]
        {
            "70", "10", "50", "20", "60", "30", "40"
        }, mapTheKey: false);

        /// <summary>A DATE key with values a second and a day apart, so a page can end between two close values.</summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughADateKey() => await PagesThroughAKey("k DATE NOT NULL", new[] { "k" }, new[]
        {
            DateLiteral("2026-01-01 10:00:00"), DateLiteral("2026-01-01 10:00:01"), DateLiteral("2026-01-02 10:00:00"), DateLiteral("2025-12-31 23:59:59"),
            DateLiteral("2026-01-01 00:00:00"), DateLiteral("2026-06-15 12:30:45"), DateLiteral("2026-01-01 10:00:02")
        });

        /// <summary>
        /// A CHAR(5) key with shorter values, which Oracle pads with spaces. Values such as 'a' and 'ab' must keep their order
        /// across a page boundary.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughACharKey() => await PagesThroughAKey("k CHAR(5) NOT NULL", new[] { "k" }, new[]
        {
            "'a'", "'ab'", "'abc'", "'abcd'", "'abcde'", "'b'", "'B'"
        });

        /// <summary>An NVARCHAR2 key with Hebrew and accented values next to an ASCII one.</summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughANvarcharKey() => await PagesThroughAKey("k NVARCHAR2(20) NOT NULL", new[] { "k" }, new[]
        {
            @"UNISTR('\05D0')", @"UNISTR('\05D0\05D1')", @"UNISTR('\05D1')", @"UNISTR('\05E9\05DC\05D5\05DD')", @"UNISTR('\00E9')", "'abc'", @"UNISTR('\05D0\05D0')"
        });

        /// <summary>
        /// A BINARY_DOUBLE key. Most of its values have no exact decimal text, so the key carried from a page's last row must
        /// still compare exactly.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughABinaryDoubleKey() => await PagesThroughAKey("k BINARY_DOUBLE NOT NULL", new[] { "k" }, new[]
        {
            "0.1d", "1e-5d", "12345678.9012345d", "-3.5d", "0d", "1e10d", "-0.25d"
        });

        /// <summary>
        /// A RAW(16) key, the usual Oracle type for a GUID (SYS_GUID()). The key carried from a page's last row must keep its
        /// bytes, including those above 0x7F, so Oracle compares them in byte order.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughARawKey() => await PagesThroughAKey("k RAW(16) NOT NULL", new[] { "k" }, new[]
        {
            "HEXTORAW('A1B2C3D4E5F60718293A4B5C6D7E8F90')", "HEXTORAW('00000000000000000000000000000001')", "HEXTORAW('80000000000000000000000000000000')",
            "HEXTORAW('FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF')", "HEXTORAW('00000000000000000000000000000002')", "HEXTORAW('7F000000000000000000000000000000')",
            "HEXTORAW('FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFE')"
        });

        /// <summary>A NUMBER(20,5) key, held as a decimal, with fractions, a negative value and a whole number.</summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughANumberKey() => await PagesThroughAKey("k NUMBER(20,5) NOT NULL", new[] { "k" }, new[]
        {
            "0.1", "1.5", "10.25", "100000.12345", "-2.5", "3", "0.00001"
        });

        /// <summary>
        /// A DATE and CHAR(5) key with rows that share a date and differ in the text, so the pages must order by the date and
        /// then the text.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughADateAndCharKey() => await PagesThroughAKey("k1 DATE NOT NULL, k2 CHAR(5) NOT NULL", new[] { "k1", "k2" }, new[]
        {
            DateLiteral("2026-01-01 00:00:00") + ", 'a'", DateLiteral("2026-01-01 00:00:00") + ", 'ab'", DateLiteral("2026-01-01 00:00:00") + ", 'b'",
            DateLiteral("2026-01-02 00:00:00") + ", 'a'", DateLiteral("2025-12-31 00:00:00") + ", 'zz'", DateLiteral("2026-01-01 00:00:00") + ", 'B'",
            DateLiteral("2026-01-02 00:00:00") + ", 'abcde'"
        });

        /// <summary>
        /// A TIMESTAMP(6) key with rows a microsecond apart. The key of a page's last row is kept as text, and if that text drops
        /// the fraction of a second, every page repeats the last second's rows and the initial load never ends.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughATimestampKey() => await PagesThroughAKey("k TIMESTAMP(6) NOT NULL", new[] { "k" }, new[]
        {
            TimestampLiteral("2026-01-01 10:00:00.000001"), TimestampLiteral("2026-01-01 10:00:00.000002"), TimestampLiteral("2026-01-01 10:00:00.500000"),
            TimestampLiteral("2026-01-01 10:00:01.000000"), TimestampLiteral("2025-12-31 23:59:59.999999"), TimestampLiteral("2026-01-01 10:00:00.999999"),
            TimestampLiteral("2026-06-15 12:30:45.123457")
        });

        /// <summary>
        /// A TIMESTAMP(9) key whose values use 7 fraction digits, which is all the reader keeps. It works, because only a value
        /// with more is refused.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughATimestamp9KeyWithSevenFractionDigits() => await PagesThroughAKey("k TIMESTAMP(9) NOT NULL", new[] { "k" }, new[]
        {
            "TIMESTAMP '2026-01-01 10:00:00.0000001'", "TIMESTAMP '2026-01-01 10:00:00.0000002'", "TIMESTAMP '2026-01-01 10:00:00.5000000'",
            "TIMESTAMP '2026-01-01 10:00:01.0000000'", "TIMESTAMP '2025-12-31 23:59:59.9999999'", "TIMESTAMP '2026-01-01 10:00:00.9999999'",
            "TIMESTAMP '2026-06-15 12:30:45.1234567'"
        });

        /// <summary>
        /// A TIMESTAMP(6) WITH LOCAL TIME ZONE key, read in UTC. TIMESTAMP WITH TIME ZONE needs no test, because
        /// Oracle does not allow it in a primary or unique key (ORA-02329).
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughATimestampWithLocalTimeZoneKey() => await PagesThroughAKey("k TIMESTAMP(6) WITH LOCAL TIME ZONE NOT NULL", new[] { "k" }, new[]
        {
            TimestampLiteral("2026-01-01 10:00:00.000001"), TimestampLiteral("2026-01-01 10:00:00.000002"), TimestampLiteral("2026-01-01 10:00:00.500000"),
            TimestampLiteral("2026-01-01 10:00:01.000000"), TimestampLiteral("2025-12-31 23:59:59.999999"), TimestampLiteral("2026-01-01 10:00:00.999999"),
            TimestampLiteral("2026-06-15 12:30:45.123457")
        });

        /// <summary>
        /// A NUMBER and TIMESTAMP(6) key, like an event table keyed by device and time, with one device's rows a microsecond apart.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughANumberAndTimestampKey() => await PagesThroughAKey("k1 NUMBER(10) NOT NULL, k2 TIMESTAMP(6) NOT NULL", new[] { "k1", "k2" }, new[]
        {
            "1, " + TimestampLiteral("2026-01-01 10:00:00.000001"), "1, " + TimestampLiteral("2026-01-01 10:00:00.000002"), "1, " + TimestampLiteral("2026-01-01 10:00:00.500000"),
            "2, " + TimestampLiteral("2026-01-01 10:00:00.000001"), "2, " + TimestampLiteral("2025-12-31 23:59:59.999999"), "3, " + TimestampLiteral("2026-01-01 10:00:00.250000"),
            "3, " + TimestampLiteral("2026-01-01 10:00:00.250001")
        });

        private class TypesDoc
        {
            public string Id { get; set; }
            public decimal N12_2 { get; set; }
            public decimal NPLAIN { get; set; }
            public double BD { get; set; }
            public DateTime D { get; set; }
            public DateTime TS { get; set; }
            public DateTime TSTZ { get; set; }
            public DateTime TSLTZ { get; set; }
            public string C { get; set; }
            public string V { get; set; }
            public string CL { get; set; }
            public string R { get; set; }
        }

        private class NamedDoc
        {
            public string Id { get; set; }
            public string NAME { get; set; }
        }

        private class TotalDoc
        {
            public decimal TOTAL { get; set; }
        }

        private class NumberDoc
        {
            public string Id { get; set; }
            public decimal N { get; set; }
        }
    }
}
