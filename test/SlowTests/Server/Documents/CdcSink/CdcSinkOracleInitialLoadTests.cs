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
    /// Oracle first copy (initial load). Each test creates its schema before its store, so the store (and the CDC Sink
    /// task) is disposed first and the schema is dropped after it.
    /// </summary>
    [Collection(nameof(CdcSinkOracleTests))]
    public class CdcSinkOracleInitialLoadTests : CdcSinkOracleTestBase
    {
        public CdcSinkOracleInitialLoadTests(ITestOutputHelper output) : base(output)
        {
        }

        /// <summary>
        /// The .NET value the first copy stores for each Oracle type: NUMBER(12,2) and a plain NUMBER as decimal numbers (not the
        /// double the driver would return), BINARY_DOUBLE as a double, DATE and TIMESTAMP as date and time, the two types WITH TIME
        /// ZONE in UTC, CHAR as stored (padded with spaces), CLOB as text and RAW as base64. The live reader must give the same value
        /// for each type, which <see cref="CdcSinkOracleLiveSyncTests.Streaming_EachTypeGivesTheSameValueAsTheFirstCopy"/> checks.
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
            // WITH TIME ZONE: to UTC (10:11 at +02:00 is 08:11 UTC)
            Assert.Equal(new DateTime(2026, 12, 14, 8, 11, 12, DateTimeKind.Utc).AddTicks(1234560), doc.TSTZ.ToUniversalTime());
            // WITH LOCAL TIME ZONE: in UTC, not in this machine's time zone
            Assert.Equal(new DateTime(2026, 12, 14, 10, 11, 12, DateTimeKind.Utc).AddTicks(1234560), doc.TSLTZ.ToUniversalTime());
            // CHAR keeps Oracle's padding, as stored
            Assert.Equal("ab   ", doc.C);
            Assert.Equal("text", doc.V);
            Assert.Equal("clob text", doc.CL);
            // RAW bytes are stored as base64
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

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_NoPrimaryKeyOrNotNullUniqueKey_Faults()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            // A unique key on a column that allows NULL, and a function-based unique index, are not safe to page by:
            // the function-based index lists a hidden column, and without it would look like a unique key on NAME alone.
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
        /// The catalog hides a table the login may not read, so such a table looks like a table with no key. The error must
        /// name the login and the missing grant instead, and the task must copy the table once the DBA grants it.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_TableTheLoginCannotRead_NamesTheGrant_AndCopiesItOnceGranted()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            // created without the grant to the CDC login
            ExecuteOracle(ownerConnectionString, "CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, total NUMBER(12,2))");
            ExecuteOracle(ownerConnectionString, "INSERT INTO orders VALUES (10, 9.99)");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-no-grant", sqlCs.Name, schemaName, "ORDERS", "Orders", new List<string> { "ID" }, "ID", "TOTAL");
            AddCdcSink(store, config);

            // the error repeats on every retry, so subscribing after the task started still sees the next one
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

            // Oracle keeps 1/3 with 40 digits in a plain NUMBER; .NET decimal holds 28 to 29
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

            // the error repeats on every retry, so subscribing after the task started still sees the next one
            var error = await (await WaitForNextProcessError(store, config.Name)).WaitAsync(TimeSpan.FromSeconds(60));
            Assert.Contains("too big for a .NET decimal", error.ToString());
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_StartingPointIsNotAfterAnOpenTransaction()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))", "items",
                "INSERT INTO items VALUES (1, 'committed')");

            // A transaction left open while the copy runs: its insert is in the redo log already, but not committed,
            // so the copy cannot see it. The starting point must not be after its first change.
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
        /// Seven rows are copied two to a page, keyed by the given column or columns, and every row must arrive exactly once with
        /// its own key: a page boundary that repeats or skips a row means the keyset predicate (the key greater than the last one
        /// of the page before) compared the key wrongly. Then the first copy has to end, which it does only when the page after
        /// the last row is empty. The document id comes from DOC_ID, a separate unique column.
        /// </summary>
        private async Task PagesThroughAKey(string keyColumnsDdl, string[] keyColumns, string[] keyValuesSql)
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
            foreach (var column in keyColumns)
                mapped.Add(column.ToUpperInvariant());
            mapped.Add("LABEL");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("oracle-paging", sqlCs.Name, schemaName, "PAGED", "Paged", new List<string> { "DOC_ID" }, mapped.ToArray());
            AddCdcSink(store, config);

            var count = await WaitForDocumentCountAsync(store, "Paged", 7, timeoutMs: 90_000);
            var process = await GetProcessAsync(store, config.Name);
            var diagnostics = $"IsFaulted={process?.IsFaulted}, LastProcessException={process?.LastProcessException?.ToString() ?? "(none)"}";
            Assert.True(count == 7, $"expected 7 documents after the first copy, found {count}. {diagnostics}");

            // and the first copy ends: the page after the last row has to come back empty
            await WaitForCdcInitialLoadAsync(store, config.Name);

            var keyTexts = new HashSet<string>();
            using var commands = store.Commands();
            for (var i = 1; i <= 7; i++)
            {
                var doc = (await commands.GetAsync($"Paged/{i}"))?.BlittableJson;
                Assert.True(doc != null, $"Paged/{i} is missing. {diagnostics}");
                doc.TryGet("LABEL", out string label);
                Assert.Equal($"r{i}", label);
                var parts = new List<string>();
                foreach (var column in keyColumns)
                {
                    doc.TryGet(column.ToUpperInvariant(), out object value);
                    parts.Add(value?.ToString());
                }
                keyTexts.Add(string.Join("|", parts));
            }

            Assert.Equal(7, keyTexts.Count);
        }

        /// <summary>
        /// The first copy paged by a DATE key, with values that differ by a second and by a day, so a page that ends between two
        /// near values must not repeat or skip a row (see <see cref="PagesThroughAKey"/>).
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughADateKey() => await PagesThroughAKey("k DATE NOT NULL", new[] { "k" }, new[]
        {
            DateLiteral("2026-01-01 10:00:00"), DateLiteral("2026-01-01 10:00:01"), DateLiteral("2026-01-02 10:00:00"), DateLiteral("2025-12-31 23:59:59"),
            DateLiteral("2026-01-01 00:00:00"), DateLiteral("2026-06-15 12:30:45"), DateLiteral("2026-01-01 10:00:02")
        });

        /// <summary>
        /// The first copy paged by a CHAR(5) key whose values are shorter than 5 characters. The table pads them with spaces, and
        /// values such as 'a' and 'ab' (one the start of the other) must keep their order across a page boundary (see
        /// <see cref="PagesThroughAKey"/>).
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughACharKey() => await PagesThroughAKey("k CHAR(5) NOT NULL", new[] { "k" }, new[]
        {
            "'a'", "'ab'", "'abc'", "'abcd'", "'abcde'", "'b'", "'B'"
        });

        /// <summary>
        /// The first copy paged by an NVARCHAR2 key with non-ASCII values (Hebrew letters, an accented letter) next to an ASCII
        /// one (see <see cref="PagesThroughAKey"/>).
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughANvarcharKey() => await PagesThroughAKey("k NVARCHAR2(20) NOT NULL", new[] { "k" }, new[]
        {
            @"UNISTR('\05D0')", @"UNISTR('\05D0\05D1')", @"UNISTR('\05D1')", @"UNISTR('\05E9\05DC\05D5\05DD')", @"UNISTR('\00E9')", "'abc'", @"UNISTR('\05D0\05D0')"
        });

        /// <summary>
        /// The first copy paged by a BINARY_DOUBLE key, a binary floating-point value that has no exact decimal text, so the key
        /// taken from the last row of a page must find the next row exactly (see <see cref="PagesThroughAKey"/>).
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughABinaryDoubleKey() => await PagesThroughAKey("k BINARY_DOUBLE NOT NULL", new[] { "k" }, new[]
        {
            "0.1d", "1e-5d", "12345678.9012345d", "-3.5d", "0d", "1e10d", "-0.25d"
        });

        /// <summary>
        /// The first copy paged by a NUMBER(20,5) key, which the reader holds as a decimal number, with fractions, a negative
        /// value and a whole number (see <see cref="PagesThroughAKey"/>).
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughANumberKey() => await PagesThroughAKey("k NUMBER(20,5) NOT NULL", new[] { "k" }, new[]
        {
            "0.1", "1.5", "10.25", "100000.12345", "-2.5", "3", "0.00001"
        });

        /// <summary>
        /// The first copy paged by a key of two columns of different types, a DATE and a CHAR(5): the pages must order by the
        /// first column and then the second, with rows that share the date and differ in the text (see
        /// <see cref="PagesThroughAKey"/>).
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughADateAndCharKey() => await PagesThroughAKey("k1 DATE NOT NULL, k2 CHAR(5) NOT NULL", new[] { "k1", "k2" }, new[]
        {
            DateLiteral("2026-01-01 00:00:00") + ", 'a'", DateLiteral("2026-01-01 00:00:00") + ", 'ab'", DateLiteral("2026-01-01 00:00:00") + ", 'b'",
            DateLiteral("2026-01-02 00:00:00") + ", 'a'", DateLiteral("2025-12-31 00:00:00") + ", 'zz'", DateLiteral("2026-01-01 00:00:00") + ", 'B'",
            DateLiteral("2026-01-02 00:00:00") + ", 'abcde'"
        });

        /// <summary>
        /// The first copy paged by a TIMESTAMP(6) key, with rows a microsecond apart inside one second and the last row not on
        /// a whole second. The key of a page's last row is kept as text, and a date and time's plain text has no fraction of a
        /// second: asked for the rows after that, Oracle returns the last second's rows again, the last row included, so no
        /// page is ever empty and the first copy never ends (see <see cref="PagesThroughAKey"/>).
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughATimestampKey() => await PagesThroughAKey("k TIMESTAMP(6) NOT NULL", new[] { "k" }, new[]
        {
            TimestampLiteral("2026-01-01 10:00:00.000001"), TimestampLiteral("2026-01-01 10:00:00.000002"), TimestampLiteral("2026-01-01 10:00:00.500000"),
            TimestampLiteral("2026-01-01 10:00:01.000000"), TimestampLiteral("2025-12-31 23:59:59.999999"), TimestampLiteral("2026-01-01 10:00:00.999999"),
            TimestampLiteral("2026-06-15 12:30:45.123457")
        });

        /// <summary>
        /// The same with a TIMESTAMP WITH LOCAL TIME ZONE key, which the first copy reads in UTC. (Oracle does not allow a
        /// TIMESTAMP WITH TIME ZONE column in a primary or unique key, ORA-02329, so that type cannot be a paging key.)
        /// See <see cref="PagesThroughAKey"/>.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task InitialLoad_PagesThroughATimestampWithLocalTimeZoneKey() => await PagesThroughAKey("k TIMESTAMP(6) WITH LOCAL TIME ZONE NOT NULL", new[] { "k" }, new[]
        {
            TimestampLiteral("2026-01-01 10:00:00.000001"), TimestampLiteral("2026-01-01 10:00:00.000002"), TimestampLiteral("2026-01-01 10:00:00.500000"),
            TimestampLiteral("2026-01-01 10:00:01.000000"), TimestampLiteral("2025-12-31 23:59:59.999999"), TimestampLiteral("2026-01-01 10:00:00.999999"),
            TimestampLiteral("2026-06-15 12:30:45.123457")
        });

        /// <summary>
        /// The first copy paged by a key of a NUMBER and a TIMESTAMP(6), as an event table keyed by device and time is: rows of
        /// one device a microsecond apart, and the last row not on a whole second (see <see cref="PagesThroughAKey"/>).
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
