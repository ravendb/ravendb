using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using Oracle.ManagedDataAccess.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Server.Config;
using Raven.Server.Documents.TasksErrors;
using Raven.Server.NotificationCenter.Notifications;
using Tests.Infrastructure;
using Tests.Infrastructure.ConnectionString;
using Xunit;
using DisposableAction = Raven.Client.Util.DisposableAction;

namespace SlowTests.Server.Documents.CdcSink
{
    /// <summary>
    /// Oracle CDC resilience: the cases the other databases' resilience tests cover (<see cref="CdcSinkResiliencePostgresTests"/>,
    /// <see cref="CdcSinkResilienceSqlServerTests"/>, <see cref="CdcSinkResilienceMySqlTests"/>). Each test creates its schema before
    /// its store, so the store (and the CDC Sink task) is disposed first and the schema is dropped after it.
    /// </summary>
    [Collection(nameof(CdcSinkOracleTests))]
    public class CdcSinkResilienceOracleTests : CdcSinkOracleTestBase
    {
        public CdcSinkResilienceOracleTests(ITestOutputHelper output) : base(output)
        {
        }

        // ─────────────────────────────────────────────────────
        // Schema evolution
        // ─────────────────────────────────────────────────────

        /// <summary>
        /// Columns the task does not map, removed while it runs: the reader goes on without a restart or a fallback, as for
        /// PostgreSQL. Oracle removes a column two ways, DROP COLUMN and SET UNUSED (a logical drop DBAs use on large tables).
        /// The insert just before each removal is usually read after it, so it is read with the table's new shape.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_RemoveUnmappedColumn_NoInterruption()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString,
                "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, " +
                "unmapped_col VARCHAR2(200) DEFAULT 'ignore me', unused_col VARCHAR2(200) DEFAULT 'ignore me too')", "items",
                "INSERT INTO items (id, name) VALUES (1, 'Before')");

            // the re-read after the table change starts from these definitions (see StoreOracleLogDefinitions)
            StoreOracleLogDefinitions();

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            // only ID and NAME are mapped
            var config = OneTable("test-drop-unmapped", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO items (id, name) VALUES (100, 'live')", "Items/100");
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/1");

            ExecuteOracle(ownerConnectionString, @"
                BEGIN
                    INSERT INTO items (id, name) VALUES (2, 'Just Before Drop');
                    COMMIT;
                    EXECUTE IMMEDIATE 'ALTER TABLE items DROP COLUMN unmapped_col';
                    EXECUTE IMMEDIATE 'INSERT INTO items (id, name) VALUES (3, ''After Drop'')';
                    COMMIT;
                    EXECUTE IMMEDIATE 'INSERT INTO items (id, name) VALUES (4, ''Just Before Set Unused'')';
                    COMMIT;
                    EXECUTE IMMEDIATE 'ALTER TABLE items SET UNUSED COLUMN unused_col';
                    EXECUTE IMMEDIATE 'INSERT INTO items (id, name) VALUES (5, ''After Set Unused'')';
                    COMMIT;
                END;");

            Assert.Equal("Just Before Drop", (await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/2")).NAME);
            Assert.Equal("After Drop", (await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/3")).NAME);
            Assert.Equal("Just Before Set Unused", (await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/4")).NAME);
            Assert.Equal("After Set Unused", (await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/5")).NAME);

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            var process = db.CdcSinkLoader.Processes.FirstOrDefault(p => p.Name == config.Name);
            Assert.NotNull(process);
            Assert.Null(process.LastProcessException);
            Assert.Null(process.FallbackTime);
        }

        /// <summary>
        /// A mapped column's type changed while the task runs, and every row still arrives. Oracle changes a type in place by
        /// widening it with MODIFY (VARCHAR2 to CLOB is refused, ORA-22858): a longer VARCHAR2 and a NUMBER with more digits, with
        /// a row inserted just before and one just after each change. Each row after a change holds a value the old type could not.
        /// The reader goes on through each change, as PostgreSQL's does
        /// (<see cref="CdcSinkResiliencePostgresTests.SchemaEvolution_ChangeColumnType_ContinuesTransparently"/>): no error is
        /// recorded and the task does not restart. A longer VARCHAR2 is not a change for it (types are compared without their
        /// length). NUMBER(5) to NUMBER(10) is one, but the value is stored the same way, a whole number. NUMBER(10) to
        /// NUMBER(20) changes how it is stored, to a decimal number, so the reader raises a warning that names the column and
        /// both types, and still goes on. That last change is made only after the row before it has arrived: the reader compares
        /// the type it last read with the one the catalog shows, so two changes it reads together are followed as one.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_ChangeColumnType_ContinuesTransparently()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, qty NUMBER(5))", "items",
                "INSERT INTO items VALUES (1, 'Before', 1)");

            // the re-read after the table change starts from these definitions (see StoreOracleLogDefinitions)
            StoreOracleLogDefinitions();

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-type-change", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME", "QTY");
            AddCdcSink(store, config);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO items VALUES (100, 'live', 1)", "Items/100");
            await WaitForSinkDocumentAsync<QtyDoc>(store, config.Name, "Items/1");

            ExecuteOracle(ownerConnectionString, @"
                BEGIN
                    INSERT INTO items VALUES (2, 'Just Before Text Change', 2);
                    COMMIT;
                    EXECUTE IMMEDIATE 'ALTER TABLE items MODIFY (name VARCHAR2(4000))';
                    EXECUTE IMMEDIATE 'INSERT INTO items VALUES (3, ''' || RPAD('After Text Change ', 1000, 'x') || ''', 3)';
                    COMMIT;
                    EXECUTE IMMEDIATE 'INSERT INTO items VALUES (4, ''Just Before Number Change'', 99999)';
                    COMMIT;
                    EXECUTE IMMEDIATE 'ALTER TABLE items MODIFY (qty NUMBER(10))';
                    EXECUTE IMMEDIATE 'INSERT INTO items VALUES (5, ''After Number Change'', 1234567)';
                    COMMIT;
                END;");

            var row2 = await WaitForSinkDocumentAsync<QtyDoc>(store, config.Name, "Items/2");
            Assert.Equal("Just Before Text Change", row2.NAME);
            Assert.Equal(2, row2.QTY);

            var row3 = await WaitForSinkDocumentAsync<QtyDoc>(store, config.Name, "Items/3");
            Assert.Equal("After Text Change ".PadRight(1000, 'x'), row3.NAME);
            Assert.Equal(3, row3.QTY);

            Assert.Equal(99999, (await WaitForSinkDocumentAsync<QtyDoc>(store, config.Name, "Items/4")).QTY);

            var row5 = await WaitForSinkDocumentAsync<QtyDoc>(store, config.Name, "Items/5");
            Assert.Equal("After Number Change", row5.NAME);
            Assert.Equal(1234567, row5.QTY);

            // NUMBER(5) to NUMBER(10) left the stored value a whole number: no warning
            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            var warningKey = $"{Raven.Server.Documents.CdcSink.CdcSinkProcess.Tag}/{config.Name}/column-type-changed/{schemaName}.ITEMS/QTY";
            var warningId = AlertRaised.GetKey(AlertReason.CdcSink_Warning, warningKey);
            Assert.False(db.NotificationCenter.Exists(warningId));

            ExecuteOracle(ownerConnectionString, @"
                BEGIN
                    EXECUTE IMMEDIATE 'ALTER TABLE items MODIFY (qty NUMBER(20))';
                    EXECUTE IMMEDIATE 'INSERT INTO items VALUES (6, ''After Wider Number'', 12345678901234567)';
                    COMMIT;
                END;");

            Assert.Equal(12345678901234567, (await WaitForSinkDocumentAsync<QtyDoc>(store, config.Name, "Items/6")).QTY);

            // no error, no restart
            var process = db.CdcSinkLoader.Processes.FirstOrDefault(p => p.Name == config.Name);
            Assert.NotNull(process);
            Assert.Null(process.FallbackTime);
            Assert.Null(process.LastProcessException);
            Assert.Empty(db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name));

            // one warning, for the change that made the stored value a decimal number
            var warning = db.NotificationCenter.GetStoredMessage(warningId);
            Assert.NotNull(warning);
            Assert.Contains("'QTY'", warning);
            Assert.Contains("NUMBER(10,0) to NUMBER(20,0)", warning);
        }

        /// <summary>
        /// A mapped column that becomes a CLOB while the task runs. Oracle refuses to change a VARCHAR2 column to a CLOB in
        /// place (ORA-22858), so the column is removed and added again. The log gives a CLOB in another way than a plain value,
        /// so the reader cannot follow this change in place as it follows a wider number: it records the change, restarts,
        /// reads the table's columns again, and the row that follows arrives with its CLOB value. The row is written after
        /// the restart is recorded; <see cref="SchemaEvolution_ColumnBecomesLob_WithTheNextRowInTheSameRead_RecoversOnItsOwn"/>
        /// is the other order.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_ColumnBecomesLob_RestartsAndGoesOn()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, notes VARCHAR2(200))", "items",
                "INSERT INTO items VALUES (1, 'Before', 'short')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-column-becomes-lob", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME", "NOTES");
            AddCdcSink(store, config);
            Assert.Equal("short", (await WaitForSinkDocumentAsync<NotesDoc>(store, config.Name, "Items/1")).NOTES);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO items VALUES (100, 'live', 'short')", "Items/100");

            ExecuteOracle(ownerConnectionString, "ALTER TABLE items DROP COLUMN notes");
            ExecuteOracle(ownerConnectionString, "ALTER TABLE items ADD (notes CLOB)");

            // The restart is recorded. The reader usually finds the column back as a CLOB; when it looks between the two
            // statements it finds the column gone. Either way it names the column and restarts.
            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            await AssertWaitForValueAsync(() =>
            {
                var errors = db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name);
                return Task.FromResult(errors.Any(e => e.Error.Contains("mapped column 'NOTES'") &&
                                                       e.Error.Contains("The process will restart and re-read the table's columns")));
            }, true, timeout: 60_000);

            // longer than a VARCHAR2 column can hold
            ExecuteOracle(ownerConnectionString, @"
                DECLARE long_text CLOB := RPAD('After the change ', 5000, 'x');
                BEGIN
                    INSERT INTO items VALUES (2, 'After', long_text);
                    COMMIT;
                END;");

            Assert.Equal("After the change ".PadRight(5000, 'x'), (await WaitForSinkDocumentAsync<NotesDoc>(store, config.Name, "Items/2")).NOTES);
        }

        /// <summary>
        /// The same change, with the table's next row already in the log when the reader reads again (it polls every 5
        /// seconds here, and one statement block makes the change and writes the row). That read fails before the reader
        /// reaches the change to the table: the log reader cannot give a CLOB as a plain value (ORA-00902). So the error
        /// the task records is Oracle's and does not name the column, unless a read happens to fall inside the block. The
        /// task tries again on its own, reads the table's columns anew, and the row arrives with its CLOB value.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_ColumnBecomesLob_WithTheNextRowInTheSameRead_RecoversOnItsOwn()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore(new Options
            {
                ModifyDatabaseRecord = record => record.Settings[RavenConfiguration.GetKey(x => x.CdcSink.OraclePollInterval)] = "5"
            });

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, notes VARCHAR2(200))", "items",
                "INSERT INTO items VALUES (1, 'Before', 'short')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-column-becomes-lob-one-read", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME", "NOTES");
            AddCdcSink(store, config);
            Assert.Equal("short", (await WaitForSinkDocumentAsync<NotesDoc>(store, config.Name, "Items/1")).NOTES);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO items VALUES (100, 'live', 'short')", "Items/100");

            ExecuteOracle(ownerConnectionString, @"
                DECLARE long_text CLOB := RPAD('After the change ', 5000, 'x');
                BEGIN
                    EXECUTE IMMEDIATE 'ALTER TABLE items DROP COLUMN notes';
                    EXECUTE IMMEDIATE 'ALTER TABLE items ADD (notes CLOB)';
                    EXECUTE IMMEDIATE 'INSERT INTO items VALUES (2, ''After'', :1)' USING long_text;
                    COMMIT;
                END;");

            Assert.Equal("After the change ".PadRight(5000, 'x'), (await WaitForSinkDocumentAsync<NotesDoc>(store, config.Name, "Items/2")).NOTES);

            // the failed read, or the change to the table when a read fell inside the block, is recorded, not silent
            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            Assert.NotEmpty(db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name));
        }

        /// <summary>
        /// A column no mapping uses, which the reader reads only because the table has a patch script (a script can read any
        /// column of the row), removed while the task runs: the reader goes on without a restart or an error, and the script
        /// finds the column empty in the rows that follow.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_RemoveColumnReadOnlyForPatchScript_NoInterruption()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, code VARCHAR2(20))", "items",
                "INSERT INTO items VALUES (1, 'Before', 'A-1')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            // only ID and NAME are mapped; the script reads CODE
            var config = OneTable("test-drop-script-column", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            config.Tables[0].Patch = "this.Code = $row.CODE;";
            AddCdcSink(store, config);
            Assert.Equal("A-1", (await WaitForSinkDocumentAsync<CodeDoc>(store, config.Name, "Items/1")).Code);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (2, 'Read From The Log', 'B-2')");
            Assert.Equal("B-2", (await WaitForSinkDocumentAsync<CodeDoc>(store, config.Name, "Items/2")).Code);

            ExecuteOracle(ownerConnectionString, "ALTER TABLE items DROP COLUMN code");
            ExecuteOracle(ownerConnectionString, "INSERT INTO items (id, name) VALUES (3, 'After Drop')");
            var row3 = await WaitForSinkDocumentAsync<CodeDoc>(store, config.Name, "Items/3");
            Assert.Equal("After Drop", row3.NAME);
            Assert.Null(row3.Code);

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            var process = db.CdcSinkLoader.Processes.FirstOrDefault(p => p.Name == config.Name);
            Assert.NotNull(process);
            Assert.Null(process.LastProcessException);
            Assert.Null(process.FallbackTime);
            Assert.Empty(db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name));
        }

        /// <summary>
        /// A mapped column renamed while the task runs: the task records an error and keeps retrying until the mapping is changed,
        /// as for PostgreSQL (<see cref="CdcSinkResiliencePostgresTests.SchemaEvolution_RenameColumn_EntersFallback"/>). Oracle's
        /// reader sees the rename in the log, finds the mapped column gone and restarts; at the restart the table has no column of
        /// that name, so the process records the error and enters fallback. Like PostgreSQL's test, a row is inserted after the
        /// rename and the test checks the error. A row committed just before the rename is not checked: when the reader stops to
        /// restart, the shared loop drops the finished transactions it has not saved yet and reads them again after the restart,
        /// so whether such a row arrives before the stop depends on timing.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_RenameColumn_EntersFallback()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL)", "items",
                "INSERT INTO items VALUES (1, 'Before')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-rename-col", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO items VALUES (100, 'live')", "Items/100");
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/1");

            ExecuteOracle(ownerConnectionString, "ALTER TABLE items RENAME COLUMN name TO title");
            ExecuteOracle(ownerConnectionString, "INSERT INTO items (id, title) VALUES (2, 'After Rename')");

            // the rename is seen, and the restart cannot find the mapped column, so the process stays in fallback
            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            var process = db.CdcSinkLoader.Processes.FirstOrDefault(p => p.Name == config.Name);
            Assert.NotNull(process);
            await AssertWaitForValueAsync(() =>
            {
                var errors = db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name);
                return Task.FromResult(errors.Any(e => e.Error.Contains("mapped column 'NAME' is gone")) &&
                                       errors.Any(e => e.Error.Contains("Column 'NAME' not found")));
            }, true, timeout: 120_000);
            await AssertWaitForValueAsync(() => Task.FromResult(process.FallbackTime != null), true, timeout: 60_000);

            using (var session = store.OpenAsyncSession())
                Assert.Null(await session.LoadAsync<ItemDoc>("Items/2"));
        }

        /// <summary>
        /// Several changes to columns the task does not map, one after the other, each followed by a row: every row arrives, with
        /// no restart and no fallback, as for PostgreSQL
        /// (<see cref="CdcSinkResiliencePostgresTests.SchemaEvolution_MultipleChanges_RecoversThroughAll"/>). Oracle's reader checks
        /// only the mapped columns when a table changes. SQL Server's full procedure (<c>SchemaEvolution_FullProcedure_AddColumn</c>)
        /// is about its capture instances, which Oracle does not have.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_MultipleChanges_RecoversThroughAll()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString,
                "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, extra1 VARCHAR2(200), extra2 VARCHAR2(200))", "items",
                "INSERT INTO items (id, name) VALUES (1, 'Before')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-multi-change", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO items (id, name) VALUES (100, 'live')", "Items/100");
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/1");

            // change 1: a column added at the end
            ExecuteOracle(ownerConnectionString, "ALTER TABLE items ADD (extra3 VARCHAR2(200))");
            ExecuteOracle(ownerConnectionString, "INSERT INTO items (id, name) VALUES (2, 'After Add')");
            Assert.Equal("After Add", (await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/2")).NAME);

            // change 2: a column the task does not map removed
            ExecuteOracle(ownerConnectionString, "ALTER TABLE items DROP COLUMN extra1");
            ExecuteOracle(ownerConnectionString, "INSERT INTO items (id, name) VALUES (3, 'After Drop')");
            Assert.Equal("After Drop", (await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/3")).NAME);

            // change 3: another column added
            ExecuteOracle(ownerConnectionString, "ALTER TABLE items ADD (extra4 NUMBER(10))");
            ExecuteOracle(ownerConnectionString, "INSERT INTO items (id, name) VALUES (4, 'After Second Add')");
            Assert.Equal("After Second Add", (await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/4")).NAME);

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            var process = db.CdcSinkLoader.Processes.FirstOrDefault(p => p.Name == config.Name);
            Assert.NotNull(process);
            Assert.Null(process.LastProcessException);
            Assert.Null(process.FallbackTime);
        }

        /// <summary>
        /// A column the task does not map removed and another added, so the table keeps its number of columns with a different
        /// shape: the row after it arrives, as for PostgreSQL (<see cref="CdcSinkResiliencePostgresTests.SchemaEvolution_AddAndRemoveSameCount"/>),
        /// with no restart and no fallback. Oracle's reader finds columns by name, not by count or place.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_AddAndRemoveSameCount()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, unmapped_col VARCHAR2(200))", "items",
                "INSERT INTO items VALUES (1, 'Before', 'x')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-add-remove-same", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO items (id, name) VALUES (100, 'live')", "Items/100");
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/1");

            ExecuteOracle(ownerConnectionString, "ALTER TABLE items DROP COLUMN unmapped_col");
            ExecuteOracle(ownerConnectionString, "ALTER TABLE items ADD (different_col NUMBER(10))");
            ExecuteOracle(ownerConnectionString, "INSERT INTO items (id, name, different_col) VALUES (2, 'After Swap', 42)");

            Assert.Equal("After Swap", (await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/2")).NAME);

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            var process = db.CdcSinkLoader.Processes.FirstOrDefault(p => p.Name == config.Name);
            Assert.NotNull(process);
            Assert.Null(process.LastProcessException);
            Assert.Null(process.FallbackTime);
        }

        /// <summary>
        /// A column the task does not map, added at the end of the table while it runs: the reader goes on without a restart or a
        /// fallback, as for PostgreSQL (<see cref="CdcSinkResiliencePostgresTests.SchemaEvolution_AddColumnAtEnd_NoInterruption"/>).
        /// The insert just before the change is usually read after it, so it takes the read with the definitions from the log (an
        /// Oracle step PostgreSQL does not have, because its log carries the columns with each change).
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_AddColumnAtEnd_NoInterruption()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE people (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))", "people");

            // the re-read after the table change starts from these definitions (see StoreOracleLogDefinitions)
            StoreOracleLogDefinitions();

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-add-col-end", sqlCs.Name, schemaName, "PEOPLE", "People", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO people VALUES (100, 'live')", "People/100");

            ExecuteOracle(ownerConnectionString, @"
                BEGIN
                    INSERT INTO people VALUES (4, 'just before');
                    COMMIT;
                    EXECUTE IMMEDIATE 'ALTER TABLE people ADD (city VARCHAR2(50))';
                    EXECUTE IMMEDIATE 'INSERT INTO people VALUES (5, ''just after'', ''Haifa'')';
                    COMMIT;
                END;");

            Assert.Equal("just before", (await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "People/4")).NAME);
            Assert.Equal("just after", (await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "People/5")).NAME);

            var process = await GetProcessAsync(store, config.Name);
            Assert.Null(process.LastProcessException);
        }

        /// <summary>
        /// A mapped column removed while the task runs: the reader restarts to re-read the table, which then stops with an error
        /// that names the column, and the process enters fallback, as for PostgreSQL
        /// (<see cref="CdcSinkResiliencePostgresTests.SchemaEvolution_RemoveMappedColumn_EntersFallback"/>, which waits for the process
        /// error). Oracle's reader does not stop with the first error: the error is recorded and the process keeps retrying.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_RemoveMappedColumn_EntersFallback()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE people (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50), city VARCHAR2(50))", "people");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-drop-mapped", sqlCs.Name, schemaName, "PEOPLE", "People", new List<string> { "ID" }, "ID", "NAME", "CITY");
            AddCdcSink(store, config);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO people VALUES (100, 'live', 'x')", "People/100");

            var errorTask = await WaitForNextProcessError(store, config.Name);

            ExecuteOracle(ownerConnectionString, "ALTER TABLE people DROP COLUMN city");

            string error = null;
            var sw = Stopwatch.StartNew();
            while (sw.Elapsed < TimeSpan.FromSeconds(60))
            {
                error = (await GetProcessAsync(store, config.Name))?.LastProcessException?.ToString();
                if (error != null)
                    break;
                await Task.Delay(250);
            }

            Assert.NotNull(error);
            Assert.Contains("CITY", error);

            // as PostgreSQL's test: the process reports an error, and then it is in fallback
            await errorTask.WaitAsync(TimeSpan.FromSeconds(15));
            var process = await GetProcessAsync(store, config.Name);
            await AssertWaitForValueAsync(() => Task.FromResult(process.FallbackTime != null), true, timeout: 60_000);
        }

        /// <summary>
        /// A mapped table renamed while the task runs: the reader finds no table of that name any more, records an error that says
        /// it is dropped or renamed, and the process enters fallback and keeps retrying until the mapping is changed, as for a
        /// renamed column (<see cref="SchemaEvolution_RenameColumn_EntersFallback"/>). A row inserted into the renamed table is not
        /// copied, because the task maps the old name.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_RenameTable_EntersFallback()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))", "items",
                "INSERT INTO items VALUES (1, 'one')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-rename-table", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/1");
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO items VALUES (100, 'live')", "Items/100");

            ExecuteOracle(ownerConnectionString, "ALTER TABLE items RENAME TO items2");
            ExecuteOracle(ownerConnectionString, "INSERT INTO items2 VALUES (2, 'two')");

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            var process = db.CdcSinkLoader.Processes.FirstOrDefault(p => p.Name == config.Name);
            Assert.NotNull(process);
            await AssertWaitForValueAsync(() =>
            {
                var errors = db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name);
                return Task.FromResult(errors.Any(e => e.Error.Contains("dropped or renamed")));
            }, true, timeout: 120_000);
            await AssertWaitForValueAsync(() => Task.FromResult(process.FallbackTime != null), true, timeout: 60_000);

            using (var session = store.OpenAsyncSession())
                Assert.Null(await session.LoadAsync<ItemDoc>("Items/2"));
        }

        // ─────────────────────────────────────────────────────
        // No false "table changed"
        // ─────────────────────────────────────────────────────

        /// <summary>
        /// A table whose columns do not change, with date and time columns: rows go on arriving with no error, as for MySQL
        /// (<see cref="CdcSinkResilienceMySqlTests.SchemaChange_FalsePositive_OnStableSchemaWithDateColumn"/>, where a DATE column's
        /// type read two ways once looked like a change). Oracle's reader compares the mapped columns' types only when the log
        /// shows a change to the table, so after a first row the same way as MySQL's test, the table gets the changes that reach
        /// that check but leave every column's name and type as they are: a comment, a column default and a check constraint
        /// (an index and table statistics do not reach it).
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaChange_FalsePositive_OnStableSchemaWithDateColumn()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, d DATE, ts TIMESTAMP(3), tz TIMESTAMP(6) WITH TIME ZONE)", "items",
                "INSERT INTO items VALUES (1, DATE '2026-01-01', TIMESTAMP '2026-01-01 10:11:12.123', TIMESTAMP '2026-01-01 10:11:12.123456 +02:00')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-schema-false-positive-date", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "D", "TS", "TZ");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);
            await WaitForSinkDocumentAsync<object>(store, config.Name, "Items/1");

            var errorTask = await WaitForNextProcessError(store, config.Name);

            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (2, DATE '2026-02-02', TIMESTAMP '2026-02-02 10:11:12.123', TIMESTAMP '2026-02-02 10:11:12.123456 +02:00')");
            await AssertNoErrorBeforeDocumentAsync(store, config.Name, errorTask, "Items/2");

            ExecuteOracle(ownerConnectionString, "COMMENT ON COLUMN items.d IS 'order date'");
            ExecuteOracle(ownerConnectionString, "ALTER TABLE items MODIFY (d DEFAULT SYSDATE)");
            ExecuteOracle(ownerConnectionString, "ALTER TABLE items ADD CONSTRAINT items_ts_ck CHECK (ts IS NOT NULL OR tz IS NOT NULL)");
            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (3, DATE '2026-03-03', TIMESTAMP '2026-03-03 10:11:12.123', TIMESTAMP '2026-03-03 10:11:12.123456 +02:00')");
            await AssertNoErrorBeforeDocumentAsync(store, config.Name, errorTask, "Items/3");

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            var process = db.CdcSinkLoader.Processes.FirstOrDefault(p => p.Name == config.Name);
            Assert.NotNull(process);
            Assert.Null(process.LastProcessException);
            Assert.Null(process.FallbackTime);
        }

        /// <summary>Races the next process error against the document: the error must not come first.</summary>
        private async Task AssertNoErrorBeforeDocumentAsync(IDocumentStore store, string configName, Task<Exception> errorTask, string docId)
        {
            var docTask = WaitForSinkDocumentAsync<object>(store, configName, docId);
            var winner = await Task.WhenAny(errorTask, docTask);
            if (winner == errorTask)
                Assert.Fail($"A process error came before '{docId}' on a table whose columns did not change: {await errorTask}");

            Assert.NotNull(await docTask);
        }

        // ─────────────────────────────────────────────────────
        // Connection failure
        // ─────────────────────────────────────────────────────

        /// <summary>
        /// The database ends the reader's sessions while it streams, as a DBA (database administrator) or a network drop would: the
        /// process records the error, recovers and picks up the next row, as for PostgreSQL
        /// (<see cref="CdcSinkResiliencePostgresTests.ConnectionFailure_RecoversAfterReplicationConnectionKilled"/>). Oracle's reader
        /// holds two connections for as long as it streams (one in the customer's database, one at the server level for LogMiner),
        /// like PostgreSQL's replication connection, so a session can be killed under it; SQL Server's reader polls with a new
        /// connection each time, so its test stops and starts the process instead. Only this test process's sessions of the CDC
        /// login are ended (see <see cref="KillCdcSessionsOfThisProcess"/>): the login is shared by every test process, and on CI
        /// by every job using the same Oracle.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task ConnectionFailure_RecoversAfterSessionKilled()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200))", "items",
                "INSERT INTO items VALUES (1, 'Before Kill')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-conn-failure", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/1");

            // streaming has started once a change made after the first copy arrives
            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (2, 'Streamed')");
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/2");

            try
            {
                var errorTask = await WaitForNextProcessError(store, config.Name);
                var killed = KillCdcSessionsOfThisProcess();
                Assert.True(killed > 0, "no session of the CDC login from this test process to end");

                var error = await errorTask.WaitAsync(TimeSpan.FromSeconds(60));
                Output.WriteLine($"Ended {killed} session(s); the process error: {error.Message}");

                ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (3, 'After Kill')");
                Assert.Equal("After Kill", (await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/3")).NAME);
            }
            finally
            {
                // an ended session the driver's pool still holds would fail the next Oracle test that gets it
                using var pooled = new OracleConnection(cdcConnectionString);
                OracleConnection.ClearPool(pooled);
            }
        }

        /// <summary>
        /// Ends the sessions of the tests' CDC login (<c>OracleCdcLoginName</c>) that this test process opened: the reader's two
        /// connections and any idle one the driver's pool keeps. The login is shared by every test process, so the sessions are
        /// picked by the client the driver reports, which V$SESSION shows as MACHINE (the host, "DOMAIN\HOST" on Windows) and
        /// PROCESS (this process's id, "pid:1"). Oracle tests in one process run one at a time
        /// (<see cref="CdcSinkOracleTests"/>), so these are this test's. Runs as the tests' admin login, in the root container,
        /// which sees the sessions of every container. Returns how many sessions it found.
        /// </summary>
        private static int KillCdcSessionsOfThisProcess()
        {
            using var connection = new OracleConnection(OracleConnectionString.Instance.VerifiedConnectionString.Value);
            connection.Open();
            using var cmd = connection.CreateCommand();
            cmd.BindByName = true;

            cmd.CommandText = "SELECT sid, serial# FROM v$session WHERE username = :login AND type = 'USER' " +
                              "AND (process = :pid OR process LIKE :pidPrefix) " +
                              "AND (UPPER(machine) = :host OR UPPER(machine) LIKE :hostSuffix)";
            var pid = Environment.ProcessId.ToString(CultureInfo.InvariantCulture);
            var host = Environment.MachineName.ToUpperInvariant();
            cmd.Parameters.Add("login", OracleCdcLoginName);
            cmd.Parameters.Add("pid", pid);
            cmd.Parameters.Add("pidPrefix", pid + ":%");
            cmd.Parameters.Add("host", host);
            cmd.Parameters.Add("hostSuffix", "%\\" + host);
            var sessions = new List<(long Sid, long Serial)>();
            using (var reader = cmd.ExecuteReader())
            {
                while (reader.Read())
                    sessions.Add((Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture), Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture)));
            }
            cmd.Parameters.Clear();

            foreach (var (sid, serial) in sessions)
            {
                cmd.CommandText = $"ALTER SYSTEM KILL SESSION '{sid},{serial}' IMMEDIATE";
                try
                {
                    cmd.ExecuteNonQuery();
                }
                catch (OracleException e) when (e.Number is 30 or 31)
                {
                    // ORA-00030: the session ended meanwhile; ORA-00031: marked for kill, it ends when it next calls the server
                }
            }

            return sessions.Count;
        }

        // ─────────────────────────────────────────────────────
        // Log gap
        // ─────────────────────────────────────────────────────

        /// <summary>
        /// The changes after the saved starting point are gone: the archived log that holds them was deleted by hand (Oracle still
        /// lists it). As for PostgreSQL and SQL Server, the process recovers and picks up the changes after the gap; Oracle's reader
        /// also records the gap as a task error. It moves a file of the whole server's archive away for a few seconds, so another
        /// reader of the same Oracle's log sees a missing log meanwhile: it is not for a server that other jobs use at the same time.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task LogGap_DetectedWhenArchivedLogIsMissing()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200))", "items",
                "INSERT INTO items VALUES (1, 'Before Gap')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-log-gap", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/1");

            // streaming has started once a change made after the first copy arrives
            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (2, 'Streamed')");
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/2");

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            var process = db.CdcSinkLoader.Processes.FirstOrDefault(p => p.Name == config.Name);
            Assert.NotNull(process);
            process.Stop("test: losing an archived log");

            // the row in the gap: the archived log that holds it is moved away, as if deleted by hand
            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (3, 'In Gap - Lost')");
            using (MoveAwayTheArchivedLogOfTheLatestChanges())
            {
                ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (4, 'After Gap')");
                process.Start();

                // the process recovers and picks up the changes after the gap
                var doc4 = await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/4");
                Assert.Equal("After Gap", doc4.NAME);
            }

            // changes are applied in order, so row 3 was skipped, and the gap is recorded, not silent
            using (var session = store.OpenAsyncSession())
                Assert.Null(await session.LoadAsync<ItemDoc>("Items/3"));

            var errors = db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name);
            Assert.Contains(errors, e => e.Error.Contains("are missing"));
        }

        /// <summary>
        /// Archives the redo log in use, so every change made so far sits in an archived file, then moves that file away: Oracle
        /// still lists it, but LogMiner cannot open it (ORA-01284), as when an archived log is deleted by hand.
        /// Disposing puts the file back, so the server is left as it was. Runs as the tests' admin login, in the root container.
        /// </summary>
        private static DisposableAction MoveAwayTheArchivedLogOfTheLatestChanges()
        {
            var adminConnectionString = OracleConnectionString.Instance.VerifiedConnectionString.Value;
            var directoryName = $"CDC_GAP_{Guid.NewGuid():N}"[..16].ToUpperInvariant();
            string fileName;

            using (var connection = new OracleConnection(adminConnectionString))
            {
                connection.Open();
                using var cmd = connection.CreateCommand();
                cmd.BindByName = true;

                cmd.CommandText = "SELECT current_scn FROM v$database";
                var latestScn = Convert.ToInt64(cmd.ExecuteScalar(), CultureInfo.InvariantCulture);

                // returns once the file is archived
                cmd.CommandText = "ALTER SYSTEM ARCHIVE LOG CURRENT";
                cmd.ExecuteNonQuery();

                cmd.CommandText = "SELECT name FROM v$archived_log WHERE first_change# <= :scn AND next_change# > :scn " +
                                  "AND name IS NOT NULL AND deleted = 'NO' AND status = 'A' AND standby_dest = 'NO' ORDER BY recid";
                cmd.Parameters.Add("scn", latestScn);
                var path = cmd.ExecuteScalar() as string;
                cmd.Parameters.Clear();
                Assert.NotNull(path);

                var separator = Math.Max(path.LastIndexOf('/'), path.LastIndexOf('\\'));
                fileName = path[(separator + 1)..];

                cmd.CommandText = $"CREATE DIRECTORY {directoryName} AS '{path[..separator].Replace("'", "''")}'";
                cmd.ExecuteNonQuery();

                try
                {
                    RenameArchivedLog(cmd, directoryName, fileName, fileName + ".away");
                }
                catch
                {
                    // the directory object would stay on the server: drop it, best effort, and let the failure go on
                    try
                    {
                        cmd.Parameters.Clear();
                        cmd.CommandText = $"DROP DIRECTORY {directoryName}";
                        cmd.ExecuteNonQuery();
                    }
                    catch
                    {
                        // best effort
                    }

                    throw;
                }
            }

            return new DisposableAction(() =>
            {
                using var connection = new OracleConnection(adminConnectionString);
                connection.Open();
                using var cmd = connection.CreateCommand();
                cmd.BindByName = true;
                RenameArchivedLog(cmd, directoryName, fileName + ".away", fileName);
                cmd.CommandText = $"DROP DIRECTORY {directoryName}";
                cmd.ExecuteNonQuery();
            });
        }

        private static void RenameArchivedLog(OracleCommand cmd, string directoryName, string from, string to)
        {
            cmd.CommandText = "BEGIN UTL_FILE.FRENAME(:dir, :src, :dir, :dst, FALSE); END;";
            cmd.Parameters.Add("dir", directoryName);
            cmd.Parameters.Add("src", from);
            cmd.Parameters.Add("dst", to);
            cmd.ExecuteNonQuery();
            cmd.Parameters.Clear();
        }

        private class ItemDoc
        {
            public string NAME { get; set; }
        }

        private class QtyDoc
        {
            public string NAME { get; set; }
            public long QTY { get; set; }
        }

        private class NotesDoc
        {
            public string NAME { get; set; }
            public string NOTES { get; set; }
        }

        private class CodeDoc
        {
            public string NAME { get; set; }
            public string Code { get; set; }
        }
    }
}
