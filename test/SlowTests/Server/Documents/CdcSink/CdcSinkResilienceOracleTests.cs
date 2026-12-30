using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using Oracle.ManagedDataAccess.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Server.Config;
using Raven.Server.Documents.TasksErrors;
using Tests.Infrastructure;
using Tests.Infrastructure.ConnectionString;
using Xunit;
using DisposableAction = Raven.Client.Util.DisposableAction;

namespace SlowTests.Server.Documents.CdcSink
{
    /// <summary>
    /// The cases of <see cref="CdcSinkResiliencePostgresTests"/>, <see cref="CdcSinkResilienceSqlServerTests"/> and
    /// <see cref="CdcSinkResilienceMySqlTests"/>, for Oracle. Each test creates its schema before its store, so the CDC Sink task
    /// is disposed before the schema is dropped.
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
        /// Unmapped columns removed with DROP COLUMN and SET UNUSED while the task runs. Every row must arrive with no restart or
        /// fallback, including the one committed just before each DDL, which is usually mined after it.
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

            // A row committed before the DDL is mined again from the newest LogMiner dictionary in the redo logs, so we write one now.
            StoreOracleLogDefinitions();

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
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
        /// Mapped columns widened with MODIFY while the task runs. The reader follows each change in place with no error or restart,
        /// also when NUMBER(20) makes a whole number a decimal.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_ChangeColumnType_ContinuesTransparently()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, qty NUMBER(5))", "items",
                "INSERT INTO items VALUES (1, 'Before', 1)");

            // A row committed before the DDL is mined again from the newest LogMiner dictionary in the redo logs, so we write one now.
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

            // A value above long.MaxValue arrives only if the reader now reads NUMBER(20) as a decimal.
            ExecuteOracle(ownerConnectionString, @"
                BEGIN
                    EXECUTE IMMEDIATE 'ALTER TABLE items MODIFY (qty NUMBER(20))';
                    EXECUTE IMMEDIATE 'INSERT INTO items VALUES (6, ''After Wider Number'', 12345678901234567890)';
                    COMMIT;
                END;");

            Assert.Equal(12345678901234567890m, (await WaitForSinkDocumentAsync<QtyDecimalDoc>(store, config.Name, "Items/6")).QTY);

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            var process = db.CdcSinkLoader.Processes.FirstOrDefault(p => p.Name == config.Name);
            Assert.NotNull(process);
            Assert.Null(process.FallbackTime);
            Assert.Null(process.LastProcessException);
            Assert.Empty(db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name));
        }

        /// <summary>
        /// A mapped VARCHAR2 column replaced by a DATE column of the same name (add, copy, drop, rename), the way to change the
        /// type of a column that holds data, while the task is off. When it starts again it reads the column as a DATE, and the
        /// changes made before the DDLs still carry the old text, so the reader reports and skips them and the row inserted
        /// after the DDLs arrives.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_ColumnReplacedByAnotherType_SkipsTheOldValuesAndGoesOn()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, created VARCHAR2(20))", "items",
                "INSERT INTO items VALUES (1, 'Before', '31/12/2025')");

            // A row committed before the DDL is mined again from the newest LogMiner dictionary in the redo logs, so we write one now.
            StoreOracleLogDefinitions();

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-column-replaced", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME", "CREATED");
            var added = AddCdcSink(store, config);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO items VALUES (100, 'live', '30/12/2025')", "Items/100");
            Assert.Equal("31/12/2025", (await WaitForSinkDocumentAsync<CreatedTextDoc>(store, config.Name, "Items/1")).CREATED);

            // With the task off, no read can fall between the DDLs, so the test does not depend on timing.
            await DisableTaskAndWaitAsync(store, added.TaskId, config.Name);
            ExecuteOracle(ownerConnectionString, @"
                BEGIN
                    INSERT INTO items VALUES (2, 'Just Before', '29/12/2025');
                    COMMIT;
                    EXECUTE IMMEDIATE 'ALTER TABLE items ADD (tmp DATE)';
                    EXECUTE IMMEDIATE 'UPDATE items SET tmp = TO_DATE(created, ''DD/MM/YYYY'')';
                    COMMIT;
                    EXECUTE IMMEDIATE 'ALTER TABLE items DROP COLUMN created';
                    EXECUTE IMMEDIATE 'ALTER TABLE items RENAME COLUMN tmp TO created';
                    EXECUTE IMMEDIATE 'INSERT INTO items (id, name, created) VALUES (3, ''After'', DATE ''2026-01-01'')';
                    COMMIT;
                END;");
            store.Maintenance.Send(new ToggleOngoingTaskStateOperation(added.TaskId, OngoingTaskType.CdcSink, disable: false));

            var row3 = await WaitForSinkDocumentAsync<CreatedDateDoc>(store, config.Name, "Items/3");
            Assert.Equal("After", row3.NAME);
            Assert.Equal(new DateTime(2026, 1, 1), row3.CREATED);

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            await AssertWaitForValueAsync(() =>
            {
                var errors = db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name);
                return Task.FromResult(errors.Any(e => e.Error.Contains("the value of column 'CREATED' cannot be read as the column's type") &&
                                                       e.Error.Contains("The change was skipped")));
            }, true, timeout: 60_000);

            // The insert made before the DDLs carries the old text too, so it is skipped with the others.
            using (var session = store.OpenAsyncSession())
                Assert.Null(await session.LoadAsync<CreatedTextDoc>("Items/2"));

            var process = await GetProcessAsync(store, config.Name);
            Assert.NotNull(process);
            Assert.Null(process.FallbackTime);
            Assert.Null(process.LastProcessException);
        }

        /// <summary>
        /// A mapped CLOB column dropped and added back as a VARCHAR2 column while the task is off. Oracle cannot give the
        /// changes from before the DDL with the column's new type (ORA-00902), so the reader reports and skips them and the row
        /// inserted after the DDL arrives.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_LobColumnReplacedByText_SkipsTheOldChangesAndGoesOn()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, notes CLOB)", "items",
                "INSERT INTO items VALUES (1, 'Before', 'one')");

            // A row committed before the DDL is mined again from the newest LogMiner dictionary in the redo logs, so we write one now.
            StoreOracleLogDefinitions();

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-lob-replaced", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME", "NOTES");
            var added = AddCdcSink(store, config);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO items VALUES (100, 'live', 'short')", "Items/100");

            // With the task off, no read can fall between the DDLs.
            await DisableTaskAndWaitAsync(store, added.TaskId, config.Name);
            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (2, 'Just Before', 'old clob text')");
            ExecuteOracle(ownerConnectionString, "ALTER TABLE items DROP COLUMN notes");
            ExecuteOracle(ownerConnectionString, "ALTER TABLE items ADD (notes VARCHAR2(100))");
            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (3, 'After', 'new text')");
            store.Maintenance.Send(new ToggleOngoingTaskStateOperation(added.TaskId, OngoingTaskType.CdcSink, disable: false));

            var row3 = await WaitForSinkDocumentAsync<NotesDoc>(store, config.Name, "Items/3");
            Assert.Equal("After", row3.NAME);
            Assert.Equal("new text", row3.NOTES);

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            await AssertWaitForValueAsync(() =>
            {
                var errors = db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name);
                return Task.FromResult(errors.Any(e => e.Error.Contains("Oracle cannot read one of its columns as it was before (ORA-00902)") &&
                                                       e.Error.Contains("The change was skipped")));
            }, true, timeout: 60_000);

            // The insert made before the DDL is one of the skipped changes.
            using (var session = store.OpenAsyncSession())
                Assert.Null(await session.LoadAsync<NotesDoc>("Items/2"));

            var process = await GetProcessAsync(store, config.Name);
            Assert.NotNull(process);
            Assert.Null(process.FallbackTime);
            Assert.Null(process.LastProcessException);
        }

        /// <summary>
        /// A VARCHAR2 primary key replaced by a NUMBER one of the same name while the task is off, in a table with a mapped CLOB. A
        /// large CLOB has log rows of its own that name their row by its key, here with the old text, so the reader reports and
        /// skips them like the insert they belong to, and the row inserted after the DDLs arrives.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_KeyReplacedByAnotherType_SkipsTheOldLobChangesAndGoesOn()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id VARCHAR2(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, notes CLOB)", "items",
                "INSERT INTO items VALUES ('A1', 'Before', 'one')");

            // A row committed before the DDL is mined again from the newest LogMiner dictionary in the redo logs, so we write one now.
            StoreOracleLogDefinitions();

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-lob-key-replaced", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME", "NOTES");
            var added = AddCdcSink(store, config);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO items VALUES ('A100', 'live', 'short')", "Items/A100");

            // With the task off, no read can fall between the DDLs.
            await DisableTaskAndWaitAsync(store, added.TaskId, config.Name);
            // too long to be stored in the row, so Oracle logs the value in rows of its own
            ExecuteOracle(ownerConnectionString, @"
                DECLARE long_text CLOB := RPAD('Just before the change ', 8000, 'x');
                BEGIN
                    INSERT INTO items VALUES ('A2', 'Just Before', long_text);
                    COMMIT;
                END;");
            ExecuteOracle(ownerConnectionString, "ALTER TABLE items ADD (tmp NUMBER(10))");
            ExecuteOracle(ownerConnectionString, "UPDATE items SET tmp = TO_NUMBER(SUBSTR(id, 2))");
            ExecuteOracle(ownerConnectionString, "ALTER TABLE items DROP COLUMN id CASCADE CONSTRAINTS");
            ExecuteOracle(ownerConnectionString, "ALTER TABLE items RENAME COLUMN tmp TO id");
            ExecuteOracle(ownerConnectionString, "ALTER TABLE items ADD PRIMARY KEY (id)");
            ExecuteOracle(ownerConnectionString, "INSERT INTO items (id, name, notes) VALUES (3, 'After', 'new text')");
            store.Maintenance.Send(new ToggleOngoingTaskStateOperation(added.TaskId, OngoingTaskType.CdcSink, disable: false));

            var row3 = await WaitForSinkDocumentAsync<NotesDoc>(store, config.Name, "Items/3");
            Assert.Equal("After", row3.NAME);
            Assert.Equal("new text", row3.NOTES);

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            await AssertWaitForValueAsync(() =>
            {
                var errors = db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name);
                return Task.FromResult(errors.Any(e => e.Error.Contains("the value of column 'ID' cannot be read as the column's type") &&
                                                       e.Error.Contains("The change was skipped")));
            }, true, timeout: 60_000);

            // The insert made before the DDLs is one of the skipped changes.
            using (var session = store.OpenAsyncSession())
                Assert.Null(await session.LoadAsync<NotesDoc>("Items/A2"));

            var process = await GetProcessAsync(store, config.Name);
            Assert.NotNull(process);
            Assert.Null(process.FallbackTime);
            Assert.Null(process.LastProcessException);
        }

        /// <summary>
        /// An append to a large CLOB and the replacement of another, both made before a column was added. Oracle logs them only as
        /// LOB rows, and with the table's new definition their text is "Dictionary Version Mismatch". The reader must read them
        /// again with the old one. No other change to the table comes before the DDL, because an ordinary row would start that
        /// read by itself. With the task off, the last applied change, which a restart reads again, is therefore in another table.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks, Requires = RavenServiceRequirement.OracleSqlCdc)]
        [InlineData(false)]
        [InlineData(true)]
        public async Task SchemaEvolution_LobChangesBeforeAnAddedColumn_Arrive(bool taskOff)
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            // A slow poll, so with the task running the LOB changes and the DDL are mined in one pass.
            using var store = GetDocumentStore(new Options
            {
                ModifyDatabaseRecord = record => record.Settings[RavenConfiguration.GetKey(x => x.CdcSink.OraclePollInterval)] = "5"
            });

            // at 8,000 characters the value is stored out of line, so a change to it is logged as LOB rows
            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, notes CLOB)", "items",
                "DECLARE long_text CLOB := RPAD('a', 8000, 'a'); BEGIN INSERT INTO items VALUES (1, 'Appended', long_text); COMMIT; END;",
                "DECLARE long_text CLOB := RPAD('b', 8000, 'b'); BEGIN INSERT INTO items VALUES (2, 'Replaced', long_text); COMMIT; END;");
            CreateTable(ownerConnectionString, "CREATE TABLE others (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200))", "others");

            // A change committed before the DDL is mined again from the newest LogMiner dictionary in the redo logs, so we write one now.
            StoreOracleLogDefinitions();

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-lob-changes-before-ddl", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME", "NOTES");
            config.Tables.AddRange(OneTable(config.Name, sqlCs.Name, schemaName, "OTHERS", "Others", new List<string> { "ID" }, "ID", "NAME").Tables);
            var added = AddCdcSink(store, config);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO others VALUES (1, 'live')", "Others/1");

            if (taskOff)
                await DisableTaskAndWaitAsync(store, added.TaskId, config.Name);
            ExecuteOracle(ownerConnectionString, @"
                DECLARE
                    loc CLOB;
                    long_text CLOB := RPAD('c', 9000, 'c');
                BEGIN
                    SELECT notes INTO loc FROM items WHERE id = 1 FOR UPDATE;
                    DBMS_LOB.WRITEAPPEND(loc, 5, '+++++');
                    COMMIT;
                    UPDATE items SET notes = long_text WHERE id = 2;
                    COMMIT;
                    EXECUTE IMMEDIATE 'ALTER TABLE items ADD (extra NUMBER(5))';
                    EXECUTE IMMEDIATE 'INSERT INTO items (id, name) VALUES (3, ''After'')';
                    COMMIT;
                END;");
            if (taskOff)
                store.Maintenance.Send(new ToggleOngoingTaskStateOperation(added.TaskId, OngoingTaskType.CdcSink, disable: false));

            Assert.Equal("After", (await WaitForSinkDocumentAsync<NotesDoc>(store, config.Name, "Items/3")).NAME);

            // applied before the row inserted after the DDL, in commit order
            using (var session = store.OpenAsyncSession())
            {
                Assert.Equal(new string('a', 8000) + "+++++", (await session.LoadAsync<NotesDoc>("Items/1")).NOTES);
                Assert.Equal(new string('c', 9000), (await session.LoadAsync<NotesDoc>("Items/2")).NOTES);
            }

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            Assert.Empty(db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name));
        }

        /// <summary>
        /// A mapped VARCHAR2 column dropped and added back as a CLOB, since MODIFY to CLOB fails with ORA-22858. LOBs are not read
        /// with MINE_VALUE, so the reader restarts to resolve the columns again and the next row arrives with its CLOB value.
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

            // The reader may look between the DROP and the ADD and find the column gone rather than a CLOB. Either way the
            // error names the column.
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
        /// The change of <see cref="SchemaEvolution_ColumnBecomesLob_RestartsAndGoesOn"/>, with the next row mined in the same pass.
        /// MINE_VALUE fails on the CLOB (ORA-00902) before the reader handles the DDL, so the task must recover from Oracle's error.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_ColumnBecomesLob_WithTheNextRowInTheSameRead_RecoversOnItsOwn()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            // A slow poll, so the DDL and the next row are mined in one pass.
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

            // The error is ORA-00902, or the one naming the column when a pass falls inside the block, so we only check that one
            // is recorded.
            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            Assert.NotEmpty(db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name));
        }

        /// <summary>
        /// A column read only by the patch script, dropped while the task runs. The reader goes on with no restart or error, and
        /// the script finds the column empty in later rows.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_RemoveColumnReadOnlyForPatchScript_NoInterruption()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, code VARCHAR2(20))", "items",
                "INSERT INTO items VALUES (1, 'Before', 'A-1')");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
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
        /// A mapped column renamed while the task runs. The process records the error and stays in fallback until the mapping is
        /// changed. We don't check a row committed just before the rename, because whether it is written before the reader stops
        /// to restart depends on timing.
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

            // The live reader reports the column gone, then the restart fails to resolve it.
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
        /// Several DDLs on unmapped columns, each followed by an insert. Every row arrives with no restart or fallback, because the
        /// reader checks only the mapped columns when a table changes.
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

            ExecuteOracle(ownerConnectionString, "ALTER TABLE items ADD (extra3 VARCHAR2(200))");
            ExecuteOracle(ownerConnectionString, "INSERT INTO items (id, name) VALUES (2, 'After Add')");
            Assert.Equal("After Add", (await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/2")).NAME);

            ExecuteOracle(ownerConnectionString, "ALTER TABLE items DROP COLUMN extra1");
            ExecuteOracle(ownerConnectionString, "INSERT INTO items (id, name) VALUES (3, 'After Drop')");
            Assert.Equal("After Drop", (await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/3")).NAME);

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
        /// An unmapped column dropped and another added, so the column count stays the same. The next row arrives with no restart
        /// or fallback, because the reader finds columns by name, not by count or position.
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
        /// An unmapped column added at the end of the table while the task runs, with no process error. The row committed just
        /// before the DDL is usually mined after it, so it is decoded with the LogMiner dictionary from the redo logs.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SchemaEvolution_AddColumnAtEnd_NoInterruption()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE people (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))", "people");

            // A row committed before the DDL is mined again from the newest LogMiner dictionary in the redo logs, so we write one now.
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
        /// A mapped column dropped while the task runs. The restart fails with an error that names the column, and the process
        /// enters fallback and keeps retrying until the mapping is changed.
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

            var error = await AssertWaitForNotNullAsync(async () => (await GetProcessAsync(store, config.Name))?.LastProcessException?.ToString(), timeout: 60_000);
            Assert.Contains("CITY", error);

            await errorTask.WaitAsync(TimeSpan.FromSeconds(15));
            var process = await GetProcessAsync(store, config.Name);
            await AssertWaitForValueAsync(() => Task.FromResult(process.FallbackTime != null), true, timeout: 60_000);
        }

        /// <summary>
        /// A mapped table renamed while the task runs. The process records that the table was dropped or renamed and stays in
        /// fallback until the mapping is changed, and rows inserted under the new name are not copied.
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
        // Schema change false positives
        // ─────────────────────────────────────────────────────

        /// <summary>
        /// DDLs that keep every column's name and type must not read as a schema change on a table with date and time columns.
        /// A comment, a column default and a check constraint all reach the reader's type check, while an index or statistics
        /// do not.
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
        /// The reader's sessions killed while it streams, as a DBA or a network drop would. The reader keeps its PDB and CDB$ROOT
        /// connections open while it streams, so the process must record the error, reconnect and pick up the next row.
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

            // A row inserted after the initial load can only arrive through the redo log, so streaming has started.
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
                // A killed session left in the driver's pool would fail the next Oracle test that takes it.
                using var pooled = new OracleConnection(cdcConnectionString);
                OracleConnection.ClearPool(pooled);
            }
        }

        /// <summary>
        /// The CDC login is shared by every test process, and on CI by every job on the same Oracle, so we pick this process's
        /// sessions by V$SESSION MACHINE ("DOMAIN\HOST" on Windows) and PROCESS ("pid:1"). Oracle tests in one process run one
        /// at a time, so these are this test's. Runs in CDB$ROOT, which sees the sessions of every PDB.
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
                    // ORA-00030 means the session already ended, ORA-00031 that it is marked and ends at its next call.
                }
            }

            return sessions.Count;
        }

        // ─────────────────────────────────────────────────────
        // Log gap
        // ─────────────────────────────────────────────────────

        /// <summary>
        /// An archived log holding changes after the checkpoint, deleted by hand while Oracle still lists it. The process must report
        /// the gap and go on from the changes after it. The test moves a file of the server's archive away for a few seconds, so
        /// don't run it against an Oracle that other jobs use at the same time.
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

            // A row inserted after the initial load can only arrive through the redo log, so streaming has started.
            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (2, 'Streamed')");
            await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/2");

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            var process = db.CdcSinkLoader.Processes.FirstOrDefault(p => p.Name == config.Name);
            Assert.NotNull(process);
            process.Stop("test: losing an archived log");

            // Row 3 lands in the archived log that is moved away.
            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (3, 'In Gap - Lost')");
            using (MoveAwayTheArchivedLogOfTheLatestChanges())
            {
                ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (4, 'After Gap')");
                process.Start();

                var doc4 = await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/4");
                Assert.Equal("After Gap", doc4.NAME);
            }

            // Changes are applied in order, so with row 4 here row 3 is lost for good. The gap must still be reported.
            using (var session = store.OpenAsyncSession())
                Assert.Null(await session.LoadAsync<ItemDoc>("Items/3"));

            var errors = db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name);
            Assert.Contains(errors, e => e.Error.Contains("are missing"));
        }

        /// <summary>
        /// A server can archive each log to several places, and V$ARCHIVED_LOG then lists every copy. With the copy whose name comes
        /// first deleted by hand, the changes must be read from another one, and no gap is reported. Like the test above, it changes
        /// the server's archive for a few seconds.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task ArchivedLogWithSeveralCopies_OneIsMissing_AnotherIsRead()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE items (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200))", "items");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = OneTable("test-log-copies", sqlCs.Name, schemaName, "ITEMS", "Items", new List<string> { "ID" }, "ID", "NAME");
            AddCdcSink(store, config);
            await WaitForLiveSyncAsync(store, config.Name, ownerConnectionString, "INSERT INTO items VALUES (1, 'Streamed')", "Items/1");

            var process = await GetProcessAsync(store, config.Name);
            process.Stop("test: losing one copy of an archived log");

            // Row 2 lands in the archived log that loses a copy.
            ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (2, 'In the log')");
            using (ArchiveToTwoMorePlaces())
            using (MoveAwayTheArchivedLogOfTheLatestChanges())
            {
                ExecuteOracle(ownerConnectionString, "INSERT INTO items VALUES (3, 'After it')");
                process.Start();
                await WaitForSinkDocumentAsync<ItemDoc>(store, config.Name, "Items/3");
            }

            // changes are applied in order, so with row 3 here row 2 is here or lost
            using (var session = store.OpenAsyncSession())
                Assert.Equal("In the log", (await session.LoadAsync<ItemDoc>("Items/2"))?.NAME);

            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            Assert.Empty(db.TaskErrorsStorage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, config.Name));
        }

        /// <summary>
        /// Oracle writes every log it archives also to the folders of two data files, which are there on any server, until this is
        /// disposed. Two, because a destination set by hand turns the default one off.
        /// </summary>
        private static DisposableAction ArchiveToTwoMorePlaces()
        {
            using var connection = new OracleConnection(OracleConnectionString.Instance.VerifiedConnectionString.Value);
            connection.Open();
            using var cmd = connection.CreateCommand();

            // CDB$ROOT and each PDB keep their data files in a folder of their own
            cmd.CommandText = "SELECT DISTINCT SUBSTR(name, 1, GREATEST(INSTR(name, '/', -1), INSTR(name, '\\', -1)) - 1) FROM v$datafile ORDER BY 1";
            var folders = new List<string>();
            using (var reader = cmd.ExecuteReader())
            {
                while (reader.Read())
                    folders.Add(reader.GetString(0));
            }
            Assert.True(folders.Count >= 2, $"The data files are all in one folder: {string.Join(", ", folders)}");

            var restore = new DisposableAction(() =>
            {
                using var restoreConnection = new OracleConnection(OracleConnectionString.Instance.VerifiedConnectionString.Value);
                restoreConnection.Open();
                using var restoreCmd = restoreConnection.CreateCommand();
                foreach (var destination in new[] { 8, 9 })
                {
                    restoreCmd.CommandText = $"ALTER SYSTEM SET LOG_ARCHIVE_DEST_{destination} = '' SCOPE = MEMORY";
                    restoreCmd.ExecuteNonQuery();
                }
            });

            try
            {
                for (var i = 0; i < 2; i++)
                {
                    cmd.CommandText = $"ALTER SYSTEM SET LOG_ARCHIVE_DEST_{8 + i} = 'LOCATION={folders[i].Replace("'", "''")}' SCOPE = MEMORY";
                    cmd.ExecuteNonQuery();
                }
            }
            catch
            {
                restore.Dispose();
                throw;
            }

            return restore;
        }

        /// <summary>
        /// Archives the current redo log and renames the file, so V$ARCHIVED_LOG still lists it but LogMiner cannot open it
        /// (ORA-01284). When the log has several copies, only the one whose name comes first. Disposing renames it back.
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

                // Returns once the log is archived, so the query below finds the file.
                cmd.CommandText = "ALTER SYSTEM ARCHIVE LOG CURRENT";
                cmd.ExecuteNonQuery();

                cmd.CommandText = "SELECT name FROM v$archived_log WHERE first_change# <= :scn AND next_change# > :scn " +
                                  "AND name IS NOT NULL AND deleted = 'NO' AND status = 'A' AND standby_dest = 'NO' ORDER BY name";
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
                    // Don't leave the directory object on the server. Drop it if we can and rethrow.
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

        private class QtyDecimalDoc
        {
            public decimal QTY { get; set; }
        }

        private class NotesDoc
        {
            public string NAME { get; set; }
            public string NOTES { get; set; }
        }

        private class CreatedTextDoc
        {
            public string NAME { get; set; }
            public string CREATED { get; set; }
        }

        private class CreatedDateDoc
        {
            public string NAME { get; set; }
            public DateTime CREATED { get; set; }
        }

        private class CodeDoc
        {
            public string NAME { get; set; }
            public string Code { get; set; }
        }
    }
}
