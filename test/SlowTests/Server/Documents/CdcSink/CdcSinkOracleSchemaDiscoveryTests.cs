using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Oracle.ManagedDataAccess.Client;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.CdcSink.Schema;
using Raven.Client.Documents.Operations.ETL.SQL;
using Raven.Server.Documents.CdcSink.Schema;
using Tests.Infrastructure;
using Tests.Infrastructure.ConnectionString;
using Xunit;

namespace SlowTests.Server.Documents.CdcSink
{
    /// <summary>
    /// Oracle schema discovery and the source settings check, which the wizard runs before a task is created.
    /// </summary>
    [Collection(nameof(CdcSinkOracleTests))]
    public class CdcSinkOracleSchemaDiscoveryTests : CdcSinkOracleTestBase
    {
        private const string OracleFactory = "Oracle.ManagedDataAccess.Client";

        public CdcSinkOracleSchemaDiscoveryTests(ITestOutputHelper output) : base(output)
        {
        }

        private void GrantSelectToCdcLogin(string ownerConnectionString, params string[] tables)
        {
            foreach (var table in tables)
                ExecuteOracle(ownerConnectionString, $"GRANT SELECT ON {table} TO {OracleCdcLoginName}");
        }

        private static string QueryScalar(string connectionString, string sql)
        {
            using var connection = new OracleConnection(connectionString);
            connection.Open();
            using var cmd = new OracleCommand(sql, connection);
            return Convert.ToString(cmd.ExecuteScalar());
        }

        /// <summary>
        /// Runs in CDB$ROOT unless a statement moves the session to another container.
        /// </summary>
        private static void ExecuteAsAdmin(params string[] statements)
        {
            using var admin = new OracleConnection(OracleConnectionString.Instance.VerifiedConnectionString.Value);
            admin.Open();
            foreach (var sql in statements)
            {
                using var cmd = new OracleCommand(sql, admin);
                cmd.ExecuteNonQuery();
            }
        }

        /// <summary>
        /// The CDC login's connection string with another login, so it still points at the PDB.
        /// </summary>
        private static string WithLogin(string cdcConnectionString, string login, string password)
        {
            var connectionString = cdcConnectionString.Replace($"\"{OracleCdcLoginName}\"", $"\"{login}\"");
            return Regex.Replace(connectionString, "(?i)password=[^;]*", "password=" + password);
        }

        /// <summary>
        /// Calls POST /admin/cdc-sink/schema, which returns discovery and the settings check in one response.
        /// </summary>
        private async Task<CdcSinkSourceSchema> GetSchemaThroughEndpointAsync(string connectionString, string schemaName)
        {
            using var store = GetDocumentStore();
            var connection = new SqlConnectionString
            {
                FactoryName = OracleFactory,
                ConnectionString = connectionString,
            };
            return await store.Maintenance.SendAsync(new GetCdcSinkSchemaOperation(connection, new[] { schemaName }));
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task DiscoversTablesColumnsPrimaryKeysAndForeignKeys()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);

            ExecuteOracle(ownerConnectionString, @"
                CREATE TABLE customers (
                    id    NUMBER(10) PRIMARY KEY,
                    name  VARCHAR2(200) NOT NULL,
                    photo BLOB,
                    code  RAW(16)
                )");
            ExecuteOracle(ownerConnectionString, @"
                CREATE TABLE orders (
                    order_id    NUMBER(10) PRIMARY KEY,
                    customer_id NUMBER(10) NOT NULL,
                    total       NUMBER(12,2) NOT NULL,
                    CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES customers(id)
                )");
            ExecuteOracle(ownerConnectionString, @"
                CREATE TABLE order_items (
                    order_id NUMBER(10) NOT NULL,
                    line_no  NUMBER(5) NOT NULL,
                    qty      NUMBER(5) NOT NULL,
                    CONSTRAINT pk_order_items PRIMARY KEY (order_id, line_no),
                    CONSTRAINT fk_items_order FOREIGN KEY (order_id) REFERENCES orders(order_id)
                )");
            GrantSelectToCdcLogin(ownerConnectionString, "customers", "orders", "order_items");

            var discovery = CdcSinkSchemaDiscovery.For(OracleFactory);
            var schema = await discovery.DiscoverAsync(cdcConnectionString, new[] { schemaName }, CancellationToken.None);

            // the PDB, not CDB$ROOT
            var pdb = QueryScalar(ownerConnectionString, "SELECT SYS_CONTEXT('USERENV', 'CON_NAME') FROM DUAL");
            Assert.Equal(pdb, schema.CatalogName);
            Assert.Equal(3, schema.Tables.Count);

            var customers = schema.Tables.Single(t => t.SourceTableName == "CUSTOMERS");
            Assert.Equal(schemaName, customers.SourceTableSchema);
            Assert.True(customers.IsCdcEnabled);
            Assert.Null(customers.UnsupportedReason);
            Assert.Equal(new[] { "ID" }, customers.PrimaryKeyColumns);
            Assert.True(customers.Columns.Single(c => c.Name == "ID").IsPrimaryKey);

            var name = customers.Columns.Single(c => c.Name == "NAME");
            Assert.Equal("VARCHAR2", name.NativeType);
            Assert.Equal(CdcColumnType.Default, name.SuggestedType);

            var photo = customers.Columns.Single(c => c.Name == "PHOTO");
            Assert.Equal("BLOB", photo.NativeType);
            Assert.Equal(CdcColumnType.Attachment, photo.SuggestedType);

            var code = customers.Columns.Single(c => c.Name == "CODE");
            Assert.Equal("RAW", code.NativeType);
            Assert.Equal(CdcColumnType.Attachment, code.SuggestedType);

            var orders = schema.Tables.Single(t => t.SourceTableName == "ORDERS");
            var ordersFk = Assert.Single(orders.ForeignKeys);
            Assert.Equal(new[] { "CUSTOMER_ID" }, ordersFk.Columns);
            Assert.Equal(schemaName, ordersFk.ReferencedSchema);
            Assert.Equal("CUSTOMERS", ordersFk.ReferencedTable);
            Assert.Equal(new[] { "ID" }, ordersFk.ReferencedColumns);

            var items = schema.Tables.Single(t => t.SourceTableName == "ORDER_ITEMS");
            Assert.Equal(new[] { "ORDER_ID", "LINE_NO" }, items.PrimaryKeyColumns);
            Assert.True(items.Columns.All(c => c.IsCdcCapturable));
            var itemsFk = Assert.Single(items.ForeignKeys);
            Assert.Equal("ORDERS", itemsFk.ReferencedTable);
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task WithoutSchemaList_ListsEverySchemaTheLoginCanRead_ButNotOracleOwnOrUngrantedTables()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);

            ExecuteOracle(ownerConnectionString, "CREATE TABLE granted_table (id NUMBER(10) PRIMARY KEY)");
            ExecuteOracle(ownerConnectionString, "CREATE TABLE not_granted_table (id NUMBER(10) PRIMARY KEY)");
            GrantSelectToCdcLogin(ownerConnectionString, "granted_table");

            var discovery = CdcSinkSchemaDiscovery.For(OracleFactory);
            var schema = await discovery.DiscoverAsync(cdcConnectionString, schemas: null, CancellationToken.None);

            Assert.Contains(schema.Tables, t => t.SourceTableSchema == schemaName && t.SourceTableName == "GRANTED_TABLE");
            Assert.DoesNotContain(schema.Tables, t => t.SourceTableName == "NOT_GRANTED_TABLE");

            // the login can read some of Oracle's own tables, such as SYS.DUAL, but they are not customer data
            Assert.DoesNotContain(schema.Tables, t => t.SourceTableSchema is "SYS" or "SYSTEM" or "XDB" or "AUDSYS" or "MDSYS");
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task VirtualColumnsAreMarkedNotCapturable()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);

            ExecuteOracle(ownerConnectionString, @"
                CREATE TABLE products (
                    id    NUMBER(10) PRIMARY KEY,
                    price NUMBER(12,2) NOT NULL,
                    qty   NUMBER(5) NOT NULL,
                    total NUMBER(20,2) GENERATED ALWAYS AS (price * qty) VIRTUAL
                )");
            GrantSelectToCdcLogin(ownerConnectionString, "products");

            var discovery = CdcSinkSchemaDiscovery.For(OracleFactory);
            var schema = await discovery.DiscoverAsync(cdcConnectionString, new[] { schemaName }, CancellationToken.None);

            var products = Assert.Single(schema.Tables);
            Assert.True(products.Columns.Single(c => c.Name == "PRICE").IsCdcCapturable);
            Assert.True(products.Columns.Single(c => c.Name == "QTY").IsCdcCapturable);

            var total = products.Columns.Single(c => c.Name == "TOTAL");
            Assert.False(total.IsCdcCapturable);
            Assert.False(string.IsNullOrEmpty(total.UnsupportedReason));

            // a virtual column alone does not make the table unusable
            Assert.Null(products.UnsupportedReason);
        }

        /// <summary>
        /// LONG and ROWID, which the reader cannot decode from the redo log, and an invisible column, which SELECT * leaves out,
        /// are marked not capturable. A mapping built from discovery then skips them, so the task does not fault on them after
        /// the initial load.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task ColumnsTheReaderCannotReadAreMarkedNotCapturable()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);

            ExecuteOracle(ownerConnectionString, @"
                CREATE TABLE papers (
                    id     NUMBER(10) PRIMARY KEY,
                    title  VARCHAR2(100),
                    scan   RAW(100),
                    note   LONG,
                    origin ROWID,
                    secret VARCHAR2(20) INVISIBLE
                )");
            GrantSelectToCdcLogin(ownerConnectionString, "papers");

            var discovery = CdcSinkSchemaDiscovery.For(OracleFactory);
            var schema = await discovery.DiscoverAsync(cdcConnectionString, new[] { schemaName }, CancellationToken.None);

            var papers = Assert.Single(schema.Tables);
            Assert.True(papers.Columns.Single(c => c.Name == "TITLE").IsCdcCapturable);

            var scan = papers.Columns.Single(c => c.Name == "SCAN");
            Assert.True(scan.IsCdcCapturable);
            Assert.Equal(CdcColumnType.Attachment, scan.SuggestedType);

            foreach (var name in new[] { "NOTE", "ORIGIN", "SECRET" })
            {
                var column = papers.Columns.Single(c => c.Name == name);
                Assert.False(column.IsCdcCapturable, name);
                Assert.False(string.IsNullOrEmpty(column.UnsupportedReason), name);
            }

            // only those columns are left out, the table itself stays usable
            Assert.Null(papers.UnsupportedReason);
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task DiscoversForeignKeyIntoAnotherSchema()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);

            var pdb = QueryScalar(ownerConnectionString, "SELECT SYS_CONTEXT('USERENV', 'CON_NAME') FROM DUAL");
            var otherSchema = $"CDCX_{Guid.NewGuid():N}".ToUpperInvariant();
            var adminConnectionString = OracleConnectionString.Instance.VerifiedConnectionString.Value;

            using (var admin = new OracleConnection(adminConnectionString))
            {
                admin.Open();
                foreach (var sql in new[]
                         {
                             $"ALTER SESSION SET CONTAINER = \"{pdb}\"",
                             $"CREATE USER {otherSchema} IDENTIFIED BY \"pass\"",
                             $"GRANT UNLIMITED TABLESPACE TO {otherSchema}",
                             $"CREATE TABLE {otherSchema}.parent_other (id NUMBER(10) PRIMARY KEY)",
                             $"GRANT REFERENCES ON {otherSchema}.parent_other TO {schemaName}",
                             $"GRANT SELECT ON {otherSchema}.parent_other TO {OracleCdcLoginName}"
                         })
                {
                    using var cmd = new OracleCommand(sql, admin);
                    cmd.ExecuteNonQuery();
                }
            }

            try
            {
                ExecuteOracle(ownerConnectionString, $@"
                    CREATE TABLE child_main (
                        cid NUMBER(10) PRIMARY KEY,
                        ref NUMBER(10) NOT NULL,
                        CONSTRAINT fk_cross FOREIGN KEY (ref) REFERENCES {otherSchema}.parent_other(id)
                    )");
                GrantSelectToCdcLogin(ownerConnectionString, "child_main");

                var discovery = CdcSinkSchemaDiscovery.For(OracleFactory);
                var schema = await discovery.DiscoverAsync(cdcConnectionString, new[] { schemaName }, CancellationToken.None);

                var child = Assert.Single(schema.Tables);
                Assert.Equal("CHILD_MAIN", child.SourceTableName);

                var fk = Assert.Single(child.ForeignKeys);
                Assert.Equal(new[] { "REF" }, fk.Columns);
                Assert.Equal(otherSchema, fk.ReferencedSchema);
                Assert.Equal("PARENT_OTHER", fk.ReferencedTable);
                Assert.Equal(new[] { "ID" }, fk.ReferencedColumns);
            }
            finally
            {
                using var admin = new OracleConnection(adminConnectionString);
                admin.Open();
                foreach (var sql in new[] { $"ALTER SESSION SET CONTAINER = \"{pdb}\"", $"DROP USER {otherSchema} CASCADE" })
                {
                    using var cmd = new OracleCommand(sql, admin);
                    cmd.ExecuteNonQuery();
                }
            }
        }

        [RavenTheory(RavenTestCategory.Sinks, Requires = RavenServiceRequirement.OracleSqlCdc)]
        [InlineData("JSON", "JSON", 21)]
        [InlineData("BOOLEAN", "BOOLEAN", 23)]
        [InlineData("VECTOR(3, FLOAT32)", "VECTOR", 23)]
        public async Task TableWithATypeLogMinerCannotDecodeIsBlocked(string columnDefinition, string dataType, int minimumMajorVersion)
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);

            var version = QueryScalar(ownerConnectionString, "SELECT version FROM product_component_version WHERE ROWNUM = 1");
            var major = int.Parse(version.Substring(0, version.IndexOf('.')));
            if (major < minimumMajorVersion)
                Assert.Skip($"The {dataType} column type exists from Oracle major version {minimumMajorVersion}; this server is {version}.");

            ExecuteOracle(ownerConnectionString, $"CREATE TABLE docs (id NUMBER(10) PRIMARY KEY, title VARCHAR2(50), val {columnDefinition})");
            GrantSelectToCdcLogin(ownerConnectionString, "docs");

            var discovery = CdcSinkSchemaDiscovery.For(OracleFactory);
            var schema = await discovery.DiscoverAsync(cdcConnectionString, new[] { schemaName }, CancellationToken.None);

            var docs = Assert.Single(schema.Tables);
            Assert.NotNull(docs.UnsupportedReason);
            Assert.Contains(dataType, docs.UnsupportedReason);
            Assert.Contains(OracleCdcSinkSchemaDiscovery.OtherLogReadersRequest, docs.UnsupportedReason);

            var val = docs.Columns.Single(c => c.Name == "VAL");
            Assert.Equal(dataType, val.NativeType);
            Assert.False(val.IsCdcCapturable);
            Assert.True(docs.Columns.Single(c => c.Name == "TITLE").IsCdcCapturable);
        }

        /// <summary>
        /// LogMiner returns every change to a table with a name over 30 bytes (user, table or any column) as UNSUPPORTED.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task TableWithANameOver30BytesIsBlocked()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);

            ExecuteOracle(ownerConnectionString, "CREATE TABLE t_name_exactly_thirty_bytes_xx (id NUMBER(10) PRIMARY KEY)");
            ExecuteOracle(ownerConnectionString, "CREATE TABLE t_name_thirty_one_bytes_long_xx (id NUMBER(10) PRIMARY KEY)");
            ExecuteOracle(ownerConnectionString, "CREATE TABLE t_long_col (id NUMBER(10) PRIMARY KEY, a_column_name_of_thirty_one_xxx VARCHAR2(10))");
            GrantSelectToCdcLogin(ownerConnectionString, "t_name_exactly_thirty_bytes_xx", "t_name_thirty_one_bytes_long_xx", "t_long_col");

            var discovery = CdcSinkSchemaDiscovery.For(OracleFactory);
            var schema = await discovery.DiscoverAsync(cdcConnectionString, new[] { schemaName }, CancellationToken.None);

            Assert.Null(schema.Tables.Single(t => t.SourceTableName == "T_NAME_EXACTLY_THIRTY_BYTES_XX").UnsupportedReason);

            var longTable = schema.Tables.Single(t => t.SourceTableName == "T_NAME_THIRTY_ONE_BYTES_LONG_XX");
            Assert.Contains("table name", longTable.UnsupportedReason);
            Assert.Contains(OracleCdcSinkSchemaDiscovery.OtherLogReadersRequest, longTable.UnsupportedReason);

            var longColumnTable = schema.Tables.Single(t => t.SourceTableName == "T_LONG_COL");
            Assert.Contains("column name", longColumnTable.UnsupportedReason);
            Assert.Contains(OracleCdcSinkSchemaDiscovery.OtherLogReadersRequest, longColumnTable.UnsupportedReason);
            Assert.False(longColumnTable.Columns.Single(c => c.Name == "A_COLUMN_NAME_OF_THIRTY_ONE_XXX").IsCdcCapturable);
            Assert.True(longColumnTable.Columns.Single(c => c.Name == "ID").IsCdcCapturable);
        }

        /// <summary>
        /// Oracle does not enforce a disabled primary key (RELY DISABLE NOVALIDATE, used in data warehouses), so its column may
        /// hold duplicates and is not offered as the key.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task DisabledPrimaryKeyIsNotOfferedAsTheKey()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            ExecuteOracle(ownerConnectionString, "CREATE TABLE facts (id NUMBER(10) NOT NULL, CONSTRAINT pk_facts PRIMARY KEY (id) RELY DISABLE NOVALIDATE)");
            GrantSelectToCdcLogin(ownerConnectionString, "facts");

            var schema = await GetSchemaThroughEndpointAsync(cdcConnectionString, schemaName);

            var facts = Assert.Single(schema.Tables);
            Assert.Empty(facts.PrimaryKeyColumns);
            Assert.DoesNotContain(facts.Columns, c => c.IsPrimaryKey);
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SettingsCheck_OnACdcReadyServer_ReportsNoErrors()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            ExecuteOracle(ownerConnectionString, "CREATE TABLE customers (id NUMBER(10) PRIMARY KEY, name VARCHAR2(100))");
            GrantSelectToCdcLogin(ownerConnectionString, "customers");

            var schema = await GetSchemaThroughEndpointAsync(cdcConnectionString, schemaName);

            Assert.Empty(schema.Errors);
            Assert.True(schema.Success);
            // the CDC Sink sets nothing up on Oracle, and every discovered table is already enabled
            Assert.False(schema.HasPermissionToSetup);
            var customers = Assert.Single(schema.Tables);
            Assert.True(customers.IsCdcEnabled);
        }

        /// <summary>
        /// Without FORCE LOGGING, a direct-path load into a NOLOGGING table is not written to the redo log, so the check warns
        /// and the setup goes on. We follow the server's own setting, because changing it would change it for every job on the
        /// server.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SettingsCheck_DatabaseNotInForceLogging_WarnsAndTheSetupGoesOn()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            ExecuteOracle(ownerConnectionString, "CREATE TABLE customers (id NUMBER(10) PRIMARY KEY, name VARCHAR2(100))");
            GrantSelectToCdcLogin(ownerConnectionString, "customers");
            var forceLogging = QueryScalar(cdcConnectionString, "SELECT FORCE_LOGGING FROM V$DATABASE");

            var schema = await GetSchemaThroughEndpointAsync(cdcConnectionString, schemaName);

            Assert.Empty(schema.Errors);
            Assert.True(schema.Success);
            if (forceLogging == "YES")
                Assert.DoesNotContain(schema.Warnings, w => w.Contains("FORCE LOGGING"));
            else
                Assert.Contains(schema.Warnings, w => w.Contains("not in FORCE LOGGING mode") && w.Contains("ALTER DATABASE FORCE LOGGING;"));
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SettingsCheck_LocalLogin_IsRefusedAndTheCommonLoginsGrantsAreListed()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out _, out var schemaName);
            ExecuteOracle(ownerConnectionString, "CREATE TABLE customers (id NUMBER(10) PRIMARY KEY)");

            // the schema owner is a local user of the PDB, like a customer's application login
            var schema = await GetSchemaThroughEndpointAsync(ownerConnectionString, schemaName);

            Assert.False(schema.Success);
            // Oracle refuses CONTAINER=ALL for a local user, so the commands are for the common user to create
            var error = Assert.Single(schema.Errors);
            Assert.Contains($"'{schemaName}' is a local user", error);
            Assert.Contains("CREATE USER C##RAVEN_CDC IDENTIFIED BY <password> CONTAINER=ALL;", error);
            Assert.Contains("GRANT CREATE SESSION TO C##RAVEN_CDC CONTAINER=ALL;", error);
            Assert.Contains("GRANT LOGMINING TO C##RAVEN_CDC CONTAINER=ALL;", error);
            Assert.Contains("GRANT SELECT ON SYS.V_$LOG TO C##RAVEN_CDC CONTAINER=ALL;", error);
            // without it the new login fails the next check
            Assert.Contains("ALTER USER C##RAVEN_CDC SET CONTAINER_DATA = (CDB$ROOT, \"", error);
            // discovery still lists the owner's own table
            Assert.Single(schema.Tables);
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SettingsCheck_CommonLoginWithoutLogMinerPermissions_NamesEachMissingGrant()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            ExecuteOracle(ownerConnectionString, "CREATE TABLE customers (id NUMBER(10) PRIMARY KEY)");

            var login = $"C##CDCT_{Guid.NewGuid():N}".ToUpperInvariant();
            ExecuteAsAdmin(
                $"CREATE USER {login} IDENTIFIED BY \"pass\" CONTAINER = ALL",
                $"GRANT CREATE SESSION, SET CONTAINER TO {login} CONTAINER = ALL");
            try
            {
                ExecuteOracle(ownerConnectionString, $"GRANT SELECT ON customers TO {login}");

                var schema = await GetSchemaThroughEndpointAsync(WithLogin(cdcConnectionString, login, "pass"), schemaName);

                Assert.False(schema.Success);
                // the settings can't be read without SELECT on V$DATABASE, so this is the only error we get
                var error = Assert.Single(schema.Errors);
                Assert.Contains("missing permissions", error);
                Assert.Contains($"GRANT LOGMINING TO \"{login}\" CONTAINER=ALL;", error);
                Assert.Contains($"GRANT EXECUTE ON SYS.DBMS_LOGMNR TO \"{login}\" CONTAINER=ALL;", error);
                Assert.Contains($"GRANT SELECT ON SYS.V_$TRANSACTION TO \"{login}\" CONTAINER=ALL;", error);
                Assert.DoesNotContain("GRANT CREATE SESSION", error);
                Assert.DoesNotContain("GRANT SET CONTAINER", error);
                Assert.Single(schema.Tables);
            }
            finally
            {
                DropCommonLogin(login);
            }
        }

        /// <summary>
        /// Every grant but the one on V$LOG, which the check of the log settings reads too. The missing grant must be the only
        /// error, not followed by the ORA-00942 of a query that cannot run without it.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SettingsCheck_LoginWithoutVLog_NamesOnlyTheMissingGrant()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            ExecuteOracle(ownerConnectionString, "CREATE TABLE customers (id NUMBER(10) PRIMARY KEY)");

            var login = $"C##CDCT_{Guid.NewGuid():N}".ToUpperInvariant();
            var statements = new List<string> { $"CREATE USER {login} IDENTIFIED BY \"pass\" CONTAINER = ALL" };
            foreach (var grant in new[]
                     {
                         "CREATE SESSION, SET CONTAINER, LOGMINING", "EXECUTE ON SYS.DBMS_LOGMNR", "EXECUTE ON SYS.DBMS_LOGMNR_D",
                         "SELECT ON SYS.V_$DATABASE", "SELECT ON SYS.V_$LOGFILE", "SELECT ON SYS.V_$ARCHIVED_LOG",
                         "SELECT ON SYS.V_$LOGMNR_CONTENTS", "SELECT ON SYS.V_$LOGMNR_LOGS", "SELECT ON SYS.V_$TRANSACTION", "SELECT ON SYS.V_$PDBS"
                     })
            {
                statements.Add($"GRANT {grant} TO {login} CONTAINER = ALL");
            }
            ExecuteAsAdmin(statements.ToArray());
            try
            {
                ExecuteOracle(ownerConnectionString, $"GRANT SELECT ON customers TO {login}");

                var schema = await GetSchemaThroughEndpointAsync(WithLogin(cdcConnectionString, login, "pass"), schemaName);

                Assert.False(schema.Success);
                var error = Assert.Single(schema.Errors);
                Assert.EndsWith($"(CDB$ROOT): GRANT SELECT ON SYS.V_$LOG TO \"{login}\" CONTAINER=ALL;", error);
            }
            finally
            {
                DropCommonLogin(login);
            }
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SettingsCheck_LoginWithoutContainerData_NamesTheCommand()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            ExecuteOracle(ownerConnectionString, "CREATE TABLE customers (id NUMBER(10) PRIMARY KEY)");
            var pdb = QueryScalar(ownerConnectionString, "SELECT SYS_CONTEXT('USERENV', 'CON_NAME') FROM DUAL");

            // every permission the CDC login needs, but not CONTAINER_DATA, which no permission list shows
            var login = $"C##CDCT_{Guid.NewGuid():N}".ToUpperInvariant();
            var statements = new List<string> { $"CREATE USER {login} IDENTIFIED BY \"pass\" CONTAINER = ALL" };
            foreach (var grant in new[]
                     {
                         "CREATE SESSION, SET CONTAINER, LOGMINING", "EXECUTE ON SYS.DBMS_LOGMNR", "EXECUTE ON SYS.DBMS_LOGMNR_D",
                         "SELECT ON SYS.V_$DATABASE", "SELECT ON SYS.V_$LOG", "SELECT ON SYS.V_$LOGFILE", "SELECT ON SYS.V_$ARCHIVED_LOG",
                         "SELECT ON SYS.V_$LOGMNR_CONTENTS", "SELECT ON SYS.V_$LOGMNR_LOGS", "SELECT ON SYS.V_$TRANSACTION", "SELECT ON SYS.V_$PDBS"
                     })
            {
                statements.Add($"GRANT {grant} TO {login} CONTAINER = ALL");
            }
            ExecuteAsAdmin(statements.ToArray());
            try
            {
                ExecuteOracle(ownerConnectionString, $"GRANT SELECT ON customers TO {login}");

                var schema = await GetSchemaThroughEndpointAsync(WithLogin(cdcConnectionString, login, "pass"), schemaName);

                Assert.False(schema.Success);
                Assert.DoesNotContain(schema.Errors, e => e.Contains("missing permissions"));
                Assert.Contains(schema.Errors, e => e.Contains($"ALTER USER \"{login}\" SET CONTAINER_DATA = (CDB$ROOT, \"{pdb}\") CONTAINER = CURRENT;"));
            }
            finally
            {
                DropCommonLogin(login);
            }
        }

        /// <summary>
        /// A DBA can let a login read the V$ views with READ instead of SELECT, or with SELECT ANY DICTIONARY instead of a grant
        /// per view. The reader's queries work with both, so the check must not report them as missing.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks, Requires = RavenServiceRequirement.OracleSqlCdc)]
        [InlineData("READ")]
        [InlineData("SELECT ANY DICTIONARY")]
        public async Task SettingsCheck_LoginThatReadsTheViewsAnotherWay_ReportsNoErrors(string viewsGrantedWith)
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            ExecuteOracle(ownerConnectionString, "CREATE TABLE customers (id NUMBER(10) PRIMARY KEY)");
            var pdb = QueryScalar(ownerConnectionString, "SELECT SYS_CONTEXT('USERENV', 'CON_NAME') FROM DUAL");

            var login = $"C##CDCT_{Guid.NewGuid():N}".ToUpperInvariant();
            var grants = new List<string> { "CREATE SESSION, SET CONTAINER, LOGMINING", "EXECUTE ON SYS.DBMS_LOGMNR", "EXECUTE ON SYS.DBMS_LOGMNR_D" };
            if (viewsGrantedWith == "SELECT ANY DICTIONARY")
            {
                grants.Add("SELECT ANY DICTIONARY");
            }
            else
            {
                foreach (var view in new[] { "V_$DATABASE", "V_$LOG", "V_$LOGFILE", "V_$ARCHIVED_LOG", "V_$LOGMNR_CONTENTS", "V_$LOGMNR_LOGS", "V_$TRANSACTION", "V_$PDBS" })
                    grants.Add($"{viewsGrantedWith} ON SYS.{view}");
            }

            var statements = new List<string> { $"CREATE USER {login} IDENTIFIED BY \"pass\" CONTAINER = ALL" };
            foreach (var grant in grants)
                statements.Add($"GRANT {grant} TO {login} CONTAINER = ALL");
            statements.Add($"ALTER USER {login} SET CONTAINER_DATA = (CDB$ROOT, \"{pdb}\") CONTAINER = CURRENT");
            ExecuteAsAdmin(statements.ToArray());
            try
            {
                ExecuteOracle(ownerConnectionString, $"GRANT SELECT ON customers TO {login}");

                var schema = await GetSchemaThroughEndpointAsync(WithLogin(cdcConnectionString, login, "pass"), schemaName);

                Assert.Empty(schema.Errors);
                Assert.True(schema.Success);
            }
            finally
            {
                DropCommonLogin(login);
            }
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task SettingsCheck_ConnectionToTheServerLevel_IsRefused()
        {
            using var teardown = WithOracleCdcDatabase(out _, out var cdcConnectionString, out var schemaName);

            // the CDC login, but at the admin connection's CDB$ROOT service instead of the PDB
            var password = Regex.Match(cdcConnectionString, "(?i)password=([^;]*)").Groups[1].Value;
            var serverLevelConnectionString = OracleConnectionString.Instance.GetUserConnectionString(OracleCdcLoginName, password);

            var schema = await GetSchemaThroughEndpointAsync(serverLevelConnectionString, schemaName);

            Assert.False(schema.Success);
            Assert.Contains(schema.Errors, e => e.Contains("points at the Oracle server level (CDB$ROOT)"));
        }

        private static void DropCommonLogin(string login)
        {
            using var admin = new OracleConnection(OracleConnectionString.Instance.VerifiedConnectionString.Value);
            admin.Open();

            // end the login's open sessions first, or DROP USER fails with ORA-01940
            var sessions = new List<string>();
            using (var cmd = new OracleCommand($"SELECT sid, serial# FROM v$session WHERE username = '{login}'", admin))
            using (var reader = cmd.ExecuteReader())
            {
                while (reader.Read())
                    sessions.Add($"{reader.GetValue(0)},{reader.GetValue(1)}");
            }

            foreach (var session in sessions)
            {
                using var kill = new OracleCommand($"ALTER SYSTEM KILL SESSION '{session}' IMMEDIATE", admin);
                kill.ExecuteNonQuery();
            }

            using var drop = new OracleCommand($"DROP USER {login} CASCADE", admin);
            drop.ExecuteNonQuery();
        }
    }
}
