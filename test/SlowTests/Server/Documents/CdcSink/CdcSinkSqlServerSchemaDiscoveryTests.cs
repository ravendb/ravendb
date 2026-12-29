using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.CdcSink.Schema;
using Raven.Client.Documents.Operations.ETL.SQL;
using Raven.Server.Documents.CdcSink.Schema;
using Raven.Server.SqlMigration;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.CdcSink
{
    [Collection(nameof(CdcSinkSqlServerTests))]
    public class CdcSinkSqlServerSchemaDiscoveryTests : CdcSinkIntegrationTestBase
    {
        // We use the fixture's database, where CDC and its two Agent jobs already exist. Creating the jobs for a new
        // database takes locks in msdb and master, and can lose a deadlock to a session working on another database.
        private readonly string _cdcConnectionString;

        public CdcSinkSqlServerSchemaDiscoveryTests(ITestOutputHelper output, CdcSqlServerFixture fixture) : base(output)
        {
            _cdcConnectionString = fixture.ConnectionString;
        }

        private void ExecuteMsSql(string connectionString, string sql)
        {
            ExecuteSqlQuery(MigrationProvider.MsSQL, connectionString, sql);
        }

        [RavenFact(RavenTestCategory.Sinks, MsSqlRequired = true)]
        public async Task DiscoversTablesColumnsPrimaryKeysAndForeignKeys()
        {
            using var teardown = WithSqlDatabase(MigrationProvider.MsSQL, out var connectionString, out _, dataSet: null, includeData: false);

            ExecuteMsSql(connectionString, @"
                CREATE TABLE customers (
                    id   INT IDENTITY(1,1) PRIMARY KEY,
                    name VARCHAR(200) NOT NULL,
                    photo VARBINARY(MAX)
                );");
            ExecuteMsSql(connectionString, @"
                CREATE TABLE orders (
                    order_id    INT IDENTITY(1,1) PRIMARY KEY,
                    customer_id INT NOT NULL FOREIGN KEY REFERENCES customers(id),
                    total       DECIMAL(12,2) NOT NULL
                );");
            ExecuteMsSql(connectionString, @"
                CREATE TABLE order_items (
                    order_id INT NOT NULL FOREIGN KEY REFERENCES orders(order_id),
                    line_no  INT NOT NULL,
                    qty      INT NOT NULL,
                    PRIMARY KEY (order_id, line_no)
                );");

            var discovery = CdcSinkSchemaDiscovery.For("Microsoft.Data.SqlClient");
            var schema = await discovery.DiscoverAsync(connectionString, schemas: null, CancellationToken.None);

            var customers = schema.Tables.Single(t => t.SourceTableName == "customers");
            Assert.Equal("dbo", customers.SourceTableSchema);
            Assert.Equal(new[] { "id" }, customers.PrimaryKeyColumns);
            Assert.True(customers.Columns.Single(c => c.Name == "id").IsPrimaryKey);

            var photo = customers.Columns.Single(c => c.Name == "photo");
            Assert.Equal("varbinary", photo.NativeType);
            Assert.Equal(CdcColumnType.Attachment, photo.SuggestedType);

            var orders = schema.Tables.Single(t => t.SourceTableName == "orders");
            var ordersFk = Assert.Single(orders.ForeignKeys);
            Assert.Equal(new[] { "customer_id" }, ordersFk.Columns);
            Assert.Equal("customers", ordersFk.ReferencedTable);
            Assert.Equal(new[] { "id" }, ordersFk.ReferencedColumns);

            var items = schema.Tables.Single(t => t.SourceTableName == "order_items");
            Assert.Equal(new[] { "order_id", "line_no" }, items.PrimaryKeyColumns);
        }

        [RavenFact(RavenTestCategory.Sinks, MsSqlCdcRequired = true)]
        public async Task FlagsCdcEnrollmentPerTableAndPerColumn()
        {
            var suffix = Guid.NewGuid().ToString("N");
            var trackedTable = "tracked_" + suffix;
            var untrackedTable = "untracked_" + suffix;

            ExecuteMsSql(_cdcConnectionString, $@"
                CREATE TABLE {trackedTable} (id INT IDENTITY(1,1) PRIMARY KEY, name VARCHAR(100), secret VARCHAR(100));
                CREATE TABLE {untrackedTable} (id INT IDENTITY(1,1) PRIMARY KEY, name VARCHAR(100));");

            // Enable CDC on `tracked` with a column allow-list.
            // `untracked` stays out of cdc.change_tables.
            ExecuteMsSql(_cdcConnectionString, $@"
                EXEC sys.sp_cdc_enable_table
                    @source_schema   = N'dbo',
                    @source_name     = N'{trackedTable}',
                    @role_name       = NULL,
                    @captured_column_list = N'id, name'");

            var discovery = CdcSinkSchemaDiscovery.For("Microsoft.Data.SqlClient");
            var schema = await discovery.DiscoverAsync(_cdcConnectionString, schemas: null, CancellationToken.None);

            var tracked = schema.Tables.Single(t => t.SourceTableName == trackedTable);
            Assert.True(tracked.IsCdcEnabled);
            Assert.True(tracked.Columns.Single(c => c.Name == "id").IsCdcCapturable);
            Assert.True(tracked.Columns.Single(c => c.Name == "name").IsCdcCapturable);

            var secret = tracked.Columns.Single(c => c.Name == "secret");
            Assert.False(secret.IsCdcCapturable);
            Assert.False(string.IsNullOrEmpty(secret.UnsupportedReason));

            var untracked = schema.Tables.Single(t => t.SourceTableName == untrackedTable);
            Assert.False(untracked.IsCdcEnabled);
            Assert.All(untracked.Columns, c =>
            {
                Assert.False(c.IsCdcCapturable);
                Assert.False(string.IsNullOrEmpty(c.UnsupportedReason));
            });
        }

        [RavenFact(RavenTestCategory.Sinks, MsSqlRequired = true)]
        public async Task RespectsSchemasFilter()
        {
            using var teardown = WithSqlDatabase(MigrationProvider.MsSQL, out var connectionString, out _, dataSet: null, includeData: false);

            ExecuteMsSql(connectionString, "CREATE SCHEMA sales;");
            ExecuteMsSql(connectionString, "CREATE TABLE sales.items (id INT IDENTITY(1,1) PRIMARY KEY, name VARCHAR(100));");
            ExecuteMsSql(connectionString, "CREATE TABLE dbo.unrelated (id INT IDENTITY(1,1) PRIMARY KEY, junk VARCHAR(100));");

            var discovery = CdcSinkSchemaDiscovery.For("Microsoft.Data.SqlClient");

            var salesOnly = await discovery.DiscoverAsync(connectionString, new[] { "sales" }, CancellationToken.None);
            Assert.Single(salesOnly.Tables);
            Assert.Equal("items", salesOnly.Tables[0].SourceTableName);

            // No schemas hint => defaults to dbo (the SQL Server CDC/Studio default), not the login's actual default schema.
            var defaultOnly = await discovery.DiscoverAsync(connectionString, schemas: null, CancellationToken.None);
            Assert.Single(defaultOnly.Tables);
            Assert.Equal("unrelated", defaultOnly.Tables[0].SourceTableName);
        }

        [RavenFact(RavenTestCategory.Sinks, MsSqlCdcRequired = true)]
        public async Task ExcludesCdcAndSystemSchemaTablesFromDiscovery()
        {
            var trackedTable = "tracked_" + Guid.NewGuid().ToString("N");

            ExecuteMsSql(_cdcConnectionString, $"CREATE TABLE {trackedTable} (id INT IDENTITY(1,1) PRIMARY KEY, name VARCHAR(100));");

            // A CDC-enabled database holds the internal cdc.* catalog (cdc.change_tables, cdc.lsn_time_mapping,
            // cdc.dbo_<table>_CT, ...) plus dbo.systranschemas. None of those are valid CDC sources.
            ExecuteMsSql(_cdcConnectionString, $@"
                EXEC sys.sp_cdc_enable_table
                    @source_schema = N'dbo',
                    @source_name   = N'{trackedTable}',
                    @role_name     = NULL");

            var discovery = CdcSinkSchemaDiscovery.For("Microsoft.Data.SqlClient");
            var schema = await discovery.DiscoverAsync(_cdcConnectionString, schemas: null, CancellationToken.None);

            Assert.DoesNotContain(schema.Tables, t => string.Equals(t.SourceTableSchema, "cdc", StringComparison.OrdinalIgnoreCase));
            Assert.DoesNotContain(schema.Tables, t => string.Equals(t.SourceTableSchema, "sys", StringComparison.OrdinalIgnoreCase));
            Assert.DoesNotContain(schema.Tables, t => string.Equals(t.SourceTableName, "systranschemas", StringComparison.OrdinalIgnoreCase));
            Assert.Contains(schema.Tables, t => string.Equals(t.SourceTableName, trackedTable, StringComparison.OrdinalIgnoreCase));
        }

        [RavenFact(RavenTestCategory.Sinks, MsSqlRequired = true)]
        public async Task TwoSchemasWithIdenticalConstraintNames_DoNotCollide()
        {
            using var teardown = WithSqlDatabase(MigrationProvider.MsSQL, out var connectionString, out _, dataSet: null, includeData: false);

            ExecuteMsSql(connectionString, "CREATE SCHEMA s1;");
            ExecuteMsSql(connectionString, "CREATE SCHEMA s2;");
            ExecuteMsSql(connectionString, "CREATE TABLE s1.parent_a (id_a INT NOT NULL, CONSTRAINT pk_shared PRIMARY KEY (id_a));");
            ExecuteMsSql(connectionString, @"
                CREATE TABLE s1.child_a (cid INT PRIMARY KEY, ref_a INT NOT NULL,
                    CONSTRAINT fk_shared FOREIGN KEY (ref_a) REFERENCES s1.parent_a(id_a));");
            ExecuteMsSql(connectionString, "CREATE TABLE s2.parent_b (id_b INT NOT NULL, CONSTRAINT pk_shared PRIMARY KEY (id_b));");
            ExecuteMsSql(connectionString, @"
                CREATE TABLE s2.child_b (cid INT PRIMARY KEY, ref_b INT NOT NULL,
                    CONSTRAINT fk_shared FOREIGN KEY (ref_b) REFERENCES s2.parent_b(id_b));");

            var discovery = CdcSinkSchemaDiscovery.For("Microsoft.Data.SqlClient");
            var schema = await discovery.DiscoverAsync(connectionString, new[] { "s1", "s2" }, CancellationToken.None);

            // PK join keyed by (schema, constraint): each parent keeps its own PK column.
            var parentA = schema.Tables.Single(t => t.SourceTableSchema == "s1" && t.SourceTableName == "parent_a");
            Assert.Equal(new[] { "id_a" }, parentA.PrimaryKeyColumns);
            var parentB = schema.Tables.Single(t => t.SourceTableSchema == "s2" && t.SourceTableName == "parent_b");
            Assert.Equal(new[] { "id_b" }, parentB.PrimaryKeyColumns);

            // FK cache keyed by (schema, constraint): each child resolves to the parent in its own schema.
            var childA = schema.Tables.Single(t => t.SourceTableSchema == "s1" && t.SourceTableName == "child_a");
            var fkA = Assert.Single(childA.ForeignKeys);
            Assert.Equal(new[] { "ref_a" }, fkA.Columns);
            Assert.Equal("s1", fkA.ReferencedSchema);
            Assert.Equal("parent_a", fkA.ReferencedTable);
            Assert.Equal(new[] { "id_a" }, fkA.ReferencedColumns);

            var childB = schema.Tables.Single(t => t.SourceTableSchema == "s2" && t.SourceTableName == "child_b");
            var fkB = Assert.Single(childB.ForeignKeys);
            Assert.Equal(new[] { "ref_b" }, fkB.Columns);
            Assert.Equal("s2", fkB.ReferencedSchema);
            Assert.Equal("parent_b", fkB.ReferencedTable);
            Assert.Equal(new[] { "id_b" }, fkB.ReferencedColumns);
        }

        [RavenFact(RavenTestCategory.Sinks, MsSqlRequired = true)]
        public async Task SourceVerification_DbOwnerWithoutViewServerState_Succeeds()
        {
            // A db_owner-only login (a common CDC setup) is denied sys.dm_server_services. The SQL Agent
            // check must treat that as "can't check" instead of failing the whole source verification.
            using var teardown = WithSqlDatabase(MigrationProvider.MsSQL, out var connectionString, out _, dataSet: null, includeData: false);

            using (var connection = new SqlConnection(connectionString))
            {
                connection.Open();
                using var cmd = new SqlCommand("SELECT CAST(SERVERPROPERTY('IsIntegratedSecurityOnly') AS int)", connection);
                if ((int)cmd.ExecuteScalar() == 1)
                    Assert.Skip("The SQL Server allows Windows logins only, so a SQL login without VIEW SERVER STATE cannot be created.");
            }

            ExecuteMsSql(connectionString, "CREATE TABLE orders (id INT IDENTITY(1,1) PRIMARY KEY, name VARCHAR(100));");

            var login = "cdc_dbowner_" + Guid.NewGuid().ToString("N")[..8];
            var password = Guid.NewGuid().ToString("N") + "aA1!";
            ExecuteMsSql(connectionString, $"CREATE LOGIN [{login}] WITH PASSWORD = N'{password}', CHECK_POLICY = OFF;");
            try
            {
                ExecuteMsSql(connectionString, $"CREATE USER [{login}] FOR LOGIN [{login}]; ALTER ROLE db_owner ADD MEMBER [{login}];");

                var dbOwnerConnectionString = new SqlConnectionStringBuilder(connectionString)
                {
                    IntegratedSecurity = false,
                    UserID = login,
                    Password = password,
                    Pooling = false
                }.ConnectionString;

                using var store = GetDocumentStore();
                var result = await store.Maintenance.SendAsync(new GetCdcSinkSchemaOperation(new SqlConnectionString
                {
                    FactoryName = "Microsoft.Data.SqlClient",
                    ConnectionString = dbOwnerConnectionString
                }));

                Assert.Empty(result.Errors);
                Assert.True(result.Success);
                Assert.True(result.HasPermissionToSetup);
                Assert.Equal("orders", Assert.Single(result.Tables).SourceTableName);
            }
            finally
            {
                ExecuteMsSql(connectionString, $"DROP LOGIN [{login}];");
            }
        }
    }
}
