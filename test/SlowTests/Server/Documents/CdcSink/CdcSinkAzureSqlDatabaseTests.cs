using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.CdcSink.Schema;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Raven.Client.Documents.Operations.ETL.SQL;
using Tests.Infrastructure;
using Xunit;
using DisposableAction = Raven.Client.Util.DisposableAction;

namespace SlowTests.Server.Documents.CdcSink
{
    /// <summary>
    /// CDC Sink against a real Azure SQL Database (EngineEdition 5: no SQL Server Agent, no msdb), given by
    /// RAVEN_AZURE_SQL_DATABASE_CONNECTION_STRING with a db_owner login. The database is shared and cannot be
    /// created or dropped per test, so each test works in its own schema and removes it at the end.
    /// </summary>
    public class CdcSinkAzureSqlDatabaseTests : CdcSinkIntegrationTestBase
    {
        private const int AzureSqlDatabaseEngineEdition = 5;

        private static string ConnectionString => RavenTestHelper.EnvironmentVariables.AzureSqlDatabaseConnectionString;

        public CdcSinkAzureSqlDatabaseTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Sinks, AzureSqlDatabaseRequired = true)]
        public async Task SourceVerification_Succeeds()
        {
            using var table = WithOrdersTable(out var schema);
            using var store = GetDocumentStore();

            var connection = new SqlConnectionString { FactoryName = "Microsoft.Data.SqlClient", ConnectionString = ConnectionString };
            var result = await store.Maintenance.SendAsync(new GetCdcSinkSchemaOperation(connection, new[] { schema }));

            Assert.Empty(result.Errors);
            Assert.True(result.Success);
            Assert.True(result.HasPermissionToSetup);
            Assert.DoesNotContain(result.Warnings, w => w.Contains("SQL Server Agent"));

            var orders = Assert.Single(result.Tables);
            Assert.Equal("orders", orders.SourceTableName);
            Assert.True(orders.IsCdcEnabled);
        }

        [RavenFact(RavenTestCategory.Sinks, AzureSqlDatabaseRequired = true)]
        public async Task InitialLoadAndLiveChanges()
        {
            using var table = WithOrdersTable(out var schema);
            ExecuteSql($"INSERT INTO [{schema}].orders (id, name) VALUES (1, N'Alpha'), (2, N'Beta')");

            using var store = GetDocumentStore();
            store.Maintenance.Send(new PutConnectionStringOperation<SqlConnectionString>(new SqlConnectionString
            {
                Name = "azure-sql",
                FactoryName = "Microsoft.Data.SqlClient",
                ConnectionString = ConnectionString
            }));

            var config = new CdcSinkConfiguration
            {
                Name = "azure-sql-cdc",
                ConnectionStringName = "azure-sql",
                Tables = new List<CdcSinkTableConfig>
                {
                    new CdcSinkTableConfig
                    {
                        CollectionName = "Items",
                        SourceTableSchema = schema,
                        SourceTableName = "orders",
                        PrimaryKeyColumns = new List<string> { "id" },
                        Columns = new List<CdcColumnMapping>
                        {
                            new CdcColumnMapping { Column = "id", Name = "DbId" },
                            new CdcColumnMapping { Column = "name", Name = "Name" }
                        }
                    }
                }
            };
            AddCdcSink(store, config);

            await WaitForCdcInitialLoadAsync(store, config.Name, timeoutMs: 120_000);
            Assert.Equal("Alpha", (await WaitForSinkDocumentAsync<Item>(store, config.Name, "Items/1")).Name);
            Assert.Equal("Beta", (await WaitForSinkDocumentAsync<Item>(store, config.Name, "Items/2")).Name);

            // From here on the changes come through Azure's own CDC scheduler, which replaces the SQL Server Agent jobs
            ExecuteSql($"INSERT INTO [{schema}].orders (id, name) VALUES (3, N'Gamma')");
            Assert.Equal("Gamma", (await WaitForSinkDocumentAsync<Item>(store, config.Name, "Items/3")).Name);

            ExecuteSql($"UPDATE [{schema}].orders SET name = N'Alpha 2' WHERE id = 1");
            var updatedName = await WaitForValueAsync(async () =>
            {
                using var session = store.OpenAsyncSession();
                return (await session.LoadAsync<Item>("Items/1"))?.Name;
            }, "Alpha 2", timeout: 60_000);
            Assert.Equal("Alpha 2", updatedName);

            ExecuteSql($"DELETE FROM [{schema}].orders WHERE id = 2");
            Assert.True(await WaitForDocumentDeletionAsync(store, "Items/2", timeoutMs: 60_000));
        }

        private DisposableAction WithOrdersTable(out string schema)
        {
            Assert.Equal(AzureSqlDatabaseEngineEdition, ExecuteScalar<int>("SELECT CAST(SERVERPROPERTY('EngineEdition') AS int)"));

            var name = "cdc_" + Guid.NewGuid().ToString("N")[..12];
            ExecuteSql("IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()) = 0 EXEC sys.sp_cdc_enable_db");
            ExecuteSql($"CREATE SCHEMA [{name}]");
            ExecuteSql($"CREATE TABLE [{name}].orders (id INT NOT NULL PRIMARY KEY, name NVARCHAR(100) NOT NULL)");
            ExecuteSql($"EXEC sys.sp_cdc_enable_table @source_schema = N'{name}', @source_name = N'orders', @role_name = NULL");
            WaitForCdcCaptureInstance(name);

            schema = name;
            return new DisposableAction(() => ExecuteSql(
                $"EXEC sys.sp_cdc_disable_table @source_schema = N'{name}', @source_name = N'orders', @capture_instance = N'all'; " +
                $"DROP TABLE [{name}].orders; DROP SCHEMA [{name}];"));
        }

        private static void WaitForCdcCaptureInstance(string schema)
        {
            var sw = Stopwatch.StartNew();
            while (ExecuteScalar<object>($"SELECT capture_instance FROM cdc.change_tables WHERE source_object_id = OBJECT_ID(N'[{schema}].[orders]')") == null)
            {
                if (sw.Elapsed > TimeSpan.FromSeconds(60))
                    throw new TimeoutException($"CDC capture instance for [{schema}].[orders] was not created within 60 seconds.");

                Thread.Sleep(500);
            }
        }

        private static void ExecuteSql(string sql)
        {
            using var connection = new SqlConnection(ConnectionString);
            connection.Open();
            using var cmd = new SqlCommand(sql, connection);
            cmd.CommandTimeout = 120;
            cmd.ExecuteNonQuery();
        }

        private static T ExecuteScalar<T>(string sql)
        {
            using var connection = new SqlConnection(ConnectionString);
            connection.Open();
            using var cmd = new SqlCommand(sql, connection);
            return (T)cmd.ExecuteScalar();
        }
    }
}
