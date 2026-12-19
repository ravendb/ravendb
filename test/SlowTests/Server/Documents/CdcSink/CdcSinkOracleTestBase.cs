using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Raven.Client.Documents.Operations.ETL.SQL;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Server.SqlMigration;
using Xunit;

namespace SlowTests.Server.Documents.CdcSink
{
    /// <summary>
    /// Oracle CDC tests run one at a time, like the other databases' (<see cref="CdcSinkMySqlTests"/>): Oracle's redo log is
    /// shared by the whole server, and the log gap test moves an archived log away for a moment.
    /// </summary>
    [CollectionDefinition(nameof(CdcSinkOracleTests), DisableParallelization = true)]
    public class CdcSinkOracleTests;

    /// <summary>
    /// What the tests that need an Oracle server share: running a statement as a schema's owner, creating a table the CDC login
    /// may read, the connection string and the one-table configuration of a task, and turning a task off. Each test creates
    /// its schema before its store, so the store (and the CDC Sink task) is disposed first and the schema is dropped after it.
    /// </summary>
    public abstract class CdcSinkOracleTestBase : CdcSinkIntegrationTestBase
    {
        protected CdcSinkOracleTestBase(ITestOutputHelper output) : base(output)
        {
        }

        protected void ExecuteOracle(string connectionString, string sql)
        {
            ExecuteSqlQuery(MigrationProvider.Oracle, connectionString, sql);
        }

        protected void CreateTable(string ownerConnectionString, string createSql, string tableName, params string[] inserts)
        {
            ExecuteOracle(ownerConnectionString, createSql);
            foreach (var insert in inserts)
                ExecuteOracle(ownerConnectionString, insert);
            ExecuteOracle(ownerConnectionString, $"GRANT SELECT ON {tableName} TO {OracleCdcLoginName}");
        }

        protected static SqlConnectionString SetupSqlConnectionString(IDocumentStore store, string cdcConnectionString)
        {
            var sqlCs = new SqlConnectionString
            {
                Name = "oracle-cdc-test",
                FactoryName = "Oracle.ManagedDataAccess.Client",
                ConnectionString = cdcConnectionString
            };
            store.Maintenance.Send(new PutConnectionStringOperation<SqlConnectionString>(sqlCs));
            return sqlCs;
        }

        protected static CdcSinkConfiguration OneTable(string name, string connectionStringName, string schemaName, string tableName, string collection,
            List<string> primaryKeyColumns, params string[] columns)
        {
            var mappings = new List<CdcColumnMapping>();
            foreach (var column in columns)
                mappings.Add(new CdcColumnMapping { Column = column, Name = column });

            return new CdcSinkConfiguration
            {
                Name = name,
                ConnectionStringName = connectionStringName,
                Tables = new List<CdcSinkTableConfig>
                {
                    new CdcSinkTableConfig
                    {
                        CollectionName = collection,
                        SourceTableSchema = schemaName,
                        SourceTableName = tableName,
                        PrimaryKeyColumns = primaryKeyColumns,
                        Columns = mappings
                    }
                }
            };
        }

        /// <summary>An Oracle DATE value in SQL, from text such as "2026-01-01 10:00:00".</summary>
        protected static string DateLiteral(string text) => $"TO_DATE('{text}', 'YYYY-MM-DD HH24:MI:SS')";

        /// <summary>An Oracle TIMESTAMP value in SQL, from text such as "2026-01-01 10:00:00.123456".</summary>
        protected static string TimestampLiteral(string text) => $"TO_TIMESTAMP('{text}', 'YYYY-MM-DD HH24:MI:SS.FF6')";

        protected async Task<Raven.Server.Documents.CdcSink.CdcSinkProcess> GetProcessAsync(IDocumentStore store, string configName)
        {
            var db = await Databases.GetDocumentDatabaseInstanceFor(store);
            return db.CdcSinkLoader.Processes.FirstOrDefault(p => p.Name == configName);
        }

        /// <summary>
        /// Waits until the task reads live changes: the first copy has ended, and a row inserted after it has arrived, which
        /// only the log reader can deliver. The end of the first copy alone is too early for a test that then changes a
        /// table: for a moment the reader has not read the tables' columns yet, and a change made in that moment is met by
        /// the reader's start, not by a running reader.
        /// </summary>
        protected async Task WaitForLiveSyncAsync(IDocumentStore store, string configName, string ownerConnectionString, string insertSql, string documentId)
        {
            await WaitForCdcInitialLoadAsync(store, configName);
            ExecuteOracle(ownerConnectionString, insertSql);
            await WaitForSinkDocumentAsync<object>(store, configName, documentId);
        }

        /// <summary>
        /// Turns the task off and waits until its process is reloaded as a disabled one, which is never started, so a task that
        /// did not stop fails the test here and not at a later assert.
        /// </summary>
        protected async Task DisableTaskAndWaitAsync(IDocumentStore store, long taskId, string configName)
        {
            store.Maintenance.Send(new ToggleOngoingTaskStateOperation(taskId, OngoingTaskType.CdcSink, disable: true));
            await AssertWaitForValueAsync(async () => (await GetProcessAsync(store, configName))?.Configuration.Disabled == true, true, timeout: 30_000);
        }
    }
}
