using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Oracle.ManagedDataAccess.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Raven.Client.Documents.Operations.ETL.SQL;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Server.SqlMigration;
using Tests.Infrastructure.ConnectionString;
using Xunit;
using DisposableAction = Raven.Client.Util.DisposableAction;

namespace SlowTests.Server.Documents.CdcSink
{
    /// <summary>
    /// Oracle CDC tests run one at a time, as <see cref="CdcSinkMySqlTests"/> do, because the redo log is shared by the whole
    /// CDB and the log gap test moves an archived log away for a moment.
    /// </summary>
    [CollectionDefinition(nameof(CdcSinkOracleTests), DisableParallelization = true)]
    public class CdcSinkOracleTests;

    /// <summary>
    /// Shared setup for the Oracle CDC Sink tests. Each test creates its schema before its store, so the task is disposed
    /// before the schema is dropped.
    /// </summary>
    public abstract class CdcSinkOracleTestBase : CdcSinkIntegrationTestBase
    {
        protected CdcSinkOracleTestBase(ITestOutputHelper output) : base(output)
        {
        }

        // Every test mines the redo log, and its archived logs (200 MB each) fill the shared test server's disk. A reader starts
        // at the current SCN and, after DDL, at the newest dictionary build before it, so the logs that end before that build are
        // never read again. FREMOVE deletes only the file and V$ARCHIVED_LOG still lists it, so we check that the file is there.
        private const string RemoveArchivedLogsSql = """
            DECLARE
                newest_build NUMBER;
                folder VARCHAR2(513);
                separator PLS_INTEGER;
                file_exists BOOLEAN;
                file_length NUMBER;
                block_size BINARY_INTEGER;
            BEGIN
                SELECT MAX(FIRST_CHANGE#) INTO newest_build
                FROM V$ARCHIVED_LOG
                WHERE DICTIONARY_BEGIN = 'YES' AND DELETED = 'NO' AND STATUS = 'A' AND STANDBY_DEST = 'NO'
                  AND RESETLOGS_CHANGE# = (SELECT RESETLOGS_CHANGE# FROM V$DATABASE);
                IF newest_build IS NULL THEN
                    RETURN;
                END IF;

                FOR archived IN (SELECT NAME FROM V$ARCHIVED_LOG
                                 WHERE NAME IS NOT NULL AND DELETED = 'NO' AND NEXT_CHANGE# <= newest_build
                                 ORDER BY NAME) LOOP
                    separator := GREATEST(INSTR(archived.NAME, '/', -1), INSTR(archived.NAME, '\', -1));
                    IF folder IS NULL OR folder <> SUBSTR(archived.NAME, 1, separator - 1) THEN
                        folder := SUBSTR(archived.NAME, 1, separator - 1);
                        EXECUTE IMMEDIATE 'CREATE OR REPLACE DIRECTORY RAVEN_TEST_ARCHIVED_LOGS AS ''' || folder || '''';
                    END IF;
                    UTL_FILE.FGETATTR('RAVEN_TEST_ARCHIVED_LOGS', SUBSTR(archived.NAME, separator + 1), file_exists, file_length, block_size);
                    IF file_exists THEN
                        UTL_FILE.FREMOVE('RAVEN_TEST_ARCHIVED_LOGS', SUBSTR(archived.NAME, separator + 1));
                    END IF;
                END LOOP;
            END;
            """;

        internal override DisposableAction WithOracleCdcDatabase(out string ownerConnectionString, out string cdcConnectionString, out string schemaName)
        {
            var baseDispose = base.WithOracleCdcDatabase(out ownerConnectionString, out cdcConnectionString, out schemaName);
            return new DisposableAction(() =>
            {
                try
                {
                    baseDispose.Dispose();
                }
                finally
                {
                    RemoveArchivedLogsNoReaderNeeds();
                }
            });
        }

        private void RemoveArchivedLogsNoReaderNeeds()
        {
            try
            {
                ExecuteOracle(OracleConnectionString.Instance.VerifiedConnectionString.Value, RemoveArchivedLogsSql);
            }
            catch (OracleException e)
            {
                // best effort: a cleanup that fails must not fail a test that passed
                Output.WriteLine($"Could not remove old archived logs: {e.Message}");
            }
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
        /// Waits until a row inserted after the initial load arrives, which only the redo log reader can deliver. The end of the
        /// initial load alone is too early for a test that then runs DDL, because until the reader has read the table's columns
        /// the DDL is handled by the reader's start and not by the running reader.
        /// </summary>
        protected async Task WaitForLiveSyncAsync(IDocumentStore store, string configName, string ownerConnectionString, string insertSql, string documentId)
        {
            await WaitForCdcInitialLoadAsync(store, configName);
            ExecuteOracle(ownerConnectionString, insertSql);
            await WaitForSinkDocumentAsync<object>(store, configName, documentId);
        }

        /// <summary>
        /// Waits until the process is reloaded as disabled, so a task that did not stop fails the test here and not at a later
        /// assert.
        /// </summary>
        protected async Task DisableTaskAndWaitAsync(IDocumentStore store, long taskId, string configName)
        {
            store.Maintenance.Send(new ToggleOngoingTaskStateOperation(taskId, OngoingTaskType.CdcSink, disable: true));
            await AssertWaitForValueAsync(async () => (await GetProcessAsync(store, configName))?.Configuration.Disabled == true, true, timeout: 30_000);
        }
    }
}
