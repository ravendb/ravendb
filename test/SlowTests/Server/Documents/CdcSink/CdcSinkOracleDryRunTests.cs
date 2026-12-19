using System.Collections.Generic;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.CdcSink.Test;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.CdcSink
{
    /// <summary>
    /// The CDC dry run on Oracle (<c>VerifyCdcSinkOperation</c>): the real reader reads one row
    /// of each table and saves nothing. Each test creates its schema before its store, so the store is disposed first and the
    /// schema is dropped after it.
    /// </summary>
    [Collection(nameof(CdcSinkOracleTests))]
    public class CdcSinkOracleDryRunTests : CdcSinkOracleTestBase
    {
        public CdcSinkOracleDryRunTests(ITestOutputHelper output) : base(output)
        {
        }

        private static CdcSinkTableConfig Table(string schemaName, string tableName, string collection, params string[] columns)
        {
            var mappings = new List<CdcColumnMapping>();
            foreach (var column in columns)
                mappings.Add(new CdcColumnMapping { Column = column, Name = column });

            return new CdcSinkTableConfig
            {
                CollectionName = collection,
                SourceTableSchema = schemaName,
                SourceTableName = tableName,
                PrimaryKeyColumns = new List<string> { "ID" },
                Columns = mappings
            };
        }

        private void CreatePeopleAndOrders(string ownerConnectionString)
        {
            ExecuteOracle(ownerConnectionString, "CREATE TABLE people (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))");
            ExecuteOracle(ownerConnectionString, "INSERT INTO people VALUES (1, 'Ada')");
            ExecuteOracle(ownerConnectionString, "INSERT INTO people VALUES (2, 'Grace')");
            ExecuteOracle(ownerConnectionString, "INSERT INTO people VALUES (3, 'Katherine')");
            ExecuteOracle(ownerConnectionString, "CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, total NUMBER(12,2))");
            ExecuteOracle(ownerConnectionString, "INSERT INTO orders VALUES (10, 9.99)");
            ExecuteOracle(ownerConnectionString, "INSERT INTO orders VALUES (11, 19.99)");
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task DryRun_ReadsOneRowOfEachTable_AndSavesNothing()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreatePeopleAndOrders(ownerConnectionString);
            ExecuteOracle(ownerConnectionString, $"GRANT SELECT ON people TO {OracleCdcLoginName}");
            ExecuteOracle(ownerConnectionString, $"GRANT SELECT ON orders TO {OracleCdcLoginName}");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = new CdcSinkConfiguration
            {
                Name = "oracle-dry-run",
                ConnectionStringName = sqlCs.Name,
                Tables = new List<CdcSinkTableConfig>
                {
                    Table(schemaName, "PEOPLE", "People", "ID", "NAME"),
                    Table(schemaName, "ORDERS", "Orders", "ID", "TOTAL")
                }
            };

            var result = await store.Maintenance.SendAsync(new VerifyCdcSinkOperation(new CdcTestRequest
            {
                Configuration = config,
                Connection = sqlCs
            }));

            Assert.True(result.Success, result.Error);
            Assert.Empty(result.Warnings);
            Assert.Equal(new[] { $"{schemaName}.ORDERS", $"{schemaName}.PEOPLE" }, Sorted(result.CompletedTables));

            var stats = await store.Maintenance.SendAsync(new GetStatisticsOperation());
            Assert.Equal(0, stats.CountOfDocuments);
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task DryRun_TableTheLoginCannotRead_FailsNamingIt()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            // the DBA forgot to grant ORDERS to the CDC login
            CreatePeopleAndOrders(ownerConnectionString);
            ExecuteOracle(ownerConnectionString, $"GRANT SELECT ON people TO {OracleCdcLoginName}");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = new CdcSinkConfiguration
            {
                Name = "oracle-dry-run",
                ConnectionStringName = sqlCs.Name,
                Tables = new List<CdcSinkTableConfig>
                {
                    Table(schemaName, "PEOPLE", "People", "ID", "NAME"),
                    Table(schemaName, "ORDERS", "Orders", "ID", "TOTAL")
                }
            };

            var result = await store.Maintenance.SendAsync(new VerifyCdcSinkOperation(new CdcTestRequest
            {
                Configuration = config,
                Connection = sqlCs
            }));

            Assert.False(result.Success);
            Assert.True(result.Error?.Contains($"cannot read table '{schemaName}.ORDERS' (ORA-00942") == true, result.Error);
            Assert.Contains($"GRANT SELECT ON \"{schemaName}\".\"ORDERS\" TO \"{OracleCdcLoginName}\";", result.Error);

            var stats = await store.Maintenance.SendAsync(new GetStatisticsOperation());
            Assert.Equal(0, stats.CountOfDocuments);
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task DryRun_AgainstLiveTask_LeavesItSyncing()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreatePeopleAndOrders(ownerConnectionString);
            ExecuteOracle(ownerConnectionString, $"GRANT SELECT ON people TO {OracleCdcLoginName}");

            var sqlCs = SetupSqlConnectionString(store, cdcConnectionString);
            var config = new CdcSinkConfiguration
            {
                Name = "oracle-live",
                ConnectionStringName = sqlCs.Name,
                Tables = new List<CdcSinkTableConfig> { Table(schemaName, "PEOPLE", "People", "ID", "NAME") }
            };
            AddCdcSink(store, config);
            await WaitForSinkDocumentAsync<PersonDoc>(store, config.Name, "People/3");
            var errorTask = await WaitForNextProcessError(store, config.Name);

            var result = await store.Maintenance.SendAsync(new VerifyCdcSinkOperation(new CdcTestRequest
            {
                Configuration = config,
                Connection = sqlCs
            }));
            Assert.True(result.Success, result.Error);

            ExecuteOracle(ownerConnectionString, "INSERT INTO people VALUES (4, 'Mary')");
            var mary = await WaitForSinkDocumentAsync<PersonDoc>(store, config.Name, "People/4");
            Assert.Equal("Mary", mary.NAME);

            Assert.False(errorTask.IsCompleted, errorTask.IsCompleted ? errorTask.Result?.ToString() : null);
        }

        private static List<string> Sorted(List<string> values)
        {
            var sorted = new List<string>(values);
            sorted.Sort(string.CompareOrdinal);
            return sorted;
        }

        private class PersonDoc
        {
            public string NAME { get; set; }
        }
    }
}
