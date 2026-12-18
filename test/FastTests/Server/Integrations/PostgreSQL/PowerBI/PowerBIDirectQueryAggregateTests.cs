using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Server.Documents;
using Raven.Server.Integrations.PostgreSQL;
using Raven.Server.Integrations.PostgreSQL.Exceptions;
using Raven.Server.Integrations.PostgreSQL.PowerBI;
using Tests.Infrastructure;
using Xunit;
using static Tests.Infrastructure.PostgreSqlHelper;

namespace FastTests.Server.Integrations.PostgreSQL.PowerBI
{
    public sealed class PowerBIDirectQueryAggregateTests(ITestOutputHelper output) : RavenTestBase(output)
    {
        [RavenFact(RavenTestCategory.PostgreSql | RavenTestCategory.PowerBi, LicenseRequired = true)]
        public async Task Sum_over_another_field_returns_the_sum_per_key()
        {
            using var store = GetDocumentStore();
            await Seed(store);
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var (type, rows) = await RunWarm(
                "select \"_\".\"Company\", \"_\".\"a0\" from (select \"rows\".\"Company\" as \"Company\", sum(\"rows\".\"Freight\") as \"a0\" from (from Orders) \"rows\" group by \"Company\") \"_\" limit 1000",
                store, database);

            Assert.Equal(nameof(PowerBIDirectQuery), type);
            Assert.Equal("big/12,small/2", Format(rows));
        }

        [RavenTheory(RavenTestCategory.PostgreSql | RavenTestCategory.PowerBi, LicenseRequired = true)]
        [InlineData("select \"_\".\"Freight\", \"_\".\"a0\" from (select \"rows\".\"Freight\" as \"Freight\", sum(\"rows\".\"Freight\") as \"a0\" from (from Orders) \"rows\" group by \"Freight\") \"_\" limit 1000")]
        [InlineData("select \"rows\".\"Freight\" as \"Freight\", sum(\"rows\".\"Freight\") as \"a0\" from (from Orders) \"rows\" group by \"Freight\" limit 1000")]
        [InlineData("select \"_\".\"Company\", \"_\".\"Freight\", \"_\".\"a0\" from (select \"rows\".\"Company\" as \"Company\", \"rows\".\"Freight\" as \"Freight\", sum(\"rows\".\"Freight\") as \"a0\" from (from Orders) \"rows\" group by \"Company\", \"Freight\") \"_\" limit 1000")]
        public async Task Sum_over_a_group_key_over_an_rql_source_returns_a_pg_error(string sql)
        {
            using var store = GetDocumentStore();
            await Seed(store);
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            Assert.Throws<PgErrorException>(() => PgQuery.CreateInstance(sql, Array.Empty<int>(), database, session: null));
        }

        [RavenTheory(RavenTestCategory.PostgreSql | RavenTestCategory.PowerBi, LicenseRequired = true)]
        [InlineData("select \"_\".\"Freight\", \"_\".\"a0\" from (select \"rows\".\"Freight\" as \"Freight\", sum(\"rows\".\"Freight\") as \"a0\" from (select \"Freight\" from \"public\".\"Orders\" \"$Table\") \"rows\" group by \"Freight\") \"_\" where not \"_\".\"a0\" is null limit 1000001")]
        [InlineData("SELECT \"Freight\", SUM(\"Freight\") AS \"s\" FROM \"public\".\"Orders\" GROUP BY 1")]
        public async Task Sum_over_a_group_key_returns_a_pg_error_explaining_why(string sql)
        {
            using var store = GetDocumentStore();
            await Seed(store);
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var error = Assert.Throws<PgErrorException>(() => PgQuery.CreateInstance(sql, Array.Empty<int>(), database, session: null));
            Assert.Equal(PgErrorCodes.FeatureNotSupported, error.ErrorCode);
            Assert.Contains("over the GROUP BY key \"Freight\"", error.Message);
        }

        [RavenTheory(RavenTestCategory.PostgreSql | RavenTestCategory.PowerBi, LicenseRequired = true)]
        [InlineData("select \"_\".\"Company\", \"_\".\"a0\" from (select \"rows\".\"Company\" as \"Company\", count(1) as \"a0\" from (from Orders) \"rows\" group by \"Company\") \"_\" limit 1000")]
        [InlineData("select \"_\".\"Company\", \"_\".\"a0\" from (select \"rows\".\"Company\" as \"Company\", count(*) as \"a0\" from (select \"Company\" from \"public\".\"Orders\" \"$Table\") \"rows\" group by \"Company\") \"_\" where not \"_\".\"a0\" is null limit 1000001")]
        [InlineData("select \"_\".\"Freight\", \"_\".\"a0\" from (select \"rows\".\"Freight\" as \"Freight\", count(1) as \"a0\" from (from Orders) \"rows\" group by \"Freight\") \"_\" limit 1000")]
        public async Task Count_of_rows_returns_the_count_per_key(string sql)
        {
            using var store = GetDocumentStore();
            await Seed(store);
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var (type, rows) = await RunWarm(sql, store, database);

            Assert.Equal(nameof(PowerBIDirectQuery), type);
            Assert.Equal(sql.Contains("\"Freight\" as \"Freight\"") ? "1/2,3/4" : "big/4,small/2", Format(rows));
        }

        [RavenTheory(RavenTestCategory.PostgreSql | RavenTestCategory.PowerBi, LicenseRequired = true)]
        [InlineData("count(distinct \"rows\".\"Freight\")")]
        [InlineData("sum(\"rows\".\"Freight\") filter (where \"rows\".\"Freight\" > 1)")]
        [InlineData("sum(1)")]
        [InlineData("count(null)")]
        [InlineData("stddev(\"rows\".\"Freight\")")]
        [InlineData("string_agg(\"rows\".\"Company\", ',')")]
        [InlineData("lower(\"rows\".\"Company\")")]
        public async Task Aggregate_without_an_exact_rql_form_returns_a_pg_error(string aggregate)
        {
            using var store = GetDocumentStore();
            await Seed(store);
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var sql = $"select \"_\".\"Company\", \"_\".\"a0\" from (select \"rows\".\"Company\" as \"Company\", {aggregate} as \"a0\" from (select \"Company\", \"Freight\" from \"public\".\"Orders\" \"$Table\") \"rows\" group by \"Company\") \"_\" limit 1000";

            Assert.Throws<PgErrorException>(() => PgQuery.CreateInstance(sql, Array.Empty<int>(), database, session: null));
        }

        private static async Task Seed(IDocumentStore store)
        {
            using var session = store.OpenAsyncSession();
            foreach (var freight in new[] { 3, 3, 3, 3, 1, 1 })
                await session.StoreAsync(new Order { Freight = freight, Company = freight > 2 ? "big" : "small" });
            await session.SaveChangesAsync();
        }

        private async Task<(string Type, List<string[]> Rows)> RunWarm(string sql, IDocumentStore store, DocumentDatabase database)
        {
            await Run(sql, database);
            Indexes.WaitForIndexing(store);
            return await Run(sql, database);
        }

        private static async Task<(string Type, List<string[]> Rows)> Run(string sql, DocumentDatabase database)
        {
            using var query = PgQuery.CreateInstance(sql, Array.Empty<int>(), database, session: null);
            await query.Init();
            return (query.GetType().Name, ParseDataRows(await ExecuteToWireAsync(query, TestContext.Current.CancellationToken)));
        }

        private static string Format(List<string[]> rows) =>
            string.Join(",", rows.Select(r => string.Join("/", r)).OrderBy(x => x, StringComparer.Ordinal));

        private sealed class Order
        {
            public string Company { get; set; }
            public double Freight { get; set; }
        }
    }
}
