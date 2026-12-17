using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.CdcSink.Test;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Raven.Client.Documents.Operations.ETL.SQL;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.CdcSink
{
    /// <summary>
    /// The Oracle mapping preview (<c>TestCdcSinkMappingOperation</c>), run as the CDC login, which owns no tables.
    /// </summary>
    [Collection(nameof(CdcSinkOracleTests))]
    public class CdcSinkOracleTestMappingTests : CdcSinkOracleTestBase
    {
        public CdcSinkOracleTestMappingTests(ITestOutputHelper output) : base(output)
        {
        }

        private static CdcSinkTableConfig Table(string schemaName, string tableName, string collection, string key, params string[] columns)
        {
            var mappings = new List<CdcColumnMapping>();
            foreach (var column in columns)
                mappings.Add(new CdcColumnMapping { Column = column, Name = column });

            return new CdcSinkTableConfig
            {
                CollectionName = collection,
                SourceTableSchema = schemaName,
                SourceTableName = tableName,
                PrimaryKeyColumns = new List<string> { key },
                Columns = mappings
            };
        }

        private static TestCdcSinkMappingRequest Request(CdcSinkTableConfig table, string cdcConnectionString, TestCdcSinkRowSelector selector,
            int maxRows = 1, params string[] keyValues)
        {
            return new TestCdcSinkMappingRequest
            {
                Configuration = new CdcSinkConfiguration
                {
                    Name = "oracle-preview",
                    Tables = new List<CdcSinkTableConfig> { table }
                },
                Connection = new SqlConnectionString
                {
                    FactoryName = "Oracle.ManagedDataAccess.Client",
                    ConnectionString = cdcConnectionString
                },
                SourceTableSchema = table.SourceTableSchema,
                SourceTableName = table.SourceTableName,
                RowSelector = selector,
                PrimaryKeyValues = keyValues.Length == 0 ? null : keyValues,
                Operation = TestCdcSinkOperation.Upsert,
                MaxRows = maxRows
            };
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Preview_FirstRows_AppliesThePatch()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE products (id NUMBER(10) PRIMARY KEY, name VARCHAR2(200) NOT NULL, price NUMBER(12,2) NOT NULL)",
                "products",
                "INSERT INTO products VALUES (3, 'Gamma', 29.99)",
                "INSERT INTO products VALUES (1, 'Alpha', 9.99)",
                "INSERT INTO products VALUES (2, 'Beta', 19.99)");

            var table = Table(schemaName, "PRODUCTS", "Products", "ID", "ID", "NAME", "PRICE");
            table.Patch = "this.Label = $row.NAME + ' - $' + $row.PRICE;";

            var result = await store.Maintenance.SendAsync(new TestCdcSinkMappingOperation(Request(table, cdcConnectionString, TestCdcSinkRowSelector.First, maxRows: 2)));

            Assert.Empty(result.Errors);
            Assert.Equal(2, result.Results.Count);
            Assert.Equal("Products/1", result.Results[0].DocumentId);
            Assert.Null(result.Results[0].Error);
            Assert.Contains("\"Label\":\"Alpha - $9.99\"", result.Results[0].Document);
            Assert.Equal("Products/2", result.Results[1].DocumentId);
        }

        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Preview_ByPrimaryKey_BindsEachKeyByItsColumnType()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE widgets (id NUMBER(10) PRIMARY KEY, label VARCHAR2(100))", "widgets",
                "INSERT INTO widgets VALUES (101, 'one-oh-one')");
            // '007' and '7' are equal as numbers, so a text key bound as a number would find either row
            CreateTable(ownerConnectionString, "CREATE TABLE codes (code VARCHAR2(10) PRIMARY KEY, label VARCHAR2(100))", "codes",
                "INSERT INTO codes VALUES ('007', 'bond')",
                "INSERT INTO codes VALUES ('7', 'seven')");
            CreateTable(ownerConnectionString, "CREATE TABLE tokens (token RAW(16) PRIMARY KEY, label VARCHAR2(100))", "tokens",
                "INSERT INTO tokens VALUES (HEXTORAW('00112233445566778899AABBCCDDEEFF'), 'raw')");

            var widgets = await store.Maintenance.SendAsync(new TestCdcSinkMappingOperation(Request(
                Table(schemaName, "WIDGETS", "Widgets", "ID", "ID", "LABEL"), cdcConnectionString, TestCdcSinkRowSelector.ByPrimaryKey, keyValues: "101")));
            Assert.Empty(widgets.Errors);
            Assert.Equal("Widgets/101", Assert.Single(widgets.Results).DocumentId);

            var codes = await store.Maintenance.SendAsync(new TestCdcSinkMappingOperation(Request(
                Table(schemaName, "CODES", "Codes", "CODE", "CODE", "LABEL"), cdcConnectionString, TestCdcSinkRowSelector.ByPrimaryKey, keyValues: "7")));
            Assert.Empty(codes.Errors);
            var code = Assert.Single(codes.Results);
            Assert.Equal("Codes/7", code.DocumentId);
            Assert.Contains("\"LABEL\":\"seven\"", code.Document);

            var tokens = await store.Maintenance.SendAsync(new TestCdcSinkMappingOperation(Request(
                Table(schemaName, "TOKENS", "Tokens", "TOKEN", "TOKEN", "LABEL"), cdcConnectionString, TestCdcSinkRowSelector.ByPrimaryKey,
                keyValues: "00112233445566778899AABBCCDDEEFF")));
            Assert.Empty(tokens.Errors);
            Assert.Contains("\"LABEL\":\"raw\"", Assert.Single(tokens.Results).Document);
        }

        /// <summary>
        /// The preview reads a typed key in the key column's own type, a date in the form the document's id shows it too. Text that
        /// is no date gives an error that names the column.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Preview_ByDateKey_TakesATypedDate()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, "CREATE TABLE events (happened DATE PRIMARY KEY, label VARCHAR2(50))", "events",
                $"INSERT INTO events VALUES ({DateLiteral("2026-01-01 10:00:00")}, 'first')");
            var table = Table(schemaName, "EVENTS", "Events", "HAPPENED", "HAPPENED", "LABEL");

            var first = await store.Maintenance.SendAsync(new TestCdcSinkMappingOperation(Request(table, cdcConnectionString, TestCdcSinkRowSelector.First)));
            Assert.Empty(first.Errors);
            // an id escapes '/', which separates its parts
            var shownKey = Assert.Single(first.Results).DocumentId.Substring("Events/".Length).Replace("\\/", "/");

            foreach (var key in new[] { shownKey, "2026-01-01 10:00:00", "2026-01-01T10:00:00" })
            {
                var byKey = await store.Maintenance.SendAsync(new TestCdcSinkMappingOperation(
                    Request(table, cdcConnectionString, TestCdcSinkRowSelector.ByPrimaryKey, keyValues: key)));
                Assert.True(byKey.Errors.Count == 0, $"key '{key}': {string.Join(Environment.NewLine, byKey.Errors)}");
                Assert.Contains("\"LABEL\":\"first\"", Assert.Single(byKey.Results).Document);
            }

            var wrong = await store.Maintenance.SendAsync(new TestCdcSinkMappingOperation(
                Request(table, cdcConnectionString, TestCdcSinkRowSelector.ByPrimaryKey, keyValues: "tomorrow")));
            Assert.Contains("'tomorrow' for column 'HAPPENED'", Assert.Single(wrong.Errors));
        }

        /// <summary>
        /// A type the driver cannot give and a number too big for a decimal. The task copies the table when they are not mapped, so
        /// the preview shows the row and only warns. Mapped, the task fails on them, so the preview gives the reason.
        /// </summary>
        [RavenTheory(RavenTestCategory.Sinks, Requires = RavenServiceRequirement.OracleSqlCdc)]
        [InlineData("MDSYS.SDO_GEOMETRY", "MDSYS.SDO_GEOMETRY(2001, NULL, MDSYS.SDO_POINT_TYPE(1, 2, NULL), NULL, NULL)")]
        [InlineData("NUMBER", "1e30")]
        public async Task Preview_UnreadableColumn_IsAnErrorOnlyWhenMapped(string columnType, string valueSql)
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            CreateTable(ownerConnectionString, $"CREATE TABLE places (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50), extra {columnType})", "places",
                $"INSERT INTO places VALUES (1, 'kept', {valueSql})");

            var unmapped = await store.Maintenance.SendAsync(new TestCdcSinkMappingOperation(
                Request(Table(schemaName, "PLACES", "Places", "ID", "ID", "NAME"), cdcConnectionString, TestCdcSinkRowSelector.First)));
            Assert.Empty(unmapped.Errors);
            Assert.Contains("\"NAME\":\"kept\"", Assert.Single(unmapped.Results).Document);
            Assert.Contains("'EXTRA'", Assert.Single(unmapped.Warnings));

            var mapped = await store.Maintenance.SendAsync(new TestCdcSinkMappingOperation(
                Request(Table(schemaName, "PLACES", "Places", "ID", "ID", "NAME", "EXTRA"), cdcConnectionString, TestCdcSinkRowSelector.First)));
            Assert.Contains("'EXTRA' cannot be read", Assert.Single(mapped.Errors));
            Assert.Empty(mapped.Results);
        }

        /// <summary>
        /// The preview must show the same JSON for each column as the initial load stores. The driver's default read throws on
        /// a 40-digit NUMBER such as 1/3, and gives other types for NUMBER(12,2) and TIMESTAMP WITH TIME ZONE. The names are
        /// mixed case.
        /// </summary>
        [RavenFact(RavenTestCategory.Sinks, OracleSqlCdcRequired = true)]
        public async Task Preview_GivesTheSameValuesAsTheFirstCopy()
        {
            using var teardown = WithOracleCdcDatabase(out var ownerConnectionString, out var cdcConnectionString, out var schemaName);
            using var store = GetDocumentStore();

            string[] columns = ["Id", "N12_2", "NPLAIN", "BF", "BD", "D", "TS", "TSTZ", "TSLTZ", "IDS", "IYM", "R", "CL", "BL", "MixedCol"];
            CreateTable(ownerConnectionString,
                "CREATE TABLE \"Gauges\" (\"Id\" NUMBER(10) PRIMARY KEY, n12_2 NUMBER(12,2), nplain NUMBER, bf BINARY_FLOAT, bd BINARY_DOUBLE, " +
                "d DATE, ts TIMESTAMP(6), tstz TIMESTAMP(6) WITH TIME ZONE, tsltz TIMESTAMP(6) WITH LOCAL TIME ZONE, " +
                "ids INTERVAL DAY(2) TO SECOND(6), iym INTERVAL YEAR(2) TO MONTH, r RAW(16), cl CLOB, bl BLOB, \"MixedCol\" VARCHAR2(20))",
                "\"Gauges\"",
                "INSERT INTO \"Gauges\" VALUES (1, 1234567890.12, 1/3, 1.5, 2.25, DATE '2026-12-14', TIMESTAMP '2026-12-14 10:11:12.123456', " +
                "TIMESTAMP '2026-12-14 10:11:12.123456 +02:00', TIMESTAMP '2026-12-14 10:11:12.123456', INTERVAL '1 02:03:04.5' DAY TO SECOND, " +
                "INTERVAL '1-2' YEAR TO MONTH, HEXTORAW('CAFE'), 'long text', HEXTORAW('BEEF'), 'mixed')");

            var table = Table(schemaName, "Gauges", "Gauges", "Id", columns);

            var preview = await store.Maintenance.SendAsync(new TestCdcSinkMappingOperation(Request(table, cdcConnectionString, TestCdcSinkRowSelector.First)));
            Assert.Empty(preview.Errors);
            var row = Assert.Single(preview.Results);
            Assert.Null(row.Error);
            Assert.Equal("Gauges/1", row.DocumentId);

            var sqlCs = new SqlConnectionString { Name = "oracle-preview", FactoryName = "Oracle.ManagedDataAccess.Client", ConnectionString = cdcConnectionString };
            store.Maintenance.Send(new PutConnectionStringOperation<SqlConnectionString>(sqlCs));
            var config = new CdcSinkConfiguration { Name = "oracle-copy", ConnectionStringName = sqlCs.Name, Tables = new List<CdcSinkTableConfig> { table } };
            AddCdcSink(store, config);
            await WaitForCdcInitialLoadAsync(store, config.Name);

            using var commands = store.Commands();
            var saved = await commands.GetAsync("Gauges/1");
            Assert.NotNull(saved);

            using var previewJson = JsonDocument.Parse(row.Document);
            using var savedJson = JsonDocument.Parse(saved.BlittableJson.ToString());
            foreach (var column in columns)
            {
                Assert.True(savedJson.RootElement.TryGetProperty(column, out var savedValue), $"the copy saved no {column}");
                Assert.True(previewJson.RootElement.TryGetProperty(column, out var previewValue), $"the preview shows no {column}");
                Assert.Equal($"{column}: {savedValue.GetRawText()}", $"{column}: {previewValue.GetRawText()}");
            }
        }
    }
}
