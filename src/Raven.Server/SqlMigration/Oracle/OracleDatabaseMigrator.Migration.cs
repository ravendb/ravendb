using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Oracle.ManagedDataAccess.Client;
using Raven.Server.Documents.CdcSink;
using Raven.Server.SqlMigration.Model;
using Raven.Server.SqlMigration.Schema;
using Sparrow.Json.Parsing;

namespace Raven.Server.SqlMigration.Oracle
{
    internal partial class OracleDatabaseMigrator : GenericDatabaseMigrator
    {
        protected override string FactoryName => "Oracle.ManagedDataAccess.Client";

        public OracleDatabaseMigrator(string connectionString) : base(connectionString)
        {
        }

        /// <summary>
        /// Rows for the CDC Sink's mapping preview, read as the initial load reads them so the preview shows what it stores.
        /// The shared reader does not work on Oracle. Its SQL uses <c>LIMIT</c> and <c>@pN</c>, it types the keys from
        /// <see cref="FindSchema"/>, which sees only the tables the login owns, and <c>GetValues</c> throws on a NUMBER of
        /// more than 28 digits.
        /// </summary>
        public override async Task<MigratorRowFetchResult> FetchRowsAsync(
            string tableSchema,
            string tableName,
            IReadOnlyList<string> primaryKeyColumns,
            RowFetchMode mode,
            IReadOnlyList<string> primaryKeyValues,
            int maxRows,
            CancellationToken ct)
        {
            if (maxRows < 1)
                throw new ArgumentOutOfRangeException(nameof(maxRows), $"{nameof(maxRows)} must be >= 1.");

            if (mode == RowFetchMode.ByPrimaryKey)
            {
                if (primaryKeyColumns == null || primaryKeyColumns.Count == 0)
                    throw new ArgumentException("Cannot fetch by primary key when the target table has no primary key columns configured.", nameof(primaryKeyColumns));
                if (primaryKeyValues == null || primaryKeyValues.Count != primaryKeyColumns.Count)
                    throw new ArgumentException($"Expected {primaryKeyColumns.Count} primary-key value(s), got {primaryKeyValues?.Count ?? 0}.", nameof(primaryKeyValues));
            }

            await using var connection = (OracleConnection)OpenConnection();

            // Same session time zone as the initial load, so TIMESTAMP WITH LOCAL TIME ZONE comes back in UTC.
            await using (var session = connection.CreateCommand())
            {
                session.CommandText = "ALTER SESSION SET TIME_ZONE = 'UTC'";
                await session.ExecuteNonQueryAsync(ct);
            }

            await using var cmd = connection.CreateCommand();
            cmd.BindByName = true;

            var table = QuoteTableForRowFetch(tableSchema, tableName);
            switch (mode)
            {
                case RowFetchMode.First:
                    var orderBy = new StringBuilder();
                    if (primaryKeyColumns != null)
                    {
                        foreach (var column in primaryKeyColumns)
                            orderBy.Append(orderBy.Length == 0 ? " ORDER BY " : ", ").Append(QuoteColumnForRowFetch(column));
                    }

                    cmd.CommandText = BuildLimitedSelectQuery(table, whereClause: string.Empty, orderBy.ToString(), maxRows);
                    break;

                case RowFetchMode.ByPrimaryKey:
                    var columnTypes = await ReadTableColumnTypesAsync(connection, tableSchema, tableName, ct);
                    var where = new StringBuilder();
                    for (int i = 0; i < primaryKeyColumns.Count; i++)
                    {
                        cmd.Parameters.Add(new OracleParameter($"p{i}", ReadKeyValue(primaryKeyValues[i], primaryKeyColumns[i], columnTypes, tableSchema, tableName)));
                        if (i > 0)
                            where.Append(" AND ");
                        where.Append(QuoteColumnForRowFetch(primaryKeyColumns[i])).Append(" = :p").Append(i);
                    }

                    // Capped as well, in case the configured key columns do not make a row unique.
                    cmd.CommandText = BuildLimitedSelectQuery(table, where.ToString(), orderByClause: string.Empty, maxRows);
                    break;

                default:
                    throw new ArgumentOutOfRangeException(nameof(mode), mode, "Unknown row-fetch mode.");
            }

            await using var reader = (OracleDataReader)await cmd.ExecuteReaderAsync(ct);

            var columnNames = new string[reader.FieldCount];
            for (int i = 0; i < reader.FieldCount; i++)
                columnNames[i] = reader.GetName(i);

            var rows = new List<object[]>();
            var unreadableColumns = new Dictionary<string, string>();
            while (await reader.ReadAsync(ct))
            {
                var values = new object[reader.FieldCount];
                for (int i = 0; i < values.Length; i++)
                {
                    try
                    {
                        values[i] = reader.IsDBNull(i) ? null : OracleCdcSinkProcess.ReadValue(reader, i);
                    }
                    catch (Exception e) when (e is not OperationCanceledException)
                    {
                        // The initial load does not read a column the mapping leaves out, so it can copy a table with such a value.
                        unreadableColumns[columnNames[i]] = e.Message;
                    }
                }
                rows.Add(values);
            }

            return new MigratorRowFetchResult { ColumnNames = columnNames, Rows = rows, UnreadableColumns = unreadableColumns };
        }

        private static async Task<Dictionary<string, string>> ReadTableColumnTypesAsync(OracleConnection connection, string tableSchema, string tableName, CancellationToken ct)
        {
            var types = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var column in await OracleSchemaQueries.FetchTableColumnsAsync(connection, tableSchema, tableName, ct))
                types[column.Name] = column.DataType;

            if (types.Count == 0)
                throw new InvalidOperationException($"Table '{tableSchema}.{tableName}' was not found in the source database.");

            return types;
        }

        /// <summary>
        /// A key value the user typed, read as the initial load reads its saved paging key. <c>ValueAsObject</c> gives everything
        /// but numbers as text, which Oracle does not accept for a DATE or TIMESTAMP key.
        /// </summary>
        private static object ReadKeyValue(string value, string column, Dictionary<string, string> columnTypes, string tableSchema, string tableName)
        {
            if (columnTypes.TryGetValue(column, out var dataType) == false)
                throw new InvalidOperationException($"Primary key column '{column}' was not found in the schema of table '{tableSchema}.{tableName}'.");

            try
            {
                return OracleCdcSinkProcess.ParseKeyParameter(value, dataType);
            }
            catch (Exception e) when (e is FormatException or OverflowException)
            {
                throw new InvalidOperationException($"Primary key value '{value}' for column '{column}' of table '{tableSchema}.{tableName}' is not a valid {dataType}.", e);
            }
        }

        // The preview quotes names exactly as they are stored. The SQL import's QuoteTable and QuoteColumn leave them raw.
        protected override string QuoteTableForRowFetch(string schema, string tableName) => $"{QuoteColumnForRowFetch(schema)}.{QuoteColumnForRowFetch(tableName)}";

        protected override string QuoteColumnForRowFetch(string columnName) => RowFetchCommandBuilder.QuoteIdentifier(columnName);

        private static readonly OracleCommandBuilder RowFetchCommandBuilder = new OracleCommandBuilder();

        protected override string QuoteColumn(string columnName)
        {
            return $"{columnName}";
        }

        protected override string QuoteTable(string schema, string tableName)
        {
            return $"{tableName}";
        }
        
        private ColumnType MapColumnType(string type)
        {
            type = type.ToLower();



            switch (type)
            {
                // text
                case "char":
                case "nchar":
                case "nvarchar2":
                case "varchar2":
                case "varchar":
                case "long":
                case "raw":
                case "long raw":
                // date
                case "date":
                case "timestamp":
                case "timestamp with time zone":
                case "timestamp with local time zone":
                case "interval year to month":
                case "interval day to second":
                case "timestamp(6)":
                case "timestamp(0)":
                    return ColumnType.String;

                case "smallint":
                case "integer":
                case "int":
                case "real":
                case "double precision":
                case "decimal":
                case "dec":
                case "float":
                case "numeric":
                case "number":
                case "BINARY_FLOAT":
                case "BINARY_DOUBLE":
                case "YEAR":                
                case "MONTH":              
                case "HOUR":                
                case "MINUTE":             
                case "SECOND":             
                    return ColumnType.Number;

                case "bfile":
                case "blob":
                case "clob":
                case "nclob":
                    return ColumnType.Binary;

                case "array":
                    return ColumnType.Array;
                default:
                    return ColumnType.Unsupported;
            }
        }
        
        protected override string LimitRowsNumber(string inputQuery, int? rowsLimit)
        {
            if (rowsLimit.HasValue)
            {
                return $"select * from ({inputQuery}) FETCH NEXT {rowsLimit} ROWS ONLY";
            }


            return inputQuery;
        }

        protected override string BuildLimitedSelectQuery(string quotedTable, string whereClause, string orderByClause, int maxRows)
        {
            var where = string.IsNullOrEmpty(whereClause) ? string.Empty : $" where {whereClause}";
            return $"select * from {quotedTable}{where}{orderByClause} fetch next {maxRows} rows only";
        }

        protected override string GetSelectAllQueryForTable(string tableSchema, string tableName)
        {
            return $"select * from \"{tableName}\"";
        }

        protected override string GetQueryByPrimaryKey(RootCollection collection, SqlTableSchema tableSchema, string[] primaryKeyValues, out Dictionary<string, object> queryParameters)
        {
            var primaryKeyColumns = tableSchema.PrimaryKeyColumns;
            if (primaryKeyColumns.Count != primaryKeyValues.Length)
            {
                queryParameters = null;
                throw new InvalidOperationException("Invalid parameters count. Primary key has " + primaryKeyColumns.Count + " columns, but " + primaryKeyValues.Length + " values were provided.");
            }

            var parameters = new Dictionary<string, object>();
            string query = $"select * from \"{QuoteTable(collection.SourceTableSchema, collection.SourceTableName)}\" where "
                           + string.Join(" and ", primaryKeyColumns.Select((column, idx) =>
                           {
                               parameters["p" + idx] = ValueAsObject(tableSchema, column, primaryKeyValues, idx);
                               return $"\"{QuoteColumn(column)}\" = :p{idx}";
                           }));


            queryParameters = parameters;
            return query;
        }

        protected override IDataProvider<DynamicJsonArray> CreateArrayLinkDataProvider(ReferenceInformation refInfo, DbConnection connection)
        {
            var queryColumns = string.Join(", ", refInfo.TargetPrimaryKeyColumns.Select(QuoteColumn));
            var queryParameters = string.Join(" and ", refInfo.ForeignKeyColumns.Select((column, idx) => $"\"{QuoteColumn(column)}\" = :p{idx}"));

            var query = $"select \"{queryColumns}\" from \"{QuoteTable(refInfo.SourceSchema, refInfo.SourceTableName)}\" where {queryParameters}";

            return new SqlStatementProvider<DynamicJsonArray>(connection, query, specialColumns => GetColumns(specialColumns, refInfo.SourcePrimaryKeyColumns), reader =>
            {
                var result = new DynamicJsonArray();
                while (reader.Read())
                {
                    var linkParameters = new object[reader.FieldCount];
                    for (var i = 0; i < linkParameters.Length; i++)
                    {
                        linkParameters[i] = reader[i];
                    }

                    result.Add(GenerateDocumentId(refInfo.CollectionNameToUseInLinks, linkParameters));
                }

                return result;
            });
        }

        protected override IDataProvider<EmbeddedObjectValue> CreateObjectEmbedDataProvider(ReferenceInformation refInfo, DbConnection connection)
        {
            var queryParameters = string.Join(" and ", refInfo.TargetPrimaryKeyColumns.Select((column, idx) => $"\"{QuoteColumn(column)}\" = :p{idx}"));
            var query = $"select * from \"{QuoteTable(refInfo.SourceSchema, refInfo.SourceTableName)}\" where {queryParameters}";
            
            return new SqlStatementProvider<EmbeddedObjectValue>(connection, query, specialColumns => GetColumns(specialColumns, refInfo.ForeignKeyColumns), reader =>
            {
                if (reader.Read() == false)
                {
                    // parent object is null
                    return new EmbeddedObjectValue();
                }

                return new EmbeddedObjectValue
                {
                    Object = ExtractFromReader(reader, refInfo.TargetDocumentColumns),
                    SpecialColumnsValues = ExtractFromReader(reader, refInfo.TargetSpecialColumnsNames),
                    Attachments = ExtractAttachments(reader, refInfo.TargetAttachmentColumns)
                };
            });
        }

        protected override IDataProvider<EmbeddedArrayValue> CreateArrayEmbedDataProvider(ReferenceInformation refInfo, DbConnection connection)
        {
            var queryParameters = string.Join(" and ", refInfo.ForeignKeyColumns.Select((column, idx) => $"\"{QuoteColumn(column)}\" = :p{idx}"));

            var query = $"select * from \"{QuoteTable(refInfo.SourceSchema, refInfo.SourceTableName)}\" where {queryParameters}";

            return new SqlStatementProvider<EmbeddedArrayValue>(connection, query, specialColumns => GetColumns(specialColumns, refInfo.SourcePrimaryKeyColumns), reader =>
            {
                var objectProperties = new DynamicJsonArray();
                var specialProperties = new List<DynamicJsonValue>();
                var attachments = new List<Dictionary<string, byte[]>>();
                while (reader.Read())
                {
                    objectProperties.Add(ExtractFromReader(reader, refInfo.TargetDocumentColumns));
                    attachments.Add(ExtractAttachments(reader, refInfo.TargetAttachmentColumns));

                    if (refInfo.ChildReferences != null)
                    {
                        // fill only when used
                        specialProperties.Add(ExtractFromReader(reader, refInfo.TargetSpecialColumnsNames));

                    }
                }

                return new EmbeddedArrayValue
                {
                    ArrayOfNestedObjects = objectProperties,
                    SpecialColumnsValues = specialProperties,
                    Attachments = attachments
                };
            });
        }
    }
}
