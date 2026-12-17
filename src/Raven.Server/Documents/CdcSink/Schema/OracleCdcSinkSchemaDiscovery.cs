using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Oracle.ManagedDataAccess.Client;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.CdcSink.Schema;
using Raven.Server.SqlMigration.Oracle;

namespace Raven.Server.Documents.CdcSink.Schema
{
    internal sealed class OracleCdcSinkSchemaDiscovery : CdcSinkSchemaDiscovery
    {
        /// <summary>
        /// Column types Oracle's log reader (LogMiner) cannot decode: every change to a table with such a column comes back
        /// as an UNSUPPORTED operation with no values, so the whole table cannot be captured. Native JSON exists from 21c,
        /// BOOLEAN and VECTOR from 23ai/26ai.
        /// </summary>
        private static readonly HashSet<string> TableBlockingTypes = new(StringComparer.OrdinalIgnoreCase)
        {
            "JSON",
            "BOOLEAN",
            "VECTOR"
        };

        /// <summary>
        /// LogMiner returns every change to a table whose user, table or any column name is over 30 bytes as an UNSUPPORTED
        /// operation with no values, even where Oracle allows names of up to 128 bytes (on 19c a 30-byte name
        /// decodes, a 31-byte one does not). Counted in UTF-8, the encoding of AL32UTF8, Oracle's default database character
        /// set; in a single-byte character set a non-ASCII name takes fewer bytes, so this count can block too much, never
        /// too little.
        /// </summary>
        internal const int LogMinerMaxNameBytes = 30;

        internal static bool IsTooLongForLogMiner(string name) => Encoding.UTF8.GetByteCount(name) > LogMinerMaxNameBytes;

        /// <summary>
        /// The column types the live reader takes from the redo log: the ones LogMiner gives as a value, and CLOB, NCLOB
        /// and BLOB, which it rebuilds from their own log rows. A column of any other type (LONG, LONG RAW, ROWID, BFILE,
        /// XMLTYPE, an object type) can be left out of a mapping but not read, so it is shown as not capturable.
        /// </summary>
        internal static bool CanBeReadFromLog(string nativeType)
        {
            switch (nativeType)
            {
                case "NUMBER":
                case "FLOAT":
                case "BINARY_FLOAT":
                case "BINARY_DOUBLE":
                case "DATE":
                case "CHAR":
                case "NCHAR":
                case "VARCHAR2":
                case "NVARCHAR2":
                case "RAW":
                case "CLOB":
                case "NCLOB":
                case "BLOB":
                    return true;
                default:
                    // the catalog writes these with their precision: TIMESTAMP(6) WITH TIME ZONE, INTERVAL DAY(2) TO SECOND(6)
                    return nativeType.StartsWith("TIMESTAMP(", StringComparison.Ordinal) || nativeType.StartsWith("INTERVAL ", StringComparison.Ordinal);
            }
        }

        public override async Task<CdcSinkSourceSchema> DiscoverAsync(string connectionString, string[] schemas, CancellationToken ct)
        {
            var queries = new OracleSchemaQueries(schemas);

            await using var conn = new OracleConnection(connectionString);
            await conn.OpenAsync(ct);

            var schema = new CdcSinkSourceSchema { CatalogName = await GetDatabaseNameAsync(conn, ct) };
            var tableLookup = new Dictionary<(string Schema, string Table), CdcSinkSourceTable>();
            var columnLookup = new Dictionary<(string Schema, string Table, string Column), CdcSinkSourceColumn>();

            await using (var cmd = new OracleCommand(queries.SelectColumnsQuery, conn))
            {
                queries.AddSchemaParameter(cmd, conn);
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    var schemaName = reader["TABLE_SCHEMA"].ToString();
                    var tableName = reader["TABLE_NAME"].ToString();
                    var columnName = reader["COLUMN_NAME"].ToString();
                    var nativeType = reader["DATA_TYPE"].ToString();

                    if (tableLookup.TryGetValue((schemaName, tableName), out var table) == false)
                    {
                        table = new CdcSinkSourceTable
                        {
                            SourceTableSchema = schemaName,
                            SourceTableName = tableName,
                            IsCdcEnabled = true,
                        };

                        if (IsTooLongForLogMiner(schemaName))
                            table.UnsupportedReason = LongNameReason("user (schema)", schemaName);
                        else if (IsTooLongForLogMiner(tableName))
                            table.UnsupportedReason = LongNameReason("table", tableName);

                        tableLookup[(schemaName, tableName)] = table;
                        schema.Tables.Add(table);
                    }

                    var column = new CdcSinkSourceColumn
                    {
                        Name = columnName,
                        NativeType = nativeType,
                        SuggestedType = SuggestType(nativeType),
                        IsCdcCapturable = true,
                    };

                    if (TableBlockingTypes.Contains(nativeType))
                    {
                        column.IsCdcCapturable = false;
                        column.UnsupportedReason = $"Oracle's log reader (LogMiner) does not support the {nativeType} type.";
                        table.UnsupportedReason ??=
                            $"Column '{columnName}' has the {nativeType} type, which Oracle's log reader (LogMiner) does not support, " +
                            "so no change to this table can be captured.";
                    }
                    else if (IsTooLongForLogMiner(columnName))
                    {
                        column.IsCdcCapturable = false;
                        column.UnsupportedReason = $"Oracle's log reader (LogMiner) does not support column names longer than {LogMinerMaxNameBytes} bytes.";
                        table.UnsupportedReason ??= LongNameReason("column", columnName);
                    }
                    else if (reader["COLUMN_ID"] is DBNull)
                    {
                        column.IsCdcCapturable = false;
                        column.UnsupportedReason = "The column is invisible: Oracle leaves it out of SELECT *, which the CDC Sink's first copy reads.";
                    }
                    else if (CanBeReadFromLog(nativeType) == false)
                    {
                        column.IsCdcCapturable = false;
                        column.UnsupportedReason = $"The Oracle CDC Sink cannot read the {nativeType} type from the redo log.";
                    }

                    table.Columns.Add(column);
                    columnLookup[(schemaName, tableName, columnName)] = column;
                }
            }

            await using (var cmd = new OracleCommand(queries.SelectPrimaryKeysQuery, conn))
            {
                queries.AddSchemaParameter(cmd, conn);
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    var schemaName = reader["TABLE_SCHEMA"].ToString();
                    var tableName = reader["TABLE_NAME"].ToString();
                    var columnName = reader["COLUMN_NAME"].ToString();

                    if (tableLookup.TryGetValue((schemaName, tableName), out var table) == false)
                        continue;

                    table.PrimaryKeyColumns.Add(columnName);
                    if (columnLookup.TryGetValue((schemaName, tableName, columnName), out var column))
                        column.IsPrimaryKey = true;
                }
            }

            await PopulateOutgoingForeignKeysAsync(conn, queries, tableLookup, ct);
            await ApplyVirtualColumnsAsync(conn, queries, columnLookup, ct);

            return schema;
        }

        internal static string LongNameReason(string kind, string name) =>
            $"The {kind} name '{name}' is longer than {LogMinerMaxNameBytes} bytes, which Oracle's log reader (LogMiner) does not support, " +
            "so no change to this table can be captured.";

        /// <summary>
        /// The customer's database: the pluggable database (PDB) the connection string points at.
        /// </summary>
        private static async Task<string> GetDatabaseNameAsync(OracleConnection conn, CancellationToken ct)
        {
            await using var cmd = new OracleCommand("SELECT SYS_CONTEXT('USERENV', 'CON_NAME') FROM DUAL", conn);
            return (await cmd.ExecuteScalarAsync(ct))?.ToString();
        }

        /// <summary>
        /// Marks virtual columns as not CDC-capturable. Oracle computes them when they are read and never writes them to
        /// the redo log, so the log reader cannot deliver them (on 19c the insert carried no value for the
        /// virtual column, the update did not mention it). Same treatment as generated columns on PostgreSQL and MySQL.
        /// </summary>
        private static async Task ApplyVirtualColumnsAsync(
            OracleConnection conn,
            OracleSchemaQueries queries,
            Dictionary<(string Schema, string Table, string Column), CdcSinkSourceColumn> columnLookup,
            CancellationToken ct)
        {
            await using var cmd = new OracleCommand(queries.SelectVirtualColumnsQuery, conn);
            queries.AddSchemaParameter(cmd, conn);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var key = (reader["TABLE_SCHEMA"].ToString(), reader["TABLE_NAME"].ToString(), reader["COLUMN_NAME"].ToString());
                if (columnLookup.TryGetValue(key, out var column))
                {
                    column.IsCdcCapturable = false;
                    column.UnsupportedReason = GeneratedColumnReason;
                }
            }
        }

        /// <summary>
        /// At discovery time only Oracle's <c>DATA_TYPE</c> string is known. Binary types are suggested as attachments,
        /// like PostgreSQL <c>bytea</c>; everything else defaults to <see cref="CdcColumnType.Default"/>.
        /// </summary>
        private static CdcColumnType SuggestType(string nativeType)
        {
            return nativeType switch
            {
                "BLOB" or "RAW" => CdcColumnType.Attachment,
                _ => CdcColumnType.Default,
            };
        }

        private static async Task PopulateOutgoingForeignKeysAsync(
            OracleConnection conn,
            OracleSchemaQueries queries,
            Dictionary<(string Schema, string Table), CdcSinkSourceTable> tableLookup,
            CancellationToken ct)
        {
            var keyColumnUsage = new Dictionary<(string Schema, string ConstraintName), (string Schema, string Table, List<string> Columns)>();
            await using (var cmd = new OracleCommand(queries.SelectKeyColumnUsageQuery, conn))
            {
                queries.AddSchemaParameter(cmd, conn);
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    var constraintName = reader["CONSTRAINT_NAME"].ToString();
                    var schemaName = reader["TABLE_SCHEMA"].ToString();
                    var tableName = reader["TABLE_NAME"].ToString();
                    var columnName = reader["COLUMN_NAME"].ToString();

                    if (keyColumnUsage.TryGetValue((schemaName, constraintName), out var entry) == false)
                    {
                        entry = (schemaName, tableName, new List<string>());
                        keyColumnUsage[(schemaName, constraintName)] = entry;
                    }
                    entry.Columns.Add(columnName);
                }
            }

            // In Oracle a constraint belongs to its table's owner, so CONSTRAINT_SCHEMA is the TABLE_SCHEMA keyColumnUsage is keyed by.
            await using var refCmd = new OracleCommand(queries.SelectReferentialConstraintsQuery, conn);
            queries.AddSchemaParameter(refCmd, conn);
            await using var refReader = await refCmd.ExecuteReaderAsync(ct);
            while (await refReader.ReadAsync(ct))
            {
                var fkSchema = refReader["CONSTRAINT_SCHEMA"].ToString();
                var fkConstraint = refReader["CONSTRAINT_NAME"].ToString();
                var uniqueSchema = refReader["UNIQUE_CONSTRAINT_SCHEMA"].ToString();
                var uniqueConstraint = refReader["UNIQUE_CONSTRAINT_NAME"].ToString();

                if (keyColumnUsage.TryGetValue((fkSchema, fkConstraint), out var fkEntry) == false)
                    continue;
                if (keyColumnUsage.TryGetValue((uniqueSchema, uniqueConstraint), out var pkEntry) == false)
                    continue;
                if (tableLookup.TryGetValue((fkEntry.Schema, fkEntry.Table), out var fkTable) == false)
                    continue;

                fkTable.ForeignKeys.Add(new CdcSinkSourceForeignKey
                {
                    Columns = fkEntry.Columns,
                    ReferencedSchema = pkEntry.Schema,
                    ReferencedTable = pkEntry.Table,
                    ReferencedColumns = pkEntry.Columns,
                });
            }
        }
    }
}
