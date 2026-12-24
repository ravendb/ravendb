using System;
using System.Collections.Generic;
using System.Data.Common;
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
        /// LogMiner returns every change to a table with a column of these types as an UNSUPPORTED operation with no
        /// values, so the whole table cannot be captured. Native JSON exists from 21c, BOOLEAN and VECTOR from 23ai.
        /// </summary>
        private static readonly HashSet<string> TableBlockingTypes = new(StringComparer.OrdinalIgnoreCase)
        {
            "JSON",
            "BOOLEAN",
            "VECTOR"
        };

        /// <summary>
        /// LogMiner returns every change to a table whose user, table or column name is over 30 bytes as an UNSUPPORTED
        /// operation, even where Oracle allows names of up to 128 bytes. We count UTF-8 bytes, as in AL32UTF8, the default
        /// character set. A non-ASCII name takes fewer bytes in a single-byte character set, so this can block too much
        /// but never too little.
        /// </summary>
        internal const int LogMinerMaxNameBytes = 30;

        internal static bool IsTooLongForLogMiner(string name) => Encoding.UTF8.GetByteCount(name) > LogMinerMaxNameBytes;

        /// <summary>
        /// Added where a LogMiner limit keeps a whole table from being captured. Other ways to read Oracle's changes exist, and a
        /// request tells us which sources need them.
        /// </summary>
        internal const string OtherLogReadersRequest =
            "If you need this table, contact support at https://ravendb.net/support/request, and tell us whether you have " +
            "Oracle GoldenGate (XStream) or OpenLogReplicator, other ways to read Oracle's changes.";

        /// <summary>
        /// The types MINE_VALUE returns, plus CLOB, NCLOB and BLOB, which we rebuild from their own redo rows. Any other
        /// type, such as LONG, ROWID, BFILE, XMLTYPE or an object type, can be left out of a mapping but not read, so it is
        /// marked not capturable.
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
                    // The catalog includes the precision, as in TIMESTAMP(6) WITH TIME ZONE or INTERVAL DAY(2) TO SECOND(6).
                    return nativeType.StartsWith("TIMESTAMP(", StringComparison.Ordinal) || nativeType.StartsWith("INTERVAL ", StringComparison.Ordinal);
            }
        }

        /// <summary>
        /// True for a column declared longer than MINE_VALUE's 4,000 bytes, which only a database with
        /// MAX_STRING_SIZE = EXTENDED allows. Oracle stores most such columns as a LOB, and MINE_VALUE then returns bytes of
        /// its locator instead of the value, with no error. MINE_VALUE writes a RAW as hex, two bytes for each of its own.
        /// </summary>
        internal static bool IsTooLongForMineValue(string nativeType, long dataLength)
        {
            switch (nativeType)
            {
                case "VARCHAR2":
                case "NVARCHAR2":
                    return dataLength > 4000;
                case "RAW":
                    return dataLength > 2000;
                default:
                    return false;
            }
        }

        /// <summary>
        /// LogMiner returns text in the database character set, from MINE_VALUE and in the SQL_REDO of a LOB change. NCHAR,
        /// NVARCHAR2 and NCLOB values are stored in the national character set, so every character the database character
        /// set does not have comes back as a replacement character, with no error. With a Unicode database character set
        /// nothing is lost.
        /// </summary>
        internal static bool LosesNationalTextInTheLog(string nativeType, string databaseCharacterSet)
        {
            if (nativeType is not ("NCHAR" or "NVARCHAR2" or "NCLOB"))
                return false;

            return databaseCharacterSet is not ("AL32UTF8" or "UTF8");
        }

        internal static async Task<string> ReadDatabaseCharacterSetAsync(DbConnection conn, CancellationToken ct)
        {
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = "SELECT VALUE FROM NLS_DATABASE_PARAMETERS WHERE PARAMETER = 'NLS_CHARACTERSET'";
            return (string)await cmd.ExecuteScalarAsync(ct);
        }

        public override async Task<CdcSinkSourceSchema> DiscoverAsync(string connectionString, string[] schemas, CancellationToken ct)
        {
            var queries = new OracleSchemaQueries(schemas);

            await using var conn = new OracleConnection(connectionString);
            await conn.OpenAsync(ct);

            var schema = new CdcSinkSourceSchema { CatalogName = await GetDatabaseNameAsync(conn, ct) };
            var characterSet = await ReadDatabaseCharacterSetAsync(conn, ct);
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
                            table.UnsupportedReason = $"{LongNameReason("user (schema)", schemaName)} {OtherLogReadersRequest}";
                        else if (IsTooLongForLogMiner(tableName))
                            table.UnsupportedReason = $"{LongNameReason("table", tableName)} {OtherLogReadersRequest}";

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
                            $"so no change to this table can be captured. {OtherLogReadersRequest}";
                    }
                    else if (IsTooLongForLogMiner(columnName))
                    {
                        column.IsCdcCapturable = false;
                        column.UnsupportedReason = $"Oracle's log reader (LogMiner) does not support column names longer than {LogMinerMaxNameBytes} bytes.";
                        table.UnsupportedReason ??= $"{LongNameReason("column", columnName)} {OtherLogReadersRequest}";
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
                    else if (IsTooLongForMineValue(nativeType, Convert.ToInt64(reader["DATA_LENGTH"])))
                    {
                        column.IsCdcCapturable = false;
                        column.UnsupportedReason =
                            $"The column is declared as {nativeType} of {reader["DATA_LENGTH"]} bytes. Oracle's log reader (LogMiner) returns only " +
                            "VARCHAR2 and NVARCHAR2 columns of up to 4,000 bytes and RAW columns of up to 2,000.";
                    }
                    else if (LosesNationalTextInTheLog(nativeType, characterSet))
                    {
                        column.IsCdcCapturable = false;
                        column.UnsupportedReason =
                            $"The database character set is {characterSet}, and Oracle's log reader (LogMiner) returns {nativeType} values in it, " +
                            "so a character it does not have would be replaced. The Oracle CDC Sink reads NCHAR, NVARCHAR2 and NCLOB columns " +
                            "only on a Unicode database (AL32UTF8 or UTF8).";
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

        /// <summary>The name of the PDB the connection string points at.</summary>
        private static async Task<string> GetDatabaseNameAsync(OracleConnection conn, CancellationToken ct)
        {
            await using var cmd = new OracleCommand("SELECT SYS_CONTEXT('USERENV', 'CON_NAME') FROM DUAL", conn);
            return (await cmd.ExecuteScalarAsync(ct))?.ToString();
        }

        /// <summary>
        /// Oracle computes a virtual column when it is read and never writes it to the redo log, so it is not capturable,
        /// like a generated column on PostgreSQL and MySQL.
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
        /// Only the <c>DATA_TYPE</c> string is known at discovery time. Binary types are suggested as attachments, like
        /// PostgreSQL <c>bytea</c>.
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
