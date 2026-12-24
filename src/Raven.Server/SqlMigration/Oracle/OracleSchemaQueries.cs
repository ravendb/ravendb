using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using Oracle.ManagedDataAccess.Client;

namespace Raven.Server.SqlMigration.Oracle
{
    /// <summary>
    /// Oracle catalog queries for SQL Migration and the CDC Sink. SQL Migration reads the <c>USER_*</c> views, but the CDC
    /// Sink login does not own the tables it reads, so its queries use the <c>ALL_*</c> views.
    /// </summary>
    internal sealed class OracleSchemaQueries : SqlSchemaQueries
    {
        public const string GetSchemaQuery = "select user_cons_columns.owner as TABLE_SCHEMA from user_cons_columns WHERE ROWNUM = 1";

        private const string AllUserSchemas = "SELECT USERNAME FROM ALL_USERS WHERE ORACLE_MAINTAINED = 'N'";

        // COLUMN_ID is null for an invisible column, which ALL_TAB_COLUMNS lists but SELECT * leaves out. The ALL_TABLES
        // filters skip recycle bin, temporary, nested and secondary tables and IOT overflow segments.
        private const string CdcSelectColumnsTemplate = """
            SELECT C.OWNER AS TABLE_SCHEMA, C.TABLE_NAME, C.COLUMN_NAME, C.DATA_TYPE, C.DATA_LENGTH, C.COLUMN_ID
            FROM ALL_TAB_COLUMNS C
            JOIN ALL_TABLES T ON T.OWNER = C.OWNER AND T.TABLE_NAME = C.TABLE_NAME
            WHERE C.OWNER IN ({0}) AND T.DROPPED = 'NO' AND T.TEMPORARY = 'N' AND T.NESTED = 'NO' AND T.SECONDARY = 'N'
              AND (T.IOT_TYPE IS NULL OR T.IOT_TYPE = 'IOT')
            ORDER BY C.OWNER, C.TABLE_NAME, C.COLUMN_ID
            """;

        // A disabled primary key (RELY DISABLE NOVALIDATE in data warehouses) is not enforced and may hold duplicates, so a
        // table with one is treated as having none, and the reader pages by a NOT NULL unique key.
        private const string CdcSelectPrimaryKeysTemplate = """
            SELECT CC.OWNER AS TABLE_SCHEMA, CC.TABLE_NAME, CC.COLUMN_NAME
            FROM ALL_CONSTRAINTS K
            JOIN ALL_CONS_COLUMNS CC ON CC.OWNER = K.OWNER AND CC.CONSTRAINT_NAME = K.CONSTRAINT_NAME AND CC.TABLE_NAME = K.TABLE_NAME
            WHERE K.CONSTRAINT_TYPE = 'P' AND K.STATUS = 'ENABLED' AND K.OWNER IN ({0})
            ORDER BY CC.OWNER, CC.TABLE_NAME, CC.POSITION
            """;

        private const string CdcSelectReferentialConstraintsTemplate = """
            SELECT OWNER AS CONSTRAINT_SCHEMA, CONSTRAINT_NAME, R_OWNER AS UNIQUE_CONSTRAINT_SCHEMA, R_CONSTRAINT_NAME AS UNIQUE_CONSTRAINT_NAME
            FROM ALL_CONSTRAINTS
            WHERE CONSTRAINT_TYPE = 'R' AND OWNER IN ({0})
            """;

        // Also returns the keys the foreign keys point at, which may live in a schema outside the list.
        private const string CdcSelectKeyColumnUsageTemplate = """
            SELECT CC.OWNER AS TABLE_SCHEMA, CC.TABLE_NAME, CC.COLUMN_NAME, CC.CONSTRAINT_NAME
            FROM ALL_CONSTRAINTS K
            JOIN ALL_CONS_COLUMNS CC ON CC.OWNER = K.OWNER AND CC.CONSTRAINT_NAME = K.CONSTRAINT_NAME AND CC.TABLE_NAME = K.TABLE_NAME
            WHERE K.CONSTRAINT_TYPE IN ('P', 'U', 'R')
              AND (K.OWNER IN ({0})
                OR (K.OWNER, K.CONSTRAINT_NAME) IN (SELECT R_OWNER, R_CONSTRAINT_NAME FROM ALL_CONSTRAINTS WHERE CONSTRAINT_TYPE = 'R' AND OWNER IN ({0})))
            ORDER BY CC.OWNER, CC.TABLE_NAME, CC.CONSTRAINT_NAME, CC.POSITION
            """;

        // Oracle computes a virtual column when it is read and never writes it to the redo log.
        private const string CdcSelectVirtualColumnsTemplate = """
            SELECT OWNER AS TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME
            FROM ALL_TAB_COLS
            WHERE VIRTUAL_COLUMN = 'YES' AND HIDDEN_COLUMN = 'NO' AND OWNER IN ({0})
            """;

        private readonly string[] _schemas;

        /// <summary>SQL Migration's queries over the tables the logged-in user owns.</summary>
        public OracleSchemaQueries()
        {
        }

        /// <summary>
        /// The CDC Sink's queries over the granted tables of the given schemas, which are bound as <c>:s0</c>, <c>:s1</c>, ...
        /// With no schemas, every schema the login can see except the ones Oracle maintains.
        /// </summary>
        public OracleSchemaQueries(string[] schemas)
        {
            _schemas = schemas ?? Array.Empty<string>();

            string filter;
            if (_schemas.Length == 0)
            {
                filter = AllUserSchemas;
            }
            else
            {
                var placeholders = new string[_schemas.Length];
                for (var i = 0; i < _schemas.Length; i++)
                    placeholders[i] = ":s" + i;
                filter = string.Join(", ", placeholders);
            }

            SelectColumnsQuery = string.Format(CdcSelectColumnsTemplate, filter);
            SelectPrimaryKeysQuery = string.Format(CdcSelectPrimaryKeysTemplate, filter);
            SelectReferentialConstraintsQuery = string.Format(CdcSelectReferentialConstraintsTemplate, filter);
            SelectKeyColumnUsageQuery = string.Format(CdcSelectKeyColumnUsageTemplate, filter);
            SelectVirtualColumnsQuery = string.Format(CdcSelectVirtualColumnsTemplate, filter);
        }

        /// <summary>Set only by the CDC Sink constructor, so it is null for SQL Migration.</summary>
        public string SelectVirtualColumnsQuery { get; }

        protected internal override void AddSchemaParameter(DbCommand cmd, DbConnection connection)
        {
            // SQL Migration and a CDC Sink with no schema list have no parameters to bind.
            if (_schemas == null || _schemas.Length == 0)
                return;

            // The key-column query uses the schema list twice, so we bind by name. ODP.NET binds by position by default.
            if (cmd is OracleCommand oracleCommand)
                oracleCommand.BindByName = true;

            for (var i = 0; i < _schemas.Length; i++)
            {
                var p = cmd.CreateParameter();
                p.ParameterName = "s" + i;
                p.Value = _schemas[i];
                cmd.Parameters.Add(p);
            }
        }

        public override string SelectColumnsQuery { get; } =
            "SELECT (select user_cons_columns.owner from user_cons_columns WHERE ROWNUM = 1) as TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE FROM USER_TAB_COLS " +
            "where TABLE_NAME not in (select view_name from all_views where owner = (select user_cons_columns.owner from user_cons_columns WHERE ROWNUM = 1))";

        public override string SelectPrimaryKeysQuery { get; } =
            "select user_cons_columns.owner as TABLE_SCHEMA, user_cons_columns.table_name, user_cons_columns.column_name " +
            "from user_constraints, user_cons_columns " +
            "where user_constraints.constraint_type = 'P' " +
            "and user_constraints.constraint_name = user_cons_columns.constraint_name " +
            "and user_constraints.owner = user_cons_columns.owner " +
            "order by user_cons_columns.owner, user_cons_columns.table_name, user_cons_columns.position";

        public override string SelectReferentialConstraintsQuery { get; } =
            "select CONSTRAINT_NAME, R_CONSTRAINT_NAME AS \"UNIQUE_CONSTRAINT_NAME\" from user_constraints where CONSTRAINT_TYPE = 'R'";

        public override string SelectKeyColumnUsageQuery { get; } =
            "select user_constraints.owner as \"TABLE_SCHEMA\", user_constraints.TABLE_NAME, USER_CONS_COLUMNS.COLUMN_NAME, user_constraints.CONSTRAINT_NAME " +
            "from user_constraints inner join USER_CONS_COLUMNS on user_constraints.CONSTRAINT_NAME = USER_CONS_COLUMNS.CONSTRAINT_NAME " +
            "where user_constraints.constraint_TYPE = 'P' OR user_constraints.constraint_TYPE = 'R'";

        /// <summary>
        /// The columns of one table in column order, with the catalog's type names such as <c>TIMESTAMP(6)</c>. The initial
        /// load and the row preview use it to type their key parameters. It reads <c>ALL_TAB_COLUMNS</c> because the CDC
        /// Sink login does not own the table.
        /// </summary>
        public static async Task<List<SqlColumnInfo>> FetchTableColumnsAsync(
            OracleConnection connection, string schema, string tableName, CancellationToken ct)
        {
            var columns = new List<SqlColumnInfo>();

            await using var cmd = connection.CreateCommand();
            cmd.BindByName = true;
            cmd.CommandText = "SELECT COLUMN_NAME, DATA_TYPE FROM ALL_TAB_COLUMNS WHERE OWNER = :owner AND TABLE_NAME = :tableName ORDER BY COLUMN_ID";
            cmd.Parameters.Add(new OracleParameter("owner", schema));
            cmd.Parameters.Add(new OracleParameter("tableName", tableName));

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var dataType = reader.GetString(1);
                columns.Add(new SqlColumnInfo(reader.GetString(0), dataType, dataType));
            }

            return columns;
        }
    }
}
