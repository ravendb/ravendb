using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Raven.Client.Documents.Operations.CdcSink.Schema;
using Raven.Client.Documents.Operations.ETL.SQL;
using Raven.Server.Documents.CdcSink.Schema;
using Sparrow.Server.Logging;
using DbProviderFactories = Raven.Server.Documents.ETL.Providers.RelationalDatabase.SQL.RelationalWriters.DbProviderFactories;

namespace Raven.Server.Documents.CdcSink;

/// <summary>
/// Verifies that a source SQL database is properly configured for CDC and folds the result into a
/// schema-discovery response: connection-level findings (provisioning permission, server-wide
/// configuration) land on the <see cref="CdcSinkSourceSchema"/> top level, per-table findings on the
/// individual <see cref="CdcSinkSourceTable"/>. Whether CDC is already active per table is set by
/// <see cref="Schema.CdcSinkSchemaDiscovery"/>, so this stage does not re-derive it.
/// </summary>
public static class CdcSinkSourceVerifier
{
    /// <summary>
    /// Connects to the source and annotates <paramref name="schema"/> in place with verification
    /// findings. Connection/provider failures are surfaced as <see cref="CdcSinkSourceSchema.Errors"/>
    /// rather than thrown, so the caller can return the partially-populated schema.
    /// </summary>
    internal static async Task AnnotateAsync(SqlConnectionString connection, CdcSinkSourceSchema schema, RavenLogger logger, CancellationToken token = default)
    {
        // Reject providers we can't do CDC for before any connection work - no point creating or
        // opening a connection to a source we will not verify.
        if (CdcSinkSchemaDiscovery.IsSupportedFactoryName(connection.FactoryName) == false)
        {
            schema.Errors.Add(CdcSinkSchemaDiscovery.UnsupportedProviderMessage(connection.FactoryName));
            return;
        }

        DbProviderFactory factory;
        try
        {
            factory = DbProviderFactories.GetFactory(connection.FactoryName);
        }
        catch (Exception e)
        {
            schema.Errors.Add($"Could not find database provider factory '{connection.FactoryName}': {e}");
            return;
        }

        DbConnection dbConnection;
        try
        {
            dbConnection = factory.CreateConnection();
            if (dbConnection == null)
            {
                schema.Errors.Add($"Provider factory '{connection.FactoryName}' returned a null connection.");
                return;
            }
        }
        catch (Exception e)
        {
            schema.Errors.Add($"Could not create connection using factory '{connection.FactoryName}': {e}");
            return;
        }

        await using (dbConnection)
        {
            dbConnection.ConnectionString = connection.ConnectionString;

            try
            {
                await dbConnection.OpenAsync(token);
            }
            catch (Exception e)
            {
                schema.Errors.Add($"Could not connect to source database: {e}");
                return;
            }

            try
            {
                switch (connection.FactoryName)
                {
                    case "Npgsql":
                        await VerifyPostgreSqlAsync(dbConnection, schema, token);
                        break;

                    case "Microsoft.Data.SqlClient":
                        await VerifySqlServerAsync(dbConnection, schema, logger, token);
                        break;

                    case "MySql.Data.MySqlClient":
                    case "MySqlConnector.MySqlConnectorFactory":
                        await VerifyMySqlAsync(dbConnection, schema, token);
                        break;

                    case "Oracle.ManagedDataAccess.Client":
                        await VerifyOracleAsync(dbConnection, schema, token);
                        break;
                }
            }
            catch (Exception e)
            {
                schema.Errors.Add($"Error during source database verification: {e}");
            }
        }
    }

    private static async Task VerifyPostgreSqlAsync(DbConnection connection, CdcSinkSourceSchema schema, CancellationToken token)
    {
        using var qb = new Npgsql.NpgsqlCommandBuilder();

        // Check wal_level = logical
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SHOW wal_level";
            var walLevel = (await cmd.ExecuteScalarAsync(token))?.ToString();

            if (string.Equals(walLevel, "logical", StringComparison.OrdinalIgnoreCase) == false)
            {
                schema.Errors.Add(
                    $"PostgreSQL wal_level is '{walLevel}', but must be 'logical' for CDC. " +
                    "Set wal_level = logical in postgresql.conf and restart the server.");
            }
        }

        // Check the connecting user's privilege to provision replication infrastructure.
        string currentUser;
        bool hasReplicationPrivilege;
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT current_user, rolreplication FROM pg_roles WHERE rolname = current_user";
            await using var reader = await cmd.ExecuteReaderAsync(token);
            if (await reader.ReadAsync(token) == false)
            {
                schema.Errors.Add("Could not determine the current database user's privileges.");
                return;
            }

            currentUser = reader.GetString(0);
            hasReplicationPrivilege = reader.GetBoolean(1);
        }

        if (hasReplicationPrivilege)
        {
            schema.HasPermissionToSetup = true;
        }
        else
        {
            schema.Errors.Add(
                $"User '{currentUser}' does not have the REPLICATION privilege required to provision CDC. " +
                $"Either grant it with: ALTER ROLE {qb.QuoteIdentifier(currentUser)} REPLICATION; " +
                "or have an administrator create the replication slot and publication before creating the CDC task.");
        }

        await AnnotatePostgresReplicaIdentityAsync(connection, schema, token);
    }

    /// <summary>
    /// Per-table check: a table whose REPLICA IDENTITY can't carry row-identifying columns on DELETE
    /// gets a table-scoped warning. NOTHING sends no columns; DEFAULT sends the primary key only, which
    /// is useless when the table has no primary key. FULL and INDEX are left to the configuration-time
    /// join-column check (<see cref="CheckReplicaIdentityCoversColumns"/>) run by the CDC process.
    /// </summary>
    private static async Task AnnotatePostgresReplicaIdentityAsync(DbConnection connection, CdcSinkSourceSchema schema, CancellationToken token)
    {
        if (schema.Tables.Count == 0)
            return;

        using var qb = new Npgsql.NpgsqlCommandBuilder();

        // Fetch every discovered table's replica identity in a single set-based query over the distinct
        // source schemas, instead of one round-trip per table — /schema enumerates all tables in the
        // requested schemas, so a per-table loop would be an N+1 on interactive Studio calls.
        var schemaNames = new HashSet<string>(StringComparer.Ordinal);
        foreach (var table in schema.Tables)
            schemaNames.Add(string.IsNullOrEmpty(table.SourceTableSchema) ? "public" : table.SourceTableSchema);

        var replicaIdentities = new Dictionary<(string Schema, string Table), char>();
        await using (var cmd = connection.CreateCommand())
        {
            var schemaParams = new List<string>(schemaNames.Count);
            var i = 0;
            foreach (var schemaName in schemaNames)
            {
                var paramName = "@s" + i++;
                schemaParams.Add(paramName);
                CdcSinkProcess.AddParameter(cmd, paramName, schemaName);
            }

            cmd.CommandText = $"""
                SELECT n.nspname, c.relname, c.relreplident
                FROM pg_class c
                JOIN pg_namespace n ON c.relnamespace = n.oid
                WHERE c.relkind IN ('r', 'p') AND n.nspname IN ({string.Join(", ", schemaParams)})
                """;

            await using var reader = await cmd.ExecuteReaderAsync(token);
            while (await reader.ReadAsync(token))
                replicaIdentities[(reader.GetString(0), reader.GetString(1))] = ReadReplicaIdentity(reader.GetValue(2));
        }

        foreach (var table in schema.Tables)
        {
            var schemaName = string.IsNullOrEmpty(table.SourceTableSchema) ? "public" : table.SourceTableSchema;
            var replicaIdentity = replicaIdentities.TryGetValue((schemaName, table.SourceTableName), out var ri) ? ri : 'd';

            string problem = replicaIdentity switch
            {
                'n' => "REPLICA IDENTITY is set to NOTHING, so DELETE events carry no columns.",
                'd' when table.PrimaryKeyColumns.Count == 0 =>
                    "the table has no primary key and REPLICA IDENTITY is DEFAULT, so DELETE events carry no row-identifying columns.",
                _ => null
            };

            if (problem == null)
                continue;

            table.Warnings.Add(
                $"Table '{schemaName}.{table.SourceTableName}': {problem} " +
                $"Set REPLICA IDENTITY FULL to capture the full row on delete: " +
                $"ALTER TABLE {qb.QuoteIdentifier(schemaName)}.{qb.QuoteIdentifier(table.SourceTableName)} REPLICA IDENTITY FULL;");
        }
    }

    /// <summary>
    /// Reads the single <c>pg_class.relreplident</c> scalar. Postgres' internal <c>"char"</c> type
    /// maps to <see cref="char"/> under the pinned Npgsql, but tolerate a <see cref="string"/> in
    /// case the driver / type mapping ever changes; unknown shapes fall back to 'd' (DEFAULT).
    /// </summary>
    private static char ReadReplicaIdentity(object scalar) => scalar switch
    {
        char c => c,
        string s when s.Length > 0 => s[0],
        _ => 'd'
    };

    /// <summary>
    /// Checks whether a table's REPLICA IDENTITY covers a set of required columns (PK + join columns).
    /// Returns null if the identity is sufficient, or an error message describing the problem.
    ///
    /// Rules:
    ///   'd' (DEFAULT, PK-only) → insufficient, the required columns aren't all in the PK
    ///                            (caller already verified this before calling us)
    ///   'n' (NOTHING) → insufficient, no columns sent on DELETE
    ///   'f' (FULL) → always sufficient, all columns sent on DELETE
    ///   'i' (INDEX) → sufficient only if the index covers all required columns
    /// </summary>
    internal static async Task<string> CheckReplicaIdentityCoversColumns(
        DbConnection connection, string schema, string table, HashSet<string> requiredColumns)
    {
        char replicaIdentity;
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = """
                SELECT relreplident
                FROM pg_class c
                JOIN pg_namespace n ON c.relnamespace = n.oid
                WHERE n.nspname = @schema AND c.relname = @table
                """;
            CdcSinkProcess.AddParameter(cmd, "@schema", schema);
            CdcSinkProcess.AddParameter(cmd, "@table", table);
            var result = await cmd.ExecuteScalarAsync();
            replicaIdentity = ReadReplicaIdentity(result);
        }

        switch (replicaIdentity)
        {
            case 'f':
                return null; // FULL — all columns sent, always sufficient

            case 'i':
            {
                // INDEX — check that the index covers all required columns.
                // pg_class.relreplident = 'i' means a specific index is designated.
                // Query the index columns via pg_index + pg_attribute.
                var indexColumns = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                await using (var cmd = connection.CreateCommand())
                {
                    cmd.CommandText = """
                        SELECT a.attname
                        FROM pg_index idx
                        JOIN pg_class c ON c.oid = idx.indrelid
                        JOIN pg_namespace n ON n.oid = c.relnamespace
                        JOIN pg_attribute a ON a.attrelid = idx.indexrelid
                        WHERE n.nspname = @schema AND c.relname = @table
                          AND idx.indisreplident = true
                        """;
                    CdcSinkProcess.AddParameter(cmd, "@schema", schema);
                    CdcSinkProcess.AddParameter(cmd, "@table", table);
                    await using var reader = await cmd.ExecuteReaderAsync();
                    while (await reader.ReadAsync())
                        indexColumns.Add(reader.GetString(0));
                }

                var missing = new List<string>();
                foreach (var col in requiredColumns)
                {
                    if (indexColumns.Contains(col) == false)
                        missing.Add(col);
                }

                if (missing.Count > 0)
                {
                    return $"REPLICA IDENTITY is set to INDEX, but the designated index does not cover " +
                           $"column(s): {string.Join(", ", missing)}.";
                }

                return null; // INDEX covers all required columns
            }

            case 'n':
                return "REPLICA IDENTITY is set to NOTHING — no columns are sent on DELETE.";

            default: // 'd' (DEFAULT) or unknown
                return "REPLICA IDENTITY is DEFAULT (PK-only) and the required columns are not all in the primary key.";
        }

    }

    private static async Task VerifySqlServerAsync(DbConnection connection, CdcSinkSourceSchema schema, RavenLogger logger, CancellationToken token)
    {
        // Get database name for error messages
        string dbName;
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT DB_NAME()";
            dbName = (await cmd.ExecuteScalarAsync(token))?.ToString() ?? "unknown";
        }

        // Azure SQL Database (EngineEdition 5) has no SQL Server Agent and no sys.dm_server_services,
        // so the Agent check below does not apply there.
        const int azureSqlDatabaseEngineEdition = 5;
        bool isAzureSqlDatabase;
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT CAST(SERVERPROPERTY('EngineEdition') AS int)";
            isAzureSqlDatabase = await cmd.ExecuteScalarAsync(token) is int engineEdition && engineEdition == azureSqlDatabaseEngineEdition;
        }

        // Check SQL Server Agent status — required for CDC capture/cleanup jobs
        if (isAzureSqlDatabase == false)
        {
            await using (var cmd = connection.CreateCommand())
            {
                cmd.CommandText = @"
                    SELECT dss.[status]
                    FROM sys.dm_server_services dss
                    WHERE dss.[servicename] LIKE N'SQL Server Agent (%'";

                object agentStatus;
                try
                {
                    agentStatus = await cmd.ExecuteScalarAsync(token);
                }
                catch (SqlException e) when (e.Number is 300 or 297 or 208)
                {
                    // 300: the login lacks VIEW SERVER STATE (on SQL Server 2022, VIEW SERVER PERFORMANCE STATE),
                    // for example a db_owner-only login. 297: the general "no permission" error, which older
                    // SQL Server versions may send without the 300. 208: this engine has no sys.dm_server_services
                    // (documented for SQL Server only). Either way we can't check the Agent, which is fine.
                    // Anything else, such as a broken connection, fails the verification with its own error.
                    if (logger.IsInfoEnabled)
                        logger.Info($"CDC source verification could not check whether SQL Server Agent is running for source database '{dbName}' (SQL error {e.Number}); continuing without the Agent check.", e);

                    agentStatus = null;
                }

                // agentStatus = 4 means running. Null means we can't check (insufficient permissions, which is fine).
                if (agentStatus != null && agentStatus != DBNull.Value && Convert.ToInt32(agentStatus) != 4)
                {
                    schema.Warnings.Add(
                        "SQL Server Agent is not running. CDC capture jobs require SQL Server Agent to be active. " +
                        "Changes will not be captured until the Agent is started.");
                }
            }
        }

        // Check if user has db_owner permissions
        bool hasPermission;
        await using (var permCmd = connection.CreateCommand())
        {
            permCmd.CommandText = "SELECT IS_MEMBER('db_owner')";
            var memberResult = await permCmd.ExecuteScalarAsync(token);
            hasPermission = memberResult != null && memberResult != DBNull.Value && Convert.ToInt32(memberResult) == 1;
        }

        if (hasPermission)
            schema.HasPermissionToSetup = true;

        // Check if CDC is enabled on the database
        bool isCdcEnabled;
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()";
            var cdcResult = await cmd.ExecuteScalarAsync(token);
            isCdcEnabled = cdcResult != null && cdcResult != DBNull.Value && Convert.ToInt32(cdcResult) == 1;
        }

        if (isCdcEnabled == false)
        {
            if (hasPermission)
            {
                schema.Warnings.Add(
                    $"CDC is not enabled on database '{dbName}'. It will be enabled automatically when the task starts.");
            }
            else
            {
                schema.Errors.Add(
                    $"CDC is not enabled on database '{dbName}' and the current user does not have db_owner permissions to enable it. " +
                    "Ask a database administrator to run: EXEC sys.sp_cdc_enable_db;");
            }
            return;
        }

        // Check CDC capture/cleanup job health
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = @"
                SELECT job_type, job_error
                FROM msdb.dbo.cdc_jobs
                WHERE database_id = DB_ID()";

            try
            {
                await using var reader = await cmd.ExecuteReaderAsync(token);
                while (await reader.ReadAsync(token))
                {
                    var jobType = reader.GetString(reader.GetOrdinal("job_type"));
                    var jobError = reader.IsDBNull(reader.GetOrdinal("job_error"))
                        ? 0
                        : reader.GetInt32(reader.GetOrdinal("job_error"));

                    if (jobError != 0)
                    {
                        schema.Warnings.Add(
                            $"CDC {jobType} job in database '{dbName}' has error code {jobError}. " +
                            "This may indicate the CDC infrastructure is unhealthy.");
                    }
                }
            }
            catch (DbException)
            {
                // User may not have access to msdb — not a fatal error for verification
            }
        }
    }

    private static async Task VerifyMySqlAsync(DbConnection connection, CdcSinkSourceSchema schema, CancellationToken token)
    {
        // Detect MySQL vs MariaDB
        string version;
        bool isMariaDb;
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT VERSION()";
            version = (await cmd.ExecuteScalarAsync(token))?.ToString() ?? "";
            isMariaDb = version.Contains("MariaDB", StringComparison.OrdinalIgnoreCase);
        }

        schema.HasPermissionToSetup = true; // MySQL CDC uses binlog replication, no special setup commands needed

        // Check binlog_format
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT @@binlog_format";
            var format = (await cmd.ExecuteScalarAsync(token))?.ToString();
            if (string.Equals(format, "ROW", StringComparison.OrdinalIgnoreCase) == false)
            {
                schema.Errors.Add(
                    $"MySQL binlog_format is '{format}' but must be 'ROW' for CDC Sink. " +
                    (isMariaDb ? "MariaDB defaults to MIXED — " : "") +
                    "Set it with: SET GLOBAL binlog_format = 'ROW'; or add binlog_format = ROW to my.cnf.");
            }
        }

        // Check binlog_row_image
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT @@binlog_row_image";
            var rowImage = (await cmd.ExecuteScalarAsync(token))?.ToString();
            if (string.Equals(rowImage, "FULL", StringComparison.OrdinalIgnoreCase) == false)
            {
                schema.Errors.Add(
                    $"MySQL binlog_row_image is '{rowImage}' but must be 'FULL' for CDC Sink. " +
                    "Set it with: SET GLOBAL binlog_row_image = 'FULL';");
            }
        }

        // Verify GTID is enabled (MySQL only — MariaDB always has GTID support)
        if (isMariaDb == false)
        {
            await using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT @@gtid_mode";
            var gtidMode = (await cmd.ExecuteScalarAsync(token))?.ToString();
            if (string.Equals(gtidMode, "ON", StringComparison.OrdinalIgnoreCase) == false)
            {
                schema.Errors.Add(
                    $"MySQL gtid_mode is '{gtidMode}' but must be 'ON' for CDC Sink. " +
                    "Enable it with: SET GLOBAL gtid_mode = ON; SET GLOBAL enforce_gtid_consistency = ON;");
            }
        }
    }

    private static readonly string[] OracleRequiredSystemPrivileges = ["CREATE SESSION", "SET CONTAINER", "LOGMINING"];

    private static readonly (string Privilege, string ObjectName)[] OracleRequiredObjectPrivileges =
    [
        ("EXECUTE", "DBMS_LOGMNR"),
        ("EXECUTE", "DBMS_LOGMNR_D"),
        ("SELECT", "V_$DATABASE"),
        ("SELECT", "V_$LOG"),
        ("SELECT", "V_$LOGFILE"),
        ("SELECT", "V_$ARCHIVED_LOG"),
        ("SELECT", "V_$LOGMNR_CONTENTS"),
        ("SELECT", "V_$LOGMNR_LOGS"),
        ("SELECT", "V_$TRANSACTION"),
        ("SELECT", "V_$PDBS"),
    ];

    // ORA-16331 "container is not open"
    internal const int OraContainerNotOpen = 16331;

    // Starts LogMiner on the current redo log as the reader does and ends it, without reading a row.
    private const string TryLogMinerSql = """
        DECLARE
            current_log VARCHAR2(513);
        BEGIN
            SELECT MIN(f.MEMBER) INTO current_log FROM V$LOGFILE f JOIN V$LOG l ON l.GROUP# = f.GROUP# WHERE l.STATUS = 'CURRENT';
            DBMS_LOGMNR.ADD_LOGFILE(current_log, DBMS_LOGMNR.NEW);
            DBMS_LOGMNR.START_LOGMNR(OPTIONS => DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG + DBMS_LOGMNR.COMMITTED_DATA_ONLY);
            DBMS_LOGMNR.END_LOGMNR;
        END;
        """;

    /// <summary>
    /// The CDC Sink mines the redo log with LogMiner from CDB$ROOT through a C## common user, while the connection string
    /// points at the PDB. We check what that needs and never set it up: Oracle 19c or later in a CDB, ARCHIVELOG,
    /// database-wide supplemental logging of all columns, one redo thread (not RAC) and the user's grants. Each problem
    /// comes with the command a DBA runs.
    /// </summary>
    private static async Task VerifyOracleAsync(DbConnection connection, CdcSinkSourceSchema schema, CancellationToken token)
    {
        // We never set anything up on Oracle, so a DBA runs every command reported below. Discovery marks every table
        // IsCdcEnabled and blocks the ones LogMiner cannot capture with UnsupportedReason.
        schema.HasPermissionToSetup = false;

        string version;
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT VERSION FROM PRODUCT_COMPONENT_VERSION WHERE PRODUCT LIKE 'Oracle%' AND ROWNUM = 1";
            version = (await cmd.ExecuteScalarAsync(token))?.ToString() ?? string.Empty;
        }

        var dot = version.IndexOf('.');
        if (dot <= 0 || int.TryParse(version.AsSpan(0, dot), out var majorVersion) == false || majorVersion < 19)
        {
            schema.Errors.Add($"Oracle version '{version}' is not supported for CDC. Oracle 19c or later is required.");
            return;
        }

        string login;
        string common;
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT USERNAME, COMMON FROM USER_USERS";
            await using var reader = await cmd.ExecuteReaderAsync(token);
            if (await reader.ReadAsync(token) == false)
            {
                schema.Errors.Add("Could not determine the current Oracle login.");
                return;
            }

            login = reader.GetString(0);
            common = reader.GetString(1);
        }

        using var qb = new Oracle.ManagedDataAccess.Client.OracleCommandBuilder();
        var quotedLogin = qb.QuoteIdentifier(login);
        var isCommonLogin = string.Equals(common, "YES", StringComparison.OrdinalIgnoreCase);

        // SESSION_PRIVS includes system privileges granted through a role.
        var systemPrivileges = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT PRIVILEGE FROM SESSION_PRIVS";
            await using var reader = await cmd.ExecuteReaderAsync(token);
            while (await reader.ReadAsync(token))
                systemPrivileges.Add(reader.GetString(0));
        }

        // USER_TAB_PRIVS also lists grants the user made to others and Oracle's automatic INHERIT PRIVILEGES row, so we
        // filter on GRANTEE = USER. ROLE_TAB_PRIVS adds the grants that come through a role.
        var objectPrivileges = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = """
                SELECT PRIVILEGE, TABLE_NAME FROM USER_TAB_PRIVS WHERE GRANTEE = USER AND OWNER = 'SYS'
                UNION
                SELECT PRIVILEGE, TABLE_NAME FROM ROLE_TAB_PRIVS WHERE OWNER = 'SYS'
                """;
            await using var reader = await cmd.ExecuteReaderAsync(token);
            while (await reader.ReadAsync(token))
                objectPrivileges.Add(reader.GetString(0) + " ON " + reader.GetString(1));
        }

        // A DBA may grant READ instead of SELECT on a view, or SELECT ANY DICTIONARY instead of a grant per view. Each lets
        // the login run our queries.
        bool CanRead(string view) =>
            objectPrivileges.Contains("SELECT ON " + view) || objectPrivileges.Contains("READ ON " + view) || systemPrivileges.Contains("SELECT ANY DICTIONARY");

        // Oracle refuses CONTAINER=ALL for a local user, so we list everything the common user to create instead needs.
        const string exampleCommonLogin = "C##RAVEN_CDC";
        var grantee = isCommonLogin ? quotedLogin : exampleCommonLogin;
        var missingGrants = new List<string>();
        foreach (var privilege in OracleRequiredSystemPrivileges)
        {
            if (isCommonLogin == false || systemPrivileges.Contains(privilege) == false)
                missingGrants.Add($"GRANT {privilege} TO {grantee} CONTAINER=ALL;");
        }

        foreach (var (privilege, objectName) in OracleRequiredObjectPrivileges)
        {
            var granted = privilege == "SELECT" ? CanRead(objectName) : objectPrivileges.Contains(privilege + " ON " + objectName);
            if (isCommonLogin == false || granted == false)
                missingGrants.Add($"GRANT {privilege} ON SYS.{objectName} TO {grantee} CONTAINER=ALL;");
        }

        if (isCommonLogin == false)
        {
            // a local user exists only in a PDB, so this is never CDB$ROOT
            var quotedPdb = qb.QuoteIdentifier(await ReadOracleContainerNameAsync(connection, token));
            schema.Errors.Add(
                $"Oracle login '{login}' is a local user of this database. The CDC Sink reads Oracle's change log at the server level (CDB$ROOT), " +
                $"which needs a common user that a DBA creates there, for example: CREATE USER {exampleCommonLogin} IDENTIFIED BY <password> CONTAINER=ALL; " +
                $"{string.Join(" ", missingGrants)} {ContainerDataCommand(exampleCommonLogin, quotedPdb)}");
        }
        else if (missingGrants.Count > 0)
        {
            schema.Errors.Add(
                $"Oracle login '{login}' is missing permissions the CDC Sink needs to read the change log. " +
                "Ask a DBA to run, at the server level (CDB$ROOT): " + string.Join(" ", missingGrants));
        }

        // Without access to V$DATABASE or V$LOG we cannot read the log settings, and the missing grant is already reported.
        if (CanRead("V_$DATABASE") == false || CanRead("V_$LOG") == false)
            return;

        string logMode;
        string cdb;
        string minimal;
        string allColumns;
        int redoThreads;
        string forceLogging;
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT LOG_MODE, CDB, SUPPLEMENTAL_LOG_DATA_MIN, SUPPLEMENTAL_LOG_DATA_ALL, (SELECT COUNT(DISTINCT THREAD#) FROM V$LOG), FORCE_LOGGING FROM V$DATABASE";
            await using var reader = await cmd.ExecuteReaderAsync(token);
            if (await reader.ReadAsync(token) == false)
            {
                schema.Errors.Add("Could not read the Oracle database settings (V$DATABASE returned no row).");
                return;
            }

            logMode = reader.GetString(0);
            cdb = reader.GetString(1);
            minimal = reader.GetString(2);
            allColumns = reader.GetString(3);
            redoThreads = Convert.ToInt32(reader.GetValue(4), CultureInfo.InvariantCulture);
            forceLogging = reader.GetString(5);
        }

        if (string.Equals(cdb, "YES", StringComparison.OrdinalIgnoreCase) == false)
        {
            schema.Errors.Add(
                "This Oracle database is not a container database (CDB). The CDC Sink reads the change log with a common (C##) login " +
                "at the server level, which exists only in a container database.");
            return;
        }

        foreach (var problem in FindOracleLogSettingProblems(logMode, minimal, allColumns, redoThreads))
            schema.Errors.Add(problem);

        // A warning and not an error, because the task works without it and only a direct-path load into a NOLOGGING table
        // is missed.
        if (string.Equals(forceLogging, "YES", StringComparison.OrdinalIgnoreCase) == false)
        {
            schema.Warnings.Add(
                "The Oracle database is not in FORCE LOGGING mode, so rows loaded with a direct-path insert (INSERT /*+ APPEND */ or SQL*Loader direct path) " +
                "into a NOLOGGING table are not written to the redo log, and the CDC Sink never gets them. " +
                "A DBA turns it on at the server level (CDB$ROOT) with: ALTER DATABASE FORCE LOGGING;");
        }

        if (isCommonLogin == false || systemPrivileges.Contains("SET CONTAINER") == false || CanRead("V_$PDBS") == false)
            return;

        await VerifyOracleContainerDataAsync(connection, schema, login, quotedLogin, token);
    }

    /// <summary>
    /// Problems with the V$DATABASE log settings, each with the command a DBA runs. We need ARCHIVELOG, database-wide
    /// supplemental logging of all columns, and one redo thread: RAC has one per instance, and V$TRANSACTION lists only the
    /// open transactions of the instance we are connected to, so the reader could move past one still open on another
    /// instance and miss its changes. The source check reports these and the Oracle reader refuses to start on them.
    /// </summary>
    internal static List<string> FindOracleLogSettingProblems(string logMode, string minimal, string allColumns, int redoThreads)
    {
        var problems = new List<string>();
        if (string.Equals(logMode, "ARCHIVELOG", StringComparison.OrdinalIgnoreCase) == false)
        {
            problems.Add(
                $"Oracle LOG_MODE is '{logMode}', but must be 'ARCHIVELOG' for CDC, because changes are read from the redo log and its archived files. " +
                "A DBA turns it on at the server level (CDB$ROOT), with a restart: " +
                "SHUTDOWN IMMEDIATE; STARTUP MOUNT; ALTER DATABASE ARCHIVELOG; ALTER DATABASE OPEN; ALTER PLUGGABLE DATABASE ALL OPEN;");
        }

        var minimalOn = string.Equals(minimal, "YES", StringComparison.OrdinalIgnoreCase) || string.Equals(minimal, "IMPLICIT", StringComparison.OrdinalIgnoreCase);
        if (minimalOn == false || string.Equals(allColumns, "YES", StringComparison.OrdinalIgnoreCase) == false)
        {
            problems.Add(
                $"Oracle supplemental logging is minimal '{minimal}', all columns '{allColumns}', but CDC needs the full row of every change " +
                "logged for the whole database, or an update arrives without the row's key. " +
                "A DBA turns it on at the server level (CDB$ROOT) with: " +
                "ALTER DATABASE ADD SUPPLEMENTAL LOG DATA; ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;");
        }

        if (redoThreads > 1)
        {
            problems.Add(
                $"This Oracle database has {redoThreads} redo threads, so it runs as RAC (Real Application Clusters), which the CDC Sink does not support: " +
                "it sees the open transactions of one instance only, and could miss changes made on the others. " +
                "If the database no longer runs as RAC, a DBA removes the log groups of the other threads at the server level (CDB$ROOT) with: " +
                "ALTER DATABASE DISABLE THREAD <thread>; ALTER DATABASE DROP LOGFILE GROUP <group>;");
        }

        return problems;
    }

    /// <summary>
    /// In CDB$ROOT a common user sees only CDB$ROOT's own rows in V$ views such as V$TRANSACTION, unless its CONTAINER_DATA
    /// includes the PDB. The privilege views do not show that setting, so we probe it. From CDB$ROOT, V$PDBS lists the PDB
    /// only when it is covered.
    /// </summary>
    private static async Task VerifyOracleContainerDataAsync(DbConnection connection, CdcSinkSourceSchema schema, string login, string quotedLogin, CancellationToken token)
    {
        var pdb = await ReadOracleContainerNameAsync(connection, token);
        if (string.Equals(pdb, "CDB$ROOT", StringComparison.OrdinalIgnoreCase))
        {
            schema.Errors.Add(
                "The connection string points at the Oracle server level (CDB$ROOT). Point it at the customer's database, " +
                "its pluggable database service, for example //host:1521/ORCLPDB1.");
            return;
        }

        using var qb = new Oracle.ManagedDataAccess.Client.OracleCommandBuilder();
        var quotedPdb = qb.QuoteIdentifier(pdb);

        long visible;
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "ALTER SESSION SET CONTAINER = CDB$ROOT";
            await cmd.ExecuteNonQueryAsync(token);
        }

        try
        {
            await using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT COUNT(*) FROM V$PDBS WHERE NAME = :pdb";
            CdcSinkProcess.AddParameter(cmd, "pdb", pdb);
            visible = Convert.ToInt64(await cmd.ExecuteScalarAsync(token));

            // with a problem found before, it could fail for the reason already reported
            if (visible > 0 && schema.Errors.Count == 0)
            {
                await using var logMiner = connection.CreateCommand();
                logMiner.CommandText = TryLogMinerSql;
                await logMiner.ExecuteNonQueryAsync(token);
            }
        }
        catch (Oracle.ManagedDataAccess.Client.OracleException e) when (e.Number == OraContainerNotOpen)
        {
            schema.Errors.Add(DescribeClosedContainer(e));
            return;
        }
        finally
        {
            // Switch back to the PDB so the connection is never left in CDB$ROOT.
            await using var cmd = connection.CreateCommand();
            cmd.CommandText = $"ALTER SESSION SET CONTAINER = {quotedPdb}";
            await cmd.ExecuteNonQueryAsync(CancellationToken.None);
        }

        if (visible == 0)
        {
            schema.Errors.Add(
                $"From the server level, Oracle login '{login}' cannot see the open transactions of database '{pdb}', which the CDC Sink needs " +
                "to resume after a restart without losing changes. Ask a DBA to run, at the server level (CDB$ROOT): " +
                ContainerDataCommand(quotedLogin, quotedPdb));
        }
    }

    /// <summary>
    /// LogMiner started with the online catalog reads the catalog of every PDB, so one closed PDB stops it, even one the CDC Sink
    /// does not read. The common user sees only its own PDB in V$PDBS, so only Oracle's error names the closed one.
    /// </summary>
    internal static string DescribeClosedContainer(Oracle.ManagedDataAccess.Client.OracleException e) =>
        "Oracle's log reader (LogMiner) does not start while a pluggable database of the server is closed, even one the CDC Sink does not read. " +
        "Ask a DBA to open it, at the server level (CDB$ROOT), with: ALTER PLUGGABLE DATABASE <name> OPEN; " +
        "and to keep it open after a restart with: ALTER PLUGGABLE DATABASE <name> SAVE STATE; " +
        $"Oracle's error, which names the database: {e.Message}";

    private static string ContainerDataCommand(string login, string quotedPdb) =>
        $"ALTER USER {login} SET CONTAINER_DATA = (CDB$ROOT, {quotedPdb}) CONTAINER = CURRENT;";

    private static async Task<string> ReadOracleContainerNameAsync(DbConnection connection, CancellationToken token)
    {
        await using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT SYS_CONTEXT('USERENV', 'CON_NAME') FROM DUAL";
        return (await cmd.ExecuteScalarAsync(token))?.ToString();
    }
}
