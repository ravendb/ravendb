using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations.CdcSink.Schema;
using Raven.Client.Documents.Operations.ETL.SQL;
using Raven.Server.Documents.CdcSink.Schema;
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
    internal static async Task AnnotateAsync(SqlConnectionString connection, CdcSinkSourceSchema schema, CancellationToken token = default)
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
                        await VerifySqlServerAsync(dbConnection, schema, token);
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

    private static async Task VerifySqlServerAsync(DbConnection connection, CdcSinkSourceSchema schema, CancellationToken token)
    {
        // Get database name for error messages
        string dbName;
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT DB_NAME()";
            dbName = (await cmd.ExecuteScalarAsync(token))?.ToString() ?? "unknown";
        }

        // Check SQL Server Agent status — required for CDC capture/cleanup jobs
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = @"
                SELECT dss.[status]
                FROM sys.dm_server_services dss
                WHERE dss.[servicename] LIKE N'SQL Server Agent (%'";

            var agentStatus = await cmd.ExecuteScalarAsync(token);

            // agentStatus = 4 means running. Null means we can't check (insufficient permissions, which is fine).
            if (agentStatus != null && agentStatus != DBNull.Value && Convert.ToInt32(agentStatus) != 4)
            {
                schema.Warnings.Add(
                    "SQL Server Agent is not running. CDC capture jobs require SQL Server Agent to be active. " +
                    "Changes will not be captured until the Agent is started.");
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

    /// <summary>
    /// Oracle: the CDC Sink reads the redo log with LogMiner through a common (C##) login that mines at the server level
    /// (CDB$ROOT), while the connection string points at the customer's pluggable database (PDB). This checks, and never
    /// sets, what that needs: Oracle 19c or later in a container database, ARCHIVELOG, database-wide supplemental logging
    /// of all columns (the counterpart of MySQL's binlog_row_image = FULL) and the login's permissions. Each missing
    /// piece is reported with the command a DBA runs.
    /// </summary>
    private static async Task VerifyOracleAsync(DbConnection connection, CdcSinkSourceSchema schema, CancellationToken token)
    {
        // The CDC Sink sets nothing up on Oracle: a DBA runs every command reported below. Oracle discovery marks every table
        // IsCdcEnabled, and blocks the tables it cannot capture with UnsupportedReason.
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

        var quotedLogin = QuoteOracleName(login);
        var isCommonLogin = string.Equals(common, "YES", StringComparison.OrdinalIgnoreCase);
        if (isCommonLogin == false)
        {
            schema.Errors.Add(
                $"Oracle login '{login}' is a local user of this database. The CDC Sink reads Oracle's change log at the server level (CDB$ROOT), " +
                "which needs a common user that a DBA creates there, for example: CREATE USER C##RAVEN_CDC IDENTIFIED BY <password> CONTAINER=ALL;");
        }

        // System permissions, granted directly or through a role.
        var systemPrivileges = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT PRIVILEGE FROM SESSION_PRIVS";
            await using var reader = await cmd.ExecuteReaderAsync(token);
            while (await reader.ReadAsync(token))
                systemPrivileges.Add(reader.GetString(0));
        }

        // Permissions on SYS objects, granted to the login itself or to one of its roles. USER_TAB_PRIVS also lists grants
        // the login made to others, and Oracle's automatic INHERIT PRIVILEGES row, hence GRANTEE = USER.
        var objectPrivileges = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText =
                "SELECT PRIVILEGE, TABLE_NAME FROM USER_TAB_PRIVS WHERE GRANTEE = USER AND OWNER = 'SYS' " +
                "UNION SELECT PRIVILEGE, TABLE_NAME FROM ROLE_TAB_PRIVS WHERE OWNER = 'SYS'";
            await using var reader = await cmd.ExecuteReaderAsync(token);
            while (await reader.ReadAsync(token))
                objectPrivileges.Add(reader.GetString(0) + " ON " + reader.GetString(1));
        }

        var missingGrants = new List<string>();
        foreach (var privilege in OracleRequiredSystemPrivileges)
        {
            if (systemPrivileges.Contains(privilege) == false)
                missingGrants.Add($"GRANT {privilege} TO {quotedLogin} CONTAINER=ALL;");
        }

        foreach (var (privilege, objectName) in OracleRequiredObjectPrivileges)
        {
            if (objectPrivileges.Contains(privilege + " ON " + objectName) == false)
                missingGrants.Add($"GRANT {privilege} ON SYS.{objectName} TO {quotedLogin} CONTAINER=ALL;");
        }

        if (missingGrants.Count > 0)
        {
            schema.Errors.Add(
                $"Oracle login '{login}' is missing permissions the CDC Sink needs to read the change log. " +
                "Ask a DBA to run, at the server level (CDB$ROOT): " + string.Join(" ", missingGrants));
        }

        // The server settings are in V$DATABASE, which the login reads only with that grant.
        if (objectPrivileges.Contains("SELECT ON V_$DATABASE") == false)
            return;

        string logMode;
        string cdb;
        string minimal;
        string allColumns;
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT LOG_MODE, CDB, SUPPLEMENTAL_LOG_DATA_MIN, SUPPLEMENTAL_LOG_DATA_ALL FROM V$DATABASE";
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
        }

        if (string.Equals(cdb, "YES", StringComparison.OrdinalIgnoreCase) == false)
        {
            schema.Errors.Add(
                "This Oracle database is not a container database (CDB). The CDC Sink reads the change log with a common (C##) login " +
                "at the server level, which exists only in a container database.");
            return;
        }

        foreach (var problem in FindOracleLogSettingProblems(logMode, minimal, allColumns))
            schema.Errors.Add(problem);

        if (isCommonLogin == false || systemPrivileges.Contains("SET CONTAINER") == false || objectPrivileges.Contains("SELECT ON V_$PDBS") == false)
            return;

        await VerifyOracleContainerDataAsync(connection, schema, login, quotedLogin, token);
    }

    /// <summary>
    /// What is wrong with the Oracle server's log settings (V$DATABASE: LOG_MODE, SUPPLEMENTAL_LOG_DATA_MIN,
    /// SUPPLEMENTAL_LOG_DATA_ALL), each with the command a DBA runs; empty when they are right. The redo log must be
    /// archived, and the full row of every change logged for the whole database. The source check reports these, and the
    /// Oracle reader refuses to start on them.
    /// </summary>
    internal static List<string> FindOracleLogSettingProblems(string logMode, string minimal, string allColumns)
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

        return problems;
    }

    /// <summary>
    /// The reader mines at the server level, where a common login sees only the server level's own rows in V$ views such
    /// as V$TRANSACTION unless a DBA adds the customer's database to its CONTAINER_DATA. No permission list shows that
    /// setting, so this probes it: from CDB$ROOT, V$PDBS lists the customer's database only when it is covered.
    /// </summary>
    private static async Task VerifyOracleContainerDataAsync(DbConnection connection, CdcSinkSourceSchema schema, string login, string quotedLogin, CancellationToken token)
    {
        string pdb;
        await using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT SYS_CONTEXT('USERENV', 'CON_NAME') FROM DUAL";
            pdb = (await cmd.ExecuteScalarAsync(token))?.ToString();
        }

        if (string.Equals(pdb, "CDB$ROOT", StringComparison.OrdinalIgnoreCase))
        {
            schema.Errors.Add(
                "The connection string points at the Oracle server level (CDB$ROOT). Point it at the customer's database, " +
                "its pluggable database service, for example //host:1521/ORCLPDB1.");
            return;
        }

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
        }
        finally
        {
            // Back to the customer's database, so the connection is never left at the server level.
            await using var cmd = connection.CreateCommand();
            cmd.CommandText = $"ALTER SESSION SET CONTAINER = {QuoteOracleName(pdb)}";
            await cmd.ExecuteNonQueryAsync(CancellationToken.None);
        }

        if (visible == 0)
        {
            schema.Errors.Add(
                $"From the server level, Oracle login '{login}' cannot see the open transactions of database '{pdb}', which the CDC Sink needs " +
                "to resume after a restart without losing changes. Ask a DBA to run, at the server level (CDB$ROOT): " +
                $"ALTER USER {quotedLogin} SET CONTAINER_DATA = (CDB$ROOT, {QuoteOracleName(pdb)}) CONTAINER = CURRENT;");
        }
    }

    /// <summary>
    /// An Oracle name written without quotes is upper-case letters, digits, _, $ and #, starting with a letter
    /// (C##RAVEN_CDC is one); any other name must be quoted in a command.
    /// </summary>
    private static string QuoteOracleName(string name)
    {
        if (string.IsNullOrEmpty(name) == false && char.IsAsciiLetterUpper(name[0]))
        {
            var plain = true;
            foreach (var c in name)
            {
                if (char.IsAsciiLetterUpper(c) == false && char.IsAsciiDigit(c) == false && c != '_' && c != '$' && c != '#')
                {
                    plain = false;
                    break;
                }
            }

            if (plain)
                return name;
        }

        return "\"" + name?.Replace("\"", "\"\"") + "\"";
    }
}
