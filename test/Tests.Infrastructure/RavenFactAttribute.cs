using System;
using System.Collections.Generic;
using Tests.Infrastructure.ConnectionString;
using Tests.Infrastructure.XunitExtensions;
using Xunit;
using Xunit.v3;

namespace Tests.Infrastructure;

public class RavenFactAttribute : FactAttribute, ITraitAttribute, Xunit.v3.IFactAttribute
{
    string Xunit.v3.IFactAttribute.Skip => this.Skip;

    public readonly RavenTestCategory Category;
    private string _skip;

    public RavenFactAttribute(RavenTestCategory category)
    {
        Category = category;
    }

    public IReadOnlyCollection<KeyValuePair<string, string>> GetTraits() =>
        RavenTraitHelper.GetTraitsFor(Category);

    public bool LicenseRequired { get; set; }

    public bool NightlyBuildRequired { get; set; }

    public RavenServiceRequirement Requires { get; set; } = RavenServiceRequirement.None;

    // Legacy properties for backward compatibility
    public bool MsSqlRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.MsSql);
        set => Requires = value ? Requires | RavenServiceRequirement.MsSql : Requires & ~RavenServiceRequirement.MsSql;
    }

    public bool ElasticSearchRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.ElasticSearch);
        set => Requires = value ? Requires | RavenServiceRequirement.ElasticSearch : Requires & ~RavenServiceRequirement.ElasticSearch;
    }

    public bool AzureQueueStorageRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.AzureQueueStorage);
        set => Requires = value ? Requires | RavenServiceRequirement.AzureQueueStorage : Requires & ~RavenServiceRequirement.AzureQueueStorage;
    }

    public bool AzureSqlDatabaseRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.AzureSqlDatabase);
        set => Requires = value ? Requires | RavenServiceRequirement.AzureSqlDatabase : Requires & ~RavenServiceRequirement.AzureSqlDatabase;
    }

    public bool OracleSqlRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.OracleSql);
        set => Requires = value ? Requires | RavenServiceRequirement.OracleSql : Requires & ~RavenServiceRequirement.OracleSql;
    }

    public bool NpgSqlRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.NpgSql);
        set => Requires = value ? Requires | RavenServiceRequirement.NpgSql : Requires & ~RavenServiceRequirement.NpgSql;
    }

    public bool SnowflakeRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.Snowflake);
        set => Requires = value ? Requires | RavenServiceRequirement.Snowflake : Requires & ~RavenServiceRequirement.Snowflake;
    }

    public bool AmazonSqsRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.AmazonSqs);
        set => Requires = value ? Requires | RavenServiceRequirement.AmazonSqs : Requires & ~RavenServiceRequirement.AmazonSqs;
    }

    public bool AwsRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.Aws);
        set => Requires = value ? Requires | RavenServiceRequirement.Aws : Requires & ~RavenServiceRequirement.Aws;
    }

    public bool AzureRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.Azure);
        set => Requires = value ? Requires | RavenServiceRequirement.Azure : Requires & ~RavenServiceRequirement.Azure;
    }

    public bool AzureServiceBusRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.AzureServiceBus);
        set => Requires = value ? Requires | RavenServiceRequirement.AzureServiceBus : Requires & ~RavenServiceRequirement.AzureServiceBus;
    }

    public bool MySqlRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.MySql);
        set => Requires = value ? Requires | RavenServiceRequirement.MySql : Requires & ~RavenServiceRequirement.MySql;
    }

    public bool MsSqlCdcRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.MsSqlCdc);
        set => Requires = value ? Requires | RavenServiceRequirement.MsSqlCdc : Requires & ~RavenServiceRequirement.MsSqlCdc;
    }

    public bool NpgSqlCdcRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.NpgSqlCdc);
        set => Requires = value ? Requires | RavenServiceRequirement.NpgSqlCdc : Requires & ~RavenServiceRequirement.NpgSqlCdc;
    }

    public bool MySqlCdcRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.MySqlCdc);
        set => Requires = value ? Requires | RavenServiceRequirement.MySqlCdc : Requires & ~RavenServiceRequirement.MySqlCdc;
    }

    public bool OracleSqlCdcRequired
    {
        get => Requires.HasFlag(RavenServiceRequirement.OracleSqlCdc);
        set => Requires = value ? Requires | RavenServiceRequirement.OracleSqlCdc : Requires & ~RavenServiceRequirement.OracleSqlCdc;
    }
    public new string Skip
    {
        get => ShouldSkip(_skip, Category, licenseRequired: LicenseRequired, nightlyBuildRequired: NightlyBuildRequired, serviceRequirement: Requires);
        set => _skip = value;
    }

    internal static string ShouldSkip(string skip, RavenTestCategory category, bool licenseRequired, bool nightlyBuildRequired, RavenServiceRequirement serviceRequirement)
    {
        var s = ShouldSkip(skip, category, licenseRequired: licenseRequired, nightlyBuildRequired: nightlyBuildRequired);
        if (s != null)
            return s;

        if (serviceRequirement.HasFlag(RavenServiceRequirement.MsSql) && ShouldSkipMsSql(out skip))
            return skip;

        if (serviceRequirement.HasFlag(RavenServiceRequirement.OracleSql) && ShouldSkipOracleSql(out skip))
            return skip;

        if (serviceRequirement.HasFlag(RavenServiceRequirement.NpgSql) && ShouldSkipNpgSql(out skip))
            return skip;

        if (serviceRequirement.HasFlag(RavenServiceRequirement.ElasticSearch) && ShouldSkipElasticSearch(out skip))
            return skip;

        if (serviceRequirement.HasFlag(RavenServiceRequirement.AzureQueueStorage) && ShouldSkipAzureQueueStorage(out skip))
            return skip;

        if (serviceRequirement.HasFlag(RavenServiceRequirement.Snowflake) && ShouldSkipSnowflake(out skip))
            return skip;

        if (serviceRequirement.HasFlag(RavenServiceRequirement.AmazonSqs) && ShouldSkipAmazonSqs(out skip))
            return skip;

        if (serviceRequirement.HasFlag(RavenServiceRequirement.MySql) && ShouldSkipMySql(out skip))
            return skip;

        if (serviceRequirement.HasFlag(RavenServiceRequirement.Aws) && ShouldSkipAws(out skip))
            return skip;

        if (serviceRequirement.HasFlag(RavenServiceRequirement.Azure) && ShouldSkipAzure(out skip))
            return skip;

        if (serviceRequirement.HasFlag(RavenServiceRequirement.AzureServiceBus) && ShouldSkipAzureServiceBus(out skip))
            return skip;


        if (serviceRequirement.HasFlag(RavenServiceRequirement.MsSqlCdc) && ShouldSkipMsSqlCdc(out skip))
            return skip;

        if (serviceRequirement.HasFlag(RavenServiceRequirement.NpgSqlCdc) && ShouldSkipNpgSqlCdc(out skip))
            return skip;

        if (serviceRequirement.HasFlag(RavenServiceRequirement.MySqlCdc) && ShouldSkipMySqlCdc(out skip))
            return skip;

        if (serviceRequirement.HasFlag(RavenServiceRequirement.AzureSqlDatabase) && ShouldSkipAzureSqlDatabase(out skip))
            return skip;

        if (serviceRequirement.HasFlag(RavenServiceRequirement.OracleSqlCdc) && ShouldSkipOracleSqlCdc(out skip))
            return skip;
        return null;
    }

    private static string ShouldSkip(string skip, RavenTestCategory category, bool licenseRequired, bool nightlyBuildRequired)
    {
        if (skip != null)
            return skip;

        if (RavenDataAttributeBase.Is32Bit)
        {
            if (category.HasFlag(RavenTestCategory.Sharding))
                return RavenDataAttributeBase.ShardingSkipMessage;

            if (category.HasFlag(RavenTestCategory.Ai))
                return RavenDataAttributeBase.AiSkipMessage;

            if (category.HasFlag(RavenTestCategory.PostgreSql))
                return RavenDataAttributeBase.PostgreSqlSkipMessage;
        }

        if (licenseRequired && ShouldSkipLicense(out skip))
            return skip;

        if (nightlyBuildRequired && NightlyBuildFactAttribute.ShouldSkip(out skip))
            return skip;

        return null;
    }

    private static bool ShouldSkipService(Func<bool> canConnect, string serviceName, out string skipMessage)
    {
        if (RavenTestHelper.EnvironmentVariables.SkipIntegrationTests)
        {
            skipMessage = RavenTestHelper.SkipIntegrationMessage;
            return true;
        }

        if (RavenTestHelper.EnvironmentVariables.IsRunningOnCI)
        {
            skipMessage = null;
            return false;
        }

        if (canConnect())
        {
            skipMessage = null;
            return false;
        }

        skipMessage = $"Test requires {serviceName}";
        return true;
    }

    private static bool ShouldSkipMsSql(out string skipMessage) =>
        ShouldSkipService(() => MsSqlConnectionString.Instance.CanConnect, "MsSQL database", out skipMessage);

    // CDC readiness (engine edition + Agent running) doesn't change mid-run, so probe once per process
    // and reuse across all CDC tests instead of opening a fresh connection on every test's Skip check.
    private static readonly Lazy<string> MsSqlCdcReadiness = new(ProbeMsSqlCdcReadiness);

    private static bool ShouldSkipMsSqlCdc(out string skipMessage)
    {
        if (ShouldSkipMsSql(out skipMessage))
            return true;

        if (RavenTestHelper.EnvironmentVariables.IsRunningOnCI)
        {
            skipMessage = null;
            return false;
        }

        skipMessage = MsSqlCdcReadiness.Value;
        return skipMessage != null;
    }

    private static string ProbeMsSqlCdcReadiness()
    {
        try
        {
            using var conn = new Microsoft.Data.SqlClient.SqlConnection(MsSqlConnectionString.Instance.VerifiedConnectionString.Value);
            conn.Open();
            using var cmd = conn.CreateCommand();

            // EngineEdition 4 = Express, which does not support CDC
            cmd.CommandText = "SELECT CAST(SERVERPROPERTY('EngineEdition') AS INT)";
            var engineEdition = (int)cmd.ExecuteScalar();
            if (engineEdition == 4)
                return "Test requires SQL Server with CDC support (Enterprise, Developer, or Standard edition; Express edition does not support CDC)";

            // CDC capture requires the SQL Server Agent to be running
            cmd.CommandText = "SELECT COUNT(*) FROM sys.dm_exec_sessions WHERE program_name LIKE N'SQLAgent%'";
            var agentSessions = (int)cmd.ExecuteScalar();
            if (agentSessions == 0)
                return "Test requires SQL Server Agent to be running (needed for CDC capture jobs). " +
                    "For Docker, start the container with -e 'MSSQL_AGENT_ENABLED=true' or start the SQL Server Agent service manually.";
        }
        catch (Exception e)
        {
            return $"Failed to determine SQL Server CDC readiness: {e.Message}";
        }

        return null;
    }

    // PostgreSQL CDC readiness (wal_level) doesn't change mid-run, so probe once per process.
    private static readonly Lazy<string> NpgSqlCdcReadiness = new(ProbeNpgSqlCdcReadiness);

    private static bool ShouldSkipNpgSqlCdc(out string skipMessage)
    {
        if (ShouldSkipNpgSql(out skipMessage))
            return true;

        if (RavenTestHelper.EnvironmentVariables.IsRunningOnCI)
        {
            skipMessage = null;
            return false;
        }

        skipMessage = NpgSqlCdcReadiness.Value;
        return skipMessage != null;
    }

    private static string ProbeNpgSqlCdcReadiness()
    {
        try
        {
            using var conn = new Npgsql.NpgsqlConnection(NpgSqlConnectionString.Instance.VerifiedConnectionString.Value);
            conn.Open();
            using var cmd = conn.CreateCommand();

            // CDC streams via logical replication (pgoutput), which requires wal_level = logical.
            cmd.CommandText = "SHOW wal_level";
            var walLevel = cmd.ExecuteScalar()?.ToString();
            if (string.Equals(walLevel, "logical", StringComparison.OrdinalIgnoreCase) == false)
                return $"Test requires PostgreSQL configured for logical replication (wal_level = logical, found '{walLevel}'). " +
                    "For Docker, start the container with -c wal_level=logical.";
        }
        catch (Exception e)
        {
            return $"Failed to determine PostgreSQL CDC readiness: {e.Message}";
        }

        return null;
    }

    // MySQL/MariaDB CDC readiness (binlog) doesn't change mid-run, so probe once per process.
    private static readonly Lazy<string> MySqlCdcReadiness = new(ProbeMySqlCdcReadiness);

    private static bool ShouldSkipMySqlCdc(out string skipMessage)
    {
        if (ShouldSkipMySql(out skipMessage))
            return true;

        if (RavenTestHelper.EnvironmentVariables.IsRunningOnCI)
        {
            skipMessage = null;
            return false;
        }

        skipMessage = MySqlCdcReadiness.Value;
        return skipMessage != null;
    }

    private static string ProbeMySqlCdcReadiness()
    {
        try
        {
            using var conn = new MySqlConnector.MySqlConnection(MySqlConnectionString.Instance.VerifiedConnectionString.Value);
            conn.Open();
            using var cmd = conn.CreateCommand();

            // CDC streams from the binary log, which must be enabled in ROW format.
            cmd.CommandText = "SELECT @@log_bin, @@binlog_format";
            using var reader = cmd.ExecuteReader();
            if (reader.Read() == false)
                return "Failed to determine MySQL CDC readiness: server returned no row for @@log_bin / @@binlog_format.";

            var logBinEnabled = Convert.ToInt64(reader.GetValue(0)) != 0;
            var binlogFormat = reader.GetValue(1)?.ToString();
            if (logBinEnabled == false)
                return "Test requires MySQL/MariaDB with the binary log enabled (log_bin = ON). " +
                    "For Docker, start the container with --log-bin --binlog-format=ROW.";
            if (string.Equals(binlogFormat, "ROW", StringComparison.OrdinalIgnoreCase) == false)
                return $"Test requires MySQL/MariaDB binlog_format = ROW (found '{binlogFormat}').";
        }
        catch (Exception e)
        {
            return $"Failed to determine MySQL CDC readiness: {e.Message}";
        }

        return null;
    }

    // Oracle CDC readiness (ARCHIVELOG, database-wide supplemental logging, an open PDB) doesn't change mid-run, so probe once per process.
    private static readonly Lazy<string> OracleSqlCdcReadiness = new(ProbeOracleSqlCdcReadiness);

    private static bool ShouldSkipOracleSqlCdc(out string skipMessage)
    {
        if (ShouldSkipOracleSql(out skipMessage))
            return true;

        if (RavenTestHelper.EnvironmentVariables.IsRunningOnCI)
        {
            skipMessage = null;
            return false;
        }

        skipMessage = OracleSqlCdcReadiness.Value;
        return skipMessage != null;
    }

    private static string ProbeOracleSqlCdcReadiness()
    {
        try
        {
            using var conn = new Oracle.ManagedDataAccess.Client.OracleConnection(OracleConnectionString.Instance.VerifiedConnectionString.Value);
            conn.Open();
            using var cmd = conn.CreateCommand();

            // LogMiner needs ARCHIVELOG and database-wide supplemental logging of all columns, and the tests' tables live in a PDB.
            cmd.CommandText = "SELECT log_mode, cdb, supplemental_log_data_min, supplemental_log_data_all FROM v$database";
            string logMode, cdb, minimal, allColumns;
            using (var reader = cmd.ExecuteReader())
            {
                if (reader.Read() == false)
                    return "Failed to determine Oracle CDC readiness: server returned no row for v$database.";

                logMode = reader.GetString(0);
                cdb = reader.GetString(1);
                minimal = reader.GetString(2);
                allColumns = reader.GetString(3);
            }

            if (string.Equals(cdb, "YES", StringComparison.OrdinalIgnoreCase) == false)
                return "Test requires an Oracle container database (CDB) with a pluggable database (PDB); found a non-CDB database.";

            if (string.Equals(logMode, "ARCHIVELOG", StringComparison.OrdinalIgnoreCase) == false)
                return $"Test requires Oracle in ARCHIVELOG mode (found '{logMode}'). " +
                    "As SYSDBA: SHUTDOWN IMMEDIATE; STARTUP MOUNT; ALTER DATABASE ARCHIVELOG; ALTER DATABASE OPEN; ALTER PLUGGABLE DATABASE ALL OPEN;";

            var minimalOn = string.Equals(minimal, "YES", StringComparison.OrdinalIgnoreCase) || string.Equals(minimal, "IMPLICIT", StringComparison.OrdinalIgnoreCase);
            if (minimalOn == false || string.Equals(allColumns, "YES", StringComparison.OrdinalIgnoreCase) == false)
                return $"Test requires database-wide supplemental logging of all columns (found minimal '{minimal}', all columns '{allColumns}'). " +
                    "As SYSDBA: ALTER DATABASE ADD SUPPLEMENTAL LOG DATA; ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;";

            cmd.CommandText = "SELECT COUNT(*) FROM v$pdbs WHERE open_mode = 'READ WRITE' AND name <> 'PDB$SEED'";
            if (Convert.ToInt32(cmd.ExecuteScalar()) == 0)
                return "Test requires an open pluggable database (PDB) in READ WRITE mode.";
        }
        catch (Exception e)
        {
            return $"Failed to determine Oracle CDC readiness: {e.Message}";
        }

        return null;
    }

    private static bool ShouldSkipOracleSql(out string skipMessage) =>
        ShouldSkipService(() => OracleConnectionString.Instance.CanConnect, "Oracle database", out skipMessage);

    private static bool ShouldSkipNpgSql(out string skipMessage) =>
        ShouldSkipService(() => NpgSqlConnectionString.Instance.CanConnect, "NpgSQL database", out skipMessage);

    private static bool ShouldSkipElasticSearch(out string skipMessage) =>
        ShouldSkipService(() => ElasticSearchTestNodes.Instance.CanConnect, "ElasticSearch instance", out skipMessage);

    private static bool ShouldSkipMySql(out string skipMessage) =>
        ShouldSkipService(() => MySqlConnectionString.Instance.CanConnect, "MySQL database", out skipMessage);

    private static bool ShouldSkipAzureQueueStorage(out string skipMessage)
    {
        return AzureQueueStorageHelper.ShouldSkip(out skipMessage);
    }

    private static bool ShouldSkipAzureSqlDatabase(out string skipMessage)
    {
        return AzureSqlDatabaseHelper.ShouldSkip(out skipMessage);
    }

    private static bool ShouldSkipSnowflake(out string skipMessage)
    {
        return SnowflakeHelper.ShouldSkip(out skipMessage);
    }

    private static bool ShouldSkipAmazonSqs(out string skipMessage)
    {
        return AmazonSqsHelper.ShouldSkip(out skipMessage);
    }

    private static bool ShouldSkipAws(out string skipMessage)
    {
        return AmazonS3RetryFactAttribute.ShouldSkip(out skipMessage);
    }

    private static bool ShouldSkipAzure(out string skipMessage)
    {
        return AzureRetryFactAttribute.ShouldSkip(out skipMessage);
    }

    private static bool ShouldSkipAzureServiceBus(out string skipMessage)
    {
        return AzureServiceBusHelper.ShouldSkip(out skipMessage);
    }

    internal static bool ShouldSkipLicense(out string skipMessage)
    {
        if (RavenTestHelper.EnvironmentVariables.HasLicense)
        {
            skipMessage = null;
            return false;
        }

        skipMessage = $"Requires License to be set via '{RavenTestHelper.EnvironmentVariables.LicenseEnvName}' environment variable.";
        return true;
    }
}
