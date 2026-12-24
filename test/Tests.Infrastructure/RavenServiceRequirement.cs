using System;

namespace Tests.Infrastructure;

/// <summary>
/// Flags enum for external service requirements in RavenDB tests.
/// These flags specify which external databases and services are required for tests to run.
/// </summary>
[Flags]
public enum RavenServiceRequirement
{
    /// <summary>
    /// No external service requirements.
    /// </summary>
    None = 0,

    /// <summary>
    /// Test requires Microsoft SQL Server database.
    /// </summary>
    MsSql = 1 << 0,

    /// <summary>
    /// Test requires Oracle SQL database.
    /// </summary>
    OracleSql = 1 << 1,

    /// <summary>
    /// Test requires PostgreSQL database.
    /// </summary>
    NpgSql = 1 << 2,

    /// <summary>
    /// Test requires ElasticSearch.
    /// </summary>
    ElasticSearch = 1 << 4,

    /// <summary>
    /// Test requires Azure Queue Storage.
    /// </summary>
    AzureQueueStorage = 1 << 5,
    
    /// <summary>
    /// Test requires Snowflake.
    /// </summary>
    Snowflake = 1 << 6,
    
    /// <summary>
    /// Test requires Amazon SQS.
    /// </summary>
    AmazonSqs = 1 << 7,

    /// <summary>
    /// Test requires MySQL.
    /// </summary>
    MySql = 1 << 8,

    /// <summary>
    /// Test requires AWS services.
    /// </summary>
    Aws = 1 << 9,

    /// <summary>
    /// Test requires Azure services.
    /// </summary>
    Azure = 1 << 10,

    /// <summary>
    /// Test requires Azure Service Bus.
    /// </summary>
    AzureServiceBus = 1 << 11,

    /// <summary>
    /// Test requires SQL Server with CDC support (Enterprise, Developer, or Standard edition - not Express).
    /// </summary>
    MsSqlCdc = 1 << 12,

    /// <summary>
    /// Test requires PostgreSQL configured for logical replication (wal_level = logical) - the CDC source prerequisite.
    /// </summary>
    NpgSqlCdc = 1 << 13,

    /// <summary>
    /// Test requires MySQL/MariaDB with the binary log enabled in ROW format - the CDC source prerequisite.
    /// </summary>
    MySqlCdc = 1 << 14,

    /// <summary>
    /// Test requires an Azure SQL Database, given by RAVEN_AZURE_SQL_DATABASE_CONNECTION_STRING.
    /// </summary>
    AzureSqlDatabase = 1 << 15,

    /// <summary>
    /// Test requires an Oracle CDB in ARCHIVELOG mode with database-wide (ALL) COLUMNS supplemental logging and an open PDB -
    /// the CDC source prerequisites.
    /// </summary>
    OracleSqlCdc = 1 << 16
}
