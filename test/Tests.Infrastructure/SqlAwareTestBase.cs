using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using FastTests;
using Microsoft.Data.SqlClient;
using Npgsql;
using Oracle.ManagedDataAccess.Client;
using Raven.Server.SqlMigration;
using Raven.Server.SqlMigration.Model;
using Raven.Server.SqlMigration.Schema;
using Tests.Infrastructure.ConnectionString;
using Xunit;
using DisposableAction = Raven.Client.Util.DisposableAction;

namespace Tests.Infrastructure
{
    public abstract class SqlAwareTestBase : RavenTestBase
    {
        protected SqlAwareTestBase(ITestOutputHelper output) : base(output)
        {
        }
        
        private const int CommandTimeout = 10 * 60; // We want to avoid timeout exception. We don't care about performance here. The query can take long time if all the outer database are working simultaneously on the same machine 

        protected void ApplyDefaultColumnNamesMapping(DatabaseSchema dbSchema, MigrationSettings settings, bool binaryToAttachment = false)
        {
            foreach (var collection in settings.Collections)
            {
                ApplyDefaultColumnNamesMapping(dbSchema, collection, binaryToAttachment);
            }
        }

        protected void ApplyDefaultColumnNamesMapping(DatabaseSchema dbSchema, AbstractCollection collection, bool binaryToAttachment)
        {
            var tableSchema = dbSchema.Tables.First(x => x.Schema == collection.SourceTableSchema && x.TableName == collection.SourceTableName);

            var specialColumns = dbSchema.FindSpecialColumns(collection.SourceTableSchema, collection.SourceTableName);

            collection.ColumnsMapping = tableSchema.Columns
                .Where(x => specialColumns.Contains(x.Name) == false && (binaryToAttachment ? x.Type != ColumnType.Binary : true))
                .Select(c => (c.Name, c.Name.First().ToString().ToUpper() + c.Name.Substring(1)))
                .ToDictionary(x => x.Name, x => x.Item2);
            
            collection.AttachmentNameMapping = tableSchema.Columns
                .Where(x => binaryToAttachment ? x.Type == ColumnType.Binary : false)
                .Select(c => (c.Name, c.Name.First().ToString().ToUpper() + c.Name.Substring(1)))
                .ToDictionary(x => x.Name, x => x.Item2);

            if (collection is CollectionWithReferences collectionWithRefs)
            {
                if (collectionWithRefs.LinkedCollections != null)
                {
                    foreach (var linkedCollection in collectionWithRefs.LinkedCollections)
                    {
                        ApplyDefaultColumnNamesMapping(dbSchema, linkedCollection, binaryToAttachment);
                    }
                }

                if (collectionWithRefs.NestedCollections != null)
                {
                    foreach (var embeddedCollection in collectionWithRefs.NestedCollections)
                    {
                        ApplyDefaultColumnNamesMapping(dbSchema, embeddedCollection, binaryToAttachment);
                    }
                }
            }
        }

        protected void ExecuteSqlQuery(MigrationProvider provider, string connectionString, string query)
        {
            switch (provider)
            {
#pragma warning disable CS0618 // Type or member is obsolete
                case MigrationProvider.MySQL_MySql_Data:
#pragma warning restore CS0618 // Type or member is obsolete
                case MigrationProvider.MySQL_MySqlConnector:
                {
                    using (var connection = new MySqlConnector.MySqlConnection(connectionString))
                    {
                        connection.Open();
                        using (var cmd = new MySqlConnector.MySqlCommand(query, connection))
                        {
                            cmd.ExecuteNonQuery();
                        }
                    }

                    break;
                }
                case MigrationProvider.MsSQL:
                    using (var connection = new SqlConnection(connectionString))
                    {
                        connection.Open();
                        using (var cmd = new SqlCommand(query, connection))
                        {
                            cmd.ExecuteNonQuery();
                        }
                    }

                    break;
                case MigrationProvider.NpgSQL:
                    using (var connection = new NpgsqlConnection(connectionString))
                    {
                        connection.Open();
                        using (var cmd = new NpgsqlCommand(query, connection))
                        {
                            cmd.ExecuteNonQuery();
                        }
                    }

                    break;
                case MigrationProvider.Oracle:
                    using (var connection = new OracleConnection(connectionString))
                    {
                        connection.Open();
                        using (var cmd = new OracleCommand(query, connection))
                        {
                            cmd.ExecuteNonQuery();
                        }
                    }

                    break;
                default:
                    throw new InvalidOperationException("Unable to run query. Unsupported provider: " + provider);
            }
        }

        internal virtual DisposableAction WithSqlDatabase(MigrationProvider provider, out string connectionString, out string schemaName, string dataSet = "northwind", bool includeData = true)
        {
            switch (provider)
            {
#pragma warning disable CS0618 // Type or member is obsolete
                case MigrationProvider.MySQL_MySql_Data:
#pragma warning restore CS0618 // Type or member is obsolete
                case MigrationProvider.MySQL_MySqlConnector:
                    return WithMySqlDatabase(out connectionString, out schemaName, dataSet, provider, includeData);
                case MigrationProvider.MsSQL:
                    schemaName = "dbo";
                    return WithMsSqlDatabase(out connectionString, out string databaseName, dataSet, includeData);
                case MigrationProvider.NpgSQL:
                    schemaName = "public";
                    return WithNpgSqlDatabase(out connectionString, out string dbName, dataSet, includeData);
                case MigrationProvider.Oracle:
                    return WithOracleDatabase(out connectionString, out schemaName, dataSet, includeData);
                default:
                    throw new InvalidOperationException("Unhandled provider: " + provider);
            }
        }

        private DisposableAction WithMsSqlDatabase(out string connectionString, out string databaseName, string dataSet, bool includeData = true)
        {
            databaseName = "SqlTest_" + Guid.NewGuid();
            connectionString = MsSqlConnectionString.Instance.VerifiedConnectionString.Value + $";Initial Catalog={databaseName}";

            using (var connection = new SqlConnection(MsSqlConnectionString.Instance.VerifiedConnectionString.Value))
            {
                connection.Open();

                using (var dbCommand = connection.CreateCommand())
                {
                    dbCommand.CommandTimeout = CommandTimeout;
                    var createDatabaseQuery = "USE master IF EXISTS(select * from sys.databases where name= '{0}') DROP DATABASE[{0}] CREATE DATABASE[{0}]";
                    dbCommand.CommandText = string.Format(createDatabaseQuery, databaseName);
                    dbCommand.ExecuteNonQuery();
                }
                connection.Close();
            }

            if (string.IsNullOrEmpty(dataSet) == false)
            {
                using (var dbConnection = new SqlConnection(connectionString))
                {
                    dbConnection.Open();

                    var assembly = GetType().Assembly;

                    var textStreamReader = new StreamReader(assembly.GetManifestResourceStream("SlowTests.Data.mssql." + dataSet + ".create.sql"));
                    var commands = textStreamReader.ReadToEnd().Split(" GO ");

                    foreach (var command in commands)
                    {
                        using (var dbCommand = dbConnection.CreateCommand())
                        {
                            dbCommand.CommandTimeout = CommandTimeout;
                            dbCommand.CommandText = command;
                            dbCommand.ExecuteNonQuery();
                        }
                    }

                    if (includeData)
                    {
                        using (var dbCommand = dbConnection.CreateCommand())
                        {
                            dbCommand.CommandTimeout = CommandTimeout;
                            var dataStreamReader = new StreamReader(assembly.GetManifestResourceStream("SlowTests.Data.mssql." + dataSet + ".insert.sql"));
                            dbCommand.CommandText = dataStreamReader.ReadToEnd();
                            dbCommand.ExecuteNonQuery();
                        }
                    }

                    dbConnection.Close();
                }
            }
            
            var dbName = databaseName;

            return new DisposableAction(() =>
            {
                var numberOfRetries = 3;

                do
                {
                    try
                    {
                        using (var con = new SqlConnection(MsSqlConnectionString.Instance.VerifiedConnectionString.Value))
                        {
                            con.Open();

                            using (var dbCommand = con.CreateCommand())
                            {
                                dbCommand.CommandTimeout = CommandTimeout;
                                var dropDatabaseQuery = "IF EXISTS(select * from sys.databases where name= '{0}') " +
                                                        "ALTER DATABASE [{0}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; " +
                                                        "IF EXISTS(select * from sys.databases where name= '{0}') DROP DATABASE [{0}]";
                                dbCommand.CommandText = string.Format(dropDatabaseQuery, dbName);

                                dbCommand.ExecuteNonQuery();
                            }
                            con.Close();
                        }

                        return;
                    }
                    catch
                    {
                        if (--numberOfRetries <= 0)
                            throw;

                        Thread.Sleep(1000);
                    }
                } while (true);
            });
        }

        private static DbConnection GetMySqlConnection(MigrationProvider provider, string connectionString)
        {
#pragma warning disable CS0618 // Type or member is obsolete
            Debug.Assert(provider is MigrationProvider.MySQL_MySql_Data or MigrationProvider.MySQL_MySqlConnector);
#pragma warning restore CS0618 // Type or member is obsolete
            return new MySqlConnector.MySqlConnection(connectionString);
        }

        private DisposableAction WithMySqlDatabase(out string connectionString, out string databaseName, string dataSet, MigrationProvider provider, bool includeData = true)
        {
            databaseName = "sql_test_" + Guid.NewGuid();
            var rawConnectionString = MySqlConnectionString.Instance.VerifiedConnectionString.Value;
            
            if(string.IsNullOrEmpty(rawConnectionString))
                throw new InvalidOperationException("The connection string for MySql db is null");
            
            connectionString = $"{rawConnectionString};database='{databaseName}'";

            using (var connection = GetMySqlConnection(provider, rawConnectionString))
            {
                connection.Open();

                using (var dbCommand = connection.CreateCommand())
                {
                    dbCommand.CommandTimeout = CommandTimeout;
                    dbCommand.CommandText = $"CREATE DATABASE `{databaseName}`";
                    dbCommand.ExecuteNonQuery();
                }
            }
            
            if (string.IsNullOrEmpty(dataSet) == false)
            {
                using (var dbConnection = GetMySqlConnection(provider, connectionString))
                {
                    dbConnection.Open();

                    var assembly = GetType().Assembly;

                    using (var dbCommand = dbConnection.CreateCommand())
                    {
                        dbCommand.CommandTimeout = CommandTimeout;
                        var textStreamReader = new StreamReader(assembly.GetManifestResourceStream("SlowTests.Data.mysql." + dataSet + ".create.sql"));
                        dbCommand.CommandText = textStreamReader.ReadToEnd();
                        dbCommand.ExecuteNonQuery();
                    }

                    if (includeData)
                    {
                        using (var dbCommand = dbConnection.CreateCommand())
                        {
                            dbCommand.CommandTimeout = CommandTimeout;
                            var textStreamReader = new StreamReader(assembly.GetManifestResourceStream("SlowTests.Data.mysql." + dataSet + ".insert.sql"));
                            dbCommand.CommandText = textStreamReader.ReadToEnd();
                            dbCommand.ExecuteNonQuery();
                        }
                    }
                }
            }

            string dbName = databaseName;
            return new DisposableAction(() =>
            {
                using (var con = GetMySqlConnection(provider, rawConnectionString))
                {
                    con.Open();

                    using (var dbCommand = con.CreateCommand())
                    {
                        dbCommand.CommandTimeout = CommandTimeout;
                        var dropDatabaseQuery = "DROP DATABASE `{0}`";
                        dbCommand.CommandText = string.Format(dropDatabaseQuery, dbName);

                        dbCommand.ExecuteNonQuery();
                    }
                }
            });
        }

        private DisposableAction WithNpgSqlDatabase(out string connectionString, out string databaseName, string dataSet, bool includeData = true)
        {
            databaseName = "npgSql_test_" + Guid.NewGuid();
            var rawConnectionString = NpgSqlConnectionString.Instance.VerifiedConnectionString.Value;
            connectionString = rawConnectionString + $";Database=\"{databaseName}\"";

            using (var connection = new NpgsqlConnection(rawConnectionString))
            {
                connection.Open();
                using (var dbCommand = connection.CreateCommand())
                {
                    dbCommand.CommandTimeout = CommandTimeout;
                    const string createDatabaseQuery = "CREATE DATABASE \"{0}\"";
                    dbCommand.CommandText = string.Format(createDatabaseQuery, databaseName);
                    dbCommand.ExecuteNonQuery();
                }
                connection.Close();
            }

            if (string.IsNullOrEmpty(dataSet) == false)
            {
                using (var dbConnection = new NpgsqlConnection(connectionString))
                {
                    // ConnectionString with DB
                    dbConnection.Open();
                    var assembly = GetType().Assembly;

                    using (var dbCommand = dbConnection.CreateCommand())
                    {
                        dbCommand.CommandTimeout = CommandTimeout;
                        var prefix = "SlowTests.Data.npgsql." + dataSet;
                        using var textStreamReader = new StreamReader(OpenSqlResource(assembly, prefix + ".create"));
                        dbCommand.CommandText = textStreamReader.ReadToEnd();
                        dbCommand.ExecuteNonQuery();
                    }

                    if (includeData)
                    {
                        using (var dbCommand = dbConnection.CreateCommand())
                        {
                            dbCommand.CommandTimeout = CommandTimeout;
                            var prefix = "SlowTests.Data.npgsql." + dataSet;
                            using var dataStreamReader = new StreamReader(OpenSqlResource(assembly, prefix + ".insert"));
                            dbCommand.CommandText = dataStreamReader.ReadToEnd();
                            dbCommand.ExecuteNonQuery();
                        }
                    }
                    dbConnection.Close();
                }
            }

            var dbName = databaseName;
            return new DisposableAction(() =>
            {
                using (var con = new NpgsqlConnection(rawConnectionString))
                {
                    con.Open();
                    using (var dbCommand = con.CreateCommand())
                    {
                        dbCommand.CommandTimeout = CommandTimeout;

                        // remove DB active sessions
                        dbCommand.CommandText = @$" SELECT pg_terminate_backend(pg_stat_activity.pid)
                        FROM pg_stat_activity
    WHERE pg_stat_activity.datname = '{dbName}'
      AND pid <> pg_backend_pid();";

                        dbCommand.ExecuteNonQuery();

                        // Drop any logical replication slots for this database.
                        // PostgreSQL refuses to drop a database that has active slots. Terminate
                        // any wal_sender attached to a slot FIRST, then retry the drop. If the
                        // sink's replication loop reconnects mid-retry, re-terminate each iteration.
                        // All pre-DROP steps are best-effort — we must reach DROP DATABASE below
                        // even if slot cleanup fails, otherwise we'd leak both the slot AND the DB.
                        try
                        {
                            TerminateWalSender(dbCommand, dbName);
                        }
                        catch
                        {
                            /* best effort */
                        }

                        for (int attempt = 0; attempt < 10; attempt++)
                        {
                            try
                            {
                                dbCommand.Parameters.Clear();
                                dbCommand.CommandText = @"
                                    SELECT pg_drop_replication_slot(slot_name)
                                    FROM pg_replication_slots
                                    WHERE database = @dbName";
                                dbCommand.Parameters.AddWithValue("dbName", dbName);
                                dbCommand.ExecuteNonQuery();
                                break;
                            }
                            catch (PostgresException ex) when (ex.SqlState == "55006")
                            {
                                // 55006 = object_in_use (slot still active — sink may have reconnected).
                                // Re-terminate the wal_sender and wait. The outer sibling catch does NOT
                                // catch exceptions thrown from inside this catch block, so we must swallow
                                // locally to avoid escaping the retry loop.
                                try
                                {
                                    TerminateWalSender(dbCommand, dbName);

                                }
                                catch
                                {
                                    /* best effort */
                                }
                                Thread.Sleep(1000);
                            }
                            catch (PostgresException)
                            {
                                // Ignore other exceptions, such as "slot does not exist".
                                // We want to make sure the database is dropped, even if we fail to drop the slots.
                                break;
                            }
                        }

                        // Warn (don't throw) if anything still remains so CI logs surface leaks.
                        // Wrapped so a transient error here can't skip DROP DATABASE below.
                        try
                        {
                            dbCommand.Parameters.Clear();
                            dbCommand.CommandText = "SELECT count(*) FROM pg_replication_slots WHERE database = @dbName";
                            dbCommand.Parameters.AddWithValue("dbName", dbName);
                            var remainingSlots = (long)dbCommand.ExecuteScalar();
                            if (remainingSlots > 0)
                                Console.Error.WriteLine($"[CDC-TEST-CLEANUP] WARN: {remainingSlots} replication slot(s) still on {dbName} after teardown");
                        }
                        catch
                        {
                            // diagnostic only — don't block DROP DATABASE
                        }

                        dbCommand.Parameters.Clear();
                        const string dropDatabaseQuery = "DROP DATABASE IF EXISTS \"{0}\"";
                        dbCommand.CommandText = string.Format(dropDatabaseQuery, dbName);
                        dbCommand.ExecuteNonQuery();
                    }
                    con.Close();
                }
            });
        }

        private static Stream OpenSqlResource(System.Reflection.Assembly assembly, string prefix)
        {
            var zipStream = assembly.GetManifestResourceStream(prefix + ".zip");
            if (zipStream != null)
            {
                // ZipArchive in Read mode does not dispose its underlying stream
                // until the archive itself is disposed; entry.Open() returns a
                // sub-stream whose lifetime is bounded by the archive. Returning
                // it bare meant the caller's `using` on the returned stream only
                // disposed the entry — the archive + manifest stream leaked
                // until process exit. OwningSqlResourceStream cascades disposal
                // back through the chain.
                var archive = new ZipArchive(zipStream, ZipArchiveMode.Read);
                var entry = archive.Entries.FirstOrDefault(e => e.Name.EndsWith(".sql", StringComparison.OrdinalIgnoreCase));
                if (entry == null)
                {
                    archive.Dispose();
                    zipStream.Dispose();
                    throw new InvalidOperationException(
                        $"SQL resource zip '{prefix}.zip' has no .sql entry; cannot open SQL fixture.");
                }
                return new OwningSqlResourceStream(entry.Open(), archive, zipStream);
            }

            return assembly.GetManifestResourceStream(prefix + ".sql")
                ?? throw new InvalidOperationException($"No SQL resource found for prefix '{prefix}'");
        }

        private sealed class OwningSqlResourceStream : Stream
        {
            private readonly Stream _entryStream;
            private readonly ZipArchive _archive;
            private readonly Stream _zipStream;

            public OwningSqlResourceStream(Stream entryStream, ZipArchive archive, Stream zipStream)
            {
                _entryStream = entryStream;
                _archive = archive;
                _zipStream = zipStream;
            }

            public override bool CanRead => _entryStream.CanRead;
            public override bool CanSeek => _entryStream.CanSeek;
            public override bool CanWrite => _entryStream.CanWrite;
            public override long Length => _entryStream.Length;
            public override long Position
            {
                get => _entryStream.Position;
                set => _entryStream.Position = value;
            }

            public override void Flush() => _entryStream.Flush();
            public override int Read(byte[] buffer, int offset, int count) => _entryStream.Read(buffer, offset, count);
            public override long Seek(long offset, SeekOrigin origin) => _entryStream.Seek(offset, origin);
            public override void SetLength(long value) => _entryStream.SetLength(value);
            public override void Write(byte[] buffer, int offset, int count) => _entryStream.Write(buffer, offset, count);

            protected override void Dispose(bool disposing)
            {
                if (disposing)
                {
                    _entryStream.Dispose();
                    _archive.Dispose();
                    _zipStream.Dispose();
                }
                base.Dispose(disposing);
            }
        }

        private static void TerminateWalSender(NpgsqlCommand dbCommand, string dbName)
        {
            dbCommand.Parameters.Clear();
            dbCommand.CommandText = @"
                            SELECT pg_terminate_backend(active_pid)
                            FROM pg_replication_slots
                            WHERE database = @dbName AND active_pid IS NOT NULL";
            dbCommand.Parameters.AddWithValue("dbName", dbName);
            dbCommand.ExecuteNonQuery();
        }

        private DisposableAction WithOracleDatabase(out string connectionString, out string databaseName, string dataSet, bool includeData = true)
        {
            databaseName = "C##" + Guid.NewGuid();
            var pass = "pass";
            var adminConnectionString = OracleConnectionString.Instance.VerifiedConnectionString.Value;

            using (var connection = new OracleConnection(adminConnectionString))
            {
                connection.Open();
                using (var dbCommand = connection.CreateCommand())
                {
                    dbCommand.CommandTimeout = CommandTimeout;
                    List<string> cmdList = new List<string>();
                    cmdList.Add($"CREATE USER \"{databaseName}\" IDENTIFIED BY {pass}");
                    cmdList.Add($"GRANT CONNECT, RESOURCE, DBA TO \"{databaseName}\"");
                    cmdList.Add($"GRANT CREATE SESSION, create table, create sequence, create trigger TO \"{databaseName}\"");
                    cmdList.Add($"GRANT UNLIMITED TABLESPACE TO \"{databaseName}\"");


                    foreach (var cmd in cmdList)
                    {
                        dbCommand.CommandText = cmd;
                        dbCommand.ExecuteNonQuery();
                    }
                }
                connection.Close();
            }
            connectionString = OracleConnectionString.Instance.GetUserConnectionString(databaseName, pass);

            if (string.IsNullOrEmpty(dataSet) == false)
            {
                using (var dbConnection = new OracleConnection(connectionString))
                {
                    // ConnectionString with DB
                    dbConnection.Open();
                    var assembly = GetType().Assembly;
                    using (var dbCommand = dbConnection.CreateCommand())
                    {
                        dbCommand.CommandTimeout = CommandTimeout;
                        using (var reader = new StreamReader(assembly.GetManifestResourceStream("SlowTests.Data.oraclesql." + dataSet + ".create.sql")))
                        {
                            while (reader.Peek() >= 0)
                            {
                                dbCommand.CommandText = reader.ReadLine();
                                dbCommand.ExecuteNonQuery();
                            }
                        }
                    }

                    if (includeData)
                    {
                        using (var dbCommand = dbConnection.CreateCommand())
                        {
                            dbCommand.CommandTimeout = CommandTimeout;
                            using (var reader = new StreamReader(assembly.GetManifestResourceStream("SlowTests.Data.oraclesql." + dataSet + ".insert.sql")))
                            {
                                while (reader.Peek() >= 0)
                                {
                                    dbCommand.CommandText = reader.ReadLine();
                                    dbCommand.ExecuteNonQuery();
                                }
                            }
                        }
                    }

                    dbConnection.Close();
                }
            }

            var dbName = databaseName;
            return new DisposableAction(() =>
            {
                using (var con = new OracleConnection(adminConnectionString))
                {
                    con.Open();
                    using (var dbCommand = con.CreateCommand())
                    {
                        dbCommand.CommandTimeout = CommandTimeout;

                        // remove DB active sessions
                        dbCommand.CommandText = dbCommand.CommandText = $@"select sid, serial# from v$session where username = '{dbName}'";
                        using (var r = dbCommand.ExecuteReader())
                        {
                            while (r.Read())
                            {
                                dbCommand.CommandText = $@"alter system kill session '{r.GetValue(0)},{r.GetValue(1)}'";
                                dbCommand.ExecuteNonQuery();
                            }
                        }

                        var dropDatabaseQuery = $"DROP USER \"{dbName}\" CASCADE";
                        dbCommand.CommandText = dropDatabaseQuery;
                        dbCommand.ExecuteNonQuery();
                    }
                    con.Close();
                }
            });
        }

        /// <summary>
        /// The Oracle CDC login: a common (C##) user, created once per test process with the LogMiner permissions and
        /// shared by every Oracle CDC test. Each test grants it SELECT on its own tables, as a customer's DBA would.
        /// </summary>
        internal const string OracleCdcLoginName = "C##RAVEN_CDC";
        private const string OracleCdcLoginPassword = "RavenCdc_1";

        private static readonly object OracleCdcLoginLock = new();
        private static string _oracleCdcLoginReadyForPdb;

        /// <summary>
        /// Creates a schema for one test inside the Oracle server's pluggable database (PDB), where customers keep their tables,
        /// and returns two connection strings that name that PDB: the schema owner's (to create tables and write rows, like the
        /// customer's application) and the CDC login's (<see cref="OracleCdcLoginName"/>). WithOracleDatabase creates its
        /// tables at the server level (CDB$ROOT) instead, which would leave the CDC paths customers hit (moving between
        /// containers, filtering the log by PDB) untested. The admin connection string must point at the server level.
        /// The schema is dropped when the returned action is disposed.
        /// </summary>
        internal virtual DisposableAction WithOracleCdcDatabase(out string ownerConnectionString, out string cdcConnectionString, out string schemaName)
        {
            var adminConnectionString = OracleConnectionString.Instance.VerifiedConnectionString.Value;
            // 24 bytes: LogMiner cannot read a table whose user, table or column name is over 30 bytes
            var owner = $"CDC_{Guid.NewGuid():N}"[..24].ToUpperInvariant();
            var ownerPassword = "pass";
            string pdb;

            using (var connection = new OracleConnection(adminConnectionString))
            {
                connection.Open();
                using (var dbCommand = connection.CreateCommand())
                {
                    dbCommand.CommandTimeout = CommandTimeout;

                    dbCommand.CommandText = "SELECT name FROM v$pdbs WHERE open_mode = 'READ WRITE' AND name <> 'PDB$SEED' ORDER BY con_id";
                    pdb = dbCommand.ExecuteScalar() as string;
                    if (string.IsNullOrEmpty(pdb))
                        throw new InvalidOperationException("Oracle CDC tests need an open pluggable database (PDB), but the server has none in READ WRITE mode.");

                    EnsureOracleCdcLogin(dbCommand, pdb);

                    dbCommand.CommandText = $"ALTER SESSION SET CONTAINER = \"{pdb}\"";
                    dbCommand.ExecuteNonQuery();

                    foreach (var cmd in new[]
                             {
                                 $"CREATE USER {owner} IDENTIFIED BY \"{ownerPassword}\"",
                                 $"GRANT CREATE SESSION, CREATE TABLE, UNLIMITED TABLESPACE TO {owner}"
                             })
                    {
                        dbCommand.CommandText = cmd;
                        dbCommand.ExecuteNonQuery();
                    }
                }
            }

            ownerConnectionString = GetOraclePdbConnectionString(OracleConnectionString.Instance.GetUserConnectionString(owner, ownerPassword), pdb);
            cdcConnectionString = GetOraclePdbConnectionString(OracleConnectionString.Instance.GetUserConnectionString(OracleCdcLoginName, OracleCdcLoginPassword), pdb);
            schemaName = owner;

            return new DisposableAction(() =>
            {
                using (var con = new OracleConnection(adminConnectionString))
                {
                    con.Open();
                    using (var dbCommand = con.CreateCommand())
                    {
                        dbCommand.CommandTimeout = CommandTimeout;

                        dbCommand.CommandText = $"ALTER SESSION SET CONTAINER = \"{pdb}\"";
                        dbCommand.ExecuteNonQuery();

                        // remove the schema owner's active sessions, or DROP USER fails with ORA-01940
                        var sessions = new List<string>();
                        dbCommand.CommandText = $"SELECT sid, serial# FROM v$session WHERE username = '{owner}'";
                        using (var r = dbCommand.ExecuteReader())
                        {
                            while (r.Read())
                                sessions.Add($"{r.GetValue(0)},{r.GetValue(1)}");
                        }

                        foreach (var session in sessions)
                        {
                            dbCommand.CommandText = $"ALTER SYSTEM KILL SESSION '{session}' IMMEDIATE";
                            dbCommand.ExecuteNonQuery();
                        }

                        dbCommand.CommandText = $"DROP USER {owner} CASCADE";
                        dbCommand.ExecuteNonQuery();
                    }
                }
            });
        }

        /// <summary>
        /// Writes the tables' definitions into the Oracle log now (DBMS_LOGMNR_D.BUILD), as the CDC reader does when the newest
        /// ones are a day old. After a table changes, the reader re-reads the log from the newest definitions written before
        /// the point it reads from, so a test that changes a table while a row from before the change is still to be read calls
        /// this after creating its table and before starting the task: the re-read then covers seconds of log, not up to a day
        /// of the whole server's log, and the test does not depend on the time of day. Runs as the tests'
        /// admin login, at the server level.
        /// </summary>
        internal static void StoreOracleLogDefinitions()
        {
            using (var connection = new OracleConnection(OracleConnectionString.Instance.VerifiedConnectionString.Value))
            {
                connection.Open();
                using (var dbCommand = connection.CreateCommand())
                {
                    dbCommand.CommandTimeout = CommandTimeout;
                    dbCommand.CommandText = "BEGIN DBMS_LOGMNR_D.BUILD(OPTIONS => DBMS_LOGMNR_D.STORE_IN_REDO_LOGS); END;";
                    dbCommand.ExecuteNonQuery();
                }
            }
        }

        /// <summary>
        /// Whether the Oracle log lists an archived log that begins a set of table definitions (written by DBMS_LOGMNR_D.BUILD)
        /// and is younger than a day, which is how the CDC reader tells that it need not write a new set. Runs as the tests'
        /// admin login, at the server level.
        /// </summary>
        internal static bool OracleLogHoldsRecentDefinitions()
        {
            using (var connection = new OracleConnection(OracleConnectionString.Instance.VerifiedConnectionString.Value))
            {
                connection.Open();
                using (var dbCommand = connection.CreateCommand())
                {
                    dbCommand.CommandTimeout = CommandTimeout;
                    dbCommand.CommandText = "SELECT COUNT(*) FROM v$archived_log WHERE dictionary_begin = 'YES' AND deleted = 'NO' AND status = 'A' " +
                                            "AND standby_dest = 'NO' AND first_time > SYSDATE - 1";
                    return Convert.ToInt64(dbCommand.ExecuteScalar(), CultureInfo.InvariantCulture) > 0;
                }
            }
        }

        private static void EnsureOracleCdcLogin(OracleCommand dbCommand, string pdb)
        {
            lock (OracleCdcLoginLock)
            {
                if (_oracleCdcLoginReadyForPdb == pdb)
                    return;

                try
                {
                    dbCommand.CommandText = $"CREATE USER {OracleCdcLoginName} IDENTIFIED BY \"{OracleCdcLoginPassword}\" CONTAINER = ALL";
                    dbCommand.ExecuteNonQuery();
                }
                catch (OracleException e) when (e.Number == 1920) // ORA-01920: the login is left from an earlier run, or another test process created it
                {
                    dbCommand.CommandText = $"ALTER USER {OracleCdcLoginName} IDENTIFIED BY \"{OracleCdcLoginPassword}\" CONTAINER = ALL";
                    dbCommand.ExecuteNonQuery();
                }

                // The permissions the reader needs: log in and move between containers, run
                // LogMiner and write the table definitions into the log, read the log files, open transactions and PDBs.
                var grants = new[]
                {
                    "CREATE SESSION, SET CONTAINER, LOGMINING",
                    "EXECUTE ON SYS.DBMS_LOGMNR",
                    "EXECUTE ON SYS.DBMS_LOGMNR_D",
                    "SELECT ON SYS.V_$DATABASE",
                    "SELECT ON SYS.V_$LOG",
                    "SELECT ON SYS.V_$LOGFILE",
                    "SELECT ON SYS.V_$ARCHIVED_LOG",
                    "SELECT ON SYS.V_$LOGMNR_CONTENTS",
                    "SELECT ON SYS.V_$LOGMNR_LOGS",
                    "SELECT ON SYS.V_$TRANSACTION",
                    "SELECT ON SYS.V_$PDBS"
                };

                foreach (var grant in grants)
                {
                    dbCommand.CommandText = $"GRANT {grant} TO {OracleCdcLoginName} CONTAINER = ALL";
                    dbCommand.ExecuteNonQuery();
                }

                // A common user sees only the root's rows in V$ views such as V$TRANSACTION, unless the PDB is added here
                dbCommand.CommandText = $"ALTER USER {OracleCdcLoginName} SET CONTAINER_DATA = (CDB$ROOT, \"{pdb}\") CONTAINER = CURRENT";
                dbCommand.ExecuteNonQuery();

                _oracleCdcLoginReadyForPdb = pdb;
            }
        }

        /// <summary>
        /// Points an Oracle connection string at a pluggable database by its default service, the PDB's name:
        /// "host:port/ORCLCDB" becomes "host:port/ORCLPDB1", and "(SID=ORCLCDB)" in a descriptor becomes "(SERVICE_NAME=ORCLPDB1)".
        /// </summary>
        private static string GetOraclePdbConnectionString(string connectionString, string pdb)
        {
            var match = Regex.Match(connectionString, @"(?i)Data\s*Source\s*=\s*(?<ds>[^;]+)");
            if (match.Success == false)
                throw new InvalidOperationException("Can't find 'Data Source' in the Oracle connection string.");

            var dataSource = match.Groups["ds"];
            var value = dataSource.Value.Trim();
            var newValue = value.StartsWith('(')
                ? Regex.Replace(value, @"\((?:SID|SERVICE_NAME)\s*=\s*[^)]*\)", $"(SERVICE_NAME={pdb})", RegexOptions.IgnoreCase)
                : Regex.Replace(value, @"^((?://)?[^/]+)(?:/.*)?$", "$1/" + pdb);

            return connectionString.Substring(0, dataSource.Index) + newValue + connectionString.Substring(dataSource.Index + dataSource.Length);
        }
    }
}
