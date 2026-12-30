using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Oracle.ManagedDataAccess.Client;
using Oracle.ManagedDataAccess.Types;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Server.Documents.CdcSink.Schema;
using Raven.Server.Documents.TasksErrors;
using Raven.Server.ServerWide.Context;
using Raven.Server.SqlMigration.Oracle;

namespace Raven.Server.Documents.CdcSink;

/// <summary>
/// CDC Sink process for Oracle. A common (C##) user connects to the PDB the connection string names and runs the initial
/// load there, then polls the redo log with LogMiner from CDB$ROOT for committed changes.
/// </summary>
public class OracleCdcSinkProcess : CdcSinkProcess
{
    private readonly string _connectionString;
    private readonly string _defaultSchema;

    // MINE_VALUE returns text in the session's NLS formats, and the default NLS_DATE_FORMAT drops the time ("14-DEC-26"),
    // so we fix every format, with 9 fraction digits. TIME_ZONE = UTC matches the initial load's TIMESTAMP WITH LOCAL
    // TIME ZONE values. Settings made before ALTER SESSION SET CONTAINER = CDB$ROOT stay in force after it.
    private const string MiningSessionFormats = """
        ALTER SESSION SET
          NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'
          NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9'
          NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM'
          NLS_NUMERIC_CHARACTERS = '.,'
          TIME_ZONE = 'UTC'
        """;

    // The lowest SCN an uncommitted change can have, which is START_SCN of the oldest open transaction, or the current SCN
    // when none is open. Run in the PDB, where V$TRANSACTION lists that PDB's transactions.
    private const string StartingPointQuery =
        "SELECT LEAST(D.CURRENT_SCN, NVL((SELECT MIN(T.START_SCN) FROM V$TRANSACTION T), D.CURRENT_SCN)) FROM V$DATABASE D";

    // Redo logs holding changes from :readFrom on. Archived logs come first, only from the current incarnation and with a
    // row for each copy (a server can archive to more than one place), then the online logs not archived yet, the current
    // one included. Run in CDB$ROOT.
    private const string SelectLogFilesQuery = """
        SELECT NAME, FIRST_CHANGE#, THREAD#, SEQUENCE#, IS_ONLINE FROM (
            SELECT A.NAME, A.FIRST_CHANGE#, A.THREAD#, A.SEQUENCE#, 0 IS_ONLINE
            FROM V$ARCHIVED_LOG A
            WHERE A.NEXT_CHANGE# > :readFrom AND A.NAME IS NOT NULL AND A.DELETED = 'NO' AND A.STATUS = 'A' AND A.STANDBY_DEST = 'NO'
              AND A.RESETLOGS_CHANGE# = (SELECT RESETLOGS_CHANGE# FROM V$DATABASE)
            UNION ALL
            SELECT MIN(F.MEMBER), L.FIRST_CHANGE#, L.THREAD#, L.SEQUENCE#, 1
            FROM V$LOG L JOIN V$LOGFILE F ON F.GROUP# = L.GROUP#
            WHERE L.NEXT_CHANGE# > :readFrom AND L.ARCHIVED = 'NO' AND L.STATUS <> 'UNUSED'
              AND NVL(F.STATUS, 'OK') NOT IN ('INVALID', 'STALE', 'DELETED')
            GROUP BY L.FIRST_CHANGE#, L.THREAD#, L.SEQUENCE#)
        ORDER BY THREAD#, SEQUENCE#, IS_ONLINE, NAME
        """;

    private const string AddFirstLogFileSql = "BEGIN DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :name, OPTIONS => DBMS_LOGMNR.NEW); END;";
    private const string AddLogFileSql = "BEGIN DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :name, OPTIONS => DBMS_LOGMNR.ADDFILE); END;";

    // COMMITTED_DATA_ONLY returns only committed transactions, each contiguous and in commit order, without rolled-back
    // changes, rollback to savepoint included. We rely on all three, because we group rows by transaction without an
    // ORDER BY and never look at the ROLLBACK column.
    private const string StartLogMinerSql =
        "BEGIN DBMS_LOGMNR.START_LOGMNR(STARTSCN => :readFrom, OPTIONS => DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG + DBMS_LOGMNR.COMMITTED_DATA_ONLY); END;";

    // The same, with the LogMiner dictionary from the redo logs and DDL tracking, so a change made before a DDL decodes
    // with the table's shape at that time. Loading that dictionary is slow, so it is used only after a dictionary mismatch.
    private const string StartLogMinerWithLogDefinitionsSql =
        "BEGIN DBMS_LOGMNR.START_LOGMNR(STARTSCN => :readFrom, OPTIONS => DBMS_LOGMNR.DICT_FROM_REDO_LOGS + DBMS_LOGMNR.DDL_DICT_TRACKING + DBMS_LOGMNR.COMMITTED_DATA_ONLY); END;";

    // Writes the LogMiner dictionary to the redo logs. It runs in CDB$ROOT and needs EXECUTE ON DBMS_LOGMNR_D. Oracle
    // switches logs, so the dictionary lands in archived logs of its own.
    private const string BuildDictionarySql = "BEGIN DBMS_LOGMNR_D.BUILD(OPTIONS => DBMS_LOGMNR_D.STORE_IN_REDO_LOGS); END;";

    // Archived logs where a dictionary build begins, in the current incarnation and still available. DBMS_LOGMNR_D.BUILD
    // marks the first log it writes with DICTIONARY_BEGIN = 'YES'.
    private const string DictionaryFilesFilter = """
        DICTIONARY_BEGIN = 'YES' AND DELETED = 'NO' AND STATUS = 'A' AND STANDBY_DEST = 'NO'
          AND RESETLOGS_CHANGE# = (SELECT RESETLOGS_CHANGE# FROM V$DATABASE)
        """;

    // Age in seconds of the newest dictionary build, by the database clock. Null when there is none.
    private const string SelectDictionaryAgeQuery = $"""
        SELECT ROUND((SYSDATE - MAX(FIRST_TIME)) * 86400)
        FROM V$ARCHIVED_LOG
        WHERE {DictionaryFilesFilter}
        """;

    // Start SCN of the newest dictionary build at or before :readFrom, or null when none is left.
    private const string SelectDictionaryStartQuery = $"""
        SELECT MAX(FIRST_CHANGE#)
        FROM V$ARCHIVED_LOG
        WHERE FIRST_CHANGE# <= :readFrom AND {DictionaryFilesFilter}
        """;

    private const string SelectCurrentScnQuery = "SELECT CURRENT_SCN FROM V$DATABASE";

    private const string EndLogMinerSql = "BEGIN DBMS_LOGMNR.END_LOGMNR; END;";

    // LogMiner silently reads across a missing log. Only V$LOGMNR_LOGS shows it (STATUS 4, MISSING_LOGFILE), so we
    // check it after every start.
    private const string SelectMissingLogFilesQuery = "SELECT LOW_SCN, NEXT_SCN FROM V$LOGMNR_LOGS WHERE STATUS = 4 ORDER BY LOW_SCN";

    // The columns SELECT * returns. A virtual column is never written to the redo log.
    private const string SelectCatalogColumnsQuery = """
        SELECT COLUMN_NAME, DATA_TYPE, VIRTUAL_COLUMN, DATA_PRECISION, DATA_SCALE, DATA_LENGTH
        FROM ALL_TAB_COLS
        WHERE OWNER = :schema AND TABLE_NAME = :tableName AND COLUMN_ID IS NOT NULL
        """;

    // Each mined row starts with 9 columns read by name (MinedRowOrdinals), then the values, read by position from here.
    private const int FirstMinedValueOrdinal = 9;

    // V$LOGMNR_CONTENTS.OPERATION_CODE. We match by code, not by OPERATION, because a direct-path insert
    // (INSERT /*+ APPEND */) is 'DIRECT INSERT' with code 1. 5 is DDL, 255 a change LogMiner could not decode.
    private const int InsertOperation = 1;
    private const int DeleteOperation = 2;
    private const int UpdateOperation = 3;
    private const int DdlOperation = 5;

    // SEL_LOB_LOCATOR names the LOB's row and column, LOB_WRITE writes a piece at an offset, and LOB_TRIM sets the new
    // length. Their rows have STATUS 2, "LOB sql_redo not re-executable".
    private const int SelLobLocatorOperation = 9;
    private const int LobWriteOperation = 10;
    private const int LobTrimOperation = 11;
    private const int UnsupportedOperation = 255;

    // Oracle allows at most 1000 columns in a query.
    private const int MaxQueryColumns = 1000;

    // ORA-01284 "file cannot be opened" and ORA-00308 "cannot open archived log" mean the log is listed but gone from disk.
    private const int OraFileCannotBeOpened = 1284;
    private const int OraCannotOpenArchivedLog = 308;

    // ORA-01307 "no LogMiner session is currently active"
    private const int OraNoLogMinerSession = 1307;

    // ORA-01371 "Complete LogMiner dictionary not found" means some of the dictionary's archived logs are gone.
    private const int OraDictionaryNotFound = 1371;

    // ORA-00942 "table or view does not exist" is also what a login gets for a table it may not read.
    private const int OraTableOrViewDoesNotExist = 942;

    // ORA-04036 "PGA memory used by the instance exceeds PGA_AGGREGATE_LIMIT"
    private const int OraPgaLimitExceeded = 4036;

    // ORA-00902 "invalid datatype" is what MINE_VALUE answers for a column that the definitions it reads with hold as a LOB.
    private const int OraInvalidDatatype = 902;

    // ORA-06502 "numeric or value error" is what MINE_VALUE answers for a value over its 4,000 bytes.
    private const int OraValueError = 6502;

    // ORA-65024 "Pluggable database is not open" is what DBMS_LOGMNR_D.BUILD answers while any other PDB is closed or read only.
    private const int OraPluggableDatabaseNotOpen = 65024;

    // Returned by StartLogMinerAsync when the dictionary in the redo logs can't be used.
    private const long NoDefinitionsInLog = -1;

    // After a dictionary mismatch we mine the range again from the newest dictionary build before it, through every redo
    // log since, so the build's age bounds the cost of that re-read.
    private static readonly TimeSpan DictionaryMaxAge = TimeSpan.FromDays(1);
    private static readonly TimeSpan DictionaryCheckInterval = TimeSpan.FromHours(1);

    // A committed transaction can leave V$TRANSACTION before LGWR writes its commit to the redo log (async commit, up
    // to 3 s), so a starting point is used only once it is this old.
    internal static readonly TimeSpan StartingPointLag = TimeSpan.FromSeconds(10);

    // Oracle enforces a unique constraint with a unique index, so this covers both. Function-based indexes are left out
    // because they list a hidden column, and without it the index would look like a unique key on fewer columns.
    private const string SelectNotNullUniqueKeysQuery = """
        SELECT IC.TABLE_OWNER, IC.TABLE_NAME, IC.INDEX_NAME, IC.COLUMN_NAME, C.NULLABLE
        FROM ALL_INDEXES I
        JOIN ALL_IND_COLUMNS IC ON IC.INDEX_OWNER = I.OWNER AND IC.INDEX_NAME = I.INDEX_NAME
        JOIN ALL_TAB_COLUMNS C ON C.OWNER = IC.TABLE_OWNER AND C.TABLE_NAME = IC.TABLE_NAME AND C.COLUMN_NAME = IC.COLUMN_NAME
        WHERE I.UNIQUENESS = 'UNIQUE' AND I.INDEX_TYPE = 'NORMAL' AND I.TABLE_OWNER = :schema
        ORDER BY IC.TABLE_OWNER, IC.TABLE_NAME, IC.INDEX_NAME, IC.COLUMN_POSITION
        """;

    private readonly HashSet<string> _sourceKeysFetchedSchemas = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<string, List<string>> _sourcePrimaryKeysCache = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<string, Dictionary<string, UniqueKeyAccumulator>> _sourceUniqueKeysCache = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<string, Dictionary<string, string>> _columnTypesCache = new(StringComparer.OrdinalIgnoreCase);
    // which SELECT * columns the initial load converts, and which of them it pages by, by table (FindInitialLoadColumns)
    private readonly Dictionary<string, (bool[] Read, bool[] Key)> _initialLoadColumnsCache = new(StringComparer.OrdinalIgnoreCase);
    // read when the live reader resolves its tables, to refuse NCHAR, NVARCHAR2 and NCLOB columns on a database that is not Unicode
    private string _databaseCharacterSet;

    public OracleCdcSinkProcess(CdcSinkConfiguration configuration, DocumentDatabase database)
        : base(configuration, database, CdcSinkDefaultSchema.Resolve(configuration.Connection.FactoryName, configuration.Connection.ConnectionString))
    {
        _connectionString = configuration.Connection.ConnectionString;
        _defaultSchema = CdcSinkDefaultSchema.Resolve(configuration.Connection.FactoryName, configuration.Connection.ConnectionString);
    }

    protected override async Task RunInternalAsync(CancellationToken ct)
    {
        // In case of error, re-learn the keys and column types (a table may have changed).
        _sourceKeysFetchedSchemas.Clear();
        _sourcePrimaryKeysCache.Clear();
        _sourceUniqueKeysCache.Clear();
        _columnTypesCache.Clear();
        _initialLoadColumnsCache.Clear();
        DocumentProcessor.ResetSourceColumnNames();

        await EnsureRedoLogConfiguration(ct);
        await HandleInitialLoad(ct);
        _initialLoadTcs.TrySetResult();
        await ProcessCdcStream(ct);
    }

    /// <summary>
    /// We check on every start, as the MySQL reader checks its binlog settings, that the database is in ARCHIVELOG mode
    /// with supplemental logging of all columns, and is not RAC. Without supplemental logging LogMiner gives an update only
    /// its changed columns, and the others, the key included, would be stored as empty.
    /// </summary>
    private async Task EnsureRedoLogConfiguration(CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT LOG_MODE, SUPPLEMENTAL_LOG_DATA_MIN, SUPPLEMENTAL_LOG_DATA_ALL, (SELECT COUNT(DISTINCT THREAD#) FROM V$LOG) FROM V$DATABASE";
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct) == false)
            throw new InvalidOperationException("Could not read the Oracle database settings (V$DATABASE returned no row).");

        // the same conditions and messages as the source check
        var problems = CdcSinkSourceVerifier.FindOracleLogSettingProblems(reader.GetString(0), reader.GetString(1), reader.GetString(2),
            Convert.ToInt32(reader.GetValue(3), CultureInfo.InvariantCulture));
        if (problems.Count > 0)
            throw new InvalidOperationException(string.Join(Environment.NewLine, problems));
    }

    /// <summary>
    /// Polls the redo log with LogMiner and passes on each committed transaction from the checkpoint SCN on that was not
    /// applied yet.
    ///
    /// <para>No unapplied transaction starts before the checkpoint SCN. After each poll it moves to the newest starting
    /// point taken at least <see cref="StartingPointLag"/> before the poll's read began (<see cref="NextStartingPoint"/>),
    /// so a long open transaction holds it back and later transactions are mined again. We skip those by XID and commit
    /// SCN, kept in memory. After a restart they are applied again, as upserts.</para>
    /// </summary>
    protected override async IAsyncEnumerable<CdcEvent> GetCdcEvents([EnumeratorCancellation] CancellationToken ct)
    {
        long readFrom;
        using (Database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
        using (context.OpenReadTransaction())
        {
            var state = LoadState(context);
            if (long.TryParse(state.LastLsn, NumberStyles.None, CultureInfo.InvariantCulture, out readFrom) == false)
                throw new InvalidOperationException($"The saved starting point '{state.LastLsn}' is not an Oracle SCN.");
        }

        // One connection stays in the PDB for the starting points and the catalog, and LogMiner runs on the other, in
        // CDB$ROOT.
        await using var databaseConnection = await OpenConnectionAsync(ct);
        var containerName = await ReadContainerNameAsync(databaseConnection, ct);
        // DDL after this SCN is not in the columns resolved next. ReadMinedChangesAsync follows it.
        var definitionsReadAt = await ReadCurrentScnAsync(databaseConnection, ct);
        var tables = await ResolveLiveTablesAsync(databaseConnection, ct);
        var tablesByName = new Dictionary<(string Schema, string Table), LiveTable>();
        foreach (var table in tables)
            tablesByName[(table.TableInfo.Schema, table.TableInfo.TableName)] = table;
        var query = BuildMiningQuery(tables, containerName);

        await using var miningConnection = await OpenMiningConnectionAsync(ct);

        var pollInterval = Database.Configuration.CdcSink.OraclePollInterval.AsTimeSpan;
        var startingPoints = new Queue<(DateTime TakenAt, long Scn)>();
        var applied = new HashSet<(string Xid, long CommitScn)>();
        var nextDictionaryCheck = DateTime.MinValue;
        var shouldWait = false;

        while (true)
        {
            ct.ThrowIfCancellationRequested();

            if (shouldWait)
                await Task.Delay(pollInterval, ct);
            shouldWait = true;

            // we take the time after the read, so a starting point never counts as older than it is
            var startingPoint = await ReadStartingPointAsync(databaseConnection, ct);
            startingPoints.Enqueue((Database.Time.GetUtcNow(), startingPoint));
            LastActivityTime = Database.Time.GetUtcNow();

            if (Database.Time.GetUtcNow() >= nextDictionaryCheck)
            {
                await EnsureRecentDictionaryAsync(miningConnection, ct);
                nextDictionaryCheck = Database.Time.GetUtcNow() + DictionaryCheckInterval;
            }

            var readStartedAt = Database.Time.GetUtcNow();
            readFrom = await StartLogMinerAsync(miningConnection, readFrom, withLogDefinitions: false, ct);
            var pass = new MiningPass
            {
                Query = query,
                TablesByName = tablesByName,
                Applied = applied,
                Checkpoint = readFrom.ToString(CultureInfo.InvariantCulture),
                DatabaseConnection = databaseConnection,
                DefinitionsReadAt = definitionsReadAt
            };
            try
            {
                await foreach (var evt in ReadMinedChangesAsync(miningConnection, pass, ct))
                    yield return evt;
            }
            finally
            {
                await EndLogMinerAsync(miningConnection);
            }

            if (pass.StoppedAtMismatch)
            {
                // A change made before a DDL does not fit the online catalog ("Dictionary Mismatch"), so we mine the range
                // again with the dictionary from the redo logs, or with the online catalog when none is left or Oracle
                // cannot read with it. This read skips and reports what still does not fit, so it reaches the end. Its
                // start is the one NextStartingPoint uses.
                readStartedAt = Database.Time.GetUtcNow();
                var from = await StartLogMinerAsync(miningConnection, readFrom, withLogDefinitions: true, ct);
                if (from == NoDefinitionsInLog)
                {
                    pass.WhyNotDecoded = "the table changed after this change, and no definitions written into the log before it are left";
                    from = await StartLogMinerAsync(miningConnection, readFrom, withLogDefinitions: false, ct);
                }

                readFrom = from;
                pass.Checkpoint = readFrom.ToString(CultureInfo.InvariantCulture);
                pass.SkipChangesThatDoNotFit = true;
                pass.StoppedAtMismatch = false;

                // A column that was a LOB before the table changed, and that we now read with MINE_VALUE, makes Oracle fail
                // this read with ORA-00902 on every retry, because the log's definitions still hold it as a LOB. We then
                // read the range with the online catalog, which gives the changes from before the DDL as mismatches, and
                // those are reported and skipped.
                var definitionsFailed = false;
                var rows = ReadMinedChangesAsync(miningConnection, pass, ct).GetAsyncEnumerator(ct);
                try
                {
                    while (true)
                    {
                        try
                        {
                            if (await rows.MoveNextAsync() == false)
                                break;
                        }
                        catch (OracleException e) when (e.Number == OraInvalidDatatype && pass.WhyNotDecoded == null)
                        {
                            definitionsFailed = true;
                            break;
                        }

                        yield return rows.Current;
                    }
                }
                finally
                {
                    await rows.DisposeAsync();
                    await EndLogMinerAsync(miningConnection);
                }

                if (definitionsFailed)
                {
                    pass.WhyNotDecoded = "the table changed after this change, and Oracle cannot read one of its columns as it was before (ORA-00902)";
                    readFrom = await StartLogMinerAsync(miningConnection, readFrom, withLogDefinitions: false, ct);
                    pass.Checkpoint = readFrom.ToString(CultureInfo.InvariantCulture);
                    try
                    {
                        await foreach (var evt in ReadMinedChangesAsync(miningConnection, pass, ct))
                            yield return evt;
                    }
                    finally
                    {
                        await EndLogMinerAsync(miningConnection);
                    }
                }
            }

            ReportUndecodableCounts(pass);

            var next = NextStartingPoint(startingPoints, readStartedAt, readFrom);
            if (next > readFrom)
            {
                readFrom = next;
                // a transaction committed before the new checkpoint is not mined again
                applied.RemoveWhere(t => t.CommitScn < next);
                yield return new CdcEvent(CdcEventType.TransactionCommit, null, readFrom.ToString(CultureInfo.InvariantCulture));
            }

            if (_forTestingPurposes != null)
                _forTestingPurposes.LastCompletedPollStartedAt = readStartedAt;
        }
    }

    internal sealed class TestingStuff
    {
        internal TestingStuff()
        {
        }

        // When the read of the last finished poll began, so a test can wait for a poll after StartingPointLag.
        internal DateTime LastCompletedPollStartedAt;
    }

    private TestingStuff _forTestingPurposes;

    internal TestingStuff ForTestingPurposesOnly() => _forTestingPurposes ??= new TestingStuff();

    /// <summary>
    /// The newest starting point taken at least <see cref="StartingPointLag"/> before the read began. The ones it passes
    /// are dequeued. We measure from the read's start, not its end, because a commit made just before a starting point was
    /// taken may not have reached the redo log when a long read began.
    /// </summary>
    internal static long NextStartingPoint(Queue<(DateTime TakenAt, long Scn)> startingPoints, DateTime readStartedAt, long readFrom)
    {
        var next = readFrom;
        while (startingPoints.Count > 0 && readStartedAt - startingPoints.Peek().TakenAt >= StartingPointLag)
            next = Math.Max(next, startingPoints.Dequeue().Scn);

        return next;
    }

    /// <summary>What one LogMiner read needs, and what it found.</summary>
    private sealed class MiningPass
    {
        public MiningQuery Query;

        public Dictionary<(string Schema, string Table), LiveTable> TablesByName;

        /// <summary>XID and commit SCN of the transactions already applied, shared by every read.</summary>
        public HashSet<(string Xid, long CommitScn)> Applied;

        /// <summary>
        /// The read's start SCN. Every commit event carries it instead of the transaction's own commit SCN, because a
        /// transaction still open at another's commit has changes before that commit SCN, and a restart must mine them
        /// again. It moves only when <see cref="NextStartingPoint"/> gives a newer starting point.
        /// </summary>
        public string Checkpoint;

        /// <summary>The PDB connection, for the catalog after a DDL and for fetching rows.</summary>
        public DbConnection DatabaseConnection;

        /// <summary>SCN at which we read the columns. Any DDL up to here is already in them.</summary>
        public long DefinitionsReadAt;

        /// <summary>
        /// Set on the re-read after a mismatch, so a change that still does not fit is reported and skipped instead of
        /// stopping the read (<see cref="StoppedAtMismatch"/>), and so is one with a value that does not fit its column's
        /// type now.
        /// </summary>
        public bool SkipChangesThatDoNotFit;

        /// <summary>Added to the error of a change skipped on the re-read, when it says more than LogMiner's INFO.</summary>
        public string WhyNotDecoded;

        /// <summary>Set when a change did not fit the online catalog. The read stopped before its transaction.</summary>
        public bool StoppedAtMismatch;

        /// <summary>How many changes of each table this poll skipped because LogMiner could not decode them.</summary>
        public readonly Dictionary<LiveTable, int> Undecodable = new();

        /// <summary>Tables this poll stored an error for in <see cref="ReportChangeOfDeletedRow"/>.</summary>
        public readonly HashSet<LiveTable> DeletedRowsReported = new();
    }

    /// <summary>Where the first columns of a mined row are (<see cref="BuildMiningQuery"/>), looked up by name once per read.</summary>
    private readonly struct MinedRowOrdinals
    {
        public readonly int Xid;
        public readonly int CommitScn;
        public readonly int Operation;
        public readonly int Schema;
        public readonly int Table;
        public readonly int Info;
        public readonly int Status;
        public readonly int Csf;
        public readonly int SqlRedo;

        public MinedRowOrdinals(DbDataReader reader)
        {
            Xid = reader.GetOrdinal("XID");
            CommitScn = reader.GetOrdinal("COMMIT_SCN");
            Operation = reader.GetOrdinal("OPERATION_CODE");
            Schema = reader.GetOrdinal("SEG_OWNER");
            Table = reader.GetOrdinal("TABLE_NAME");
            Info = reader.GetOrdinal("INFO");
            Status = reader.GetOrdinal("STATUS");
            Csf = reader.GetOrdinal("CSF");
            SqlRedo = reader.GetOrdinal("SQL_REDO");
        }
    }

    /// <summary>
    /// Stops the task on the two errors every retry would meet again from the same SCN, and says what to do. LogMiner holds
    /// each transaction in memory until its commit (COMMITTED_DATA_ONLY), so one very large transaction can take the instance
    /// past PGA_AGGREGATE_LIMIT. And an NVARCHAR2 value of 4,000 bytes in the national character set can take up to 6,000 in
    /// UTF-8, which MINE_VALUE cannot return: 1,334 Chinese or Japanese characters are enough.
    /// </summary>
    private static async Task<T> StopOnReadLimitAsync<T>(Func<Task<T>> read, MiningPass pass)
    {
        try
        {
            return await read();
        }
        catch (OracleException e) when (e.Number == OraPgaLimitExceeded)
        {
            throw new CdcSinkFaultedException(
                $"Oracle stopped reading the change log from SCN {pass.Checkpoint}: its PGA memory reached PGA_AGGREGATE_LIMIT (ORA-04036). " +
                "LogMiner holds each transaction in memory until its commit, so a very large transaction can need more than the limit, " +
                "and every retry would read it again. A DBA can raise PGA_AGGREGATE_LIMIT, then disable and enable the task to read again.", e);
        }
        catch (OracleException e) when (e.Number == OraValueError && FindNationalTextColumns(pass) is { Count: > 0 } columns)
        {
            throw new CdcSinkFaultedException(
                "A value of an NVARCHAR2 column takes more than 4,000 bytes in the database character set, which Oracle's log reader (LogMiner) " +
                $"cannot return (ORA-06502), so the CDC Sink cannot read the changes from SCN {pass.Checkpoint} on. The NVARCHAR2 columns it reads are " +
                $"{string.Join(", ", columns)}. Remove the column with such long values from the CDC Sink mapping, and the patch script of its table " +
                "if there is one, because a script reads every column. If the column is part of its table's key, remove the table.", e);
        }
    }

    private static List<string> FindNationalTextColumns(MiningPass pass)
    {
        var columns = new List<string>();
        foreach (var table in pass.TablesByName.Values)
        {
            for (var k = 0; k < table.UsedColumns.Length; k++)
            {
                if (table.UsedTypes[k] == "NVARCHAR2")
                    columns.Add($"{table.TableInfo.FullName}.{table.ColumnNames[table.UsedColumns[k]]}");
            }
        }

        return columns;
    }

    /// <summary>
    /// Reads the started LogMiner session. Each unapplied transaction is buffered until its last row, so one that hits a
    /// dictionary mismatch is never passed on in part (<see cref="MiningPass.StoppedAtMismatch"/>), and LOB values the redo
    /// leaves incomplete can be fetched from the table first.
    /// </summary>
    private async IAsyncEnumerable<CdcEvent> ReadMinedChangesAsync(OracleConnection conn, MiningPass pass, [EnumeratorCancellation] CancellationToken ct)
    {
        await using var cmd = (OracleCommand)conn.CreateCommand();
        cmd.BindByName = true;
        cmd.CommandText = pass.Query.Sql;
        foreach (var (name, value) in pass.Query.Parameters)
            AddParameter(cmd, name, value);

        await using var reader = await StopOnReadLimitAsync(() => cmd.ExecuteReaderAsync(ct), pass);
        var ordinals = new MinedRowOrdinals(reader);

        // COMMITTED_DATA_ONLY returns each transaction's rows together, in commit order, so the query has no ORDER BY. A
        // new XID or commit SCN starts the next transaction.
        var changes = new List<RowChange>();
        // for a table with LOB columns, each row's newest change in this transaction, which the LOB rows after it write to
        var lobChanges = new Dictionary<(LiveTable Table, string Key), RowChange>();
        LobTarget lobTarget = null;
        var continued = new StringBuilder();
        string currentXid = null;
        long currentCommitScn = 0;
        var applying = false;

        while (true)
        {
            bool hasRow;
            try
            {
                hasRow = await StopOnReadLimitAsync(() => reader.ReadAsync(ct), pass);
            }
            catch
            {
                // The transaction being read was not passed on, so another read of this range must not take it as applied.
                if (applying)
                {
                    ReleaseChanges(changes);
                    pass.Applied.Remove((currentXid, currentCommitScn));
                }

                throw;
            }

            if (hasRow == false)
                break;

            // a long read, such as a catch-up, is not a stopped loop, also while it skips rows already applied
            LastActivityTime = Database.Time.GetUtcNow();

            var xid = reader.GetString(ordinals.Xid);
            var commitScn = reader.GetInt64(ordinals.CommitScn);
            if (xid != currentXid || commitScn != currentCommitScn)
            {
                if (applying)
                {
                    foreach (var evt in await FinishTransactionAsync(changes, pass, ct))
                        yield return evt;
                    yield return new CdcEvent(CdcEventType.TransactionCommit, null, pass.Checkpoint);
                }

                changes.Clear();
                lobChanges.Clear();
                lobTarget = null;
                continued.Clear();
                currentXid = xid;
                currentCommitScn = commitScn;
                applying = pass.Applied.Add((xid, commitScn)); // false: applied by an earlier read
            }

            if (applying == false)
                continue;

            // SQL_REDO over 4,000 characters is split across rows with CSF = 1 on all but the last. The values repeat, so
            // only the last row is read, with the text joined.
            var redo = reader.IsDBNull(ordinals.SqlRedo) ? null : reader.GetString(ordinals.SqlRedo);
            if (reader.GetInt32(ordinals.Csf) != 0)
            {
                continued.Append(redo);
                continue;
            }

            if (continued.Length > 0)
            {
                redo = continued.Append(redo).ToString();
                continued.Clear();
            }

            var table = pass.TablesByName[(reader.GetString(ordinals.Schema), reader.GetString(ordinals.Table))];
            var operation = reader.GetInt32(ordinals.Operation);
            var info = reader.IsDBNull(ordinals.Info) ? null : reader.GetString(ordinals.Info);

            if (operation == DdlOperation)
            {
                // DDL already reflected in the columns resolved at start needs nothing.
                if (commitScn > pass.DefinitionsReadAt)
                    await FollowTableChangeAsync(pass.DatabaseConnection, table, commitScn, ct);
                continue;
            }

            if (operation == UnsupportedOperation)
            {
                ReportUndecodableChange(pass, table, xid, commitScn, info);
                continue;
            }

            if (operation is SelLobLocatorOperation or LobWriteOperation or LobTrimOperation)
            {
                // ignored for a table whose LOB columns are not mapped
                if (table.HasLobs == false)
                    continue;

                if (operation == SelLobLocatorOperation)
                {
                    // Every LOB row has STATUS 2, so a change made before a DDL shows only in the text, which is then "Dictionary
                    // Version Mismatch". We read it again with the log's definitions, like the other rows below.
                    var locator = redo == null ? null : OracleRedoText.Locator(redo);
                    if (locator == null && pass.SkipChangesThatDoNotFit == false)
                    {
                        StopAtMismatch(pass, changes, xid, commitScn);
                        yield break;
                    }

                    lobTarget = FindLobTarget(table, locator, changes, lobChanges, pass, xid, commitScn);
                }
                else if (lobTarget != null)
                    ApplyLobPiece(lobTarget, operation, redo);
                continue;
            }

            if (reader.GetInt32(ordinals.Status) != 0)
            {
                // With the online catalog, a change made before a DDL comes back as STATUS 2, "Dictionary Mismatch", with
                // no values.
                if (pass.SkipChangesThatDoNotFit == false)
                {
                    StopAtMismatch(pass, changes, xid, commitScn);
                    yield break;
                }

                ReportUndecodableChange(pass, table, xid, commitScn, pass.WhyNotDecoded == null ? info : $"{info ?? "Not decoded"}: {pass.WhyNotDecoded}");
                continue;
            }

            object[] values = null;
            object[] oldValues = null;
            try
            {
                values = ReadMinedValues(reader, table, pass.Query.NewValuesOrdinal, xid, commitScn);
                // the pre-update image matters only to an embedded mapping (reparenting)
                if (operation == UpdateOperation && table.HasEmbedded)
                    oldValues = ReadMinedValues(reader, table, pass.Query.OldValuesOrdinal, xid, commitScn);
            }
            catch (MinedValueException e) when (pass.SkipChangesThatDoNotFit)
            {
                // The re-read gives a change made before the table changed with the values it had then, and one of them
                // may not fit the type its column has now. We report the reason itself, because another cause gets here too.
                if (values != null)
                    table.Processors[0].ReturnValues(values);
                ReportUndecodableChange(pass, table, xid, commitScn, e.WhySkipped);
                lobTarget = null;
                continue;
            }

            var change = NewRowChange(table, operation, values, oldValues, redo);
            changes.Add(change);
            if (change.Lobs != null)
                lobChanges[(table, change.KeyString)] = change;
            lobTarget = null;
        }

        if (applying)
        {
            foreach (var evt in await FinishTransactionAsync(changes, pass, ct))
                yield return evt;
            yield return new CdcEvent(CdcEventType.TransactionCommit, null, pass.Checkpoint);
        }
    }

    /// <summary>
    /// Drops the transaction being read, not marked as applied, so <see cref="GetCdcEvents"/> mines the range again with the
    /// definitions from the log.
    /// </summary>
    private static void StopAtMismatch(MiningPass pass, List<RowChange> changes, string xid, long commitScn)
    {
        ReleaseChanges(changes);
        pass.Applied.Remove((xid, commitScn));
        pass.StoppedAtMismatch = true;
    }

    /// <summary>One row's change in a transaction, held until the transaction ends.</summary>
    private sealed class RowChange
    {
        public LiveTable Table;

        public int Operation;

        public object[] Values;

        public object[] OldValues;

        /// <summary>
        /// For a table with LOB columns, each LOB column's value as the redo gives it, in
        /// <see cref="LiveTable.LobPositions"/> order.
        /// </summary>
        public OracleLobValue[] Lobs;

        /// <summary>True for a change to LOB values alone. The redo then gives none of the row's other values.</summary>
        public bool OnlyLobs;

        /// <summary>
        /// The row's key as <see cref="KeyOf"/> writes it, only for a table with LOB columns. It matches LOB rows to their
        /// change and fetches the row from the table.
        /// </summary>
        public string KeyString;
    }

    /// <summary>The row and LOB column the LOB rows that follow a SEL_LOB_LOCATOR write to.</summary>
    private sealed record LobTarget(RowChange Change, int Position);

    /// <summary>
    /// One decoded row as a change. For a table with LOB columns it also gets the row's key and the LOB values its SQL_REDO
    /// sets. A delete gets neither. The redo has no LOB values for a deleted row, so they stay null.
    /// </summary>
    private RowChange NewRowChange(LiveTable table, int operation, object[] values, object[] oldValues, string redo)
    {
        var change = new RowChange { Table = table, Operation = operation, Values = values, OldValues = oldValues };
        if (table.HasLobs == false || operation == DeleteOperation)
            return change;

        change.Lobs = NewLobValues(table);
        change.KeyString = KeyOf(table, values);

        // An insert sets EMPTY_CLOB() in SQL_REDO, usually followed by an update with the value, NULL or EMPTY_CLOB(). A LOB
        // column the text leaves out stays unknown.
        if (redo != null)
        {
            var assignments = operation == InsertOperation ? OracleRedoText.InsertValues(redo) : OracleRedoText.UpdateSets(redo);
            foreach (var (column, literal) in assignments)
            {
                var p = FindLobPosition(table, column);
                if (p >= 0)
                    change.Lobs[p].Set(literal);
            }
        }

        return change;
    }

    private static OracleLobValue[] NewLobValues(LiveTable table)
    {
        var lobs = new OracleLobValue[table.LobPositions.Length];
        for (var p = 0; p < lobs.Length; p++)
            lobs[p] = new OracleLobValue(table.UsedKinds[table.LobPositions[p]] == MinedValueKind.Blob);
        return lobs;
    }

    private static int FindLobPosition(LiveTable table, string column)
    {
        for (var p = 0; p < table.LobPositions.Length; p++)
        {
            if (string.Equals(table.ColumnNames[table.UsedColumns[table.LobPositions[p]]], column, StringComparison.Ordinal))
                return p;
        }

        return -1;
    }

    /// <summary>
    /// A SEL_LOB_LOCATOR row's SQL_REDO names the LOB column, and its WHERE names the row with the non-LOB columns as
    /// literals. Returns where the LOB_WRITE and LOB_TRIM rows after it write, which is the row's newest change in this
    /// transaction (<paramref name="lobChanges"/>). When there is none, as when a large LOB is replaced or appended to, we
    /// add a LOB-only change and fetch its other values from the table. Null for an unmapped column, or, on the re-read after
    /// a table change, for text we still cannot read (<paramref name="locator"/> is null) or a key that does not fit its
    /// column's type now.
    /// </summary>
    private LobTarget FindLobTarget(LiveTable table, (string Column, Dictionary<string, string> Where)? locator, List<RowChange> changes,
        Dictionary<(LiveTable Table, string Key), RowChange> lobChanges, MiningPass pass, string xid, long commitScn)
    {
        if (locator is not { } found)
            return Unreadable(pass.WhyNotDecoded ?? "the LOB row's SQL text could not be read");

        var (column, where) = found;

        var p = FindLobPosition(table, column);
        if (p < 0)
            return null; // a LOB column the task does not map

        // parsed like MINE_VALUE's text (same NLS formats), so the key matches the insert's or update's
        var key = table.Processors[0].RentValues();
        for (var j = 0; j < table.KeyPositions.Length; j++)
        {
            var k = table.KeyPositions[j];
            var name = table.ColumnNames[table.UsedColumns[k]];
            if (where.TryGetValue(name, out var text) == false)
            {
                table.Processors[0].ReturnValues(key);
                return Unreadable($"its row's key column '{name}' is not in the LOB row's SQL text");
            }

            try
            {
                key[table.UsedColumns[k]] = text == null ? null : ParseMinedValue(text, table.UsedKinds[k], table, name, xid, commitScn, isKey: true);
            }
            catch (MinedValueException e) when (pass.SkipChangesThatDoNotFit)
            {
                table.Processors[0].ReturnValues(key);
                return Unreadable(e.WhySkipped);
            }
        }

        var keyString = KeyOf(table, key);
        if (lobChanges.TryGetValue((table, keyString), out var change))
        {
            table.Processors[0].ReturnValues(key);
            return new LobTarget(change, p);
        }

        var own = new RowChange { Table = table, Operation = UpdateOperation, Values = key, Lobs = NewLobValues(table), OnlyLobs = true, KeyString = keyString };
        changes.Add(own);
        lobChanges[(table, keyString)] = own;
        return new LobTarget(own, p);

        LobTarget Unreadable(string reason)
        {
            ReportUndecodableChange(pass, table, xid, commitScn, $"a LOB change was skipped: {reason}");
            return null;
        }
    }

    /// <summary>Applies a LOB_WRITE or LOB_TRIM row to the value its SEL_LOB_LOCATOR row named.</summary>
    private static void ApplyLobPiece(LobTarget target, int operation, string redo)
    {
        var lob = target.Change.Lobs[target.Position];
        if (operation == LobWriteOperation && redo != null && OracleRedoText.LobWrite(redo) is { } write)
            lob.Write(write.Offset, write.Length, write.Piece);
        else if (operation == LobTrimOperation && redo != null && OracleRedoText.LobTrim(redo) is { } newLength)
            lob.Trim(newLength);
        else
            lob.Spoil(); // not followed: the value is read from the table
    }

    /// <summary>
    /// At a transaction's end, fetches the rows whose LOB values the redo leaves out (an update of another column, an
    /// append, a LOB changed alone), then turns every change into events, in order. A fetched row can be newer than this
    /// transaction. That is safe, because the newer change, or the delete of a row gone since, follows in the redo log.
    /// </summary>
    private async Task<List<CdcEvent>> FinishTransactionAsync(List<RowChange> changes, MiningPass pass, CancellationToken ct)
    {
        Dictionary<LiveTable, List<RowChange>> toRead = null;
        foreach (var change in changes)
        {
            if (change.Lobs == null || (change.OnlyLobs == false && AllKnown(change.Lobs)))
                continue;

            toRead ??= new Dictionary<LiveTable, List<RowChange>>();
            if (toRead.TryGetValue(change.Table, out var list) == false)
                toRead[change.Table] = list = new List<RowChange>();
            list.Add(change);
        }

        var rows = new Dictionary<(LiveTable Table, string Key), object[]>();
        if (toRead != null)
        {
            foreach (var (table, list) in toRead)
                await ReadRowsAsync(pass.DatabaseConnection, table, list, rows, ct);
        }

        var events = new List<CdcEvent>();
        foreach (var change in changes)
        {
            var table = change.Table;
            var values = change.Values;
            if (change.Lobs != null)
            {
                object[] row = null;
                var needsRow = change.OnlyLobs || AllKnown(change.Lobs) == false;
                if (needsRow && rows.TryGetValue((table, change.KeyString), out row) == false)
                {
                    // gone from the table, which means a later change in the redo log deletes it
                    ReportChangeOfDeletedRow(change, pass);
                    if (change.OldValues != null)
                        AddDeletesFromOldParents(change, events);
                    else
                        ReleaseChange(change);
                    continue;
                }

                for (var p = 0; p < change.Lobs.Length; p++)
                {
                    var column = table.UsedColumns[table.LobPositions[p]];
                    values[column] = change.Lobs[p].TryGetValue(out var value) ? value : row[column];
                }

                if (change.OnlyLobs)
                {
                    for (var k = 0; k < table.UsedColumns.Length; k++)
                    {
                        if (table.UsedKinds[k] is not (MinedValueKind.Clob or MinedValueKind.Blob))
                            values[table.UsedColumns[k]] = row[table.UsedColumns[k]];
                    }

                    if (table.HasEmbedded)
                    {
                        // a change to LOBs alone moves no row to another parent
                        change.OldValues = table.Processors[0].RentValues();
                        Array.Copy(values, change.OldValues, values.Length);
                    }
                }
            }

            switch (change.Operation)
            {
                case InsertOperation:
                    AddUpsertEvents(table.Processors, values, StreamingJsonContext, events);
                    break;
                case DeleteOperation:
                    AddDeleteEvents(table.Processors, values, StreamingJsonContext, events);
                    break;
                default:
                    AddUpdateEvents(table.Processors, values, change.OldValues, events);
                    break;
            }
        }

        return events;

        static bool AllKnown(OracleLobValue[] lobs)
        {
            foreach (var lob in lobs)
            {
                if (lob.IsKnown == false)
                    return false;
            }
            return true;
        }
    }

    /// <summary>
    /// The delete that follows in the redo log makes a skipped change of its row unimportant, except when the mapping ignores
    /// deletes. The documents then stay without this change, so we store an error, one per table and poll, because a job that
    /// updates rows and then deletes them can leave very many.
    /// </summary>
    private void ReportChangeOfDeletedRow(RowChange change, MiningPass pass)
    {
        var table = change.Table;
        var key = change.KeyString.TrimEnd(KeySeparator).Replace(KeySeparator, ',');
        if (IgnoresDeletes(table) == false || pass.DeletedRowsReported.Add(table) == false)
        {
            if (Logger.IsInfoEnabled)
                Logger.Info($"[{Name}] Skipped a LOB change of table {table.TableInfo.FullName}: no row with the key '{key}' is in the table.");
            return;
        }

        var msg = $"[{Name}] A change to the row with the key '{key}' of table {table.TableInfo.FullName} was skipped. The redo log leaves out a CLOB or " +
                  "BLOB value of the change, and the row was deleted before the CDC Sink could read it from the table. The mapping ignores deletes, so " +
                  "the documents stay without this change. Other such changes to this table in the same read are not listed.";

        if (Logger.IsErrorEnabled)
            Logger.Error(msg);

        RecordProcessError(TaskErrorStep.Extraction, msg);

        static bool IgnoresDeletes(LiveTable table)
        {
            foreach (var processor in table.Processors)
            {
                var onDelete = processor.IsRoot ? processor.RootConfig.OnDelete : processor.EmbeddedConfig.OnDelete;
                if (onDelete?.IgnoreDeletes == true)
                    return true;
            }

            return false;
        }
    }

    /// <summary>
    /// For an update whose row is gone from the table. The delete that follows in the redo log names the row's last parent, so
    /// if this update moved the row there, only this update can take it out of the parent it left.
    /// </summary>
    private void AddDeletesFromOldParents(RowChange change, List<CdcEvent> events)
    {
        var update = new List<CdcEvent>();
        AddUpdateEvents(change.Table.Processors, change.Values, change.OldValues, update);
        foreach (var evt in update)
        {
            if (evt.Type == CdcEventType.Delete)
                events.Add(evt);
            else
                evt.Op.Processor.ReturnValues(evt.Op.RawValues);
        }
    }

    /// <summary>
    /// Fetches rows by key, 100 keys per query, well under the 1,000 an IN list allows. Values are converted as in the
    /// initial load, by <see cref="ReadValue"/>.
    /// </summary>
    private async Task ReadRowsAsync(DbConnection conn, LiveTable table, List<RowChange> changes, Dictionary<(LiveTable Table, string Key), object[]> rows, CancellationToken ct)
    {
        var keys = new List<RowChange>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var change in changes)
        {
            if (seen.Add(change.KeyString))
                keys.Add(change);
        }

        var columns = new string[table.UsedColumns.Length];
        for (var k = 0; k < columns.Length; k++)
            columns[k] = CommandBuilder.QuoteIdentifier(table.ColumnNames[table.UsedColumns[k]]);
        var keyColumns = new string[table.KeyPositions.Length];
        for (var j = 0; j < keyColumns.Length; j++)
            keyColumns[j] = columns[table.KeyPositions[j]];
        var select = $"SELECT {string.Join(", ", columns)} FROM {CommandBuilder.QuoteIdentifier(table.TableInfo.Schema)}.{CommandBuilder.QuoteIdentifier(table.TableInfo.TableName)} WHERE ";

        for (var start = 0; start < keys.Count; start += 100)
        {
            await using var cmd = (OracleCommand)conn.CreateCommand();
            cmd.BindByName = true;
            var sb = new StringBuilder(select);
            sb.Append(keyColumns.Length == 1 ? keyColumns[0] : $"({string.Join(", ", keyColumns)})").Append(" IN (");
            for (var i = start; i < Math.Min(start + 100, keys.Count); i++)
            {
                sb.Append(i == start ? "" : ", ").Append(keyColumns.Length == 1 ? "" : "(");
                for (var j = 0; j < keyColumns.Length; j++)
                {
                    sb.Append(j == 0 ? "" : ", ").Append($":k{i}_{j}");
                    var k = table.KeyPositions[j];
                    AddParameter(cmd, $"k{i}_{j}", ToKeyParameter(keys[i].Values[table.UsedColumns[k]], table.UsedTypes[k]));
                }
                sb.Append(keyColumns.Length == 1 ? "" : ")");
            }
            cmd.CommandText = sb.Append(')').ToString();

            await using var reader = (OracleDataReader)await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var row = new object[table.ColumnNames.Length];
                for (var k = 0; k < table.UsedColumns.Length; k++)
                    row[table.UsedColumns[k]] = reader.IsDBNull(k) ? null : ReadValue(reader, k);
                rows[(table, KeyOf(table, row))] = row;
            }
        }
    }

    // Ends each key column's value in KeyOf's string, so two keys cannot run together ("1", "23" against "12", "3").
    private const char KeySeparator = '\u001F';

    /// <summary>
    /// A row's key as one string. Parsed MINE_VALUE text and a fetched row give the same .NET values, so the same row gives
    /// the same string. NULL is written as the character 0, which no value's text holds.
    /// </summary>
    private static string KeyOf(LiveTable table, object[] values)
    {
        var sb = new StringBuilder();
        foreach (var k in table.KeyPositions)
        {
            sb.Append(values[table.UsedColumns[k]] switch
            {
                null => "\0",
                byte[] bytes => Convert.ToHexString(bytes),
                DateTime dateTime => dateTime.ToString("O", CultureInfo.InvariantCulture),
                IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
                var other => other.ToString()
            }).Append(KeySeparator);
        }

        return sb.ToString();
    }

    private static void ReleaseChanges(List<RowChange> changes)
    {
        foreach (var change in changes)
            ReleaseChange(change);
        changes.Clear();
    }

    private static void ReleaseChange(RowChange change)
    {
        change.Table.Processors[0].ReturnValues(change.Values);
        if (change.OldValues != null)
            change.Table.Processors[0].ReturnValues(change.OldValues);
    }

    /// <summary>
    /// Handles DDL on a mapped table. A dropped mapped column, or a column name over 30 bytes (unreadable by LogMiner),
    /// restarts the process to resolve the columns again. A type change is followed in place, as in the PostgreSQL reader,
    /// with a warning when the stored value changes shape, as when a whole number becomes a decimal or a number becomes
    /// text. We compare the catalog as it is now with the types we saw last, so DDLs in quick succession count as one.
    /// </summary>
    private async Task FollowTableChangeAsync(DbConnection conn, LiveTable table, long scn, CancellationToken ct)
    {
        var now = await ReadCatalogColumnsAsync(conn, table.TableInfo.Schema, table.TableInfo.TableName, ct);

        // no column at all means the catalog no longer shows the table to this login under its name
        if (now.Count == 0)
            throw RestartAfterTableChange(table, scn, "the table is no longer there under this name (dropped or renamed, or the login can no longer read it)");

        foreach (var name in now.Keys)
        {
            if (OracleCdcSinkSchemaDiscovery.IsTooLongForLogMiner(name))
                throw RestartAfterTableChange(table, scn, $"column '{name}' has a name longer than {OracleCdcSinkSchemaDiscovery.LogMinerMaxNameBytes} bytes");
        }

        List<int> changed = null;
        for (var k = 0; k < table.UsedColumns.Length; k++)
        {
            var name = table.ColumnNames[table.UsedColumns[k]];
            if (now.TryGetValue(name, out var column) == false)
            {
                // a column read only for a patch script, which finds it empty from here on
                if (table.ReadForScriptOnly[k])
                    continue;

                throw RestartAfterTableChange(table, scn, $"mapped column '{name}' is gone");
            }

            if (column.Type != table.UsedTypes[k])
            {
                changed ??= new List<int>();
                changed.Add(k);
            }
        }

        if (changed == null)
            return;

        // the driver's types of the changed columns, asked the way ResolveLiveTablesAsync asks them
        await using var probe = conn.CreateCommand();
        probe.CommandText = $"SELECT * FROM {CommandBuilder.QuoteIdentifier(table.TableInfo.Schema)}.{CommandBuilder.QuoteIdentifier(table.TableInfo.TableName)}";
        await using var columns = (OracleDataReader)await probe.ExecuteReaderAsync(CommandBehavior.SchemaOnly, ct);

        foreach (var k in changed)
        {
            var name = table.ColumnNames[table.UsedColumns[k]];
            var (dataType, dataLength, isVirtual, type) = now[name];
            var oldKind = table.UsedKinds[k];
            var newKind = ChooseMinedValueKind(columns, columns.GetOrdinal(name), dataType, dataLength, isVirtual, _databaseCharacterSet, out _);

            // If MINE_VALUE can't give the new type, or the column became or stopped being a LOB, which has its own place in
            // the query, we restart. The restart resolves the columns again and reports what it finds.
            if (newKind == null || IsLob(newKind.Value) != IsLob(oldKind))
                throw RestartAfterTableChange(table, scn, $"mapped column '{name}' changed from {table.UsedTypes[k]} to {type}");

            var message = $"[{Name}] The type of source column '{name}' of table {table.TableInfo.FullName} was changed from {table.UsedTypes[k]} to {type}.";
            if (Describe(newKind.Value) != Describe(oldKind))
            {
                message += $" Its values were stored as {Describe(oldKind)} and are stored as {Describe(newKind.Value)} from this change on.";
                if (Logger.IsWarnEnabled)
                    Logger.Warn(message);
            }
            else if (Logger.IsInfoEnabled)
            {
                Logger.Info(message + " The stored values keep their shape.");
            }

            table.UsedKinds[k] = newKind.Value;
            table.UsedTypes[k] = type;
        }

        static bool IsLob(MinedValueKind kind) => kind is MinedValueKind.Clob or MinedValueKind.Blob;

        static string Describe(MinedValueKind kind)
        {
            switch (kind)
            {
                case MinedValueKind.Long:
                    return "a whole number";
                case MinedValueKind.Decimal:
                    return "a decimal number";
                case MinedValueKind.Float:
                case MinedValueKind.Double:
                    return "a floating-point number";
                case MinedValueKind.DateTime:
                case MinedValueKind.TimestampWithTimeZone:
                case MinedValueKind.TimestampWithLocalTimeZone:
                    return "a date and time";
                case MinedValueKind.Text:
                    return "text";
                case MinedValueKind.Raw:
                    return "bytes";
                case MinedValueKind.IntervalDayToSecond:
                    return "a time span";
                case MinedValueKind.IntervalYearToMonth:
                    return "a number of months";
                default:
                    return kind.ToString();
            }
        }
    }

    private InvalidOperationException RestartAfterTableChange(LiveTable table, long scn, string change) =>
        new($"Table {table.TableInfo.FullName} changed at SCN {scn}: {change}. The process will restart and re-read the table's columns.");

    /// <summary>The table's columns by name, as the catalog shows them now. Empty if the login sees no such table.</summary>
    private static async Task<Dictionary<string, (string DataType, long DataLength, bool IsVirtual, string Type)>> ReadCatalogColumnsAsync(
        DbConnection conn, string schema, string tableName, CancellationToken ct)
    {
        var columns = new Dictionary<string, (string DataType, long DataLength, bool IsVirtual, string Type)>(StringComparer.Ordinal);
        await using var cmd = (OracleCommand)conn.CreateCommand();
        cmd.BindByName = true;
        cmd.CommandText = SelectCatalogColumnsQuery;
        AddParameter(cmd, "schema", schema);
        AddParameter(cmd, "tableName", tableName);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            columns[reader.GetString(0)] = (reader.GetString(1), reader.GetInt64(5), reader.GetString(2) == "YES", TypeOf(reader));

        return columns;
    }

    /// <summary>
    /// A column's type as the catalog query gives it, like "NUMBER(10,0)", "VARCHAR2" or "TIMESTAMP(6)". The length is
    /// added only where LogMiner cannot read it, so making a column longer counts as a type change only then.
    /// </summary>
    private static string TypeOf(DbDataReader catalogRow)
    {
        var type = catalogRow.GetString(1);
        if (OracleCdcSinkSchemaDiscovery.IsTooLongForMineValue(type, catalogRow.GetInt64(5)))
            return $"{type} of {catalogRow.GetInt64(5)} bytes";
        if (catalogRow.IsDBNull(3))
            return type;
        return catalogRow.IsDBNull(4)
            ? $"{type}({catalogRow.GetValue(3)})"
            : $"{type}({catalogRow.GetValue(3)},{catalogRow.GetValue(4)})";
    }

    /// <summary>
    /// True when the redo logs hold no dictionary build (null age) or the newest is <see cref="DictionaryMaxAge"/> old.
    /// </summary>
    internal static bool NeedsNewDefinitions(double? ageInSeconds) => ageInSeconds == null || ageInSeconds >= DictionaryMaxAge.TotalSeconds;

    /// <summary>
    /// Builds a LogMiner dictionary in the redo logs when there is none or the newest is too old. A build made by anyone
    /// else counts too. Oracle refuses the build while another PDB of the server is read only. We go on without it then,
    /// because only a change made before a DDL needs it, and such a change is reported when it cannot be read.
    /// </summary>
    private async Task EnsureRecentDictionaryAsync(DbConnection rootConnection, CancellationToken ct)
    {
        await using (var cmd = rootConnection.CreateCommand())
        {
            cmd.CommandText = SelectDictionaryAgeQuery;
            var age = await cmd.ExecuteScalarAsync(ct);
            if (NeedsNewDefinitions(age is null or DBNull ? null : Convert.ToDouble(age, CultureInfo.InvariantCulture)) == false)
                return;
        }

        if (Logger.IsInfoEnabled)
            Logger.Info($"[{Name}] Writing the tables' definitions into the redo log (DBMS_LOGMNR_D.BUILD).");

        try
        {
            await using var cmd = rootConnection.CreateCommand();
            cmd.CommandText = BuildDictionarySql;
            await cmd.ExecuteNonQueryAsync(ct);
        }
        catch (OracleException e) when (e.Number == OraPluggableDatabaseNotOpen)
        {
            if (Logger.IsWarnEnabled)
                Logger.Warn($"[{Name}] Could not write the tables' definitions into the redo log, because a pluggable database of the server is not open " +
                            "for writing. A change made before a table is altered may be skipped, with an error that names the table.", e);
        }
    }

    /// <summary>
    /// Where streaming starts after the initial load. Redo is written when a change is made, not at commit, so a
    /// transaction open now can have changes below the current SCN that the initial load cannot see. Starting at the
    /// oldest open transaction's START_SCN keeps them. Changes the load already has are applied again, as upserts.
    /// </summary>
    protected override async Task<string> ReadCurrentCheckpointAsync(CancellationToken ct)
    {
        // We build first, so a change after the starting point that hits a dictionary mismatch has a build before it.
        await using (var rootConnection = await OpenMiningConnectionAsync(ct))
            await EnsureRecentDictionaryAsync(rootConnection, ct);

        return await ReadStartingPointCheckpointAsync(ct);
    }

    /// <summary>The starting point without a dictionary build, for a dry run, which discards it.</summary>
    protected async Task<string> ReadStartingPointCheckpointAsync(CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        var scn = await ReadStartingPointAsync(conn, ct);
        return scn.ToString(CultureInfo.InvariantCulture);
    }

    private static async Task<long> ReadCurrentScnAsync(DbConnection conn, CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = SelectCurrentScnQuery;
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<long> ReadStartingPointAsync(DbConnection conn, CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = StartingPointQuery;
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<string> ReadContainerNameAsync(DbConnection conn, CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT SYS_CONTEXT('USERENV', 'CON_NAME') FROM DUAL";
        return (string)await cmd.ExecuteScalarAsync(ct);
    }

    /// <summary>
    /// We poll Oracle every <c>CdcSink.Oracle.PollIntervalInSec</c>, as we poll SQL Server, and update LastActivityTime on
    /// every poll even with no changes, and on every row a read returns. A stale value means the poll loop has stopped.
    /// </summary>
    public override bool IsHealthy(out string issue)
    {
        issue = null;

        if (FallbackTime != null)
        {
            issue = $"Process is in error recovery (fallback mode). Last error: {Statistics.LastConsumeErrorTime:O}. " +
                    $"Next retry in: {FallbackTime.Value.TotalSeconds:F0}s.";
            return false;
        }

        if (LastActivityTime == null)
            return true; // still initializing

        var silentFor = Database.Time.GetUtcNow() - LastActivityTime.Value;
        var pollInterval = Database.Configuration.CdcSink.OraclePollInterval.AsTimeSpan;
        if (silentFor > SilentPollLimit(pollInterval))
        {
            issue = $"No poll activity for {silentFor.TotalSeconds:F0}s " +
                    $"(expected every {pollInterval.TotalSeconds:F0}s). " +
                    "The CDC polling loop may have stopped.";
            return false;
        }

        return true;
    }

    /// <summary>
    /// 3x the poll interval, as SQL Server allows, but at least a minute: one step of a poll is a single blocking call that
    /// can take several seconds, such as DBMS_LOGMNR_D.BUILD or a read with the log definitions after DDL.
    /// </summary>
    internal static TimeSpan SilentPollLimit(TimeSpan pollInterval)
    {
        var threePolls = TimeSpan.FromTicks(pollInterval.Ticks * 3);
        return threePolls > MinimumSilentPollLimit ? threePolls : MinimumSilentPollLimit;
    }

    private static readonly TimeSpan MinimumSilentPollLimit = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Adds the redo logs from <paramref name="readFrom"/> on and starts LogMiner. Missing logs are handled as SQL Server
    /// handles purged change rows, so we report them and go on reading after them. Returns the SCN the read starts from,
    /// later than <paramref name="readFrom"/> only after missing logs.
    /// <para>With <paramref name="withLogDefinitions"/>, the logs start at the newest dictionary build at or before
    /// <paramref name="readFrom"/>, because DDL tracking needs every log from there on. Returns
    /// <see cref="NoDefinitionsInLog"/> when there is no such build or a log after it is missing.</para>
    /// <para>After <see cref="NoDefinitionsInLog"/> no session is left open. After any other return the caller ends it
    /// with <see cref="EndLogMinerAsync"/>. When this throws, the retry closes the connection, which ends the
    /// session.</para>
    /// </summary>
    private async Task<long> StartLogMinerAsync(OracleConnection conn, long readFrom, bool withLogDefinitions, CancellationToken ct)
    {
        var filesFrom = readFrom;
        if (withLogDefinitions)
        {
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = SelectDictionaryStartQuery;
            AddParameter(cmd, "readFrom", readFrom);
            var dictionaryStart = await cmd.ExecuteScalarAsync(ct);
            if (dictionaryStart is null or DBNull)
                return NoDefinitionsInLog;
            filesFrom = Convert.ToInt64(dictionaryStart, CultureInfo.InvariantCulture);
        }

        while (true)
        {
            var files = await ListLogFilesAsync(conn, filesFrom, ct);

            var added = 0;
            var lowest = long.MaxValue;
            foreach (var (copies, firstScn) in files)
            {
                foreach (var name in copies)
                {
                    try
                    {
                        await using var cmd = conn.CreateCommand();
                        cmd.CommandText = added == 0 ? AddFirstLogFileSql : AddLogFileSql;
                        AddParameter(cmd, "name", name);
                        await cmd.ExecuteNonQueryAsync(ct);
                        added++;
                        lowest = Math.Min(lowest, firstScn);
                        break; // LogMiner takes one copy of each log
                    }
                    catch (OracleException e) when (e.Number is OraFileCannotBeOpened or OraCannotOpenArchivedLog)
                    {
                        // listed in V$ARCHIVED_LOG but deleted from disk without RMAN. A log with no copy left shows below as
                        // missing.
                        if (Logger.IsWarnEnabled)
                            Logger.Warn($"[{Name}] Redo log file '{name}' is listed but cannot be opened.", e);
                    }
                }
            }

            if (added == 0)
                throw new InvalidOperationException($"No redo log file holding changes from SCN {filesFrom} could be opened.");

            if (lowest > filesFrom)
            {
                if (withLogDefinitions)
                {
                    await EndLogMinerAsync(conn);
                    return NoDefinitionsInLog;
                }

                // the logs from readFrom on were deleted before they were read (START_LOGMNR would fail with ORA-01291
                // "missing log file")
                ReportMissingLogs(readFrom, lowest);
                readFrom = lowest;
                filesFrom = lowest;
            }

            try
            {
                await using var cmd = conn.CreateCommand();
                cmd.CommandText = withLogDefinitions ? StartLogMinerWithLogDefinitionsSql : StartLogMinerSql;
                AddParameter(cmd, "readFrom", readFrom);
                await cmd.ExecuteNonQueryAsync(ct);
            }
            catch (OracleException e) when (withLogDefinitions && e.Number == OraDictionaryNotFound)
            {
                await EndLogMinerAsync(conn);
                return NoDefinitionsInLog;
            }
            catch (OracleException e) when (e.Number == CdcSinkSourceVerifier.OraContainerNotOpen)
            {
                // the task retries, so it goes on by itself once that database is open
                throw new InvalidOperationException(CdcSinkSourceVerifier.DescribeClosedContainer(e), e);
            }

            long missingUpTo = 0;
            await using (var cmd = conn.CreateCommand())
            {
                cmd.CommandText = SelectMissingLogFilesQuery;
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                    missingUpTo = Math.Max(missingUpTo, reader.GetInt64(1));
            }

            if (missingUpTo == 0)
                return readFrom;

            await EndLogMinerAsync(conn);
            if (withLogDefinitions)
                return NoDefinitionsInLog;

            // a log is missing in the middle, so we skip what comes before it too and the changes stay in order
            ReportMissingLogs(readFrom, missingUpTo);
            readFrom = missingUpTo;
            filesFrom = missingUpTo;
        }
    }

    /// <summary>
    /// The redo logs holding changes from <paramref name="readFrom"/> on, one per thread and sequence, each with the names of
    /// its copies and its first SCN.
    /// </summary>
    private async Task<List<(List<string> Copies, long FirstScn)>> ListLogFilesAsync(OracleConnection conn, long readFrom, CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            var files = new List<(List<string> Copies, long FirstScn)>();
            var inSequence = true;
            var lastThread = -1L;
            var lastSequence = -1L;

            await using (var cmd = (OracleCommand)conn.CreateCommand())
            {
                // :readFrom appears twice
                cmd.BindByName = true;
                cmd.CommandText = SelectLogFilesQuery;
                AddParameter(cmd, "readFrom", readFrom);
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    var thread = reader.GetInt64(2);
                    var sequence = reader.GetInt64(3);
                    if (thread == lastThread && sequence == lastSequence)
                    {
                        // An online log is listed after its archived copy only when it was archived while the list was read. Oracle
                        // may write over it at any moment, so we leave it out.
                        if (reader.GetInt32(4) == 0)
                            files[^1].Copies.Add(reader.GetString(0));
                        continue;
                    }

                    if (thread == lastThread && sequence != lastSequence + 1)
                        inSequence = false;

                    lastThread = thread;
                    lastSequence = sequence;
                    files.Add(([reader.GetString(0)], reader.GetInt64(1)));
                }
            }

            // V$ARCHIVED_LOG and V$LOG are not read at one instant, so a log archived in between is in neither list. We ask
            // again, up to twice, before a sequence gap counts as a missing log.
            if (inSequence || attempt == 3)
                return files;
        }
    }

    private void ReportMissingLogs(long lostFrom, long lostTo)
    {
        var msg = $"[{Name}] Redo log files with the changes from SCN {lostFrom} to {lostTo} are missing (deleted before the CDC Sink read them). " +
                  "Changes in this range are lost; reading goes on after it. This can happen when archived logs are deleted while the task " +
                  "is stopped or behind. Consider resetting the task state to trigger a full initial reload.";

        if (Logger.IsErrorEnabled)
            Logger.Error(msg);

        RecordProcessError(TaskErrorStep.Extraction, msg);
    }

    /// <summary>
    /// Reports a skipped undecodable change. Only the first per table and poll is stored as a task error, and the rest are
    /// counted for <see cref="ReportUndecodableCounts"/>, because a batch job can leave very many and each stored error is
    /// a write.
    /// </summary>
    private void ReportUndecodableChange(MiningPass pass, LiveTable table, string xid, long commitScn, string info)
    {
        pass.Undecodable.TryGetValue(table, out var count);
        pass.Undecodable[table] = count + 1;
        if (count > 0)
            return;

        var msg = $"[{Name}] LogMiner could not decode a change to table {table.TableInfo.FullName} (transaction {xid}, commit SCN {commitScn}): " +
                  $"{info ?? "no details"}. The change was skipped. Consider resetting the task state to trigger a full initial reload.";

        if (Logger.IsErrorEnabled)
            Logger.Error(msg);

        RecordProcessError(TaskErrorStep.Extraction, msg);
    }

    private void ReportUndecodableCounts(MiningPass pass)
    {
        foreach (var (table, count) in pass.Undecodable)
        {
            if (count < 2)
                continue;

            var msg = $"[{Name}] LogMiner could not decode {count - 1} more changes to table {table.TableInfo.FullName} in the same read. " +
                      "They were skipped as well.";

            if (Logger.IsErrorEnabled)
                Logger.Error(msg);

            RecordProcessError(TaskErrorStep.Extraction, msg);
        }
    }

    private async Task EndLogMinerAsync(DbConnection conn)
    {
        try
        {
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = EndLogMinerSql;
            await cmd.ExecuteNonQueryAsync(CancellationToken.None);
        }
        catch (OracleException e) when (e.Number == OraNoLogMinerSession)
        {
            // never started (a failed start)
        }
        catch (Exception e)
        {
            // runs in a finally, so keep the error that got here. Closing the connection ends LogMiner anyway.
            if (Logger.IsWarnEnabled)
                Logger.Warn($"[{Name}] Failed to end the LogMiner session.", e);
        }
    }

    /// <summary>How MINE_VALUE's text for a column becomes the value the initial load gives for it.</summary>
    private enum MinedValueKind
    {
        Long,
        Decimal,
        Float,
        Double,
        DateTime,
        TimestampWithTimeZone,
        TimestampWithLocalTimeZone,
        Text,
        Raw,
        IntervalDayToSecond,
        IntervalYearToMonth,

        /// <summary>
        /// CLOB and NCLOB, never asked of MINE_VALUE, which fails on them with ORA-00902. See <see cref="OracleLobValue"/>.
        /// </summary>
        Clob,

        /// <summary>BLOB, the same as <see cref="Clob"/>.</summary>
        Blob
    }

    /// <summary>
    /// A mapped source table as the live reader sees it, resolved at start. It uses three index spaces. A column index is
    /// the place in SELECT * and in every values array (<see cref="ColumnNames"/>). A used position is the place in
    /// <see cref="UsedColumns"/>, which is also the order of the mining query's value columns. A LOB position is the place
    /// in <see cref="LobPositions"/>, the order of <see cref="RowChange.Lobs"/>.
    /// </summary>
    private sealed class LiveTable
    {
        public CdcSinkConfiguration.TableInfo TableInfo;

        /// <summary>
        /// The root and embedded processors this table feeds. They share the source columns, so we read a row once for all
        /// of them. Values arrays are rented from index 0.
        /// </summary>
        public IReadOnlyList<CdcSinkTableProcessor> Processors;

        /// <summary>True when at least one processor is embedded. Only then does an update need the row before it.</summary>
        public bool HasEmbedded;

        /// <summary>Every column in SELECT * order, the layout of the values arrays, as in the initial load.</summary>
        public string[] ColumnNames;

        /// <summary>The columns some processor reads (indexes into <see cref="ColumnNames"/>), the only ones mined.</summary>
        public int[] UsedColumns;

        /// <summary>How each used column's text becomes its value, by used position.</summary>
        public MinedValueKind[] UsedKinds;

        /// <summary>Each used column's type at start, as <see cref="TypeOf"/> writes it, to notice a later change.</summary>
        public string[] UsedTypes;

        /// <summary>True for a used column no mapping needs. It is read only so a patch script finds it in $row.</summary>
        public bool[] ReadForScriptOnly;

        /// <summary>The positions in <see cref="UsedColumns"/> of the CLOB, NCLOB and BLOB columns, if any.</summary>
        public int[] LobPositions;

        /// <summary>
        /// For a table with LOB columns, the positions in <see cref="UsedColumns"/> of the initial load's paging key. They
        /// match a LOB change to its row and fetch a row the redo leaves incomplete.
        /// </summary>
        public int[] KeyPositions;

        public bool HasLobs => LobPositions.Length > 0;
    }

    /// <summary>
    /// Resolves each mapped table once at start. We mine the columns a mapping, attachment or join needs, every minable
    /// column when the table has a patch script, and the key when a CLOB, NCLOB or BLOB is mapped. A name LogMiner cannot
    /// read faults the task.
    /// </summary>
    private async Task<List<LiveTable>> ResolveLiveTablesAsync(DbConnection conn, CancellationToken ct)
    {
        _databaseCharacterSet = await OracleCdcSinkSchemaDiscovery.ReadDatabaseCharacterSetAsync(conn, ct);

        var result = new List<LiveTable>();
        foreach (var tableInfo in Configuration.CollectAllTablesFlat(_defaultSchema))
        {
            // the catalog's type names and virtual flags decide what LogMiner can give
            var catalog = await ReadCatalogColumnsAsync(conn, tableInfo.Schema, tableInfo.TableName, ct);

            // The driver's types for SELECT * decide each value's .NET type in the initial load, so choosing from them gives
            // the same values (the driver reads NUMBER(5,-2) as Int32 and FLOAT(10) as Double, which no rule on the
            // catalog's precision and scale would).
            string[] names;
            MinedValueKind?[] kinds;
            string[] problems;
            await using (var cmd = conn.CreateCommand())
            {
                cmd.CommandText = $"SELECT * FROM {CommandBuilder.QuoteIdentifier(tableInfo.Schema)}.{CommandBuilder.QuoteIdentifier(tableInfo.TableName)}";
                await using var reader = (OracleDataReader)await cmd.ExecuteReaderAsync(CommandBehavior.SchemaOnly, ct);
                names = new string[reader.FieldCount];
                kinds = new MinedValueKind?[reader.FieldCount];
                problems = new string[reader.FieldCount];
                for (var i = 0; i < reader.FieldCount; i++)
                {
                    names[i] = reader.GetName(i);
                    var (dataType, dataLength, isVirtual, _) = catalog.GetValueOrDefault(names[i], ("UNKNOWN", 0, false, "UNKNOWN"));
                    kinds[i] = ChooseMinedValueKind(reader, i, dataType, dataLength, isVirtual, _databaseCharacterSet, out problems[i]);
                }
            }

            // a name over 30 bytes, even of a column no processor reads, makes every change to the table undecodable
            string longName = null;
            if (OracleCdcSinkSchemaDiscovery.IsTooLongForLogMiner(tableInfo.Schema))
                longName = OracleCdcSinkSchemaDiscovery.LongNameReason("user (schema)", tableInfo.Schema);
            else if (OracleCdcSinkSchemaDiscovery.IsTooLongForLogMiner(tableInfo.TableName))
                longName = OracleCdcSinkSchemaDiscovery.LongNameReason("table", tableInfo.TableName);
            else
            {
                foreach (var name in names)
                {
                    if (OracleCdcSinkSchemaDiscovery.IsTooLongForLogMiner(name))
                    {
                        longName = OracleCdcSinkSchemaDiscovery.LongNameReason("column", name);
                        break;
                    }
                }
            }

            if (longName != null)
                throw new CdcSinkFaultedException(
                    $"Table {tableInfo.FullName}: {longName} Remove the table from the CDC Sink mapping. {OracleCdcSinkSchemaDiscovery.OtherLogReadersRequest}");

            DocumentProcessor.SetSourceColumnNames(tableInfo.Schema, tableInfo.TableName, names);
            var processors = DocumentProcessor.GetProcessors(tableInfo.Schema, tableInfo.TableName);

            var used = CdcSinkTableProcessor.FindColumnsTheProcessorsRead(processors, names, out var hasPatchScript);

            // A patch script can read any column ($row), as in the initial load and the other readers, whose events carry
            // the whole row, so we mine every column MINE_VALUE can give. We skip an unmapped LOB because rebuilding one
            // costs a row fetch on most changes. The script sees it empty, like a column LogMiner cannot give.
            var readForScriptOnly = new bool[names.Length];
            if (hasPatchScript)
            {
                for (var i = 0; i < names.Length; i++)
                {
                    if (used[i] || kinds[i] == null || kinds[i] is MinedValueKind.Clob or MinedValueKind.Blob)
                        continue;

                    used[i] = true;
                    readForScriptOnly[i] = true;
                }
            }

            // A table with mapped LOB columns mines its key too, because the redo often leaves a LOB value out and we then
            // fetch the row by that key.
            string[] keyColumns = null;
            for (var i = 0; i < names.Length; i++)
            {
                if (used[i] == false || kinds[i] is not (MinedValueKind.Clob or MinedValueKind.Blob))
                    continue;

                var key = await ResolveInitialLoadKeyColumnsAsync(conn, tableInfo.Schema, tableInfo.TableName, ct);
                if (key == null || key.Count == 0)
                    throw new CdcSinkFaultedException(
                        $"Table {tableInfo.FullName} has CLOB, NCLOB or BLOB columns but neither a primary key nor a NOT-NULL unique key, " +
                        "which the CDC Sink needs to read those values. Add such a key, or remove the LOB columns from the mapping.");
                keyColumns = key.ToArray();
                foreach (var keyColumn in keyColumns)
                {
                    var keyIndex = CdcSinkTableProcessor.FindColumnIndex(names, keyColumn);
                    used[keyIndex] = true;
                    readForScriptOnly[keyIndex] = false;
                }
                break;
            }

            var usedColumns = new List<int>();
            var usedKinds = new List<MinedValueKind>();
            var usedTypes = new List<string>();
            var usedForScriptOnly = new List<bool>();
            for (var i = 0; i < names.Length; i++)
            {
                if (used[i] == false)
                    continue;

                if (kinds[i] == null)
                    throw new CdcSinkFaultedException(
                        $"Column '{names[i]}' of table {tableInfo.FullName} {problems[i]}. " +
                        "Remove the column from the CDC Sink mapping, or the table if the column is part of its key.");

                usedColumns.Add(i);
                usedKinds.Add(kinds[i].Value);
                usedTypes.Add(catalog.TryGetValue(names[i], out var column) ? column.Type : "UNKNOWN");
                usedForScriptOnly.Add(readForScriptOnly[i]);
            }

            result.Add(new LiveTable
            {
                TableInfo = tableInfo,
                Processors = processors,
                HasEmbedded = HasEmbeddedProcessor(processors),
                ColumnNames = names,
                UsedColumns = usedColumns.ToArray(),
                UsedKinds = usedKinds.ToArray(),
                UsedTypes = usedTypes.ToArray(),
                ReadForScriptOnly = usedForScriptOnly.ToArray(),
                LobPositions = FindPositions(usedKinds, k => k is MinedValueKind.Clob or MinedValueKind.Blob),
                KeyPositions = keyColumns == null ? [] : FindKeyPositions(usedColumns, names, keyColumns)
            });
        }

        return result;

        static int[] FindPositions(List<MinedValueKind> kinds, Func<MinedValueKind, bool> match)
        {
            var positions = new List<int>();
            for (var k = 0; k < kinds.Count; k++)
            {
                if (match(kinds[k]))
                    positions.Add(k);
            }
            return positions.ToArray();
        }

        static int[] FindKeyPositions(List<int> usedColumns, string[] names, string[] keyColumns)
        {
            var positions = new int[keyColumns.Length];
            for (var j = 0; j < keyColumns.Length; j++)
                positions[j] = usedColumns.IndexOf(CdcSinkTableProcessor.FindColumnIndex(names, keyColumns[j]));
            return positions;
        }
    }

    /// <summary>
    /// The same choices as <see cref="ReadValue"/>, made once per column, for the types MINE_VALUE can give.
    /// </summary>
    private static MinedValueKind? ChooseMinedValueKind(OracleDataReader reader, int ordinal, string dataType, long dataLength, bool isVirtual,
        string databaseCharacterSet, out string problem)
    {
        problem = null;
        if (isVirtual)
        {
            problem = "is a virtual column: Oracle computes it when it is read and does not write it to the redo log";
            return null;
        }

        if (OracleCdcSinkSchemaDiscovery.IsTooLongForMineValue(dataType, dataLength))
        {
            problem = $"is declared as {dataType} of {dataLength} bytes, and Oracle's log reader (LogMiner) returns only VARCHAR2 and NVARCHAR2 " +
                      "columns of up to 4,000 bytes and RAW columns of up to 2,000";
            return null;
        }

        if (OracleCdcSinkSchemaDiscovery.LosesNationalTextInTheLog(dataType, databaseCharacterSet))
        {
            problem = $"has type {dataType}, and the database character set, {databaseCharacterSet}, is not Unicode, so Oracle's log reader (LogMiner) " +
                      "would replace every character of its values that this character set does not have";
            return null;
        }

        var specificType = reader.GetProviderSpecificFieldType(ordinal);
        if (specificType == typeof(OracleDecimal))
        {
            switch (reader.GetDataTypeName(ordinal))
            {
                case "BinaryFloat":
                    return MinedValueKind.Float;
                case "BinaryDouble":
                    return MinedValueKind.Double;
            }

            var fieldType = reader.GetFieldType(ordinal);
            return fieldType == typeof(short) || fieldType == typeof(int) || fieldType == typeof(long) ? MinedValueKind.Long : MinedValueKind.Decimal;
        }

        if (specificType == typeof(OracleTimeStampTZ))
            return MinedValueKind.TimestampWithTimeZone;
        if (specificType == typeof(OracleTimeStampLTZ))
            return MinedValueKind.TimestampWithLocalTimeZone;
        if (specificType == typeof(OracleDate) || specificType == typeof(OracleTimeStamp))
            return MinedValueKind.DateTime;
        if (specificType == typeof(OracleIntervalDS))
            return MinedValueKind.IntervalDayToSecond;
        if (specificType == typeof(OracleIntervalYM))
            return MinedValueKind.IntervalYearToMonth;

        // The driver shows LONG and ROWID as strings too, and LONG RAW as bytes. MINE_VALUE reads neither, so the catalog's
        // type name decides.
        if (specificType == typeof(OracleString) && dataType is "CHAR" or "NCHAR" or "VARCHAR2" or "NVARCHAR2")
            return MinedValueKind.Text;
        if (specificType == typeof(OracleBinary) && dataType == "RAW")
            return MinedValueKind.Raw;

        if (specificType == typeof(OracleClob) && dataType is "CLOB" or "NCLOB")
            return MinedValueKind.Clob;
        if (specificType == typeof(OracleBlob) && dataType == "BLOB")
            return MinedValueKind.Blob;

        problem = $"has type {dataType}, which the Oracle CDC Sink cannot read from the redo log";
        return null;
    }

    private sealed class MiningQuery
    {
        public string Sql;

        public List<(string Name, object Value)> Parameters;

        /// <summary>The first column of the row's values after the change (before it, for a delete).</summary>
        public int NewValuesOrdinal;

        /// <summary>The first column of the row's values before an update, for tables with an embedded mapping.</summary>
        public int OldValuesOrdinal;
    }

    /// <summary>
    /// One query for all mapped tables, so each poll mines the redo once. Value column k holds the k-th used column of the
    /// row's table, from REDO_VALUE when present, else UNDO_VALUE. A delete has only the undo, and with supplemental
    /// logging of all columns an update has every column in both. We quote column paths, because an unquoted mixed-case
    /// name gives an empty value with no error.
    /// </summary>
    private MiningQuery BuildMiningQuery(List<LiveTable> tables, string containerName)
    {
        var parameters = new List<(string Name, object Value)> { ("pdb", containerName) };
        var newValueCount = 0;
        var oldValueCount = 0;
        for (var t = 0; t < tables.Count; t++)
        {
            var table = tables[t];
            parameters.Add(($"o{t}", table.TableInfo.Schema));
            parameters.Add(($"t{t}", table.TableInfo.TableName));
            var quotedTable = $"{CommandBuilder.QuoteIdentifier(table.TableInfo.Schema)}.{CommandBuilder.QuoteIdentifier(table.TableInfo.TableName)}";
            for (var k = 0; k < table.UsedColumns.Length; k++)
                parameters.Add(($"c{t}_{k}", $"{quotedTable}.{CommandBuilder.QuoteIdentifier(table.ColumnNames[table.UsedColumns[k]])}"));

            newValueCount = Math.Max(newValueCount, table.UsedColumns.Length);
            if (table.HasEmbedded)
                oldValueCount = Math.Max(oldValueCount, table.UsedColumns.Length);
        }

        if (FirstMinedValueOrdinal + newValueCount + oldValueCount > MaxQueryColumns)
            throw new CdcSinkFaultedException(
                $"The mapped tables need {newValueCount + oldValueCount} value columns in one LogMiner query, over Oracle's limit of {MaxQueryColumns}. " +
                "Map fewer columns of the widest table, or remove its patch script: a table with a patch script is read whole.");

        // A DDL row has no COMMIT_SCN, so its own SCN stands in.
        var sb = new StringBuilder("SELECT RAWTOHEX(XID) AS XID, NVL(COMMIT_SCN, SCN) AS COMMIT_SCN, OPERATION_CODE, SEG_OWNER, TABLE_NAME, INFO, STATUS, CSF");

        // SQL_REDO only where the LOB handling parses it, for inserts, updates and LOB rows of tables with LOB columns.
        var lobTables = new List<string>();
        for (var t = 0; t < tables.Count; t++)
        {
            if (tables[t].HasLobs)
                lobTables.Add($"(:o{t}, :t{t})");
        }
        sb.Append(lobTables.Count == 0
            ? ", NULL AS SQL_REDO"
            : $", CASE WHEN OPERATION_CODE IN ({InsertOperation}, {UpdateOperation}, {SelLobLocatorOperation}, {LobWriteOperation}, {LobTrimOperation}) " +
              $"AND (SEG_OWNER, TABLE_NAME) IN ({string.Join(", ", lobTables)}) THEN SQL_REDO END AS SQL_REDO");

        for (var k = 0; k < newValueCount; k++)
        {
            var branches = new StringBuilder();
            for (var t = 0; t < tables.Count; t++)
            {
                // MINE_VALUE and COLUMN_PRESENT fail on a LOB column with ORA-00902, so its value stays NULL here
                if (k >= tables[t].UsedColumns.Length || tables[t].UsedKinds[k] is MinedValueKind.Clob or MinedValueKind.Blob)
                    continue;
                branches.Append($" WHEN SEG_OWNER = :o{t} AND TABLE_NAME = :t{t} THEN CASE WHEN DBMS_LOGMNR.COLUMN_PRESENT(REDO_VALUE, :c{t}_{k}) = 1 " +
                                $"THEN DBMS_LOGMNR.MINE_VALUE(REDO_VALUE, :c{t}_{k}) ELSE DBMS_LOGMNR.MINE_VALUE(UNDO_VALUE, :c{t}_{k}) END");
            }
            AppendValueColumn(sb, branches);
        }

        for (var k = 0; k < oldValueCount; k++)
        {
            var branches = new StringBuilder();
            for (var t = 0; t < tables.Count; t++)
            {
                if (tables[t].HasEmbedded == false || k >= tables[t].UsedColumns.Length || tables[t].UsedKinds[k] is MinedValueKind.Clob or MinedValueKind.Blob)
                    continue;
                branches.Append($" WHEN SEG_OWNER = :o{t} AND TABLE_NAME = :t{t} THEN DBMS_LOGMNR.MINE_VALUE(UNDO_VALUE, :c{t}_{k})");
            }
            AppendValueColumn(sb, branches);
        }

        sb.Append(" FROM V$LOGMNR_CONTENTS WHERE SRC_CON_NAME = :pdb");
        sb.Append($" AND OPERATION_CODE IN ({InsertOperation}, {DeleteOperation}, {UpdateOperation}, {DdlOperation}, " +
                  $"{SelLobLocatorOperation}, {LobWriteOperation}, {LobTrimOperation}, {UnsupportedOperation})");
        sb.Append(" AND (SEG_OWNER, TABLE_NAME) IN (");
        for (var t = 0; t < tables.Count; t++)
            sb.Append(t == 0 ? "" : ", ").Append($"(:o{t}, :t{t})");
        sb.Append(')');

        return new MiningQuery
        {
            Sql = sb.ToString(),
            Parameters = parameters,
            NewValuesOrdinal = FirstMinedValueOrdinal,
            OldValuesOrdinal = FirstMinedValueOrdinal + newValueCount
        };
    }

    // a value column no table fills, such as a LOB column, is NULL because an empty CASE is invalid (ORA-00904)
    private static void AppendValueColumn(StringBuilder sb, StringBuilder branches)
    {
        if (branches.Length == 0)
            sb.Append(", NULL");
        else
            sb.Append(", CASE").Append(branches).Append(" END");
    }

    /// <summary>
    /// One row's values as the initial load would hold them, by column index. Unread columns and LOB columns (filled by
    /// <see cref="FinishTransactionAsync"/>) stay null. <paramref name="firstOrdinal"/> is
    /// <see cref="MiningQuery.NewValuesOrdinal"/> or <see cref="MiningQuery.OldValuesOrdinal"/>.
    /// </summary>
    private static object[] ReadMinedValues(DbDataReader reader, LiveTable table, int firstOrdinal, string xid, long commitScn)
    {
        var values = table.Processors[0].RentValues();
        try
        {
            for (var k = 0; k < table.UsedColumns.Length; k++)
            {
                var ordinal = firstOrdinal + k;
                if (reader.IsDBNull(ordinal))
                    continue;

                var column = table.UsedColumns[k];
                values[column] = ParseMinedValue(reader.GetString(ordinal), table.UsedKinds[k], table, table.ColumnNames[column], xid, commitScn,
                    isKey: Array.IndexOf(table.KeyPositions, k) >= 0);
            }
        }
        catch
        {
            table.Processors[0].ReturnValues(values);
            throw;
        }

        return values;
    }

    /// <summary>
    /// A value we cannot convert fails the read again on every retry, so the error names the table, transaction and commit
    /// SCN of its change, to find the row by. The re-read after a table change skips the change instead
    /// (<see cref="MiningPass.SkipChangesThatDoNotFit"/>). <paramref name="isKey"/> is true for the key of a table with mapped
    /// LOBs (<see cref="ThrowIfMinedKeyLosesDigits"/>).
    /// </summary>
    private static object ParseMinedValue(string text, MinedValueKind kind, LiveTable table, string column, string xid, long commitScn, bool isKey)
    {
        object value;
        try
        {
            value = ParseMinedValue(text, kind, column);
        }
        catch (Exception e) when (e is FormatException or OverflowException or ArgumentOutOfRangeException)
        {
            // a text shorter than its type's format fails with ArgumentOutOfRangeException, whose message says nothing of it
            var reason = e is ArgumentOutOfRangeException ? "the text is shorter than the type's format" : e.Message;
            throw new MinedValueException(column, reason,
                $"Could not read the value of column '{column}' in a change to table {table.TableInfo.FullName} (transaction {xid}, commit SCN {commitScn}): {reason}", e);
        }

        if (isKey)
            ThrowIfMinedKeyLosesDigits(text, kind, value, table, column);

        return value;
    }

    /// <summary>MINE_VALUE's text does not fit the type we read its column as.</summary>
    private sealed class MinedValueException : InvalidOperationException
    {
        /// <summary>For the error of a change skipped on the re-read, which names the table and transaction itself.</summary>
        public readonly string WhySkipped;

        public MinedValueException(string column, string reason, string message, Exception inner) : base(message, inner)
        {
            WhySkipped = $"the value of column '{column}' cannot be read as the column's type ({reason}); a value written before the table changed can cause this";
        }
    }

    /// <summary>
    /// Turns MINE_VALUE's text into the value <see cref="ReadValue"/> gives for the same column, in the
    /// formats <see cref="MiningSessionFormats"/> sets.
    /// </summary>
    private static object ParseMinedValue(string text, MinedValueKind kind, string column)
    {
        switch (kind)
        {
            case MinedValueKind.Long:
                return long.Parse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
            case MinedValueKind.Decimal:
                return ToDecimal(ParseOracleNumber(text), column);
            case MinedValueKind.Float:
                // "3.25E+000", or Inf, -Inf, Nan
                return text switch
                {
                    "Inf" => float.PositiveInfinity,
                    "-Inf" => float.NegativeInfinity,
                    "Nan" => float.NaN,
                    _ => float.Parse(text, NumberStyles.Float, CultureInfo.InvariantCulture)
                };
            case MinedValueKind.Double:
                return text switch
                {
                    "Inf" => double.PositiveInfinity,
                    "-Inf" => double.NegativeInfinity,
                    "Nan" => double.NaN,
                    _ => double.Parse(text, NumberStyles.Float, CultureInfo.InvariantCulture)
                };
            case MinedValueKind.DateTime:
                return ParseMinedDateTime(text);
            case MinedValueKind.TimestampWithTimeZone:
            {
                // "2025-01-31 10:11:12.123456000 +02:00", converted to UTC. A region name such as Europe/Paris comes as
                // its offset.
                var space = text.LastIndexOf(' ');
                var offset = TimeSpan.ParseExact(text.AsSpan(space + 2), @"hh\:mm", CultureInfo.InvariantCulture);
                if (text[space + 1] == '-')
                    offset = offset.Negate();
                return new DateTimeOffset(ParseMinedDateTime(text.Substring(0, space)), offset).UtcDateTime;
            }
            case MinedValueKind.TimestampWithLocalTimeZone:
                // in the session's time zone, UTC
                return DateTime.SpecifyKind(ParseMinedDateTime(text), DateTimeKind.Utc);
            case MinedValueKind.Text:
                // CHAR keeps its padding, as in the initial load
                return text;
            case MinedValueKind.Raw:
                // lowercase hex
                return Convert.FromHexString(text);
            case MinedValueKind.IntervalDayToSecond:
            {
                // "+01 02:03:04.500000"
                var space = text.IndexOf(' ');
                var days = int.Parse(text.AsSpan(1, space - 1), NumberStyles.None, CultureInfo.InvariantCulture);
                var time = text.AsSpan(space + 1);
                var hours = int.Parse(time.Slice(0, 2), NumberStyles.None, CultureInfo.InvariantCulture);
                var minutes = int.Parse(time.Slice(3, 2), NumberStyles.None, CultureInfo.InvariantCulture);
                var seconds = int.Parse(time.Slice(6, 2), NumberStyles.None, CultureInfo.InvariantCulture);
                var ticks = new TimeSpan(days, hours, minutes, seconds).Ticks + (time.Length > 9 ? FractionToTicks(time.Slice(9)) : 0);
                return TimeSpan.FromTicks(text[0] == '-' ? -ticks : ticks);
            }
            case MinedValueKind.IntervalYearToMonth:
            {
                // "+01-02", returned in months as the driver gives it
                var dash = text.IndexOf('-', 1);
                var years = long.Parse(text.AsSpan(1, dash - 1), NumberStyles.None, CultureInfo.InvariantCulture);
                var months = long.Parse(text.AsSpan(dash + 1), NumberStyles.None, CultureInfo.InvariantCulture);
                var total = years * 12 + months;
                return text[0] == '-' ? -total : total;
            }
            default:
                throw new ArgumentOutOfRangeException(nameof(kind), kind, null);
        }
    }

    /// <summary>"2025-01-31 10:11:12" (DATE) or "2025-01-31 10:11:12.123456789" (TIMESTAMP, always 9 fraction digits).</summary>
    private static DateTime ParseMinedDateTime(string text)
    {
        var value = DateTime.ParseExact(text.AsSpan(0, 19), "yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture, DateTimeStyles.None);
        return text.Length > 20 ? value.AddTicks(FractionToTicks(text.AsSpan(20))) : value;
    }

    /// <summary>Fraction digits to 100 ns ticks. Like the driver, keeps the first 7 digits and truncates the rest.</summary>
    private static long FractionToTicks(ReadOnlySpan<char> digits)
    {
        long ticks = 0;
        for (var i = 0; i < 7; i++)
            ticks = ticks * 10 + (i < digits.Length ? digits[i] - '0' : 0);
        return ticks;
    }

    /// <summary>
    /// Parses MINE_VALUE's text of a NUMBER, "[-]digits[.digits]" with a leading point for a fraction (".3333") and an
    /// exponent for very large or small values ("1.0E+125"). OracleDecimal's parser fails on 40 significant digits and on
    /// the exponent, so we keep at most 38 significant digits and apply the exponent with Shift. Truncating rather than
    /// rounding changes nothing once <see cref="ToDecimal"/> rounds to 28 digits, half up. Other text throws FormatException. It
    /// comes from a text column that a NUMBER column has since replaced.
    /// </summary>
    internal static OracleDecimal ParseOracleNumber(string text)
    {
        var e = text.IndexOfAny(['E', 'e']);
        var mantissa = e < 0 ? text : text.Substring(0, e);
        var exponent = e < 0 ? 0 : int.Parse(text.AsSpan(e + 1), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);

        var sb = new StringBuilder(mantissa.Length + 1);
        var significant = 0;
        var pastPoint = false;
        var hasDigits = false;
        foreach (var ch in mantissa)
        {
            if (ch == '-' && sb.Length == 0)
            {
                sb.Append(ch);
                continue;
            }

            if (ch == '.' && pastPoint == false)
            {
                if (sb.Length == 0 || sb[^1] == '-')
                    sb.Append('0');
                sb.Append('.');
                pastPoint = true;
                continue;
            }

            if (char.IsAsciiDigit(ch) == false)
                throw NotANumber();

            hasDigits = true;
            if (significant > 0 || ch != '0')
                significant++;

            if (significant <= 38)
                sb.Append(ch);
            else if (pastPoint == false)
                sb.Append('0'); // an integer digit past the 38th: keep the magnitude
        }

        if (hasDigits == false)
            throw NotANumber();

        var value = new OracleDecimal(sb.ToString());
        return exponent == 0 ? value : OracleDecimal.Shift(value, exponent);

        FormatException NotANumber() => new($"'{text}' is not a number");
    }

    protected override string GetDefaultSchema() => _defaultSchema;

    protected override Task<DbConnection> OpenInitialLoadConnection(CancellationToken ct) => OpenConnectionAsync(ct);

    protected override DbCommandBuilder CommandBuilder { get; } = new OracleCommandBuilder();

    /// <summary>
    /// Oracle has no row-value comparison (<c>(c1, c2) &gt; (:k0, :k1)</c>) and no <c>LIMIT</c>. Expand the keyset predicate
    /// into the equivalent OR form, as SQL Server does, and page with <c>FETCH FIRST n ROWS ONLY</c>.
    /// </summary>
    protected override string BuildBatchQuery(
        CdcSinkConfiguration.TableInfo tableInfo, List<string> keyColumns,
        string[] lastKeys, int maxBatchSize)
    {
        var table = $"{CommandBuilder.QuoteIdentifier(tableInfo.Schema)}.{CommandBuilder.QuoteIdentifier(tableInfo.TableName)}";
        var quotedCols = new string[keyColumns.Count];
        for (var i = 0; i < keyColumns.Count; i++)
            quotedCols[i] = CommandBuilder.QuoteIdentifier(keyColumns[i]);
        var keyColsList = string.Join(", ", quotedCols);

        var where = string.Empty;
        if (lastKeys != null)
        {
            // (c1, c2, c3) > (:k0, :k1, :k2)  <=>
            //   c1 > :k0
            //   OR (c1 = :k0 AND c2 > :k1)
            //   OR (c1 = :k0 AND c2 = :k1 AND c3 > :k2)
            var disjuncts = new List<string>(quotedCols.Length);
            for (var i = 0; i < quotedCols.Length; i++)
            {
                var sb = new StringBuilder();
                for (var j = 0; j < i; j++)
                    sb.Append(quotedCols[j]).Append(" = :k").Append(j).Append(" AND ");
                sb.Append(quotedCols[i]).Append(" > :k").Append(i);
                disjuncts.Add(quotedCols.Length == 1 ? sb.ToString() : "(" + sb + ")");
            }
            where = " WHERE " + string.Join(" OR ", disjuncts);
        }

        return $"SELECT * FROM {table}{where} ORDER BY {keyColsList} FETCH FIRST {maxBatchSize} ROWS ONLY";
    }

    protected override async Task BindKeysetParameters(DbCommand cmd, CdcSinkConfiguration.TableInfo tableInfo, List<string> keyColumns, string[] lastKeys, CancellationToken ct)
    {
        // The expanded keyset predicate uses :k0 more than once, so we bind by name. By position Oracle reports
        // ORA-01008 "not all variables bound".
        ((OracleCommand)cmd).BindByName = true;

        if (_columnTypesCache.TryGetValue(tableInfo.FullName, out var columnTypes) == false)
        {
            columnTypes = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var column in await OracleSchemaQueries.FetchTableColumnsAsync((OracleConnection)cmd.Connection, tableInfo.Schema, tableInfo.TableName, ct))
                columnTypes[column.Name] = column.DataType;
            _columnTypesCache[tableInfo.FullName] = columnTypes;
        }

        for (var i = 0; i < keyColumns.Count; i++)
            AddParameter(cmd, "k" + i, ParseKeyParameter(lastKeys[i], columnTypes.GetValueOrDefault(keyColumns[i], "VARCHAR2")));
    }

    /// <summary>
    /// The initial load pages by the primary key, else by the smallest unique key whose columns are all NOT NULL. Keys are
    /// read once per schema. A failed read is logged and leaves the table without a key, as in the other readers. A table
    /// with no key is checked by <see cref="ThrowIfTableCannotBeReadAsync"/>.
    /// </summary>
    protected override async Task<List<string>> ResolveInitialLoadKeyColumnsAsync(DbConnection conn, string schema, string table, CancellationToken ct)
    {
        if (_sourceKeysFetchedSchemas.Add(schema))
        {
            try
            {
                var queries = new OracleSchemaQueries([schema]);
                await using (var cmd = conn.CreateCommand())
                {
                    cmd.CommandText = queries.SelectPrimaryKeysQuery;
                    queries.AddSchemaParameter(cmd, conn);
                    await using var reader = await cmd.ExecuteReaderAsync(ct);
                    while (await reader.ReadAsync(ct))
                        AddDiscoveredPrimaryKeyColumn(_sourcePrimaryKeysCache, reader.GetString(0), reader.GetString(1), reader.GetString(2));
                }

                await using (var cmd = conn.CreateCommand())
                {
                    cmd.CommandText = SelectNotNullUniqueKeysQuery;
                    AddParameter(cmd, "schema", schema);
                    await using var reader = await cmd.ExecuteReaderAsync(ct);
                    while (await reader.ReadAsync(ct))
                        AddDiscoveredUniqueKeyColumn(_sourceUniqueKeysCache, reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetString(3),
                            columnNotNull: string.Equals(reader.GetString(4), "N", StringComparison.OrdinalIgnoreCase));
                }
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                if (Logger.IsWarnEnabled)
                    Logger.Warn($"[{Name}] Failed to read keys from the source catalog; tables without a resolvable primary or NOT-NULL unique key will fault the initial load.", e);
            }
        }

        var key = $"{schema}.{table}";
        var keyColumns = ChooseInitialLoadKey(_sourcePrimaryKeysCache.GetValueOrDefault(key), _sourceUniqueKeysCache.GetValueOrDefault(key));
        if (keyColumns == null || keyColumns.Count == 0)
            await ThrowIfTableCannotBeReadAsync(conn, schema, table, ct);

        return keyColumns;
    }

    /// <summary>
    /// The ALL_* views hide a table the login cannot read, so it looks like a table with no key. Selecting from it tells
    /// the two apart, because only a table the login cannot read, or one that does not exist, gives ORA-00942. This is
    /// not a permanent fault. A grant on the database fixes it, and the task retries until then.
    /// </summary>
    private async Task ThrowIfTableCannotBeReadAsync(DbConnection conn, string schema, string table, CancellationToken ct)
    {
        var quotedTable = $"{CommandBuilder.QuoteIdentifier(schema)}.{CommandBuilder.QuoteIdentifier(table)}";
        try
        {
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"SELECT * FROM {quotedTable} WHERE 1 = 0";
            await using var reader = await cmd.ExecuteReaderAsync(ct);
        }
        catch (OracleException e) when (e.Number == OraTableOrViewDoesNotExist)
        {
            string login;
            await using (var cmd = conn.CreateCommand())
            {
                cmd.CommandText = "SELECT USER FROM DUAL";
                login = (string)await cmd.ExecuteScalarAsync(ct);
            }

            throw new InvalidOperationException(
                $"Oracle login '{login}' cannot read table '{schema}.{table}' (ORA-00942: table or view does not exist). " +
                "Either the table does not exist, or the login has no SELECT on it. " +
                $"A DBA can grant it, in the database that holds the table: GRANT SELECT ON {quotedTable} TO {CommandBuilder.QuoteIdentifier(login)}; " +
                "The task tries again on its own and continues once the table can be read.", e);
        }
    }

    protected override object ConvertInitialLoadValue(DbDataReader reader, int ordinal, CdcSinkConfiguration.TableInfo tableInfo)
    {
        if (_initialLoadColumnsCache.TryGetValue(tableInfo.FullName, out var columns) == false)
            _initialLoadColumnsCache[tableInfo.FullName] = columns = FindInitialLoadColumns(reader, tableInfo);

        // a column nothing reads stays empty, as in the live reader
        if (columns.Read[ordinal] == false)
            return null;

        var oracleReader = (OracleDataReader)reader;
        var value = ReadValue(oracleReader, ordinal);
        if (columns.Key[ordinal])
            ThrowIfKeyLosesDigits(oracleReader, ordinal, value, tableInfo);

        return value;
    }

    /// <summary>
    /// DateTime and TimeSpan keep 7 digits of a second's fraction and decimal 28 digits, and Oracle can hold more. Cut, the
    /// key of a page's last row is smaller than the real one, so every next page returns that row again and the initial load
    /// never ends. We go by the value and not by the column's type, because a TIMESTAMP(9) key filled by Oracle's own clock on
    /// Linux uses 6 digits, and a plain NUMBER key is usually a short integer. Both page correctly. The live reader checks its
    /// keys in <see cref="ThrowIfMinedKeyLosesDigits"/>.
    /// </summary>
    private static void ThrowIfKeyLosesDigits(OracleDataReader reader, int ordinal, object value, CdcSinkConfiguration.TableInfo tableInfo)
    {
        if (value is decimal number)
        {
            var exact = reader.GetOracleDecimal(ordinal);
            if (new OracleDecimal(number) != exact)
                throw KeyLosesDigits(tableInfo, reader.GetName(ordinal), exact.ToString(), NumberDigitsKept);
            return;
        }

        var specificType = reader.GetProviderSpecificFieldType(ordinal);
        if (specificType == typeof(OracleIntervalDS))
        {
            var interval = reader.GetOracleIntervalDS(ordinal);
            if (interval.Nanoseconds % 100 != 0)
                throw KeyLosesDigits(tableInfo, reader.GetName(ordinal), interval.ToString(), FractionDigitsKept);
            return;
        }

        int nanosecond;
        if (specificType == typeof(OracleTimeStamp))
            nanosecond = reader.GetOracleTimeStamp(ordinal).Nanosecond;
        else if (specificType == typeof(OracleTimeStampLTZ))
            nanosecond = reader.GetOracleTimeStampLTZ(ordinal).Nanosecond;
        else
            return;

        if (nanosecond % 100 != 0)
            throw KeyLosesDigits(tableInfo, reader.GetName(ordinal),
                string.Create(CultureInfo.InvariantCulture, $"{value:yyyy-MM-dd HH:mm:ss}.{nanosecond:D9}"), FractionDigitsKept);
    }

    /// <summary>
    /// The live reader's check, on MINE_VALUE's text. <see cref="ReadRowsAsync"/> fetches the rows of a table with mapped LOBs
    /// by key, and a cut key would find no row, so the change would be lost.
    /// </summary>
    private static void ThrowIfMinedKeyLosesDigits(string text, MinedValueKind kind, object value, LiveTable table, string column)
    {
        if (kind == MinedValueKind.Decimal)
        {
            if (new OracleDecimal((decimal)value) != ParseOracleNumber(text))
                throw KeyLosesDigits(table.TableInfo, column, text, NumberDigitsKept);
            return;
        }

        if (kind is not (MinedValueKind.DateTime or MinedValueKind.TimestampWithLocalTimeZone or MinedValueKind.IntervalDayToSecond))
            return;

        // "2025-01-31 10:11:12.123456789" or "+01 02:03:04.123456789"
        var fraction = text.IndexOf('.') + 1;
        if (fraction > 0 && text.Length > fraction + 7 && text.AsSpan(fraction + 7).ContainsAnyExcept('0'))
            throw KeyLosesDigits(table.TableInfo, column, text, FractionDigitsKept);
    }

    private const string FractionDigitsKept = "7 digits of a second's fraction";
    private const string NumberDigitsKept = "28 digits of a number";

    private static CdcSinkFaultedException KeyLosesDigits(CdcSinkConfiguration.TableInfo tableInfo, string column, string value, string kept) =>
        new($"Table {tableInfo.FullName} has a row whose key column '{column}' is {value}. The CDC Sink reads rows by this key and keeps {kept}, " +
            "so it could read that row again without end, or not find it. " +
            "Remove the table from the CDC Sink mapping, or give it a key without this column and restart the task.");

    /// <summary>
    /// The columns of SELECT * the initial load converts, which are the ones the table's processors read and the paging
    /// key, or every column when a patch script can read any of them. Converting the others could only fail the load, on
    /// a type or a value we cannot read in a column nothing uses. The paging key's columns are also given on their own.
    /// </summary>
    private (bool[] Read, bool[] Key) FindInitialLoadColumns(DbDataReader reader, CdcSinkConfiguration.TableInfo tableInfo)
    {
        var names = new string[reader.FieldCount];
        for (var i = 0; i < names.Length; i++)
            names[i] = reader.GetName(i);

        var read = CdcSinkTableProcessor.FindColumnsTheProcessorsRead(DocumentProcessor.GetProcessors(tableInfo.Schema, tableInfo.TableName), names, out var hasPatchScript);
        if (hasPatchScript)
            Array.Fill(read, true);

        var isKey = new bool[names.Length];
        var key = $"{tableInfo.Schema}.{tableInfo.TableName}";
        var keyColumns = ChooseInitialLoadKey(_sourcePrimaryKeysCache.GetValueOrDefault(key), _sourceUniqueKeysCache.GetValueOrDefault(key));
        foreach (var keyColumn in keyColumns)
        {
            var index = CdcSinkTableProcessor.FindColumnIndex(names, keyColumn);
            read[index] = true;
            isKey[index] = true;
        }

        return (read, isKey);
    }

    /// <summary>
    /// Settles each Oracle type on one CLR type, the way the PostgreSQL reader does.
    /// The mapping preview reads its rows with it too (<c>OracleDatabaseMigrator.FetchRowsAsync</c>), so it shows the values
    /// the initial load stores. The value must not be null.
    /// </summary>
    internal static object ReadValue(OracleDataReader reader, int ordinal)
    {
        var specificType = reader.GetProviderSpecificFieldType(ordinal);

        if (specificType == typeof(OracleDecimal))
        {
            switch (reader.GetDataTypeName(ordinal))
            {
                case "BinaryFloat":
                    return reader.GetFloat(ordinal);
                case "BinaryDouble":
                    return reader.GetDouble(ordinal);
            }

            // NUMBER. The driver maps NUMBER(p,0) with p up to 18 to Int16/32/64, which fit in long. Anything else is read
            // as Oracle's own decimal, because the driver would return NUMBER(12,2) as a double and throw on more than 28
            // digits.
            var fieldType = reader.GetFieldType(ordinal);
            if (fieldType == typeof(short) || fieldType == typeof(int) || fieldType == typeof(long))
                return Convert.ToInt64(reader.GetValue(ordinal));

            return ToDecimal(reader.GetOracleDecimal(ordinal), reader.GetName(ordinal));
        }

        // TIMESTAMP WITH TIME ZONE goes to UTC, like PostgreSQL timestamptz.
        if (specificType == typeof(OracleTimeStampTZ))
            return ((DateTimeOffset)reader.GetValue(ordinal)).UtcDateTime;

        // TIMESTAMP WITH LOCAL TIME ZONE comes back in the session's time zone, which OpenConnectionAsync sets to UTC.
        if (specificType == typeof(OracleTimeStampLTZ))
            return DateTime.SpecifyKind(reader.GetDateTime(ordinal), DateTimeKind.Utc);

        // INTERVAL DAY TO SECOND. The driver cuts a TIMESTAMP's fraction to the 7 digits .NET keeps, but throws on an interval
        // with more, so we cut that one. Every part of a negative interval is negative.
        if (specificType == typeof(OracleIntervalDS))
        {
            var interval = reader.GetOracleIntervalDS(ordinal);
            return new TimeSpan(interval.Days, interval.Hours, interval.Minutes, interval.Seconds) + TimeSpan.FromTicks(interval.Nanoseconds / 100);
        }

        // DATE and TIMESTAMP (DateTime), VARCHAR2, CHAR (padded, as stored), CLOB (string), RAW and BLOB (byte[]),
        // INTERVAL YEAR TO MONTH (months, long).
        return reader.GetValue(ordinal);
    }

    /// <summary>
    /// We settle NUMBER on decimal, as the PostgreSQL reader does with numeric. NUMBER has up to 40 significant digits and
    /// decimal 28 to 29, so a value is kept exact when it fits and otherwise rounded to 28 significant digits, as most other
    /// readers do. 1/3 in a plain NUMBER has 40. A value too big for decimal throws, as in the other readers.
    /// </summary>
    internal static decimal ToDecimal(OracleDecimal value, string column)
    {
        try
        {
            // unchanged for 28 significant digits or fewer
            var rounded = OracleDecimal.SetPrecision(value, 28);

            // A value of exactly 29 digits may still fit decimal as it is (decimal.MaxValue has 29). Tried only for
            // those, so many-digit values (1/3) never throw here.
            if (rounded != value && OracleDecimal.SetPrecision(value, 29) == value)
            {
                try
                {
                    decimal exact = value.Value;
                    if (new OracleDecimal(exact) == value)
                        return exact;
                }
                catch (OverflowException)
                {
                    // 29 digits and above decimal's limit, so the rounded value decides
                }
            }

            return rounded.Value;
        }
        catch (OverflowException e)
        {
            throw new OverflowException($"The Oracle number {value} in column '{column}' is too big for a .NET decimal, so the CDC Sink cannot store it.", e);
        }
    }

    /// <summary>Keeps the fraction of a second, which <c>DateTime.ToString()</c> drops, and the bytes of a RAW key, which
    /// <c>ToString()</c> replaces with the type name. Without them, paging on a timestamp key never reaches an empty page,
    /// and paging on a RAW key stops after the first page.</summary>
    protected override string InitialLoadKeyToText(object value) => value switch
    {
        DateTime dateTime => dateTime.ToString("O", CultureInfo.InvariantCulture),
        byte[] bytes => Convert.ToHexString(bytes),
        _ => base.InitialLoadKeyToText(value)
    };

    /// <summary>
    /// Parses a saved paging key (<see cref="InitialLoadKeyToText"/>) back to the key column's type, so Oracle compares
    /// numbers, dates, intervals and RAW bytes as such. The mapping preview reads the key of the row to show with it too. An
    /// empty text is NULL, as Oracle treats an empty string.
    /// </summary>
    internal static object ParseKeyParameter(string value, string dataType)
    {
        if (string.IsNullOrEmpty(value))
            return DBNull.Value;

        if (dataType == "DATE" || dataType.StartsWith("TIMESTAMP", StringComparison.Ordinal))
            return ToKeyParameter(DateTime.Parse(value, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind), dataType);
        if (dataType.StartsWith("INTERVAL DAY", StringComparison.Ordinal))
            return TimeSpan.Parse(value, CultureInfo.InvariantCulture);
        if (dataType.StartsWith("INTERVAL YEAR", StringComparison.Ordinal))
            return ToKeyParameter(long.Parse(value, CultureInfo.InvariantCulture), dataType);

        return dataType switch
        {
            "NUMBER" or "FLOAT" => decimal.Parse(value, NumberStyles.Float, CultureInfo.InvariantCulture),
            "BINARY_FLOAT" => float.Parse(value, CultureInfo.InvariantCulture),
            "BINARY_DOUBLE" => double.Parse(value, CultureInfo.InvariantCulture),
            "RAW" => Convert.FromHexString(value),
            _ => value,
        };
    }

    /// <summary>
    /// A key's value as the driver type of its column. The driver sends a DateTime as TIMESTAMP, and Oracle cannot use the
    /// index of a DATE column compared with one. INTERVAL YEAR TO MONTH is a number of months here (<see cref="ReadValue"/>).
    /// </summary>
    private static object ToKeyParameter(object value, string dataType) => value switch
    {
        DateTime dateTime when dataType == "DATE" => new OracleDate(dateTime),
        long months when dataType.StartsWith("INTERVAL YEAR", StringComparison.Ordinal) => new OracleIntervalYM(months),
        _ => value
    };

    private async Task<DbConnection> OpenConnectionAsync(CancellationToken ct)
    {
        var conn = new OracleConnection(_connectionString);
        try
        {
            await conn.OpenAsync(ct);

            // The driver takes the session time zone from this machine, so we set UTC to get TIMESTAMP WITH LOCAL TIME
            // ZONE values back as UTC. Keyset paging compares strings with > and sorts them with ORDER BY, so both need
            // binary order, whatever NLS language the driver sets.
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = "ALTER SESSION SET TIME_ZONE = 'UTC' NLS_SORT = BINARY NLS_COMP = BINARY";
            await cmd.ExecuteNonQueryAsync(ct);

            return conn;
        }
        catch
        {
            await conn.DisposeAsync();
            throw;
        }
    }

    /// <summary>
    /// The LogMiner connection. In a CDB, LogMiner runs in CDB$ROOT as a common user, and its rows carry the PDB name in
    /// SRC_CON_NAME.
    /// </summary>
    private async Task<OracleConnection> OpenMiningConnectionAsync(CancellationToken ct)
    {
        var conn = new OracleConnection(_connectionString);
        try
        {
            await conn.OpenAsync(ct);

            await using var cmd = conn.CreateCommand();
            cmd.CommandText = MiningSessionFormats;
            await cmd.ExecuteNonQueryAsync(ct);
            cmd.CommandText = "ALTER SESSION SET CONTAINER = CDB$ROOT";
            await cmd.ExecuteNonQueryAsync(ct);

            return conn;
        }
        catch
        {
            await conn.DisposeAsync();
            throw;
        }
    }
}
