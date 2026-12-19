using System;
using System.Collections.Generic;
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
using Raven.Server.NotificationCenter.Notifications;
using Raven.Server.ServerWide.Context;
using Raven.Server.SqlMigration.Oracle;

namespace Raven.Server.Documents.CdcSink;

/// <summary>
/// CDC Sink process for Oracle. The task's common (C##) login connects to the customer's pluggable database (PDB) that the
/// connection string names. It copies the tables first (initial load), then polls the redo log with LogMiner, at the
/// server level (CDB$ROOT), for the changes saved after that, as the SQL Server reader polls its change tables.
/// </summary>
public class OracleCdcSinkProcess : CdcSinkProcess
{
    private readonly string _connectionString;
    private readonly string _defaultSchema;

    // MINE_VALUE returns each value as text in the session's formats. The server defaults drop the time from a DATE
    // ("14-DEC-26"), so every format is fixed, with all 9 fraction digits; TIME_ZONE = UTC puts TIMESTAMP WITH LOCAL TIME
    // ZONE values in UTC, as the first copy reads them. Formats set before switching to the server level stay in force
    // after the switch.
    private const string MiningSessionFormats =
        "ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS' NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9' " +
        "NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM' NLS_NUMERIC_CHARACTERS = '.,' TIME_ZONE = 'UTC'";

    // The earliest point where a change not saved yet can start: the first change of the oldest open transaction, or the
    // current SCN when none is open. Read from inside the PDB, V$TRANSACTION lists that database's open transactions.
    private const string StartingPointQuery =
        "SELECT LEAST(D.CURRENT_SCN, NVL((SELECT MIN(T.START_SCN) FROM V$TRANSACTION T), D.CURRENT_SCN)) FROM V$DATABASE D";

    // The redo log files that hold changes from :readFrom on: the archived files (one copy of each, from this incarnation
    // of the database), then the online files not archived yet, the current one among them. Run at the server level.
    private const string SelectLogFilesQuery =
        "SELECT NAME, FIRST_CHANGE#, THREAD#, SEQUENCE# FROM (" +
        "SELECT MIN(A.NAME) NAME, A.FIRST_CHANGE#, A.THREAD#, A.SEQUENCE# FROM V$ARCHIVED_LOG A " +
        "WHERE A.NEXT_CHANGE# > :readFrom AND A.NAME IS NOT NULL AND A.DELETED = 'NO' AND A.STATUS = 'A' AND A.STANDBY_DEST = 'NO' " +
        "AND A.RESETLOGS_CHANGE# = (SELECT RESETLOGS_CHANGE# FROM V$DATABASE) " +
        "GROUP BY A.FIRST_CHANGE#, A.THREAD#, A.SEQUENCE# " +
        "UNION ALL " +
        "SELECT MIN(F.MEMBER), L.FIRST_CHANGE#, L.THREAD#, L.SEQUENCE# FROM V$LOG L JOIN V$LOGFILE F ON F.GROUP# = L.GROUP# " +
        "WHERE L.NEXT_CHANGE# > :readFrom AND L.ARCHIVED = 'NO' AND L.STATUS <> 'UNUSED' AND NVL(F.STATUS, 'OK') NOT IN ('INVALID', 'STALE', 'DELETED') " +
        "GROUP BY L.FIRST_CHANGE#, L.THREAD#, L.SEQUENCE#) " +
        "ORDER BY THREAD#, SEQUENCE#";

    private const string AddFirstLogFileSql = "BEGIN DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :name, OPTIONS => DBMS_LOGMNR.NEW); END;";
    private const string AddLogFileSql = "BEGIN DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :name, OPTIONS => DBMS_LOGMNR.ADDFILE); END;";

    // COMMITTED_DATA_ONLY gives only saved transactions, each whole and in commit order, without the changes a rollback
    // undid (a rollback to a savepoint too). The reader relies on all three: it groups the rows by transaction with no
    // ORDER BY, and never looks at the ROLLBACK column. The tables' definitions come from the current catalog: 0.02 to
    // 0.05 s per poll.
    private const string StartLogMinerSql =
        "BEGIN DBMS_LOGMNR.START_LOGMNR(STARTSCN => :readFrom, OPTIONS => DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG + DBMS_LOGMNR.COMMITTED_DATA_ONLY); END;";

    // The same, with the tables' definitions written into the log, each table followed through its changes (DDL): a change
    // made before its table changed shape decodes with the shape it had. Loading the definitions takes about 10 s each
    // time, so this read is used only for such a change.
    private const string StartLogMinerWithLogDefinitionsSql =
        "BEGIN DBMS_LOGMNR.START_LOGMNR(STARTSCN => :readFrom, OPTIONS => DBMS_LOGMNR.DICT_FROM_REDO_LOGS + DBMS_LOGMNR.DDL_DICT_TRACKING + DBMS_LOGMNR.COMMITTED_DATA_ONLY); END;";

    // Writes the tables' definitions into the log, at the server level; needs EXECUTE ON DBMS_LOGMNR_D. Oracle switches log
    // files and puts them into archived files of their own.
    private const string BuildDictionarySql = "BEGIN DBMS_LOGMNR_D.BUILD(OPTIONS => DBMS_LOGMNR_D.STORE_IN_REDO_LOGS); END;";

    // The archived files where a set of definitions begins (DBMS_LOGMNR_D.BUILD marks the first file it writes with
    // DICTIONARY_BEGIN = 'YES'), of this incarnation of the database and still listed as available.
    private const string DictionaryFilesFilter =
        "DICTIONARY_BEGIN = 'YES' AND DELETED = 'NO' AND STATUS = 'A' AND STANDBY_DEST = 'NO' " +
        "AND RESETLOGS_CHANGE# = (SELECT RESETLOGS_CHANGE# FROM V$DATABASE)";

    // Seconds since the newest definitions were written into the log, by Oracle's own clock (null: none).
    private const string SelectDictionaryAgeQuery =
        "SELECT ROUND((SYSDATE - MAX(FIRST_TIME)) * 86400) FROM V$ARCHIVED_LOG WHERE " + DictionaryFilesFilter;

    // The newest definitions written into the log at or before :readFrom (null: none left).
    private const string SelectDictionaryStartQuery =
        "SELECT MAX(FIRST_CHANGE#) FROM V$ARCHIVED_LOG WHERE FIRST_CHANGE# <= :readFrom AND " + DictionaryFilesFilter;

    private const string SelectCurrentScnQuery = "SELECT CURRENT_SCN FROM V$DATABASE";

    private const string EndLogMinerSql = "BEGIN DBMS_LOGMNR.END_LOGMNR; END;";

    // A file missing between two added ones is not an error for LogMiner, which reads straight across the gap; only
    // V$LOGMNR_LOGS shows it, as a line with STATUS 4, MISSING_LOGFILE.
    private const string SelectMissingLogFilesQuery = "SELECT LOW_SCN, NEXT_SCN FROM V$LOGMNR_LOGS WHERE STATUS = 4 ORDER BY LOW_SCN";

    // Each column's type (name, precision, scale) and whether Oracle computes it on read (a virtual column, never written
    // to the redo log), for the columns SELECT * returns.
    private const string SelectCatalogColumnsQuery =
        "SELECT COLUMN_NAME, DATA_TYPE, VIRTUAL_COLUMN, DATA_PRECISION, DATA_SCALE FROM ALL_TAB_COLS " +
        "WHERE OWNER = :schema AND TABLE_NAME = :tableName AND COLUMN_ID IS NOT NULL";

    // Columns 0 to 8 of each mined row: transaction id, commit SCN, operation code, schema, table, LogMiner's note, status,
    // CSF (1: the SQL text goes on in the next row), and the SQL text, asked only where the LOB reading needs it. The
    // values follow.
    private const int FirstMinedValueOrdinal = 9;

    // V$LOGMNR_CONTENTS.OPERATION_CODE. A direct-path insert (INSERT /*+ APPEND */) is OPERATION 'DIRECT INSERT' with code 1,
    // so the reader goes by code, not by name. 5 is a change to a table itself (DDL), 255 a
    // change LogMiner could not decode.
    private const int InsertOperation = 1;
    private const int DeleteOperation = 2;
    private const int UpdateOperation = 3;
    private const int DdlOperation = 5;

    // A LOB change: the row and column (SEL_LOB_LOCATOR), a piece of the value with its length and offset (LOB_WRITE), the
    // new length (LOB_TRIM). Their rows have STATUS 2, "LOB sql_redo not re-executable".
    private const int SelLobLocatorOperation = 9;
    private const int LobWriteOperation = 10;
    private const int LobTrimOperation = 11;
    private const int UnsupportedOperation = 255;

    // Oracle allows at most 1000 columns in a query.
    private const int MaxQueryColumns = 1000;

    // ORA-01284 "file cannot be opened" and ORA-00308 "cannot open archived log": the file is listed but gone from disk.
    private const int OraFileCannotBeOpened = 1284;
    private const int OraCannotOpenArchivedLog = 308;

    // ORA-01307 "no LogMiner session is currently active"
    private const int OraNoLogMinerSession = 1307;

    // ORA-01371 "Complete LogMiner dictionary not found": the files with the definitions are not all there.
    private const int OraDictionaryNotFound = 1371;

    // ORA-00942 "table or view does not exist": also what a login gets for a table it may not read.
    private const int OraTableOrViewDoesNotExist = 942;

    // StartLogMinerAsync's answer when the definitions written into the log can't be used.
    private const long NoDefinitionsInLog = -1;

    // How old the newest definitions in the log may get before the reader writes new ones, and how often it checks. A change
    // read after its table changed shape is read again from the newest definitions before it, through every log file
    // since, so their age bounds that read's cost. They are written before the first copy, then once a day.
    private static readonly TimeSpan DictionaryMaxAge = TimeSpan.FromDays(1);
    private static readonly TimeSpan DictionaryCheckInterval = TimeSpan.FromHours(1);

    // How far the saved starting point trails the live one. A transaction can already be gone from V$TRANSACTION while
    // its commit record is still in memory, not yet in the log file LogMiner reads; a starting point taken at that moment
    // could pass its first change. The log writer flushes at least every 3 seconds, so a starting point 10 seconds old is
    // past that moment. That moment was not caught in testing; the lag is kept because it costs only a re-read of
    // the last 10 seconds of log on each poll.
    private static readonly TimeSpan StartingPointLag = TimeSpan.FromSeconds(10);

    // Unique indexes with each column's nullability (an Oracle unique constraint is enforced by a unique index, so the
    // indexes cover both). Function-based indexes are left out: they list a hidden column, and without it the index
    // would look like a unique key on fewer columns. Columns: schema, table, index name, column, NULLABLE (Y/N).
    private const string SelectNotNullUniqueKeysQuery =
        "SELECT IC.TABLE_OWNER, IC.TABLE_NAME, IC.INDEX_NAME, IC.COLUMN_NAME, C.NULLABLE " +
        "FROM ALL_INDEXES I JOIN ALL_IND_COLUMNS IC ON IC.INDEX_OWNER = I.OWNER AND IC.INDEX_NAME = I.INDEX_NAME " +
        "JOIN ALL_TAB_COLUMNS C ON C.OWNER = IC.TABLE_OWNER AND C.TABLE_NAME = IC.TABLE_NAME AND C.COLUMN_NAME = IC.COLUMN_NAME " +
        "WHERE I.UNIQUENESS = 'UNIQUE' AND I.INDEX_TYPE = 'NORMAL' AND I.TABLE_OWNER = :schema " +
        "ORDER BY IC.TABLE_OWNER, IC.TABLE_NAME, IC.INDEX_NAME, IC.COLUMN_POSITION";

    private readonly HashSet<string> _sourceKeysFetchedSchemas = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<string, List<string>> _sourcePrimaryKeysCache = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<string, Dictionary<string, UniqueKeyAccumulator>> _sourceUniqueKeysCache = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<string, Dictionary<string, string>> _columnTypesCache = new(StringComparer.OrdinalIgnoreCase);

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
        DocumentProcessor.ResetSourceColumnNames();

        await EnsureRedoLogConfiguration(ct);
        await HandleInitialLoad(ct);
        _initialLoadTcs.TrySetResult();
        await ProcessCdcStream(ct);
    }

    /// <summary>
    /// Verifies on every start, as the MySQL reader verifies its binlog settings, that the Oracle server archives its redo
    /// log and logs the full row of every change. Without full-row logging LogMiner gives an update only the columns it
    /// changed; the others, the key among them, would be read as empty and saved that way.
    /// </summary>
    private async Task EnsureRedoLogConfiguration(CancellationToken ct)
    {
        await using var conn = await OpenConnectionAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT LOG_MODE, SUPPLEMENTAL_LOG_DATA_MIN, SUPPLEMENTAL_LOG_DATA_ALL FROM V$DATABASE";
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct) == false)
            throw new InvalidOperationException("Could not read the Oracle database settings (V$DATABASE returned no row).");

        // the same conditions and messages as the source check
        var problems = CdcSinkSourceVerifier.FindOracleLogSettingProblems(reader.GetString(0), reader.GetString(1), reader.GetString(2));
        if (problems.Count > 0)
            throw new InvalidOperationException(string.Join(Environment.NewLine, problems));
    }

    /// <summary>
    /// Polls the redo log with LogMiner. Each poll reads every saved transaction from the starting point on, whole and in
    /// commit order, and passes on the ones not applied yet.
    ///
    /// <para><b>Starting point:</b> the one number saved (the checkpoint) is where reading starts, the earliest point a
    /// transaction not applied yet can start at. After each poll it moves to the latest starting point taken at least
    /// <see cref="StartingPointLag"/> before that poll's read began (<see cref="NextStartingPoint"/>), so a transaction
    /// that stays open keeps it back, and each poll reads that transaction's later neighbours again. In memory, the
    /// reader keeps the transactions it applied since the starting point (id and commit SCN) and skips them when they
    /// come again. After a restart that memory is empty, so the transactions saved after the starting point are applied
    /// again, as upserts.</para>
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

        // One connection stays in the customer's database, for the starting points and the table definitions; the other
        // reads the log at the server level.
        await using var databaseConnection = await OpenConnectionAsync(ct);
        var containerName = await ReadContainerNameAsync(databaseConnection, ct);
        // a table change after this SCN is not in the columns read next (see ReadMinedChangesAsync)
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

            // the time is taken after the read, so a starting point never counts as older than it is (see StartingPointLag)
            var startingPoint = await ReadStartingPointAsync(databaseConnection, ct);
            startingPoints.Enqueue((Database.Time.GetUtcNow(), startingPoint));
            LastActivityTime = Database.Time.GetUtcNow();

            if (Database.Time.GetUtcNow() >= nextDictionaryCheck)
            {
                await EnsureRecentDictionaryAsync(miningConnection, ct);
                nextDictionaryCheck = Database.Time.GetUtcNow() + DictionaryCheckInterval;
            }

            // Read with the current definitions.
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
                // A change written before its table changed shape, which today's definitions don't fit ("Dictionary
                // Mismatch"): read the same range again with the definitions written into the log. When none are left
                // for it, read it again with today's definitions. Either way this second read runs to the end of the
                // range, and a change that still does not fit is recorded and skipped, so the starting point can move.
                // the starting point moves by the read that runs to the end of the range, so its start is the one that counts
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

            ReportUndecodableCounts(pass);

            var next = NextStartingPoint(startingPoints, readStartedAt, readFrom);
            if (next > readFrom)
            {
                readFrom = next;
                // a transaction saved before the starting point is not read again
                applied.RemoveWhere(t => t.CommitScn < next);
                yield return new CdcEvent(CdcEventType.TransactionCommit, null, readFrom.ToString(CultureInfo.InvariantCulture));
            }
        }
    }

    /// <summary>
    /// The starting point a finished read may move to: the latest one taken at least <see cref="StartingPointLag"/>
    /// before that read began. The time counts from the read's start, not its end: a read that lasts longer than the lag
    /// must not use the starting point taken just before it, because a transaction saved a moment earlier may not have
    /// been in the log file yet when the read looked. The starting points it passes are removed from the queue.
    /// </summary>
    internal static long NextStartingPoint(Queue<(DateTime TakenAt, long Scn)> startingPoints, DateTime readStartedAt, long readFrom)
    {
        var next = readFrom;
        while (startingPoints.Count > 0 && readStartedAt - startingPoints.Peek().TakenAt >= StartingPointLag)
            next = Math.Max(next, startingPoints.Dequeue().Scn);

        return next;
    }

    /// <summary>What one read of the log needs, and what it found.</summary>
    private sealed class MiningPass
    {
        public MiningQuery Query;

        public Dictionary<(string Schema, string Table), LiveTable> TablesByName;

        /// <summary>Transactions already applied (id, commit SCN), shared by every read.</summary>
        public HashSet<(string Xid, long CommitScn)> Applied;

        /// <summary>
        /// The SCN this read starts from, as text. Every commit event of the read carries it, not the transaction's own
        /// commit SCN: a transaction that began before another one's commit and is saved after it comes later in the
        /// log, so a restart must read from the read's start again. The saved number moves on only when
        /// <see cref="NextStartingPoint"/> gives a newer starting point.
        /// </summary>
        public string Checkpoint;

        /// <summary>The connection in the customer's database, to look at a table that changed.</summary>
        public DbConnection DatabaseConnection;

        /// <summary>The SCN at which the reader read the tables' columns.</summary>
        public long DefinitionsReadAt;

        /// <summary>
        /// True on the second read of a range: a change that still does not fit the definitions is recorded and skipped.
        /// On the first read it stops the read instead (<see cref="StoppedAtMismatch"/>).
        /// </summary>
        public bool SkipChangesThatDoNotFit;

        /// <summary>Added to the error of a change skipped on the second read, when it says more than LogMiner's own note.</summary>
        public string WhyNotDecoded;

        /// <summary>Set when a change did not fit today's definitions; the read stopped before its transaction.</summary>
        public bool StoppedAtMismatch;

        /// <summary>How many changes of each table this poll skipped because LogMiner could not decode them.</summary>
        public readonly Dictionary<LiveTable, int> Undecodable = new();
    }

    /// <summary>
    /// Reads the started LogMiner session. Each transaction not applied yet is held until it ends, then becomes its rows'
    /// events and a commit. So on a poll's first read a transaction that turns out not to fit today's definitions is never
    /// passed on in part (the read stops there and sets <see cref="MiningPass.StoppedAtMismatch"/>), and a LOB value the
    /// log leaves incomplete is read from the table before its row is passed on.
    /// </summary>
    private async IAsyncEnumerable<CdcEvent> ReadMinedChangesAsync(OracleConnection conn, MiningPass pass, [EnumeratorCancellation] CancellationToken ct)
    {
        await using var cmd = (OracleCommand)conn.CreateCommand();
        cmd.BindByName = true;
        cmd.CommandText = pass.Query.Sql;
        foreach (var (name, value) in pass.Query.Parameters)
            AddParameter(cmd, name, value);

        await using var reader = await cmd.ExecuteReaderAsync(ct);

        // The rows of one transaction come together, and the transactions in commit order (COMMITTED_DATA_ONLY), so the
        // query has no ORDER BY; a new id or commit SCN starts the next one.
        var changes = new List<RowChange>();
        // for a table with LOB columns: the newest change of each row in this transaction, which a LOB row that follows writes to
        var lobChanges = new Dictionary<(LiveTable Table, string Key), RowChange>();
        LobTarget lobTarget = null;
        var continued = new StringBuilder();
        string currentXid = null;
        long currentCommitScn = 0;
        var applying = false;

        while (await reader.ReadAsync(ct))
        {
            var xid = reader.GetString(0);
            var commitScn = reader.GetInt64(1);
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

            // A row whose SQL text passes 4,000 characters comes as several rows, CSF 1 on all but the last, each with the
            // same values: only the last is read, with the text joined.
            var redo = reader.IsDBNull(8) ? null : reader.GetString(8);
            if (reader.GetInt32(7) != 0)
            {
                continued.Append(redo);
                continue;
            }

            if (continued.Length > 0)
            {
                redo = continued.Append(redo).ToString();
                continued.Clear();
            }

            var table = pass.TablesByName[(reader.GetString(3), reader.GetString(4))];
            var operation = reader.GetInt32(2);
            var info = reader.IsDBNull(5) ? null : reader.GetString(5);

            if (operation == DdlOperation)
            {
                // A change to the table itself. One the columns read at start already show is nothing new.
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
                // a LOB change; ignored for a table whose LOB columns the task does not map
                if (table.HasLobs == false)
                    continue;

                if (operation == SelLobLocatorOperation)
                    lobTarget = FindLobTarget(table, redo, changes, lobChanges, pass, xid, commitScn);
                else if (lobTarget != null)
                    ApplyLobPiece(lobTarget, operation, redo);
                continue;
            }

            if (reader.GetInt32(6) != 0)
            {
                // Not decoded: with today's definitions, a change written before its table changed shape comes back as
                // STATUS 2, "Dictionary Mismatch", with no values.
                if (pass.SkipChangesThatDoNotFit == false)
                {
                    ReleaseChanges(changes);
                    pass.Applied.Remove((xid, commitScn));
                    pass.StoppedAtMismatch = true;
                    yield break;
                }

                ReportUndecodableChange(pass, table, xid, commitScn, pass.WhyNotDecoded == null ? info : $"{info ?? "Not decoded"}: {pass.WhyNotDecoded}");
                continue;
            }

            var values = ReadMinedValues(reader, table, pass.Query.NewValuesOrdinal);
            // the row before the update matters only to an embedded mapping (moving to another parent)
            var oldValues = operation == UpdateOperation && table.HasEmbedded ? ReadMinedValues(reader, table, pass.Query.OldValuesOrdinal) : null;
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

    /// <summary>One row's change in a transaction, held until the transaction ends.</summary>
    private sealed class RowChange
    {
        public LiveTable Table;

        public int Operation;

        public object[] Values;

        public object[] OldValues;

        /// <summary>For a table with LOB columns: each LOB column's value as the log gives it (<see cref="LiveTable.LobPositions"/> order).</summary>
        public OracleLobValue[] Lobs;

        /// <summary>A change to LOB values alone: the log gives none of the row's other values.</summary>
        public bool OnlyLobs;

        /// <summary>
        /// The row's key as <see cref="KeyOf"/> writes it. Set only for a table with LOB columns, where it matches a LOB
        /// row to its change and reads the row from the table.
        /// </summary>
        public string KeyString;
    }

    /// <summary>The row and LOB column the LOB rows that follow a SEL_LOB_LOCATOR write to.</summary>
    private sealed record LobTarget(RowChange Change, int Position);

    /// <summary>
    /// One decoded row as a change. For a table with LOB columns it also gets the row's key and the LOB values its SQL
    /// text sets. A delete needs neither: the log gives no LOB value for a deleted row, so its LOB columns stay null.
    /// </summary>
    private RowChange NewRowChange(LiveTable table, int operation, object[] values, object[] oldValues, string redo)
    {
        var change = new RowChange { Table = table, Operation = operation, Values = values, OldValues = oldValues };
        if (table.HasLobs == false || operation == DeleteOperation)
            return change;

        change.Lobs = NewLobValues(table);
        change.KeyString = KeyOf(table, values);

        // The LOB values the insert or update sets in its SQL text: an insert's EMPTY_CLOB(), then usually an update with
        // the value, NULL or EMPTY_CLOB(). A LOB column the text leaves out stays unknown.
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
    /// A SEL_LOB_LOCATOR row. It names a LOB column and the row (its WHERE lists the non-LOB columns as literals), and
    /// the LOB_WRITE and LOB_TRIM rows after it change that value. Returns where they write: the row's newest change in
    /// this transaction (<paramref name="lobChanges"/>), or, when the transaction has no insert or update of that row
    /// (a large LOB replaced, an append), a change of its own, whose other values come from the table. Null for a
    /// column the task does not map, and for a row whose text cannot be read.
    /// </summary>
    private LobTarget FindLobTarget(LiveTable table, string redo, List<RowChange> changes, Dictionary<(LiveTable Table, string Key), RowChange> lobChanges,
        MiningPass pass, string xid, long commitScn)
    {
        if (redo == null || OracleRedoText.Locator(redo) is not { } locator)
            return Unreadable("the LOB row's SQL text could not be read");

        var (column, where) = locator;

        var p = FindLobPosition(table, column);
        if (p < 0)
            return null; // a LOB column the task does not map

        // the row's key, read as MINE_VALUE's text is read (same session formats), so it matches the insert or update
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

            key[table.UsedColumns[k]] = text == null ? null : ParseMinedValue(text, table.UsedKinds[k], name);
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

    /// <summary>A LOB_WRITE or LOB_TRIM row: changes the value its SEL_LOB_LOCATOR row named.</summary>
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
    /// The end of a transaction: rows whose LOB values the log leaves out (an update of another column, an append, a LOB
    /// changed alone) are read from the table by their key, then every change becomes its events, in order.
    /// The row is read as it is now, which can be newer than this transaction: the later transaction's own change comes
    /// after it in the log and brings the document to that state, and a row deleted since is skipped, its delete being
    /// later in the log too.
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
                    // gone from the table: a later change in the log deletes it
                    if (Logger.IsInfoEnabled)
                        Logger.Info($"[{Name}] Skipped a LOB change of table {table.TableInfo.FullName}: no row with the key " +
                                    $"'{change.KeyString.TrimEnd(KeySeparator).Replace(KeySeparator, ',')}' is in the table.");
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
    /// Reads rows from the customer's table by their key, 100 keys per query: well under Oracle's limit of 1,000
    /// values in an IN list, and about 2.5 times faster than a query per row when measured. Values go through
    /// <see cref="ConvertInitialLoadValue"/>, as in the first copy.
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
                    AddParameter(cmd, $"k{i}_{j}", keys[i].Values[table.UsedColumns[table.KeyPositions[j]]]);
                }
                sb.Append(keyColumns.Length == 1 ? "" : ")");
            }
            cmd.CommandText = sb.Append(')').ToString();

            await using var reader = (OracleDataReader)await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var row = new object[table.ColumnNames.Length];
                for (var k = 0; k < table.UsedColumns.Length; k++)
                    row[table.UsedColumns[k]] = reader.IsDBNull(k) ? null : ConvertInitialLoadValue(reader, k, table.TableInfo);
                rows[(table, KeyOf(table, row))] = row;
            }
        }
    }

    // Ends each key column's value in KeyOf's string, so two keys cannot run together ("1", "23" against "12", "3").
    private const char KeySeparator = '\u001F';

    /// <summary>
    /// A row's key as one string, from the values as the reader holds them: MINE_VALUE's text and a fetched row settle on
    /// the same .NET values, so the same row gives the same string. A NULL is written as the character 0, which no
    /// value's text holds.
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
    /// After a change to a mapped table's definition (DDL). A column the reader reads that is gone, or a column name over
    /// 30 bytes (which LogMiner can't read), cannot be followed: the reader stops, and restarts to read the table's columns
    /// again. A column of another type is followed in place: the rows after the change are read as the new type and the
    /// reader goes on, as the PostgreSQL reader does. When the stored value changes shape with the type (a whole number
    /// becomes a decimal number, a number becomes text), a warning names the column and both types. The types compared
    /// are the one the reader last read and the one the catalog shows now, so changes made in quick succession are
    /// followed, and reported, as one.
    /// </summary>
    private async Task FollowTableChangeAsync(DbConnection conn, LiveTable table, long scn, CancellationToken ct)
    {
        var now = await ReadCatalogColumnsAsync(conn, table.TableInfo.Schema, table.TableInfo.TableName, ct);

        // no column at all: the catalog no longer shows the table to this login under its name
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
                // a column read only for a patch script: the script finds it empty from here on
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

        // the driver's view of the changed columns, asked the way ResolveLiveTablesAsync asks it
        await using var probe = conn.CreateCommand();
        probe.CommandText = $"SELECT * FROM {CommandBuilder.QuoteIdentifier(table.TableInfo.Schema)}.{CommandBuilder.QuoteIdentifier(table.TableInfo.TableName)} WHERE 1 = 0";
        await using var columns = (OracleDataReader)await probe.ExecuteReaderAsync(ct);

        foreach (var k in changed)
        {
            var name = table.ColumnNames[table.UsedColumns[k]];
            var (dataType, isVirtual, type) = now[name];
            var oldKind = table.UsedKinds[k];
            var newKind = ChooseMinedValueKind(columns, columns.GetOrdinal(name), dataType, isVirtual, out _);

            // A type the log can't give, or a column that became or stopped being a LOB (a LOB has its own place in the
            // query): the restart reads the table's columns again and reports what it finds.
            if (newKind == null || IsLob(newKind.Value) != IsLob(oldKind))
                throw RestartAfterTableChange(table, scn, $"mapped column '{name}' changed from {table.UsedTypes[k]} to {type}");

            var message = $"[{Name}] The type of source column '{name}' of table {table.TableInfo.FullName} was changed from {table.UsedTypes[k]} to {type}.";
            if (Describe(newKind.Value) != Describe(oldKind))
            {
                message += $" Its values were stored as {Describe(oldKind)} and are stored as {Describe(newKind.Value)} from this change on.";
                if (Logger.IsWarnEnabled)
                    Logger.Warn(message);

                Database.NotificationCenter.Add(AlertRaised.Create(
                    Database.Name,
                    Tag,
                    message,
                    AlertReason.CdcSink_Warning,
                    NotificationSeverity.Warning,
                    key: $"{Tag}/{Name}/column-type-changed/{table.TableInfo.FullName}/{name}"));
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

    /// <summary>
    /// A table's columns as the catalog shows them now, by name: the type's name, whether Oracle computes the column on
    /// read (a virtual column), and the type as <see cref="TypeOf"/> writes it. Empty when the login sees no such table.
    /// </summary>
    private static async Task<Dictionary<string, (string DataType, bool IsVirtual, string Type)>> ReadCatalogColumnsAsync(
        DbConnection conn, string schema, string tableName, CancellationToken ct)
    {
        var columns = new Dictionary<string, (string DataType, bool IsVirtual, string Type)>(StringComparer.Ordinal);
        await using var cmd = (OracleCommand)conn.CreateCommand();
        cmd.BindByName = true;
        cmd.CommandText = SelectCatalogColumnsQuery;
        AddParameter(cmd, "schema", schema);
        AddParameter(cmd, "tableName", tableName);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            columns[reader.GetString(0)] = (reader.GetString(1), reader.GetString(2) == "YES", TypeOf(reader));

        return columns;
    }

    /// <summary>A column's type as the catalog query gives it: "NUMBER(10,0)", "VARCHAR2", "TIMESTAMP(6)".</summary>
    private static string TypeOf(DbDataReader catalogRow)
    {
        var type = catalogRow.GetString(1);
        if (catalogRow.IsDBNull(3))
            return type;
        return catalogRow.IsDBNull(4)
            ? $"{type}({catalogRow.GetValue(3)})"
            : $"{type}({catalogRow.GetValue(3)},{catalogRow.GetValue(4)})";
    }

    /// <summary>
    /// Whether new definitions are due: none are in the log (no age), or the newest are <see cref="DictionaryMaxAge"/> old.
    /// </summary>
    internal static bool NeedsNewDefinitions(double? ageInSeconds) => ageInSeconds == null || ageInSeconds >= DictionaryMaxAge.TotalSeconds;

    /// <summary>
    /// Writes the tables' definitions into the log when the newest ones there are more than a day old, or missing. Any
    /// definitions in the log will do, whoever wrote them.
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

        await using (var cmd = rootConnection.CreateCommand())
        {
            cmd.CommandText = BuildDictionarySql;
            await cmd.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>
    /// Where streaming starts after the first copy. Oracle writes a change to the redo log when it is made, not when it is
    /// committed, so a transaction open now can have changes logged before the current SCN that the copy cannot see (not
    /// committed yet) and that a stream starting at the current SCN would miss. Starting at the first change of the oldest
    /// open transaction keeps them; the few changes the copy already has are applied again, as upserts,
    /// which is harmless. Read from inside the PDB, V$TRANSACTION lists that database's open transactions.
    /// </summary>
    protected override async Task<string> ReadCurrentCheckpointAsync(CancellationToken ct)
    {
        // Definitions in the log first, so some are there before the starting point: a change after it, read after its
        // table changed shape, decodes with them.
        await using (var rootConnection = await OpenMiningConnectionAsync(ct))
            await EnsureRecentDictionaryAsync(rootConnection, ct);

        return await ReadStartingPointCheckpointAsync(ct);
    }

    /// <summary>
    /// The starting point alone, with nothing written into the log: what a dry run reads (it throws the starting point away).
    /// </summary>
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
    /// Oracle uses a polling model, like SQL Server: the redo log is read every <c>CdcSink.Oracle.PollIntervalInSec</c>
    /// (default 1s), and LastActivityTime is updated on every poll, even when there are no changes. If it goes stale, the
    /// poll loop has stopped.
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
        // Allow 3x the poll interval before flagging, as SQL Server does: GC pauses and transient delays in the poll loop.
        if (silentFor > TimeSpan.FromTicks(pollInterval.Ticks * 3))
        {
            issue = $"No poll activity for {silentFor.TotalSeconds:F0}s " +
                    $"(expected every {pollInterval.TotalSeconds:F0}s). " +
                    "The CDC polling loop may have stopped.";
            return false;
        }

        return true;
    }

    /// <summary>
    /// Adds the redo log files from <paramref name="readFrom"/> on and starts LogMiner. Missing files are handled as SQL
    /// Server handles purged change rows: the error is recorded and reading goes on after them. Returns where the read
    /// starts, which is later than <paramref name="readFrom"/> only after missing files.
    /// <para>With <paramref name="withLogDefinitions"/>, the files start at the newest definitions written into the log
    /// at or before <paramref name="readFrom"/>: LogMiner needs every file from there on to follow each table's changes up
    /// to the starting point. Returns <see cref="NoDefinitionsInLog"/> when none are left
    /// or a file between them and the starting point is missing.</para>
    /// <para>After <see cref="NoDefinitionsInLog"/> no LogMiner session is left open. After any other return the session
    /// is started, and the caller ends it when it has read (<see cref="EndLogMinerAsync"/>). When this throws, the retry
    /// closes the connection, which ends the session.</para>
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
            foreach (var (name, firstScn) in files)
            {
                try
                {
                    await using var cmd = conn.CreateCommand();
                    cmd.CommandText = added == 0 ? AddFirstLogFileSql : AddLogFileSql;
                    AddParameter(cmd, "name", name);
                    await cmd.ExecuteNonQueryAsync(ct);
                    added++;
                    lowest = Math.Min(lowest, firstScn);
                }
                catch (OracleException e) when (e.Number is OraFileCannotBeOpened or OraCannotOpenArchivedLog)
                {
                    // listed in V$ARCHIVED_LOG but deleted from disk without RMAN: left out, so it shows below as missing
                    if (Logger.IsWarnEnabled)
                        Logger.Warn($"[{Name}] Redo log file '{name}' is listed but cannot be opened; it is read as missing.", e);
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

                // the files with the changes from readFrom on were deleted before they were read
                // (LogMiner would refuse with ORA-01291 "missing log file")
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

            // a file missing in the middle: what comes before it is skipped too, so the changes are applied in order
            ReportMissingLogs(readFrom, missingUpTo);
            readFrom = missingUpTo;
            filesFrom = missingUpTo;
        }
    }

    /// <summary>
    /// The redo log files that hold changes from <paramref name="readFrom"/> on, one name per thread and sequence number,
    /// in order, each with its first SCN. Asked again, up to twice, when the sequence numbers have a gap: the archived
    /// and the online files are not listed at one instant, so a file archived in between can be in neither list.
    /// </summary>
    private async Task<List<(string Name, long FirstScn)>> ListLogFilesAsync(OracleConnection conn, long readFrom, CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            var files = new List<(string Name, long FirstScn)>();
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
                        continue; // listed both as archived and as online: archived while the list was read

                    if (thread == lastThread && sequence != lastSequence + 1)
                        inSequence = false;

                    lastThread = thread;
                    lastSequence = sequence;
                    files.Add((reader.GetString(0), reader.GetInt64(1)));
                }
            }

            // V$ARCHIVED_LOG and V$LOG are not read at one instant, so a file archived in between is in neither list. A
            // gap in the sequence numbers that is gone on a second look was that, not a missing file.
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
    /// A change LogMiner could not decode is skipped. The first one of a table in a poll is logged and stored as a task
    /// error; the others are counted, and <see cref="ReportUndecodableCounts"/> stores one line with their number when the
    /// poll's reading ends. A batch job can leave very many such rows, and each stored error is a write of its own.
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
            // runs in a finally: keep the error that got here; closing the connection ends LogMiner anyway
            if (Logger.IsWarnEnabled)
                Logger.Warn($"[{Name}] Failed to end the LogMiner session.", e);
        }
    }

    /// <summary>How the text MINE_VALUE returns for a column becomes the value the first copy gives for it.</summary>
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

        /// <summary>CLOB, NCLOB: never asked of MINE_VALUE (it fails on them, ORA-00902); see <see cref="OracleLobValue"/>.</summary>
        Clob,

        /// <summary>BLOB, the same as <see cref="Clob"/>.</summary>
        Blob
    }

    /// <summary>
    /// A mapped source table as the live reader reads it, resolved once at start. Three numberings are used with it:
    /// a column index (the column's place in SELECT * and in every values array, see <see cref="ColumnNames"/>), a used
    /// position (its place in <see cref="UsedColumns"/>, which is also the order of the value columns in the mining
    /// query), and a LOB position (its place in <see cref="LobPositions"/>, the order of <see cref="RowChange.Lobs"/>).
    /// </summary>
    private sealed class LiveTable
    {
        public CdcSinkConfiguration.TableInfo TableInfo;

        /// <summary>
        /// Every processor this source table feeds: a root collection and embedded arrays. All share the same source
        /// columns; index 0 is the one the values arrays are rented from. A row is read once and handed to all of them.
        /// </summary>
        public IReadOnlyList<CdcSinkTableProcessor> Processors;

        /// <summary>True when at least one processor is embedded: only then does an update need the row before it.</summary>
        public bool HasEmbedded;

        /// <summary>Every column, in SELECT * order: the positional layout of the values arrays, as in the first copy.</summary>
        public string[] ColumnNames;

        /// <summary>The columns some processor reads (indexes into <see cref="ColumnNames"/>), the only ones mined.</summary>
        public int[] UsedColumns;

        /// <summary>How each used column's text becomes its value, by used position.</summary>
        public MinedValueKind[] UsedKinds;

        /// <summary>Each used column's type at start, as <see cref="TypeOf"/> writes it, to notice a later change.</summary>
        public string[] UsedTypes;

        /// <summary>True for a used column no mapping needs: it is read only so that a patch script finds it in $row.</summary>
        public bool[] ReadForScriptOnly;

        /// <summary>The positions in <see cref="UsedColumns"/> of the CLOB, NCLOB and BLOB columns (none: empty).</summary>
        public int[] LobPositions;

        /// <summary>
        /// For a table with LOB columns: the positions in <see cref="UsedColumns"/> of the source table's key (the one the
        /// first copy pages by), to match a LOB change to its row and to read a row the log leaves incomplete.
        /// </summary>
        public int[] KeyPositions;

        public bool HasLobs => LobPositions.Length > 0;
    }

    /// <summary>
    /// Each mapped table as the live reader reads it, resolved once at start. For every table: its columns and the kind
    /// of value each gives (as the first copy reads them); a name LogMiner cannot read stops the task; then the columns
    /// that are read from the log, which are the ones a mapping, an attachment or a join needs, every readable column
    /// when the table has a patch script, and the table's key when it has a mapped CLOB, NCLOB or BLOB.
    /// </summary>
    private async Task<List<LiveTable>> ResolveLiveTablesAsync(DbConnection conn, CancellationToken ct)
    {
        var result = new List<LiveTable>();
        foreach (var tableInfo in Configuration.CollectAllTablesFlat(_defaultSchema))
        {
            // what LogMiner can give: each column's type name and whether it is virtual
            var catalog = await ReadCatalogColumnsAsync(conn, tableInfo.Schema, tableInfo.TableName, ct);

            // The columns as the first copy reads them (SELECT *), with the driver's types, which decide each value's .NET
            // type there. Choosing the same way here gives the same value both ways (the driver reads NUMBER(5,-2) as
            // Int32 and FLOAT(10) as Double, which no rule on the catalog's numbers would).
            string[] names;
            MinedValueKind?[] kinds;
            string[] problems;
            await using (var cmd = conn.CreateCommand())
            {
                cmd.CommandText = $"SELECT * FROM {CommandBuilder.QuoteIdentifier(tableInfo.Schema)}.{CommandBuilder.QuoteIdentifier(tableInfo.TableName)} WHERE 1 = 0";
                await using var reader = (OracleDataReader)await cmd.ExecuteReaderAsync(ct);
                names = new string[reader.FieldCount];
                kinds = new MinedValueKind?[reader.FieldCount];
                problems = new string[reader.FieldCount];
                for (var i = 0; i < reader.FieldCount; i++)
                {
                    names[i] = reader.GetName(i);
                    var (dataType, isVirtual, _) = catalog.GetValueOrDefault(names[i], ("UNKNOWN", false, "UNKNOWN"));
                    kinds[i] = ChooseMinedValueKind(reader, i, dataType, isVirtual, out problems[i]);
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
                throw new CdcSinkFaultedException($"Table {tableInfo.FullName}: {longName} Remove the table from the CDC Sink mapping.");

            DocumentProcessor.SetSourceColumnNames(tableInfo.Schema, tableInfo.TableName, names);
            var processors = DocumentProcessor.GetProcessors(tableInfo.Schema, tableInfo.TableName);

            var used = new bool[names.Length];
            var hasPatchScript = false;
            for (var p = 0; p < processors.Count; p++)
            {
                var processor = processors[p];
                MarkUsed(used, processor.PrimaryKeyIndices);
                MarkUsed(used, processor.ColumnMappingIndices);
                MarkUsed(used, processor.AttachmentColumnIndices);
                MarkUsed(used, processor.RootJoinIndices);
                if (processor.LinkedTableJoinIndices != null)
                {
                    foreach (var joinIndices in processor.LinkedTableJoinIndices)
                        MarkUsed(used, joinIndices);
                }

                // A table embedded more than one level down is placed by each level's join columns, taken from its own
                // row (an employee is put in its department by the employee's DEPT_ID), whether the mapping saves them or not.
                if (processor.PathFromRoot != null)
                {
                    foreach (var segment in processor.PathFromRoot)
                    {
                        foreach (var joinColumn in segment.JoinMapping.Keys)
                            MarkUsedByName(used, names, joinColumn);
                    }
                }

                hasPatchScript |= HasPatchScript(processor);
            }

            // A patch script can read any column of the row ($row), as it can in the first copy and with the other
            // databases, whose change events carry the whole row. So for a table with a script, read every column
            // LogMiner gives as a value. A CLOB, NCLOB or BLOB is read only when the mapping uses it: rebuilding one
            // costs a read of the row from the table on most changes. An unmapped one stays empty for the script, like
            // a column LogMiner cannot give.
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

            // A table with LOB columns also needs its key read from the log: the log often leaves a LOB value out, and
            // the reader then reads the row from the table by that key.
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
                        $"Column '{names[i]}' of table {tableInfo.FullName} {problems[i]}. Remove the column from the CDC Sink mapping.");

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

        static void MarkUsed(bool[] used, int[] indices)
        {
            if (indices == null)
                return;
            foreach (var index in indices)
                used[index] = true;
        }

        // a join column of an upper level that this table's row does not carry is left to the shared code to report
        static void MarkUsedByName(bool[] used, string[] names, string column)
        {
            for (var i = 0; i < names.Length; i++)
            {
                if (string.Equals(names[i], column, StringComparison.OrdinalIgnoreCase))
                {
                    used[i] = true;
                    return;
                }
            }
        }

        static bool HasPatchScript(CdcSinkTableProcessor processor)
        {
            if (processor.IsRoot)
                return processor.RootConfig.Patch != null || processor.RootConfig.OnDelete?.Patch != null;

            return processor.EmbeddedConfig.Patch != null || processor.EmbeddedConfig.OnDelete?.Patch != null;
        }
    }

    /// <summary>
    /// The same choices as <see cref="ConvertInitialLoadValue"/>, made once per column, for the types MINE_VALUE can give.
    /// </summary>
    private static MinedValueKind? ChooseMinedValueKind(OracleDataReader reader, int ordinal, string dataType, bool isVirtual, out string problem)
    {
        problem = null;
        if (isVirtual)
        {
            problem = "is a virtual column: Oracle computes it when it is read and does not write it to the redo log";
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

        // The driver shows LONG and ROWID as strings too, and LONG RAW as bytes; MINE_VALUE reads neither, so go by the
        // catalog's type name.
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
    /// One query for every mapped table, so each poll reads the log once. Value column k holds the k-th used column of
    /// whichever table the row belongs to. A value comes from the row after the change when it is there, otherwise from
    /// the row before it: a delete has only the row before, and with database-wide full-row logging an update has every
    /// column in both. Column paths are quoted: unquoted, a mixed-case name returns an
    /// empty value, with no error.
    /// </summary>
    private static MiningQuery BuildMiningQuery(List<LiveTable> tables, string containerName)
    {
        var parameters = new List<(string Name, object Value)> { ("pdb", containerName) };
        var newValueCount = 0;
        var oldValueCount = 0;
        for (var t = 0; t < tables.Count; t++)
        {
            var table = tables[t];
            parameters.Add(($"o{t}", table.TableInfo.Schema));
            parameters.Add(($"t{t}", table.TableInfo.TableName));
            for (var k = 0; k < table.UsedColumns.Length; k++)
                parameters.Add(($"c{t}_{k}", $"\"{table.TableInfo.Schema}\".\"{table.TableInfo.TableName}\".\"{table.ColumnNames[table.UsedColumns[k]]}\""));

            newValueCount = Math.Max(newValueCount, table.UsedColumns.Length);
            if (table.HasEmbedded)
                oldValueCount = Math.Max(oldValueCount, table.UsedColumns.Length);
        }

        if (FirstMinedValueOrdinal + newValueCount + oldValueCount > MaxQueryColumns)
            throw new CdcSinkFaultedException(
                $"The mapped tables need {newValueCount + oldValueCount} value columns in one LogMiner query, over Oracle's limit of {MaxQueryColumns}. " +
                "Map fewer columns of the widest table, or remove its patch script: a table with a patch script is read whole.");

        // A change to a table itself (DDL) has no COMMIT_SCN; its own SCN stands in.
        var sb = new StringBuilder("SELECT RAWTOHEX(XID), NVL(COMMIT_SCN, SCN), OPERATION_CODE, SEG_OWNER, TABLE_NAME, INFO, STATUS, CSF");

        // The SQL text, only for the rows of tables with LOB columns that the LOB reading parses: an insert and an update
        // (the LOB values they set) and the LOB rows themselves.
        var lobTables = new List<string>();
        for (var t = 0; t < tables.Count; t++)
        {
            if (tables[t].HasLobs)
                lobTables.Add($"(:o{t}, :t{t})");
        }
        sb.Append(lobTables.Count == 0
            ? ", NULL"
            : $", CASE WHEN OPERATION_CODE IN ({InsertOperation}, {UpdateOperation}, {SelLobLocatorOperation}, {LobWriteOperation}, {LobTrimOperation}) " +
              $"AND (SEG_OWNER, TABLE_NAME) IN ({string.Join(", ", lobTables)}) THEN SQL_REDO END");

        for (var k = 0; k < newValueCount; k++)
        {
            var branches = new StringBuilder();
            for (var t = 0; t < tables.Count; t++)
            {
                // MINE_VALUE and COLUMN_PRESENT fail on a LOB column (ORA-00902): its value stays NULL here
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

    // a value column no table fills (a LOB column, which MINE_VALUE can't read) is NULL: an empty CASE is invalid (ORA-00904)
    private static void AppendValueColumn(StringBuilder sb, StringBuilder branches)
    {
        if (branches.Length == 0)
            sb.Append(", NULL");
        else
            sb.Append(", CASE").Append(branches).Append(" END");
    }

    /// <summary>
    /// One row's values as the first copy would hold them, each at its column index. Only the used columns are filled:
    /// a NULL, a column that is not read and a LOB column (filled later, by <see cref="FinishTransactionAsync"/>) are
    /// all null. <paramref name="firstOrdinal"/> is the query's first value column, for the row after the change
    /// (<see cref="MiningQuery.NewValuesOrdinal"/>) or before it (<see cref="MiningQuery.OldValuesOrdinal"/>).
    /// </summary>
    private static object[] ReadMinedValues(DbDataReader reader, LiveTable table, int firstOrdinal)
    {
        var values = table.Processors[0].RentValues();
        for (var k = 0; k < table.UsedColumns.Length; k++)
        {
            var ordinal = firstOrdinal + k;
            if (reader.IsDBNull(ordinal))
                continue;

            var column = table.UsedColumns[k];
            values[column] = ParseMinedValue(reader.GetString(ordinal), table.UsedKinds[k], table.ColumnNames[column]);
        }

        return values;
    }

    /// <summary>
    /// Turns MINE_VALUE's text into the value <see cref="ConvertInitialLoadValue"/> gives for the same column, in the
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
                // "2026-12-14 10:11:12.123456000 +02:00" (a region name such as Europe/Paris comes as its offset): to UTC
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
                // CHAR keeps its padding, as in the first copy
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
                // "+01-02": in months, as the driver gives it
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

    /// <summary>"2026-12-14 10:11:12" (DATE) or "2026-12-14 10:11:12.123456789" (TIMESTAMP, always 9 fraction digits).</summary>
    private static DateTime ParseMinedDateTime(string text)
    {
        var value = DateTime.ParseExact(text.AsSpan(0, 19), "yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture, DateTimeStyles.None);
        return text.Length > 20 ? value.AddTicks(FractionToTicks(text.AsSpan(20))) : value;
    }

    /// <summary>
    /// Fraction digits to ticks of 100 ns: the first 7 digits, the rest cut, as the driver does for the first copy.
    /// </summary>
    private static long FractionToTicks(ReadOnlySpan<char> digits)
    {
        long ticks = 0;
        for (var i = 0; i < 7; i++)
            ticks = ticks * 10 + (i < digits.Length ? digits[i] - '0' : 0);
        return ticks;
    }

    /// <summary>
    /// MINE_VALUE's text of a NUMBER: "[-]digits[.digits]", with a leading point for a fraction (".3333"), and with an
    /// exponent for very large or very small values ("1.0E+125"). OracleDecimal's own parsing fails on 40 significant
    /// digits and on the exponent, so keep at most 38 significant digits and apply the exponent with Shift. Cutting rather
    /// than rounding changes nothing after <see cref="ToDecimal"/> rounds to 28 digits, half up.
    /// </summary>
    internal static OracleDecimal ParseOracleNumber(string text)
    {
        var e = text.IndexOfAny(['E', 'e']);
        var mantissa = e < 0 ? text : text.Substring(0, e);
        var exponent = e < 0 ? 0 : int.Parse(text.AsSpan(e + 1), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);

        var sb = new StringBuilder(mantissa.Length + 1);
        var significant = 0;
        var pastPoint = false;
        foreach (var ch in mantissa)
        {
            if (ch == '-')
            {
                sb.Append(ch);
                continue;
            }

            if (ch == '.')
            {
                if (sb.Length == 0 || sb[^1] == '-')
                    sb.Append('0');
                sb.Append('.');
                pastPoint = true;
                continue;
            }

            if (significant > 0 || ch != '0')
                significant++;

            if (significant <= 38)
                sb.Append(ch);
            else if (pastPoint == false)
                sb.Append('0'); // an integer digit past the 38th: keep the magnitude
        }

        var value = new OracleDecimal(sb.ToString());
        return exponent == 0 ? value : OracleDecimal.Shift(value, exponent);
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
        // The expanded keyset predicate uses :k0 more than once, so bind by name; by position Oracle reports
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
            AddParameter(cmd, "k" + i, ConvertKeyValue(lastKeys[i], columnTypes.GetValueOrDefault(keyColumns[i], "VARCHAR2")));
    }

    /// <summary>
    /// The columns a table's first copy pages by: its primary key, else its smallest unique key whose columns are all
    /// NOT NULL. The catalog is read once per schema, as a task can map tables of several schemas. A failed read is
    /// logged and leaves the table without a key, as in the other readers. A table with no key found is read once, to
    /// tell a table the login may not read from a table that has no key (<see cref="ThrowIfTableCannotBeReadAsync"/>).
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
    /// The catalog views hide a table the login may not read, so such a table looks like a table with no key. Reading
    /// the table tells the two apart: a table the login may not read gives ORA-00942, as a table that does not exist
    /// does, and a readable table with no key gives no error. Not a permanent fault: a DBA fixes it on the database, not
    /// in the configuration, and the task tries again until the table can be read.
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
        => ReadValue((OracleDataReader)reader, ordinal);

    /// <summary>
    /// Settles each Oracle type on one CLR type, the way the PostgreSQL reader does.
    /// The mapping preview reads its rows with it too (<c>OracleDatabaseMigrator.FetchRowsAsync</c>), so it shows the values
    /// the first copy saves. The value must not be null.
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
            // as Oracle's own decimal: the driver would return NUMBER(12,2) as a double and throw on more than 28 digits.
            var fieldType = reader.GetFieldType(ordinal);
            if (fieldType == typeof(short) || fieldType == typeof(int) || fieldType == typeof(long))
                return Convert.ToInt64(reader.GetValue(ordinal));

            return ToDecimal(reader.GetOracleDecimal(ordinal), reader.GetName(ordinal));
        }

        // TIMESTAMP WITH TIME ZONE: to UTC, like PostgreSQL timestamptz.
        if (specificType == typeof(OracleTimeStampTZ))
            return ((DateTimeOffset)reader.GetValue(ordinal)).UtcDateTime;

        // TIMESTAMP WITH LOCAL TIME ZONE comes back in the session's time zone, which OpenConnectionAsync sets to UTC.
        if (specificType == typeof(OracleTimeStampLTZ))
            return DateTime.SpecifyKind(reader.GetDateTime(ordinal), DateTimeKind.Utc);

        // DATE and TIMESTAMP (DateTime), VARCHAR2, CHAR (padded, as stored), CLOB (string), RAW and BLOB (byte[]),
        // INTERVAL DAY TO SECOND (TimeSpan), INTERVAL YEAR TO MONTH (months, long).
        return reader.GetValue(ordinal);
    }

    /// <summary>
    /// Oracle numbers settle on decimal, which keeps the exact value, like PostgreSQL numeric. Oracle keeps up to 40
    /// significant digits and decimal 28 to 29. A value decimal can hold is kept as it is (decimal.MaxValue, a 29-digit
    /// whole number); one with more digits (1/3 stored in a plain NUMBER has 40) is rounded to 28 significant digits,
    /// the majority behavior of the other readers. A value too big for decimal stops the sync with an error, as in the
    /// other readers.
    /// </summary>
    internal static decimal ToDecimal(OracleDecimal value, string column)
    {
        try
        {
            // unchanged for 28 significant digits or fewer
            var rounded = OracleDecimal.SetPrecision(value, 28);

            // A value of exactly 29 digits may still fit decimal as it is (decimal.MaxValue has 29). Asked only for
            // those, so the many-digit values (1/3) never go through an exception.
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
                    // 29 digits and above decimal's limit: the rounded value decides
                }
            }

            return rounded.Value;
        }
        catch (OverflowException e)
        {
            throw new OverflowException($"The Oracle number {value} in column '{column}' is too big for a .NET decimal, so the CDC Sink cannot store it.", e);
        }
    }

    /// <summary>
    /// A date and time is kept with its fraction of a second, which <c>DateTime.ToString()</c> drops. The next page asks
    /// for the rows after this key: cut to the whole second, it would come before the last row itself, so every page
    /// would return the last second's rows again and the first copy would never reach an empty page.
    /// </summary>
    protected override string InitialLoadKeyToText(object value) =>
        value is DateTime dateTime ? dateTime.ToString("O", CultureInfo.InvariantCulture) : base.InitialLoadKeyToText(value);

    /// <summary>
    /// The paging key of the last row of a page, back from the text it is kept as (<see cref="InitialLoadKeyToText"/>) to
    /// a value of the key column's own type, so Oracle compares numbers as numbers and dates as dates. A null is kept
    /// as an empty text, which is also how Oracle reads an empty string.
    /// </summary>
    private static object ConvertKeyValue(string value, string dataType)
    {
        if (string.IsNullOrEmpty(value))
            return DBNull.Value;

        if (dataType == "DATE" || dataType.StartsWith("TIMESTAMP", StringComparison.Ordinal))
            return DateTime.Parse(value, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);

        return dataType switch
        {
            "NUMBER" or "FLOAT" => decimal.Parse(value, NumberStyles.Float, CultureInfo.InvariantCulture),
            "BINARY_FLOAT" => float.Parse(value, CultureInfo.InvariantCulture),
            "BINARY_DOUBLE" => double.Parse(value, CultureInfo.InvariantCulture),
            _ => value,
        };
    }

    private async Task<DbConnection> OpenConnectionAsync(CancellationToken ct)
    {
        var conn = new OracleConnection(_connectionString);
        try
        {
            await conn.OpenAsync(ct);

            // TIMESTAMP WITH LOCAL TIME ZONE values come back in the session's time zone, which the driver takes from this
            // machine (12:11 for 10:11 UTC on a machine in Asia/Jerusalem); in UTC they come back as UTC. Keyset paging
            // compares strings with > and sorts them with ORDER BY, so both must use the same binary order, whatever
            // language the driver sets for this machine.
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
    /// The connection that reads the redo log: LogMiner runs at the server level (CDB$ROOT) for a common user, and its rows
    /// carry the PDB's name (SRC_CON_NAME).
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
