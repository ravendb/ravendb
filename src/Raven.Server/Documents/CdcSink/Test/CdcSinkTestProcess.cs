using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.CdcSink.Test;
using Raven.Server.Documents.CdcSink.Commands;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Commands.CdcSink;
using Raven.Server.ServerWide.Context;

namespace Raven.Server.Documents.CdcSink.Test;

internal static class CdcSinkTestProcess
{
    public static async Task<CdcTestResult> VerifyAsync(DocumentDatabase database, CdcSinkConfiguration configuration, OperationCancelToken token)
    {
        configuration.SkipInitialLoad = false;
        configuration.TestMode = true;
        
        if (configuration.Connection?.FactoryName == "Npgsql")
        {
            AddCdcSinkCommand.AutoFillPostgresSettings(configuration, Guid.NewGuid().ToString("N"));
        }

        var capture = new CdcSinkTestCapture();

        if (configuration.Validate(out var errors, validateName: false, validateConnection: false) == false)
        {
            capture.SetError(new InvalidOperationException(string.Join(Environment.NewLine, errors)));
            return capture.Result;
        }

        try
        {
            await using (var process = Create(database, configuration, capture, token))
            {
                await process.RunCdcTestAsync();
            }
        }
        catch (Exception e)
        {
            capture.SetError(e);
        }

        return capture.Result;
    }

    private static ICdcSinkTestProcess Create(DocumentDatabase database, CdcSinkConfiguration configuration, CdcSinkTestCapture capture, OperationCancelToken token)
    {
        return configuration.Connection?.FactoryName switch
        {
            "Npgsql" => new TestPostgresCdcSinkProcess(database, configuration, capture, token),
            "Microsoft.Data.SqlClient" => new TestSqlServerCdcSinkProcess(database, configuration, capture, token),
            "MySql.Data.MySqlClient" or "MySqlConnector.MySqlConnectorFactory" => new TestMySqlCdcSinkProcess(database, configuration, capture, token),
            "Oracle.ManagedDataAccess.Client" => new TestOracleCdcSinkProcess(database, configuration, capture, token),
            _ => throw new NotSupportedException($"CDC is not supported for provider '{configuration.Connection?.FactoryName}'")
        };
    }

    private sealed class TestSqlServerCdcSinkProcess : SqlServerCdcSinkProcess, ICdcSinkTestProcess
    {
        private readonly CdcSinkTestCapture _capture;
        private readonly OperationCancelToken _token;

        public TestSqlServerCdcSinkProcess(DocumentDatabase database, CdcSinkConfiguration configuration, CdcSinkTestCapture capture, OperationCancelToken token)
            : base(configuration, database)
        {
            _capture = capture;
            _token = token;
        }

        protected override Task<(string Checkpoint, int Rows)> SubmitBatch(
            List<CdcSinkDocumentOp> ops, string checkpoint,
            Dictionary<string, CdcSinkTableLoadState> tableLoadUpdates,
            CdcSinkBatchCommand.DocumentGrouper grouper)
        {
            _capture.Handle(tableLoadUpdates, checkpoint);
            return Task.FromResult((checkpoint, ops.Count));
        }

        protected override CdcSinkTaskState LoadState(DocumentsOperationContext context)
            => new() { ConfigurationName = Configuration.Name };

        protected override Task ProcessCdcStream(CancellationToken ct) => Task.CompletedTask;

        protected override async Task<InitialLoadBatch> ReadOneBatch(
            DbConnection conn, CdcSinkConfiguration.TableInfo tableInfo, List<string> keyColumns,
            string[] lastKeys, int maxBatchSize, CancellationToken ct)
        {
            _token.Delay();

            if (_capture.TrySample(tableInfo.FullName) == false)
            {
                return new InitialLoadBatch(new List<CdcSinkDocumentOp>(), lastKeys, null);
            }

            return await base.ReadOneBatch(conn, tableInfo, keyColumns, lastKeys, 1, ct);
        }

        public Task RunCdcTestAsync() => _capture.RunCdcAsync(RunInternalAsync, _token.Token);

        public override async ValueTask DisposeAsync()
        {
            using (var undoCts = new CancellationTokenSource(TimeSpan.FromSeconds(30)))
            {
                try { await UndoSourceSetupAsync(undoCts.Token); }
                catch (Exception e)
                {
                    _capture.AddWarning($"source cleanup failed: {e.Message}");
                    if (Logger.IsWarnEnabled)
                        Logger.Warn($"[{Name}] CDC dry-run source cleanup failed", e);
                }
            }
            await base.DisposeAsync();
        }

        private async Task UndoSourceSetupAsync(CancellationToken ct)
        {
            if (_enabledDatabaseCdc == false && _enabledCaptureTables.Count == 0)
                return;

            await using var conn = await OpenConnectionAsync(ct);

            if (_enabledDatabaseCdc)
            {
                // We enabled CDC on the database, so it had none before us - disabling it reverts every
                // capture instance we added in one step.
                await using var cmd = conn.CreateCommand();
                cmd.CommandText = "EXEC sys.sp_cdc_disable_db";
                await cmd.ExecuteNonQueryAsync(ct);
                return;
            }

            // The database already had CDC enabled (not by us) - disable only the capture instances we added.
            foreach (var tableInfo in _enabledCaptureTables)
            {
                await using var cmd = conn.CreateCommand();
                cmd.CommandText = "EXEC sys.sp_cdc_disable_table @source_schema = @schema, @source_name = @table, @capture_instance = N'all'";
                AddParameter(cmd, "@schema", tableInfo.Schema);
                AddParameter(cmd, "@table", tableInfo.TableName);
                await cmd.ExecuteNonQueryAsync(ct);
            }
        }
    }

    private sealed class TestPostgresCdcSinkProcess : PostgresCdcSinkProcess, ICdcSinkTestProcess
    {
        private readonly CdcSinkTestCapture _capture;
        private readonly OperationCancelToken _token;
        private NpgsqlConnection _slotConnection;

        public TestPostgresCdcSinkProcess(DocumentDatabase database, CdcSinkConfiguration configuration, CdcSinkTestCapture capture, OperationCancelToken token)
            : base(configuration, database)
        {
            _capture = capture;
            _token = token;
        }

        protected override Task TerminateActiveSlotConsumerAsync(NpgsqlConnection conn, CancellationToken ct) => Task.CompletedTask;

        protected override async Task CreateReplicationSlotAsync(NpgsqlConnection conn, CancellationToken ct)
        {
            var csb = new NpgsqlConnectionStringBuilder(Configuration.Connection.ConnectionString) { Pooling = false };
            _slotConnection = new NpgsqlConnection(csb.ToString());
            await _slotConnection.OpenAsync(ct);

            await using var createCmd = new NpgsqlCommand(
                "SELECT pg_create_logical_replication_slot(@slotName, 'pgoutput', true)", _slotConnection);
            createCmd.Parameters.AddWithValue("slotName", _slotName);
            await createCmd.ExecuteNonQueryAsync(ct);
        }

        protected override Task HandleMissingPublicationTablesAsync(NpgsqlConnection conn, List<CdcSinkConfiguration.TableInfo> missing, CancellationToken ct)
        {
            _capture.AddWarning(
                $"Publication '{Configuration.Postgres.PublicationName}' does not include tables: {string.Join(", ", missing.Select(t => t.FullName))}. " +
                "The task will add them to the publication when it runs.");
            return Task.CompletedTask;
        }

        protected override async Task EnsureReplicaIdentityForEmbeddedTables(CancellationToken ct)
        {
            try
            {
                await base.EnsureReplicaIdentityForEmbeddedTables(ct);
            }
            catch (Exception e)
            {
                _capture.AddWarning(e.Message);
            }
        }

        protected override Task<(string Checkpoint, int Rows)> SubmitBatch(
            List<CdcSinkDocumentOp> ops, string checkpoint,
            Dictionary<string, CdcSinkTableLoadState> tableLoadUpdates,
            CdcSinkBatchCommand.DocumentGrouper grouper)
        {
            _capture.Handle(tableLoadUpdates, checkpoint);
            return Task.FromResult((checkpoint, ops.Count));
        }

        protected override CdcSinkTaskState LoadState(DocumentsOperationContext context)
            => new() { ConfigurationName = Configuration.Name };

        protected override Task ProcessCdcStream(CancellationToken ct) => Task.CompletedTask;

        protected override async Task<InitialLoadBatch> ReadOneBatch(
            DbConnection conn, CdcSinkConfiguration.TableInfo tableInfo, List<string> keyColumns,
            string[] lastKeys, int maxBatchSize, CancellationToken ct)
        {
            _token.Delay();

            if (_capture.TrySample(tableInfo.FullName) == false)
            {
                return new InitialLoadBatch(new List<CdcSinkDocumentOp>(), lastKeys, null);
            }

            return await base.ReadOneBatch(conn, tableInfo, keyColumns, lastKeys, 1, ct);
        }

        public Task RunCdcTestAsync() => _capture.RunCdcAsync(RunInternalAsync, _token.Token);

        public override async ValueTask DisposeAsync()
        {
            using (var undoCts = new CancellationTokenSource(TimeSpan.FromSeconds(30)))
            {
                try { await UndoSourceSetupAsync(undoCts.Token); }
                catch (Exception e)
                {
                    _capture.AddWarning($"source cleanup failed: {e.Message}");
                    if (Logger.IsWarnEnabled)
                        Logger.Warn($"[{Name}] CDC dry-run source cleanup failed", e);
                }
            }

            if (_slotConnection != null)
            {
                try { await _slotConnection.DisposeAsync(); }
                catch (Exception e)
                {
                    if (Logger.IsWarnEnabled)
                        Logger.Warn($"[{Name}] CDC dry-run slot connection close failed", e);
                }
            }

            await base.DisposeAsync();
        }

        private async Task UndoSourceSetupAsync(CancellationToken ct)
        {
            if (_createdPublication == false)
                return;

            await using var conn = _dataSource.CreateConnection();
            await conn.OpenAsync(ct);

            await using var dropPub = new NpgsqlCommand(
                $"DROP PUBLICATION IF EXISTS {CommandBuilder.QuoteIdentifier(_publicationName)}", conn);
            await dropPub.ExecuteNonQueryAsync(ct);
        }
    }

    private sealed class TestMySqlCdcSinkProcess : MySqlCdcSinkProcess, ICdcSinkTestProcess
    {
        private readonly CdcSinkTestCapture _capture;
        private readonly OperationCancelToken _token;

        public TestMySqlCdcSinkProcess(DocumentDatabase database, CdcSinkConfiguration configuration, CdcSinkTestCapture capture, OperationCancelToken token)
            : base(configuration, database)
        {
            _capture = capture;
            _token = token;
        }

        protected override Task<(string Checkpoint, int Rows)> SubmitBatch(
            List<CdcSinkDocumentOp> ops, string checkpoint,
            Dictionary<string, CdcSinkTableLoadState> tableLoadUpdates,
            CdcSinkBatchCommand.DocumentGrouper grouper)
        {
            _capture.Handle(tableLoadUpdates, checkpoint);
            return Task.FromResult((checkpoint, ops.Count));
        }

        protected override CdcSinkTaskState LoadState(DocumentsOperationContext context)
            => new() { ConfigurationName = Configuration.Name };

        protected override Task ProcessCdcStream(CancellationToken ct) => Task.CompletedTask;

        protected override async Task<InitialLoadBatch> ReadOneBatch(
            DbConnection conn, CdcSinkConfiguration.TableInfo tableInfo, List<string> keyColumns,
            string[] lastKeys, int maxBatchSize, CancellationToken ct)
        {
            _token.Delay();

            if (_capture.TrySample(tableInfo.FullName) == false)
            {
                return new InitialLoadBatch(new List<CdcSinkDocumentOp>(), lastKeys, null);
            }

            return await base.ReadOneBatch(conn, tableInfo, keyColumns, lastKeys, 1, ct);
        }

        public Task RunCdcTestAsync() => _capture.RunCdcAsync(RunInternalAsync, _token.Token);
    }

    private sealed class TestOracleCdcSinkProcess : OracleCdcSinkProcess, ICdcSinkTestProcess
    {
        private readonly CdcSinkTestCapture _capture;
        private readonly OperationCancelToken _token;

        public TestOracleCdcSinkProcess(DocumentDatabase database, CdcSinkConfiguration configuration, CdcSinkTestCapture capture, OperationCancelToken token)
            : base(configuration, database)
        {
            _capture = capture;
            _token = token;
        }

        protected override Task<(string Checkpoint, int Rows)> SubmitBatch(
            List<CdcSinkDocumentOp> ops, string checkpoint,
            Dictionary<string, CdcSinkTableLoadState> tableLoadUpdates,
            CdcSinkBatchCommand.DocumentGrouper grouper)
        {
            _capture.Handle(tableLoadUpdates, checkpoint);
            return Task.FromResult((checkpoint, ops.Count));
        }

        protected override CdcSinkTaskState LoadState(DocumentsOperationContext context)
            => new() { ConfigurationName = Configuration.Name };

        // A real task writes the tables' definitions into the log before its first starting point (DBMS_LOGMNR_D.BUILD,
        // about 35 MB of archived log). A dry run throws its starting point away, so it writes nothing into the customer's
        // log; the verifier checks the right to run the build.
        protected override Task<string> ReadCurrentCheckpointAsync(CancellationToken ct) => ReadStartingPointCheckpointAsync(ct);

        protected override Task ProcessCdcStream(CancellationToken ct) => Task.CompletedTask;

        protected override async Task<InitialLoadBatch> ReadOneBatch(
            DbConnection conn, CdcSinkConfiguration.TableInfo tableInfo, List<string> keyColumns,
            string[] lastKeys, int maxBatchSize, CancellationToken ct)
        {
            _token.Delay();

            if (_capture.TrySample(tableInfo.FullName) == false)
            {
                return new InitialLoadBatch(new List<CdcSinkDocumentOp>(), lastKeys, null);
            }

            return await base.ReadOneBatch(conn, tableInfo, keyColumns, lastKeys, 1, ct);
        }

        public Task RunCdcTestAsync() => _capture.RunCdcAsync(RunInternalAsync, _token.Token);
    }
}

internal interface ICdcSinkTestProcess : IAsyncDisposable
{
    Task RunCdcTestAsync();
}

internal sealed class CdcSinkTestCapture
{
    private Exception _error;
    private readonly HashSet<string> _sampled = new(StringComparer.Ordinal);
    private readonly List<string> _warnings = new();

    public bool TrySample(string table) => _sampled.Contains(table) == false;

    public void AddWarning(string warning) => _warnings.Add(warning);

    public void Handle(Dictionary<string, CdcSinkTableLoadState> tables, string checkpoint)
    {
        foreach (var table in tables ?? [])
        {
            _sampled.Add(table.Key);
        }
    }

    public async Task RunCdcAsync(Func<CancellationToken, Task> runInternal, CancellationToken ct)
    {
        try
        {
            await runInternal(ct);
        }
        catch (OperationCanceledException)
        {
            _error = new TimeoutException("CDC verification timed out.");
        }
        catch (Exception e)
        {
            _error = e;
        }
    }

    public void SetError(Exception e) => _error ??= e;

    public CdcTestResult Result => new()
    {
        Success = _error is null,
        Error = _error?.ToString(),
        CompletedTables = _sampled.ToList(),
        Warnings = _warnings
    };
}
