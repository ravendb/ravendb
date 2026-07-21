using System.Collections.Generic;
using System.IO.Pipelines;
using System.Threading;
using System.Threading.Tasks;
using Raven.Server.Documents;
using Raven.Server.Integrations.PostgreSQL.Messages;

namespace Raven.Server.Integrations.PostgreSQL.VirtualCatalog
{
    // Wraps a PgTable produced by PgVirtualInterpreter and streams it over the wire.
    internal sealed class VirtualInterpreterQuery : PgQuery
    {
        private readonly PgTable _result;
        private readonly DocumentDatabase _database;
        private readonly string _username;

        public VirtualInterpreterQuery(string queryString, int[] parametersDataTypes, PgTable result, DocumentDatabase database = null, string username = null)
            : base(queryString, parametersDataTypes)
        {
            _result = result;
            _database = database;
            _username = username;
        }

        public override Task<ICollection<PgColumn>> Init()
        {
            if (IsEmptyQuery)
                return Task.FromResult<ICollection<PgColumn>>(null);

            // The column shape is parameter-independent, so the Parse-time result is authoritative here.
            return Task.FromResult<ICollection<PgColumn>>(_result?.Columns);
        }

        public override async Task Execute(MessageBuilder builder, PipeWriter writer, CancellationToken token)
        {
            var table = _result;

            if (Parameters is { Count: > 0 } && _database != null)
            {
                var ctx = new VirtualQueryContext { Database = _database, Username = _username, Parameters = Parameters };
                if (PgVirtualInterpreter.TryExecute(QueryString, ctx, out var recomputed))
                    table = recomputed;
            }

            if (table?.Data != null)
            {
                foreach (var dataRow in table.Data)
                {
                    await writer.WriteAsync(builder.DataRow(dataRow.ColumnData.Span), token);
                }
            }

            var tag = table?.CommandTag ?? $"SELECT {table?.Data?.Count ?? 0}";
            await writer.WriteAsync(builder.CommandComplete(tag), token);
        }

        public override void Dispose()
        {
        }
    }
}
