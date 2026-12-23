using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents.Commands.Batches;
using Raven.Client.Documents.Session;
using Raven.Server.Documents.Handlers.Batches;
using Raven.Server.Documents.Sharding.Handlers.Batches;
using Raven.Server.ServerWide.Context;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_28510 : RavenTestBase
{
    public RavenDB_28510(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.Sharding | RavenTestCategory.Etl)]
    public async Task DeleteByPrefixMustNotShareTheCommandStreamBetweenShards()
    {
        const string prefix = "users/1-A/users2/";
        const string json = $$"""{"Id":"{{prefix}}","ChangeVector":null,"Type":"DELETE","IdPrefixed":true}""";

        using var store = Sharding.GetDocumentStore();
        var orchestrator = Sharding.GetOrchestrator(store.Database);

        using var commandStream = new MemoryStream();
        commandStream.Write(Encoding.UTF8.GetBytes(json));

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            var batch = new ShardedBatchCommand(context, orchestrator)
            {
                ParsedCommands = new ArraySegment<BatchRequestParser.CommandData>([
                    new BatchRequestParser.CommandData { Id = prefix, Type = CommandType.DELETE, IdPrefixed = true }
                ]),
                BufferedCommands = [new BufferedCommand { CommandStream = commandStream }]
            };

            var commandPerShard = batch.GetCommands(ShardedBatchBehavior.NonTransactionalMultiBucket, indexBatchOptions: null, replicationBatchOptions: null);
            Assert.Equal(3, commandPerShard.Count);

            List<Stream> streams = commandPerShard.Values.Select(x => x.Commands.Single().CommandStream).ToList();

            // the requests to the shards are written in parallel: all of them can rewind their stream before any of them reads it
            foreach (var stream in streams)
                stream.Position = 0;

            foreach (var stream in streams)
            {
                using var reader = new StreamReader(stream, leaveOpen: true);
                Assert.Equal(json, await reader.ReadToEndAsync());
            }
        }
    }
}
