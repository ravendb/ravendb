using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents.Commands.Batches;
using Raven.Client.Documents.Conventions;
using Raven.Client.Documents.Session;
using Raven.Client.Http;
using Raven.Server.Documents.Handlers.Batches;
using Raven.Server.Documents.Sharding.Commands;
using Raven.Server.Documents.Sharding.Handlers.Batches;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_28510 : RavenTestBase
{
    public RavenDB_28510(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.Sharding | RavenTestCategory.Etl)]
    public async Task DeleteByPrefixMustReachAllShardsWhenRequestsAreWrittenInParallel()
    {
        const string prefix = "users/1-A/users2/";
        const string json = $$"""{"Id":"{{prefix}}","ChangeVector":null,"Type":"DELETE","IdPrefixed":true}""";

        var bodies = await WriteRequestsInParallelAsync(
            (new BatchRequestParser.CommandData { Id = prefix, Type = CommandType.DELETE, IdPrefixed = true }, json));

        Assert.Equal(3, bodies.Count);
        Assert.All(bodies, body => Assert.Equal($$"""{"Commands":[{{json}}]}""", body));
    }

    [RavenFact(RavenTestCategory.Sharding)]
    public async Task CommandsOfAnySizeMustBeWrittenCompletely()
    {
        const int bufferSize = JsonOperationContext.MemoryBuffer.DefaultSize;

        var random = new Random(28510);
        var commands = new[] { 100, bufferSize - 1, bufferSize, bufferSize + 1, 100, 2 * bufferSize, 3_000_000, 100 }
            .Select((size, i) =>
            {
                var id = $"users/{i}";
                var start = $$"""{"Id":"{{id}}","Type":"PUT","Document":{"Name":"x""";
                const string end = "\"}}";

                var command = new StringBuilder(start);
                while (command.Length < size - end.Length)
                    command.Append((char)('a' + random.Next(26)));

                return (new BatchRequestParser.CommandData { Id = id, Type = CommandType.PUT }, command.Append(end).ToString());
            })
            .ToArray();

        var bodies = await WriteRequestsInParallelAsync(commands);

        foreach (var body in bodies)
        {
            var expected = commands.Select(x => x.Item2).Where(body.Contains);
            Assert.Equal($$"""{"Commands":[{{string.Join(',', expected)}}]}""", body);
        }

        Assert.All(commands, command => Assert.Single(bodies, body => body.Contains(command.Item2)));
    }

    private async Task<List<string>> WriteRequestsInParallelAsync(params (BatchRequestParser.CommandData Command, string Json)[] commands)
    {
        using var store = Sharding.GetDocumentStore();
        var orchestrator = Sharding.GetOrchestrator(store.Database);

        using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
        {
            var batch = new ShardedBatchCommand(context, orchestrator)
            {
                ParsedCommands = new ArraySegment<BatchRequestParser.CommandData>(commands.Select(x => x.Command).ToArray()),
                BufferedCommands = commands.Select(x =>
                {
                    var stream = new MemoryStream();
                    stream.Write(Encoding.UTF8.GetBytes(x.Json));
                    return new BufferedCommand { CommandStream = stream };
                }).ToList()
            };

            var commandPerShard = batch.GetCommands(ShardedBatchBehavior.NonTransactionalMultiBucket, indexBatchOptions: null, replicationBatchOptions: null);

            // every request is blocked on its first write until all the others get there as well
            var allStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var notStarted = commandPerShard.Count;

            return (await Task.WhenAll(commandPerShard.Values.Select(WriteRequestAsync))).ToList();

            async Task<string> WriteRequestAsync(ShardedSingleNodeBatchCommand shardCommand)
            {
                // without the compression, so the writes are not held back by the compressing stream
                var command = new ShardedSingleNodeBatchCommand(new DocumentConventions { UseHttpCompression = false }, shardCommand.ShardNumber, indexBatchOptions: null, replicationBatchOptions: null);
                foreach (var c in shardCommand.Commands)
                    command.AddCommand(c);

                using (Server.ServerStore.ContextPool.AllocateOperationContext(out JsonOperationContext requestContext))
                using (var request = command.CreateRequest(requestContext, new ServerNode { Url = Server.WebUrl, Database = store.Database }, out _))
                {
                    var output = new BlockedOnFirstWriteStream(() =>
                    {
                        if (Interlocked.Decrement(ref notStarted) == 0)
                            allStarted.SetResult();

                        return allStarted.Task.WaitAsync(TimeSpan.FromMinutes(1));
                    });

                    await request.Content!.CopyToAsync(output);
                    return Encoding.UTF8.GetString(output.ToArray());
                }
            }
        }
    }

    private sealed class BlockedOnFirstWriteStream(Func<Task> onFirstWrite) : Stream
    {
        private readonly MemoryStream _inner = new();
        private bool _started;

        public byte[] ToArray() => _inner.ToArray();

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (_started == false)
            {
                _started = true;
                await onFirstWrite();
            }

            _inner.Write(buffer.Span);
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) => WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override void Flush()
        {
        }

        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
    }
}
