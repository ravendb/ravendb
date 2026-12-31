using System.Collections.Generic;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Orders;
using Raven.Client.Documents.AI;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Server.Documents.Handlers.AI.Agents;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentCacheUsageTests(ITestOutputHelper output) : RavenTestBase(output)
    {
        // what the two requests of a single turn report about the provider's prompt cache
        private const int ToolCallCacheRead = 100;
        private const int ToolCallCacheWrite = 1000;
        private const int AnswerCacheRead = 7;
        private const int AnswerCacheWrite = 70;

        [RavenFact(RavenTestCategory.Ai)]
        public async Task Each_message_keeps_the_numbers_of_its_own_request_and_the_totals_sum_them()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            using (var session = store.OpenAsyncSession())
            {
                await session.StoreAsync(new Order { Company = "companies/1-A" }, "orders/1-A");
                await session.SaveChangesAsync();
            }

            var agent = new AiAgentConfiguration("assistant", "fake-connection", "You answer briefly.")
            {
                SampleObject = "{\"Answer\":\"The answer\"}",
                Queries = [new AiAgentToolQuery("RecentOrder", "Recent orders", "from Orders limit 5") { ParametersSampleObject = "{}" }]
            };

            const string conversationId = "chats/cache-usage";
            string changeVector = null;

            for (var turn = 1; turn <= 2; turn++)
            {
                using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
                {
                    var request = 0;
                    var handler = new MockLlmConversationHandler(Server.ServerStore, database,
                        onRequest: _ =>
                        {
                            // the first request of the turn asks for a tool, the second one answers;
                            // each reports its own cache numbers
                            var body = ++request == 1
                                ? WithCache(MockLlm.CreateToolCallResponse("RecentOrder", "{}"), ToolCallCacheRead, ToolCallCacheWrite)
                                : WithCache(MockLlm.CreateAnswerResponse("\"done\""), AnswerCacheRead, AnswerCacheWrite);

                            return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(body) };
                        })
                    {
                        Authentication = null
                    };

                    handler.Initialize(agent, conversationId, new RequestBody
                    {
                        CreationOptions = new AiConversationCreationOptions(),
                        UserPrompt = $"question {turn}"
                    }, changeVector: changeVector);

                    await handler.HandleRequestAsync(context, CancellationToken.None);

                    using (context.OpenReadTransaction())
                    {
                        var stored = database.DocumentsStorage.Get(context, conversationId);
                        changeVector = stored.ChangeVector;

                        var reported = ReadPerMessageCacheNumbers(stored.Data);

                        // one pair per request, in order, and the same pairs again on the next turn
                        var expected = new List<(long Read, long Write)>();
                        for (var i = 0; i < turn; i++)
                        {
                            expected.Add((ToolCallCacheRead, ToolCallCacheWrite));
                            expected.Add((AnswerCacheRead, AnswerCacheWrite));
                        }

                        Assert.Equal(expected, reported);

                        Assert.True(stored.Data.TryGet("TotalUsage", out BlittableJsonReaderObject totalUsage));
                        Assert.True(totalUsage.TryGet(nameof(Raven.Client.Documents.Operations.AI.AiUsage.CachedTokens), out long? totalRead));
                        Assert.True(totalUsage.TryGet(nameof(Raven.Client.Documents.Operations.AI.AiUsage.CacheWriteTokens), out long? totalWrite));

                        Assert.Equal(turn * (ToolCallCacheRead + AnswerCacheRead), totalRead);
                        Assert.Equal(turn * (ToolCallCacheWrite + AnswerCacheWrite), totalWrite);
                    }
                }
            }
        }

        private static List<(long Read, long Write)> ReadPerMessageCacheNumbers(BlittableJsonReaderObject conversation)
        {
            var result = new List<(long Read, long Write)>();

            Assert.True(conversation.TryGet("Messages", out BlittableJsonReaderArray messages));

            for (var i = 0; i < messages.Length; i++)
            {
                var message = (BlittableJsonReaderObject)messages[i];
                if (message.TryGet(ConversationDocument.UsageProperty, out BlittableJsonReaderObject usage) == false || usage == null)
                    continue;

                usage.TryGet(nameof(Raven.Client.Documents.Operations.AI.AiUsage.CachedTokens), out long? read);
                usage.TryGet(nameof(Raven.Client.Documents.Operations.AI.AiUsage.CacheWriteTokens), out long? write);

                Assert.True(read.HasValue, $"the message reports no cache read: {message}");
                Assert.True(write.HasValue, $"the message reports no cache write: {message}");

                result.Add((read.Value, write.Value));
            }

            return result;
        }

        private static string WithCache(string response, int read, int write) =>
            response.Replace("\"cached_tokens\": 0", $"\"cached_tokens\": {read}, \"cache_write_tokens\": {write}");
    }
}
