using System.Collections.Generic;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents.AI;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Server.Documents.Handlers.AI.Agents;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentServedByTests(ITestOutputHelper output) : RavenTestBase(output)
    {
        private const string Backend = "AmazonBedrock";
        private const string ConnectionStringName = "fake-connection";

        [RavenFact(RavenTestCategory.Ai)]
        public async Task The_backend_that_served_the_call_is_kept_on_the_message()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);
            const string conversationId = "chats/served-by";

            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            {
                var handler = CreateHandler(database, onRequest: null);

                handler.Initialize(Agent(), conversationId, new RequestBody
                {
                    CreationOptions = new AiConversationCreationOptions(),
                    UserPrompt = "a question"
                }, changeVector: null);

                await handler.HandleRequestAsync(context, CancellationToken.None);

                using (context.OpenReadTransaction())
                {
                    var stored = database.DocumentsStorage.Get(context, conversationId);
                    Assert.NotNull(stored);
                    Assert.True(stored.Data.TryGet("Messages", out BlittableJsonReaderArray messages));

                    var assistantMessages = 0;
                    for (var i = 0; i < messages.Length; i++)
                    {
                        var message = (BlittableJsonReaderObject)messages[i];
                        if (message.TryGet(ConversationDocument.UsageProperty, out BlittableJsonReaderObject usage) == false || usage == null)
                            continue;

                        assistantMessages++;
                        Assert.True(message.TryGet(ConversationDocument.ServedByProperty, out string servedBy),
                            $"the message has no '{ConversationDocument.ServedByProperty}': {message}");
                        Assert.Equal(Backend, servedBy);
                    }

                    Assert.True(assistantMessages > 0, "expected at least one message carrying usage");
                }
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task The_backend_name_is_not_replayed_to_the_model()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);
            const string conversationId = "chats/served-by-replay";

            string changeVector = null;
            var sentOnTheSecondTurn = new List<string>();

            for (var turn = 1; turn <= 2; turn++)
            {
                using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
                {
                    var secondTurn = turn == 2;
                    var handler = CreateHandler(database, onRequest: request =>
                    {
                        if (secondTurn)
                            sentOnTheSecondTurn.Add(request.ToString());
                    });

                    handler.Initialize(Agent(), conversationId, new RequestBody
                    {
                        CreationOptions = new AiConversationCreationOptions(),
                        UserPrompt = $"question {turn}"
                    }, changeVector: changeVector);

                    await handler.HandleRequestAsync(context, CancellationToken.None);

                    using (context.OpenReadTransaction())
                        changeVector = database.DocumentsStorage.Get(context, conversationId).ChangeVector;
                }
            }

            // the history of the second turn carries the assistant message of the first one
            Assert.NotEmpty(sentOnTheSecondTurn);
            Assert.All(sentOnTheSecondTurn, sent => Assert.DoesNotContain(ConversationDocument.ServedByProperty, sent));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task The_backend_is_kept_when_the_answer_is_streamed()
        {
            using var store = GetDocumentStore();
            await store.Maintenance.SendAsync(new PutConnectionStringOperation<AiConnectionString>(AiAgentTest.FakeConnection(ConnectionStringName)));

            var database = await Databases.GetDocumentDatabaseInstanceFor(store);
            const string conversationId = "chats/served-by-streaming";

            // a router repeats the name on every chunk of the stream
            var sse = Wire.Stream(Wire.ContentDelta("{\"Answer\":\"ok\"}"), Wire.FinishChunk("stop"))
                .Replace("{\"choices\"", $"{{\"provider\":\"{Backend}\",\"choices\"");

            var (_, error) = await AiAgentTest.StreamAsync(Server.ServerStore, database,
                AiAgentTest.FakeConnection(ConnectionStringName), InjectedResponse.Sse(sse), "Answer",
                handler => handler.Initialize(Agent(), conversationId, new RequestBody
                {
                    CreationOptions = new AiConversationCreationOptions(),
                    UserPrompt = "a question"
                }, changeVector: null));

            Assert.Null(error);

            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            using (context.OpenReadTransaction())
            {
                var stored = database.DocumentsStorage.Get(context, conversationId);
                Assert.True(stored.Data.TryGet("Messages", out BlittableJsonReaderArray messages));

                var assistantMessages = 0;
                for (var i = 0; i < messages.Length; i++)
                {
                    var message = (BlittableJsonReaderObject)messages[i];
                    if (message.TryGet(ConversationDocument.UsageProperty, out BlittableJsonReaderObject usage) == false || usage == null)
                        continue;

                    assistantMessages++;
                    Assert.True(message.TryGet(ConversationDocument.ServedByProperty, out string servedBy),
                        $"the streamed message has no '{ConversationDocument.ServedByProperty}': {message}");
                    Assert.Equal(Backend, servedBy);
                }

                Assert.True(assistantMessages > 0, "expected at least one message carrying usage");
            }
        }

        private static AiAgentConfiguration Agent() =>
            new("assistant", "fake-connection", "You answer briefly.") { SampleObject = "{\"Answer\":\"The answer\"}" };

        private MockLlmConversationHandler CreateHandler(Raven.Server.Documents.DocumentDatabase database,
            System.Action<Newtonsoft.Json.Linq.JObject> onRequest)
        {
            return new MockLlmConversationHandler(Server.ServerStore, database, onRequest: request =>
            {
                onRequest?.Invoke(request);

                // a router names the backend that actually ran the model; a provider's own API does not
                var body = MockLlm.CreateAnswerResponse("\"done\"");
                body = body.Insert(body.IndexOf('{') + 1, $"\"provider\": \"{Backend}\",");

                return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(body) };
            })
            {
                Authentication = null
            };
        }
    }
}
