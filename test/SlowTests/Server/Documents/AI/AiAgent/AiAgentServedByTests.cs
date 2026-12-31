using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents.AI;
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

        [RavenFact(RavenTestCategory.Ai)]
        public async Task The_backend_that_served_the_call_is_kept_on_the_message()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = new AiAgentConfiguration("assistant", "fake-connection", "You answer briefly.")
            {
                SampleObject = "{\"Answer\":\"The answer\"}"
            };

            const string conversationId = "chats/served-by";

            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            {
                var handler = new MockLlmConversationHandler(Server.ServerStore, database,
                    onRequest: _ =>
                    {
                        // a router names the backend that actually ran the model; a provider's own API does not
                        var body = MockLlm.CreateAnswerResponse("\"done\"");
                        body = body.Insert(body.IndexOf('{') + 1, $"\"provider\": \"{Backend}\",");

                        return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(body) };
                    })
                {
                    Authentication = null
                };

                handler.Initialize(agent, conversationId, new RequestBody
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
    }
}
