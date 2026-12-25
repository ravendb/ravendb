using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents.AI;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Server.Documents;
using Raven.Server.Documents.Handlers.AI.Agents;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentForkConversationFlagTests : AiAgentForkConversationTestBase
    {
        public AiAgentForkConversationFlagTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task TheFlag_CannotBeRaisedMidConversation()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: false);

            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            Assert.Empty(TokensOf(store, "chats/1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task TheFlag_CannotBeLoweredMidConversation()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: false);

            Assert.Equal(3, TokensOf(store, "chats/1").Count);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 3"), "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task AFork_KeepsTheFlagOfItsSource()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);

            var inherited = TokensOf(store, "forked/1");

            var result = await RunTurnAsync(database, "forked/1", "new direction", snapshotEachTurn: false);
            Assert.NotNull(result.Response);

            Assert.Equal(inherited.Count + 1, TokensOf(store, "forked/1").Count);
            Assert.StartsWith("forked/1.", TokensOf(store, "forked/1").Last());
        }

        [RavenTheory(RavenTestCategory.Ai)]
        [InlineData(true)]
        [InlineData(false)]
        public async Task ASubAgent_InheritsTheFlag(bool snapshotEachTurn)
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);
            // it is never run, only described to the model
            await store.AI.CreateAgentAsync(new AiAgentConfiguration("helper", "fake-connection", "You help.") { Identifier = "helper", SampleObject = "{\"Answer\":\"response\"}", Disabled = true });

            var agent = CreateTestAgent();
            agent.SubAgents = [new AiAgentToolSubAgent { Identifier = "helper", Description = "helps" }];

            var handler = new SubAgentRequestHandler(Server.ServerStore, database) { Authentication = null };
            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            {
                handler.Initialize(agent, "chats/1", new RequestBody
                {
                    CreationOptions = new AiConversationCreationOptions { SnapshotEachTurn = snapshotEachTurn },
                    UserPrompt = "ask the helper"
                }, changeVector: null);

                await Assert.ThrowsAsync<OperationCanceledException>(() => handler.HandleRequestAsync(context, CancellationToken.None));
            }

            Assert.Equal(snapshotEachTurn, handler.CreationOptions[nameof(AiConversationCreationOptions.SnapshotEachTurn)]);
        }

        /// <summary>Keeps the options of the request to the sub-agent, and stops there.</summary>
        private class SubAgentRequestHandler(Raven.Server.ServerWide.ServerStore server, DocumentDatabase database)
            : MockLlmConversationHandler(server, database, _ => new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent(MockLlm.CreateToolCallResponse("helper", "{\"subAgentUserPrompt\":\"help\"}"))
            })
        {
            public DynamicJsonValue CreationOptions;

            protected override DynamicJsonValue CreateAgentRequest(string agent, string conversationId, string prompt, IEnumerable<object> actionResponses, DynamicJsonValue creationOptions, bool cancelPendingActionTools = false)
            {
                CreationOptions = creationOptions;
                throw new OperationCanceledException();
            }
        }

        [RavenTheory(RavenTestCategory.Ai)]
        [InlineData(true)]
        [InlineData(false)]
        public void TheFlag_IsReadFromTheRequest(bool snapshotEachTurn)
        {
            using var context = JsonOperationContext.ShortTermSingleUse();
            using var body = context.ReadObject(new DynamicJsonValue
            {
                ["UserPrompt"] = "hello",
                ["CreationOptions"] = new AiConversationCreationOptions { SnapshotEachTurn = snapshotEachTurn }.ToJson()
            }, "request");

            // reading the body uses nothing of the request handler
            var processor = (AiAgentProcessor)System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(typeof(AiAgentProcessor));
            Assert.Equal(snapshotEachTurn, processor.ReadJsonBody(body).CreationOptions.SnapshotEachTurn);
        }
    }
}
