using System;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.AI;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    /// <summary>
    /// End-to-end fork/snapshot tests that exercise the feature through the real Raven client API
    /// (<see cref="AiConversation.RunAsync{TAnswer}"/>, <c>store.AI.ForkConversationAsync</c>,
    /// <c>store.AI.RewindConversationAsync</c>, <c>chat.RewindAsync</c>, ...) against a live LLM connection.
    ///
    /// Unlike the <c>AiAgentForkConversation*Tests</c> classes — which drive the server-side conversation
    /// handler directly with a mocked LLM (<c>RunTurnAsync</c>) — these tests go over the wire exactly as a
    /// user would. Tests that call <c>RunAsync</c> require a configured AI integration and are skipped
    /// automatically when no connection is available (see <see cref="RavenGenAiDataAttribute"/>).
    /// </summary>
    public class AiAgentForkConversationRealClientTests : AiAgentForkConversationTestBase
    {
        public AiAgentForkConversationRealClientTests(ITestOutputHelper output) : base(output)
        {
        }

        private class AssistantAnswer
        {
            public static readonly AssistantAnswer Instance = new();

            public string Answer = "A short answer to the user's question";
        }

        private static async Task<string> CreateAssistantAgentAsync(IDocumentStore store, GenAiConfiguration config)
        {
            var agent = new AiAgentConfiguration("assistant", config.ConnectionStringName,
                "You are a helpful assistant. Reply with a short answer to the user's question.");

            return (await store.AI.CreateAgentAsync(agent, AssistantAnswer.Instance)).Identifier;
        }

        [RavenMultiplatformTheory(RavenTestCategory.Ai, RavenArchitecture.AllX64)]
        [RavenGenAiData(IntegrationType = RavenAiIntegration.OpenAi, DatabaseMode = RavenDatabaseMode.Single)]
        public async Task Fork_CreatesAnIndependentConversation(Options options, GenAiConfiguration config)
        {
            using var store = GetDocumentStore(options);
            await store.Maintenance.SendAsync(new PutConnectionStringOperation<AiConnectionString>(config.Connection));

            var agentId = await CreateAssistantAgentAsync(store, config);

            var chat = store.AI.Conversation(agentId, "chats/",
                new AiConversationCreationOptions { SnapshotEachTurn = true });

            chat.SetUserPrompt("What is the capital of France?");
            var r1 = await chat.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, r1.Status);

            chat.SetUserPrompt("And the capital of Italy?");
            var r2 = await chat.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, r2.Status);

            var secondQuestion = (await store.AI.GetConversationMessagesAsync(chat.Id)).Messages
                .Last(m => m.Role == AiMessageRole.User).SnapshotToken;
            var fork = await store.AI.ForkConversationAsync(chat.Id, secondQuestion, "forked/1");
            Assert.Equal("forked/1", fork.ConversationId);
            Assert.False(string.IsNullOrEmpty(fork.ChangeVector));

            var forkedMessages = await store.AI.GetConversationMessagesAsync("forked/1");
            var originalMessages = await store.AI.GetConversationMessagesAsync(chat.Id);
            Assert.NotEmpty(forkedMessages.Messages);
            Assert.True(forkedMessages.Messages.Count < originalMessages.Messages.Count,
                $"Expected fork ({forkedMessages.Messages.Count}) to have fewer messages than original ({originalMessages.Messages.Count}).");

            var forkedChat = store.AI.Conversation(agentId, fork.ConversationId,
                new AiConversationCreationOptions { SnapshotEachTurn = true }, fork.ChangeVector);
            forkedChat.SetUserPrompt("What did I ask you first?");
            var rf = await forkedChat.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, rf.Status);
            Assert.NotNull(rf.Answer);
        }

        [RavenMultiplatformTheory(RavenTestCategory.Ai, RavenArchitecture.AllX64)]
        [RavenGenAiData(IntegrationType = RavenAiIntegration.OpenAi, DatabaseMode = RavenDatabaseMode.Single)]
        public async Task RewindAsync_ContinuesOnTheSameInstance(Options options, GenAiConfiguration config)
        {
            using var store = GetDocumentStore(options);
            await store.Maintenance.SendAsync(new PutConnectionStringOperation<AiConnectionString>(config.Connection));

            var agentId = await CreateAssistantAgentAsync(store, config);

            var chat = store.AI.Conversation(agentId, "chats/",
                new AiConversationCreationOptions { SnapshotEachTurn = true });

            chat.SetUserPrompt("Remember my favorite color is blue.");
            Assert.Equal(AiConversationResult.Done, (await chat.RunAsync<AssistantAnswer>()).Status);

            chat.SetUserPrompt("And my favorite animal is the fox.");
            Assert.Equal(AiConversationResult.Done, (await chat.RunAsync<AssistantAnswer>()).Status);

            var messages = await store.AI.GetConversationMessagesAsync(chat.Id);
            var secondQuestion = messages.Messages[^2];
            Assert.Equal(AiMessageRole.User, secondQuestion.Role);

            await chat.RewindAsync(secondQuestion.SnapshotToken);

            var afterTheRewind = await store.AI.GetConversationMessagesAsync(chat.Id);
            Assert.True(afterTheRewind.Messages.Count < messages.Messages.Count,
                $"Expected the rewound conversation ({afterTheRewind.Messages.Count}) to be shorter than it was ({messages.Messages.Count}).");

            // the same instance continues from the version the rewind wrote
            chat.SetUserPrompt("What is my favorite color?");
            Assert.Equal(AiConversationResult.Done, (await chat.RunAsync<AssistantAnswer>()).Status);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task RewindAsync_BeforeFirstRun_Throws()
        {
            using var store = GetDocumentStore();

            // a new conversation has no id until the first run
            var chat = store.AI.Conversation("some-agent", "chats/", new AiConversationCreationOptions());

            await Assert.ThrowsAsync<InvalidOperationException>(() => chat.RewindAsync(snapshotToken: ""));
        }
    }
}
