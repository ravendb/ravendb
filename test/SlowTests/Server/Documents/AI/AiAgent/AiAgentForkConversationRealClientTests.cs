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
        public async Task EveryTurn_LeavesAPointTheTranscriptOffers(Options options, GenAiConfiguration config)
        {
            using var store = GetDocumentStore(options);
            await store.Maintenance.SendAsync(new PutConnectionStringOperation<AiConnectionString>(config.Connection));

            var agentId = await CreateAssistantAgentAsync(store, config);

            var chat = store.AI.Conversation(agentId, "chats/",
                new AiConversationCreationOptions { SnapshotEachTurn = true });

            chat.SetUserPrompt("Say hello.");
            var r1 = await chat.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, r1.Status);
            Assert.NotNull(r1.Answer);

            chat.SetUserPrompt("Say goodbye.");
            var r2 = await chat.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, r2.Status);

            chat.SetUserPrompt("Say thanks.");
            var r3 = await chat.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, r3.Status);

            var questions = (await store.AI.GetConversationMessagesAsync(chat.Id)).Messages
                .Where(m => m.Role == AiMessageRole.User).ToArray();
            Assert.Equal(3, questions.Length);
            Assert.All(questions, q => Assert.True(q.CanRewindToHere));
        }

        [RavenMultiplatformTheory(RavenTestCategory.Ai, RavenArchitecture.AllX64)]
        [RavenGenAiData(IntegrationType = RavenAiIntegration.OpenAi, DatabaseMode = RavenDatabaseMode.Single)]
        public async Task Fork_FromRunAsyncSnapshotToken_CreatesIndependentConversation(Options options, GenAiConfiguration config)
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

            // Fork that point into a brand-new conversation id, naming the question that follows it.
            var secondQuestion = (await store.AI.GetConversationMessagesAsync(chat.Id)).Messages
                .Last(m => m.Role == AiMessageRole.User).Seq;
            var fork = await store.AI.ForkConversationAsync(chat.Id, "forked/1", secondQuestion);
            Assert.Equal("forked/1", fork.ConversationId);
            Assert.False(string.IsNullOrEmpty(fork.ChangeVector));

            // The fork holds the earlier (fewer-turn) state; the original kept going.
            var forkedMessages = await store.AI.GetConversationMessagesAsync("forked/1");
            var originalMessages = await store.AI.GetConversationMessagesAsync(chat.Id);
            Assert.NotEmpty(forkedMessages.Messages);
            Assert.True(forkedMessages.Messages.Count < originalMessages.Messages.Count,
                $"Expected fork ({forkedMessages.Messages.Count}) to have fewer messages than original ({originalMessages.Messages.Count}).");

            // The fork is a real, independent conversation that can continue on its own.
            var forkedChat = store.AI.Conversation(agentId, fork.ConversationId,
                new AiConversationCreationOptions { SnapshotEachTurn = true }, fork.ChangeVector);
            forkedChat.SetUserPrompt("What did I ask you first?");
            var rf = await forkedChat.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, rf.Status);
            Assert.NotNull(rf.Answer);
        }

        [RavenMultiplatformTheory(RavenTestCategory.Ai, RavenArchitecture.AllX64)]
        [RavenGenAiData(IntegrationType = RavenAiIntegration.OpenAi, DatabaseMode = RavenDatabaseMode.Single)]
        public async Task RewindAsync_ReBaselinesChangeVector_AndContinuesOnSameInstance(Options options, GenAiConfiguration config)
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

            await chat.RewindAsync(secondQuestion.Seq);

            var afterTheRewind = await store.AI.GetConversationMessagesAsync(chat.Id);
            Assert.True(afterTheRewind.Messages.Count < messages.Messages.Count,
                $"Expected the rewound conversation ({afterTheRewind.Messages.Count}) to be shorter than it was ({messages.Messages.Count}).");

            // the same instance carries on: the rewind left it holding the version it wrote
            chat.SetUserPrompt("What is my favorite color?");
            Assert.Equal(AiConversationResult.Done, (await chat.RunAsync<AssistantAnswer>()).Status);
        }

        [RavenMultiplatformTheory(RavenTestCategory.Ai, RavenArchitecture.AllX64)]
        [RavenGenAiData(IntegrationType = RavenAiIntegration.OpenAi, DatabaseMode = RavenDatabaseMode.Single)]
        public async Task ATurnsSnapshotThenFork_ThroughRealClient(Options options, GenAiConfiguration config)
        {
            using var store = GetDocumentStore(options);
            await store.Maintenance.SendAsync(new PutConnectionStringOperation<AiConnectionString>(config.Connection));

            var agentId = await CreateAssistantAgentAsync(store, config);

            var chat = store.AI.Conversation(agentId, "chats/",
                new AiConversationCreationOptions { SnapshotEachTurn = true });
            chat.SetUserPrompt("Remember my favorite color is blue.");
            var r = await chat.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, r.Status);

            var fork = await store.AI.ForkConversationAsync(chat.Id, "forked/2");
            Assert.Equal("forked/2", fork.ConversationId);
            Assert.False(string.IsNullOrEmpty(fork.ChangeVector));

            var forkedMessages = await store.AI.GetConversationMessagesAsync("forked/2");
            Assert.NotEmpty(forkedMessages.Messages);

            // The forked conversation can continue from the snapshotted state.
            var forkedChat = store.AI.Conversation(agentId, fork.ConversationId,
                new AiConversationCreationOptions(), fork.ChangeVector);
            forkedChat.SetUserPrompt("What is my favorite color?");
            var rf = await forkedChat.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, rf.Status);
            Assert.NotNull(rf.Answer);
        }

        [RavenMultiplatformTheory(RavenTestCategory.Ai, RavenArchitecture.AllX64)]
        [RavenGenAiData(IntegrationType = RavenAiIntegration.OpenAi, DatabaseMode = RavenDatabaseMode.Single)]
        public async Task EveryTurn_LeavesAPointOfItsOwn(Options options, GenAiConfiguration config)
        {
            using var store = GetDocumentStore(options);
            await store.Maintenance.SendAsync(new PutConnectionStringOperation<AiConnectionString>(config.Connection));

            var agentId = await CreateAssistantAgentAsync(store, config);
            var chat = store.AI.Conversation(agentId, "chats/",
                new AiConversationCreationOptions { SnapshotEachTurn = true });

            for (int i = 0; i < 3; i++)
            {
                chat.SetUserPrompt($"Message number {i}.");
                var r = await chat.RunAsync<AssistantAnswer>();
                Assert.Equal(AiConversationResult.Done, r.Status);
            }

            var questions = (await store.AI.GetConversationMessagesAsync(chat.Id)).Messages
                .Where(m => m.Role == AiMessageRole.User).ToArray();
            Assert.Equal(3, questions.Length);
            Assert.All(questions, q => Assert.True(q.CanRewindToHere));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task RewindAsync_BeforeFirstRun_Throws()
        {
            using var store = GetDocumentStore();

            // A brand-new conversation has no server-side id until the first RunAsync, so there is
            // nothing to rewind yet - the call must fail fast rather than hit the server.
            var chat = store.AI.Conversation("some-agent", "chats/", new AiConversationCreationOptions());

            await Assert.ThrowsAsync<InvalidOperationException>(() => chat.RewindAsync(seq: 1));
        }

        [RavenMultiplatformTheory(RavenTestCategory.Ai, RavenArchitecture.AllX64)]
        [RavenGenAiData(IntegrationType = RavenAiIntegration.OpenAi, DatabaseMode = RavenDatabaseMode.Single)]
        public async Task RewindInPlaceByToken_ThenContinue_RealClient(Options options, GenAiConfiguration config)
        {
            using var store = GetDocumentStore(options);
            await store.Maintenance.SendAsync(new PutConnectionStringOperation<AiConnectionString>(config.Connection));

            var agentId = await CreateAssistantAgentAsync(store, config);
            var chat = store.AI.Conversation(agentId, "chats/",
                new AiConversationCreationOptions { SnapshotEachTurn = true });

            // Turn 1: establish a checkpoint we can rewind back to.
            chat.SetUserPrompt("Remember the secret word is 'apple'.");
            var r1 = await chat.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, r1.Status);

            var messagesAtCheckpoint = (await store.AI.GetConversationMessagesAsync(chat.Id)).Messages.Count;

            // Turn 2: advance the conversation past the checkpoint on the SAME instance.
            chat.SetUserPrompt("Actually, change the secret word to 'banana'.");
            var r2 = await chat.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, r2.Status);

            var messagesAfterTurn2 = (await store.AI.GetConversationMessagesAsync(chat.Id)).Messages.Count;
            Assert.True(messagesAfterTurn2 > messagesAtCheckpoint,
                $"Expected turn 2 ({messagesAfterTurn2}) to have more messages than the checkpoint ({messagesAtCheckpoint}).");

            // Rewind IN PLACE by the question of turn 2, which drops it and everything after.
            var questionOfTurnTwo = (await store.AI.GetConversationMessagesAsync(chat.Id)).Messages
                .Last(m => m.Role == AiMessageRole.User).Seq;
            var rewind = await store.AI.RewindConversationAsync(chat.Id, questionOfTurnTwo, chat.ChangeVector);
            Assert.Equal(chat.Id, rewind.ConversationId);
            Assert.False(string.IsNullOrEmpty(rewind.ChangeVector));

            // The conversation is restored to the checkpoint — turn 2 was dropped.
            var messagesAfterRewind = (await store.AI.GetConversationMessagesAsync(chat.Id)).Messages.Count;
            Assert.Equal(messagesAtCheckpoint, messagesAfterRewind);

            // Continue AFTER the rewind, through the real client. The rewind wrote the document
            // out-of-band, so bind a conversation handle to the rewound change vector and keep going.
            var rewound = store.AI.Conversation(agentId, chat.Id, new AiConversationCreationOptions(), rewind.ChangeVector);
            rewound.SetUserPrompt("What is the secret word?");
            var r3 = await rewound.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, r3.Status);
            Assert.NotNull(r3.Answer);

            // The continued turn extended the rewound conversation from the checkpoint.
            var messagesAfterContinue = (await store.AI.GetConversationMessagesAsync(chat.Id)).Messages.Count;
            Assert.True(messagesAfterContinue > messagesAfterRewind,
                $"Expected the continued conversation ({messagesAfterContinue}) to have more messages than the rewound checkpoint ({messagesAfterRewind}).");
        }

        [RavenMultiplatformTheory(RavenTestCategory.Ai, RavenArchitecture.AllX64)]
        [RavenGenAiData(IntegrationType = RavenAiIntegration.OpenAi, DatabaseMode = RavenDatabaseMode.Single)]
        public async Task SnapshotEachTurn_RewindToChosenTurn_ThenContinue_RealClient(Options options, GenAiConfiguration config)
        {
            using var store = GetDocumentStore(options);
            await store.Maintenance.SendAsync(new PutConnectionStringOperation<AiConnectionString>(config.Connection));

            var agentId = await CreateAssistantAgentAsync(store, config);

            var chat = store.AI.Conversation(agentId, "chats/",
                new AiConversationCreationOptions { SnapshotEachTurn = true });

            // Turn 1 - the point we will rewind back to.
            chat.SetUserPrompt("The secret word is 'apple'.");
            var r1 = await chat.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, r1.Status);

            var messagesAfterTurn1 = (await store.AI.GetConversationMessagesAsync(chat.Id)).Messages.Count;

            chat.SetUserPrompt("Change the secret word to 'banana'.");
            var r2 = await chat.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, r2.Status);
            var questionOfTurnTwo = (await store.AI.GetConversationMessagesAsync(chat.Id)).Messages
                .Last(m => m.Role == AiMessageRole.User).Seq;

            // Turn 3 — advance further, so the rewind has something to discard.
            chat.SetUserPrompt("Change the secret word to 'cherry'.");
            var r3 = await chat.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, r3.Status);

            var messagesAfterTurn3 = (await store.AI.GetConversationMessagesAsync(chat.Id)).Messages.Count;
            Assert.True(messagesAfterTurn3 > messagesAfterTurn1,
                $"Expected 3 turns ({messagesAfterTurn3}) to have more messages than 1 turn ({messagesAfterTurn1}).");

            var rewind = await store.AI.RewindConversationAsync(chat.Id, questionOfTurnTwo, chat.ChangeVector);
            Assert.Equal(chat.Id, rewind.ConversationId);
            Assert.False(string.IsNullOrEmpty(rewind.ChangeVector));

            // The conversation is restored to its state right after turn 1.
            var messagesAfterRewind = (await store.AI.GetConversationMessagesAsync(chat.Id)).Messages.Count;
            Assert.Equal(messagesAfterTurn1, messagesAfterRewind);

            // Continue from the rewound point through the real client.
            var rewound = store.AI.Conversation(agentId, chat.Id,
                new AiConversationCreationOptions { SnapshotEachTurn = true }, rewind.ChangeVector);
            rewound.SetUserPrompt("What is the secret word?");
            var r4 = await rewound.RunAsync<AssistantAnswer>();
            Assert.Equal(AiConversationResult.Done, r4.Status);
            Assert.NotNull(r4.Answer);

            var messagesAfterContinue = (await store.AI.GetConversationMessagesAsync(chat.Id)).Messages.Count;
            Assert.True(messagesAfterContinue > messagesAfterRewind,
                $"Expected the continued conversation ({messagesAfterContinue}) to have more messages than the rewound point ({messagesAfterRewind}).");
        }
    }
}
