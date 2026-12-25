using System.Threading.Tasks;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Documents;
using Raven.Client.Exceptions;
using Raven.Server.Documents;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentForkConversationCrudTests : AiAgentForkConversationTestBase
    {
        public AiAgentForkConversationCrudTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task AToken_HoldsTheSubConversationsAsItsQuestionFoundThem()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            for (int turn = 2; turn <= 4; turn++)
            {
                await RunTurnTouchingDuringTheCallAsync(database, store, "chats/1", $"turn {turn}",
                    documentToTouch: "chats/1/sub1", agentValue: $"written by turn {turn}");
            }

            // turn 4 was asked when turn 3 had just written
            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");

            Assert.Equal("written by turn 3", GetDocumentAsJObject(store, "forked/1/sub1")?["Agent"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task AForkOfAFork_HoldsTheStateTheFirstForkWasMadeWith()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            for (int turn = 2; turn <= 3; turn++)
            {
                await RunTurnTouchingDuringTheCallAsync(database, store, "chats/1", $"turn {turn}",
                    documentToTouch: "chats/1/sub1", agentValue: $"written by turn {turn}");
            }

            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.Equal("written by turn 2", GetDocumentAsJObject(store, "forked/1/sub1")?["Agent"]?.ToString());

            await RunTurnTouchingDuringTheCallAsync(database, store, "forked/1", "turn 4",
                documentToTouch: "forked/1/sub1", agentValue: "written by turn 4");

            await store.AI.ForkConversationAsync("forked/1", await TokenOfTheLastQuestionAsync(store, "forked/1"), "forked/2");

            Assert.Equal("written by turn 2", GetDocumentAsJObject(store, "forked/2/sub1")?["Agent"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task ATokenTakenAfterARewind_NamesTheRestoredState()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            for (int turn = 2; turn <= 4; turn++)
            {
                await RunTurnTouchingDuringTheCallAsync(database, store, "chats/1", $"turn {turn}",
                    documentToTouch: "chats/1/sub1", agentValue: $"written by turn {turn}");
            }

            await store.AI.RewindConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 3"),
                GetChangeVector(store, "chats/1"));

            Assert.Equal("written by turn 2", GetDocumentAsJObject(store, "chats/1/sub1")?["Agent"]?.ToString());

            await RunTurnTouchingDuringTheCallAsync(database, store, "chats/1", "turn 5",
                documentToTouch: "chats/1/sub1", agentValue: "written by turn 5");

            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");

            Assert.Equal("written by turn 2", GetDocumentAsJObject(store, "forked/1/sub1")?["Agent"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task ATokenTakenInAFork_NamesTheForksOwnSubConversations()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            for (int turn = 2; turn <= 3; turn++)
            {
                await RunTurnTouchingDuringTheCallAsync(database, store, "chats/1", $"turn {turn}",
                    documentToTouch: "chats/1/sub1", agentValue: $"written by turn {turn}");
            }

            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.True(DocumentExists(store, "forked/1/sub1"), "the fork was made without its sub-conversation");

            await RunTurnTouchingDuringTheCallAsync(database, store, "forked/1", "turn 4",
                documentToTouch: "forked/1/sub1", agentValue: "written by turn 4");

            await store.AI.RewindConversationAsync("forked/1", await TokenOfTheLastQuestionAsync(store, "forked/1"),
                GetChangeVector(store, "forked/1"));

            Assert.True(DocumentExists(store, "forked/1/sub1"), "the fork names a sub-conversation that is gone");

            Assert.Equal("written by turn 2", GetDocumentAsJObject(store, "forked/1/sub1")?["Agent"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task AMissingSubConversation_DoesNotPreventAToken()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            // a sub-conversation can expire before its root
            DeleteDocument(store, "chats/1/sub1");

            await AddQuestionWithTokenAsync(store, database, "chats/1");

            var fork = await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.Equal("forked/1", fork.ConversationId);
            Assert.False(DocumentExists(store, "forked/1/sub1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task ATurnWithoutAChangeVector_RefusesAConcurrentWrite()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            await Assert.ThrowsAsync<ConcurrencyException>(() => RunTurnWithConcurrentWriteAsync(
                database, store, "chats/1", "turn 2", changeVector: null, snapshotEachTurn: true));

            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 1, "the refused turn left nothing behind");
        }
    }
}
