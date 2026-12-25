using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations.AI.Agents;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentForkConversationBasicTests : AiAgentForkConversationTestBase
    {
        public AiAgentForkConversationBasicTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task EveryQuestion_HasATokenOfItsOwn()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var tokens = TokensOf(store, "chats/1");

            Assert.Equal(3, tokens.Count);
            Assert.Equal(3, tokens.Distinct().Count());

            // nothing was said before the first question
            Assert.Equal(string.Empty, tokens[0]);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task Fork_ToANewId_LeavesTheSourceAlone()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 3"), "forked/1");

            Assert.Equal("forked/1", forkResult.ConversationId);
            Assert.NotNull(forkResult.ChangeVector);

            var forkedMessages = await GetDetailedMessagesAsync(store, "forked/1");
            var originalMessages = await GetDetailedMessagesAsync(store, "chats/1");

            Assert.NotNull(forkedMessages);
            Assert.NotNull(originalMessages);

            AssertExactMessageCount(forkedMessages, 2, "forked from the snapshot turn 2 left");
            AssertExactMessageCount(originalMessages, 3, "original after 3 turns");
        }
    }
}
