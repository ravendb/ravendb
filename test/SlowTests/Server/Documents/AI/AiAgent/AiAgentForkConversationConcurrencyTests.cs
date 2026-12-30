using System.Threading.Tasks;
using Raven.Client.Exceptions;
using Raven.Client.Util;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentForkConversationConcurrencyTests : AiAgentForkConversationTestBase
    {
        public AiAgentForkConversationConcurrencyTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task RewindAndFork_CheckTheExpectedChangeVector()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            var token = await TokenOfTheQuestionAsync(store, "chats/1", "turn 2");
            var outdated = GetChangeVector(store, "chats/1");

            // someone else asks another question in the meantime
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/2", "a target");
            var current = GetChangeVector(store, "chats/1");
            var target = GetChangeVector(store, "chats/2");

            await Assert.ThrowsAsync<ConcurrencyException>(() => store.AI.RewindConversationAsync("chats/1", token, outdated));
            await Assert.ThrowsAsync<ConcurrencyException>(() => store.AI.ForkConversationAsync("chats/1", token, "chats/2", outdated));
            await Assert.ThrowsAsync<ConcurrencyException>(() => store.AI.ForkConversationAsync("chats/1", token, "chats/2", expectedChangeVector: string.Empty));
            await Assert.ThrowsAsync<ConcurrencyException>(() => store.AI.ForkConversationAsync("chats/1", token, "chats/3", outdated));

            Assert.Equal(current, GetChangeVector(store, "chats/1"));
            Assert.Equal(target, GetChangeVector(store, "chats/2"));
            Assert.False(DocumentExists(store, "chats/3"));

            var fork = await store.AI.ForkConversationAsync("chats/1", token, "chats/2", target);
            Assert.Equal(GetChangeVector(store, "chats/2"), fork.ChangeVector);
            await store.AI.ForkConversationAsync("chats/1", token, "chats/2");

            var replaced = await GetDetailedMessagesAsync(store, "chats/2");
            AssertExactMessageCount(replaced, 1, "replaced by the fork, which ends before turn 2");
            Assert.Contains(replaced.Messages, m => m.Content == "turn 1");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task AStreamingTurn_RefusesAConcurrentWrite()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            var (streamed, error) = await RunStreamingTurnWithConcurrentWriteAsync(
                database, store, "chats/1", "turn 2", snapshotEachTurn: true);
            // the answer reached the client before the turn found out it could not be written
            Assert.Contains("turn 2 - response", streamed);
            Assert.IsType<ConcurrencyException>(error);

            var messages = await GetDetailedMessagesAsync(store, "chats/1");
            AssertExactMessageCount(messages, 1, "the refused turn was not written");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task TwoFirstTurnsOfTheSameConversation_TheSecondWriteIsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await Assert.ThrowsAsync<ConcurrencyException>(() => RunTurnAsync(database, "chats/1", "slow",
                duringTheCall: () => AsyncHelpers.RunSync(() => RunTurnAsync(database, "chats/1", "fast"))));

            var messages = await GetDetailedMessagesAsync(store, "chats/1");
            AssertExactMessageCount(messages, 1, "the refused turn was not written");
            Assert.Contains(messages.Messages, m => m.Content == "fast");
        }
    }
}
