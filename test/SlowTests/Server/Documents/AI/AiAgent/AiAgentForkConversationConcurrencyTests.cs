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
        public async Task Fork_ToAnExistingId_IsRefusedOnlyWithAnEmptyChangeVector()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "same-target");

            var lastQuestion = await TokenOfTheLastQuestionAsync(store, "chats/1");
            await Assert.ThrowsAsync<ConcurrencyException>(() =>
                store.AI.ForkConversationAsync("chats/1", lastQuestion, "same-target", expectedChangeVector: string.Empty));

            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "same-target");

            var msgs = await GetDetailedMessagesAsync(store, "same-target");
            AssertExactMessageCount(msgs, 1, "both forks restore the same state");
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
