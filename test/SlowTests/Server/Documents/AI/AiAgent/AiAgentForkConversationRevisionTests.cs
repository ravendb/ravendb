using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations.Revisions;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentForkConversationRevisionTests : AiAgentForkConversationTestBase
    {
        public AiAgentForkConversationRevisionTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task AForkWrittenBackOverItsSource_LeavesBothAbleToRewind()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration
            {
                Collections = new Dictionary<string, RevisionsCollectionConfiguration>
                {
                    [Raven.Client.Constants.Documents.Collections.AiAgentConversationCollection] = new RevisionsCollectionConfiguration
                    {
                        MinimumRevisionsToKeep = 10
                    }
                }
            }));

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");
            var questionOfTurnTwo = await TokenOfTheQuestionAsync(store, "forked/1", "turn 2");

            await RunTurnAsync(database, "chats/1", "turn 4", snapshotEachTurn: true);

            var revisions = CountRevisions(store, "chats/1");

            await store.AI.ForkConversationAsync("forked/1", await TokenOfTheLastQuestionAsync(store, "forked/1"), "chats/1", expectedChangeVector: GetChangeVector(store, "chats/1"));

            Assert.Equal(revisions + 1, CountRevisions(store, "chats/1"));

            await RunTurnAsync(database, "chats/1", "turn 5", snapshotEachTurn: true);
            var again = await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/2");
            Assert.Equal("forked/2", again.ConversationId);
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "forked/2"), 1, "the original, as the fork left it");

            await store.AI.RewindConversationAsync("forked/1", questionOfTurnTwo, GetChangeVector(store, "forked/1"));
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "forked/1"), 1, "the fork, back before turn 2");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task WithoutRevisions_OnlyTheFirstQuestionHasAToken()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            // as in a new database; the test base turns revisions on
            await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration()));

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            Assert.Equal(0, CountRevisions(store, "chats/1"));

            var questionOfTurnTwo = await TokenOfTheQuestionAsync(store, "chats/1", "turn 2");

            var ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.RewindConversationAsync("chats/1", questionOfTurnTwo, GetChangeVector(store, "chats/1")));

            Assert.Contains("No snapshot token", ex.Message);
        }
    }
}
