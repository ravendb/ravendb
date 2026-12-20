using System;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations.AI.Agents;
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
        public async Task I1_WithoutTheFlag_NoQuestionKeepsAPoint()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: false);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: false);

            Assert.Empty(PointsOf(store, "chats/1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task I2_TheFlagCannotBeRaisedMidConversation()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: false);

            // the conversation was created without it, so a later turn asking for it is not heard
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            Assert.Empty(PointsOf(store, "chats/1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task I3_TheFlagCannotBeLoweredMidConversation()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: false);

            // the conversation keeps them because it was created with the flag, whatever a later turn asks for
            Assert.Equal(3, PointsOf(store, "chats/1").Count);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 3"), "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task I4_ACopyKeepsTheFlagOfTheConversationItWasMadeFrom()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);

            var inherited = PointsOf(store, "forked/1");

            var result = await RunTurnAsync(database, "forked/1", "new direction", snapshotEachTurn: false);
            Assert.NotNull(result.Response);

            // the copy was created with the flag, so its own turn keeps a point although it did not ask for one
            Assert.Equal(inherited.Count + 1, PointsOf(store, "forked/1").Count);
            Assert.StartsWith("forked/1.", PointsOf(store, "forked/1").Last());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task I5_WithoutTheFlag_NeitherTheCopyNorTheReadAtAPointIsAllowed()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: false);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: false);

            var firstQuestion = await SeqOfTheQuestionAsync(store, "chats/1", "turn 1");

            // the fork walks the same path as the rewind, and the read at a point walks it too
            var refusedCopy = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.ForkConversationAsync("chats/1", firstQuestion, "copy/1"));
            Assert.Contains("keeps no points", refusedCopy.Message);
            Assert.False(DocumentExists(store, "copy/1"));

            var refusedRead = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
                {
                    ConversationId = "chats/1",
                    Seq = firstQuestion
                }));
            Assert.Contains("keeps no points", refusedRead.Message);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task I6_ASubConversationsTranscriptOffersNoPoints()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/Search/abc", withMessages: true);

            // the root takes points, and the flag does not descend with the sub-conversation
            Assert.True((await GetDetailedMessagesAsync(store, "chats/1")).Messages.Any(m => m.HasPoint));

            var sub = await GetDetailedMessagesAsync(store, "chats/1/Search/abc");
            Assert.Contains(sub.Messages, m => m.Role == AiMessageRole.User);
            Assert.DoesNotContain(sub.Messages, m => m.HasPoint);
            Assert.Empty(PointsOf(store, "chats/1/Search/abc"));
        }
    }
}
