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
        public async Task I1_SnapshotToken_IsNull_WhenFlagDisabled()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var r1 = await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: false);
            Assert.Null(r1.SnapshotToken);

            var r2 = await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: false);
            Assert.Null(r2.SnapshotToken);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task I2_TheFlagCannotBeRaisedMidConversation()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var r1 = await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: false);
            Assert.Null(r1.SnapshotToken);

            // the conversation was created without it, so a later turn asking for it is not heard
            var r2 = await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            Assert.Null(r2.SnapshotToken);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task I3_TheFlagCannotBeLoweredMidConversation()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            var r2 = await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            var r3 = await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: false);

            Assert.NotNull(r2.SnapshotToken);
            Assert.NotNull(r3.SnapshotToken);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", "forked/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 3"));
            Assert.Equal("forked/1", forkResult.ConversationId);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task I4_ACopyKeepsTheFlagOfTheConversationItWasMadeFrom()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);

            var result = await RunTurnAsync(database, "forked/1", "new direction", snapshotEachTurn: false);
            Assert.NotNull(result.Response);
            Assert.NotNull(result.SnapshotToken);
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
                store.AI.ForkConversationAsync("chats/1", "copy/1", firstQuestion));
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
        public async Task I6_ASubConversationTakesNoPointsOfItsOwn()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/Search/abc", withMessages: true);

            // the root takes points, and the flag does not descend with the sub-conversation
            Assert.True((await GetDetailedMessagesAsync(store, "chats/1")).Messages
                .Single(m => m.Role == AiMessageRole.User && m.Content?.Contains("turn 1") == true).CanRewindToHere);

            var sub = await GetDetailedMessagesAsync(store, "chats/1/Search/abc");
            Assert.Contains(sub.Messages, m => m.Role == AiMessageRole.User);
            Assert.All(sub.Messages, m => Assert.False(m.CanRewindToHere));

            var question = sub.Messages.Single(m => m.Role == AiMessageRole.User);
            var ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.RewindConversationAsync("chats/1/Search/abc", question.Seq, GetChangeVector(store, "chats/1/Search/abc")));

            Assert.Contains("keeps no points", ex.Message);
            Assert.Contains("its root", ex.Message);
        }
    }
}
