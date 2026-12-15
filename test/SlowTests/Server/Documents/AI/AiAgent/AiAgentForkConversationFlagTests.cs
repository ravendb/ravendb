using System.Threading.Tasks;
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
    }
}
