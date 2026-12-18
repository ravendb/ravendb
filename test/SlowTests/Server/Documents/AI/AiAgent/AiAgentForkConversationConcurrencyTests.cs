using System.Threading.Tasks;
using Newtonsoft.Json.Linq;
using Raven.Client.Exceptions;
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
        public async Task G1_Fork_TheSamePointTwice_ToDifferentIds()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "fork-a");
            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "fork-b");

            var msgsA = await GetDetailedMessagesAsync(store, "fork-a");
            var msgsB = await GetDetailedMessagesAsync(store, "fork-b");
            AssertExactMessageCount(msgsA, 1, "fork-a stands where turn 2 was asked");
            AssertExactMessageCount(msgsB, 1, "fork-b stands at the same point");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task G2_Fork_ToAnIdTheFirstForkJustTook_IsRefusedOnlyWhenAskedToBe()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "same-target");

            // an empty change vector is how a caller says the target has to be new
            var lastQuestion = await TheLastQuestionAsync(store, "chats/1");
            await Assert.ThrowsAsync<ConcurrencyException>(() =>
                store.AI.ForkConversationAsync("chats/1", lastQuestion, "same-target", expectedChangeVector: string.Empty));

            // without one, the second fork simply writes over the first
            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "same-target");

            var msgs = await GetDetailedMessagesAsync(store, "same-target");
            AssertExactMessageCount(msgs, 1, "both forks restore the same point");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task G5_ATurnThatSnapshots_IsRefusedWhenAnotherTurnCommitsDuringTheModelCall()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/Search/abc");

            // the turn's put is anchored to the version it read, so a concurrent commit is a conflict
            await Assert.ThrowsAsync<ConcurrencyException>(() =>
                RunTurnWhileAnotherTurnCommitsAsync(database, "chats/1", "turn 2",
                    duringTheCall: () =>
                    {
                        using var session = store.OpenSession();
                        var sub = session.Load<JObject>("chats/1/Search/abc");
                        sub["Agent"] = "changed-by-the-other-turn";
                        session.SaveChanges();
                    }));

            Assert.Contains("concurrent turn", GetDocumentAsJObject(store, "chats/1").ToString());
            Assert.Equal("changed-by-the-other-turn", GetDocumentAsJObject(store, "chats/1/Search/abc")["Agent"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task G3_Fork_FromAnEarlierPoint_ReturnsTheEarlierState()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            // Run more turns after the snapshot
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 4", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 3"), "forked/1");

            var forkedMessages = await GetDetailedMessagesAsync(store, "forked/1");
            var originalMessages = await GetDetailedMessagesAsync(store, "chats/1");

            AssertExactMessageCount(forkedMessages, 2, "the copy stands where turn 3 was asked");
            AssertExactMessageCount(originalMessages, 4, "original after 4 turns");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task G6_AStreamingTurn_RefusesAConcurrentWrite_AfterItHasAlreadyStreamed()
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
        public async Task G4_Fork_ThenContinueOriginal()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);

            // Continue original
            await RunTurnAsync(database, "chats/1", "turn 3 on original", snapshotEachTurn: true);
            Assert.Equal(3, PointsOf(store, "chats/1").Count);

            // Continue fork
            var rf = await RunTurnAsync(database, "forked/1", "turn on fork", snapshotEachTurn: true);
            Assert.NotNull(rf.Response);

            var originalMessages = await GetDetailedMessagesAsync(store, "chats/1");
            var forkedMessages = await GetDetailedMessagesAsync(store, "forked/1");

            Assert.NotNull(originalMessages);
            Assert.NotEmpty(originalMessages.Messages);
            Assert.NotNull(forkedMessages);
            Assert.NotEmpty(forkedMessages.Messages);

            AssertExactMessageCount(originalMessages, 3, "original after 3 turns");
            AssertExactMessageCount(forkedMessages, 2, "the copy: one restored turn and one of its own");
        }
    }
}
