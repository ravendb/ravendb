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
        public async Task G1_Fork_TheSameTokenTwice_ToDifferentIds()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            var r2 = await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);

            await store.AI.ForkConversationAsync(r2.SnapshotToken, "fork-a");
            await store.AI.ForkConversationAsync(r2.SnapshotToken, "fork-b");

            var msgsA = await GetDetailedMessagesAsync(store, "fork-a");
            var msgsB = await GetDetailedMessagesAsync(store, "fork-b");
            AssertExactMessageCount(msgsA, 2, "fork-a from the snapshot turn 2 left");
            AssertExactMessageCount(msgsB, 2, "fork-b from the same snapshot");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task G2_Fork_ToAnIdTheFirstForkJustTook_IsRefusedOnlyWhenAskedToBe()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            var r2 = await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);

            await store.AI.ForkConversationAsync(r2.SnapshotToken, "same-target");

            // an empty change vector is how a caller says the target has to be new
            await Assert.ThrowsAsync<ConcurrencyException>(() =>
                store.AI.ForkConversationAsync(r2.SnapshotToken, "same-target", expectedChangeVector: string.Empty));

            // without one, the second fork simply writes over the first
            await store.AI.ForkConversationAsync(r2.SnapshotToken, "same-target");

            var msgs = await GetDetailedMessagesAsync(store, "same-target");
            AssertExactMessageCount(msgs, 2, "both forks restore the same snapshot");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task G5_ATurnThatSnapshots_IsRefusedWhenAnotherTurnCommitsDuringTheModelCall()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/Search/abc");

            // the snapshot freezes the whole tree before the turn and anchors the turn's put to it,
            // so a turn that commits while the model is answering is no longer silently overwritten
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
        public async Task G3_Fork_FromOlderToken_ReturnsOlderState()
        {
            // Forking from an older snapshot token always returns the state at that snapshot,
            // regardless of how many turns have been added since. The fork reads from the
            // immutable revision, not the live document.
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            var r2 = await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);

            // Run more turns after the snapshot
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 4", snapshotBeforeRunning: true);

            // Fork from the old token (the state turn 2 left)
            var forkResult = await store.AI.ForkConversationAsync(r2.SnapshotToken, "forked/1");

            // Fork should have 2 turns (5 messages), original should have 4 turns (9 messages)
            var forkedMessages = await GetDetailedMessagesAsync(store, "forked/1");
            var originalMessages = await GetDetailedMessagesAsync(store, "chats/1");

            AssertExactMessageCount(forkedMessages, 2, "fork from the snapshot turn 2 left");
            AssertExactMessageCount(originalMessages, 4, "original after 4 turns");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task G6_AStreamingTurn_RefusesAConcurrentWrite_AfterItHasAlreadyStreamed()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);

            var (streamed, error) = await RunStreamingTurnWithConcurrentWriteAsync(
                database, store, "chats/1", "turn 2", snapshotBeforeRunning: true);
            // the answer reached the client before the turn found out it could not be written
            Assert.Contains("turn 2 - response", streamed);
            Assert.IsType<ConcurrencyException>(error);

            // and the turn left nothing behind: the conversation is as the other writer left it
            var messages = await GetDetailedMessagesAsync(store, "chats/1");
            AssertExactMessageCount(messages, 1, "the refused turn was not written");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task G4_Fork_ThenContinueOriginal()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            var r2 = await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);

            var forkResult = await store.AI.ForkConversationAsync(r2.SnapshotToken, "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);

            // Continue original
            var r3 = await RunTurnAsync(database, "chats/1", "turn 3 on original", snapshotBeforeRunning: true);
            Assert.NotNull(r3.SnapshotToken);

            // Continue fork
            var rf = await RunTurnAsync(database, "forked/1", "turn on fork", snapshotBeforeRunning: true);
            Assert.NotNull(rf.Response);

            var originalMessages = await GetDetailedMessagesAsync(store, "chats/1");
            var forkedMessages = await GetDetailedMessagesAsync(store, "forked/1");

            Assert.NotNull(originalMessages);
            Assert.NotEmpty(originalMessages.Messages);
            Assert.NotNull(forkedMessages);
            Assert.NotEmpty(forkedMessages.Messages);

            // Original has 3 turns, fork has 2 (from the snapshot) + 1 new = 3 turns
            AssertExactMessageCount(originalMessages, 3, "original after 3 turns");
            AssertExactMessageCount(forkedMessages, 3, "forked with 2 restored + 1 new turn");
        }
    }
}
