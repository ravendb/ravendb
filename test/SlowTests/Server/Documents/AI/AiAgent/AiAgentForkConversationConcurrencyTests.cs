using System;
using System.Linq;
using System.Threading.Tasks;
using Newtonsoft.Json.Linq;
using Raven.Client.Documents;
using Raven.Client.Documents.Session;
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
        public async Task G1_Fork_TwoClientsForkSameTokenToDifferentIds()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            var r2 = await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);

            var task1 = store.AI.ForkConversationAsync(r2.SnapshotToken, "fork-a");
            var task2 = store.AI.ForkConversationAsync(r2.SnapshotToken, "fork-b");

            await Task.WhenAll(task1, task2);

            var msgsA = await store.AI.GetConversationMessagesAsync("fork-a");
            var msgsB = await store.AI.GetConversationMessagesAsync("fork-b");
            Assert.NotNull(msgsA);
            Assert.NotEmpty(msgsA.Messages);
            Assert.NotNull(msgsB);
            Assert.NotEmpty(msgsB.Messages);
        }
        [RavenFact(RavenTestCategory.Ai)]
        public async Task G2_Fork_TwoClientsForkToSameNewId()
        {
            // The id is free when both start, so whoever gets there first creates the conversation
            // and the other is refused: writing over what is already there has to be asked for.
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            var r2 = await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);

            var outcomes = await Task.WhenAll(
                TryForkAsync(store, r2.SnapshotToken, "same-target"),
                TryForkAsync(store, r2.SnapshotToken, "same-target"));

            Assert.Equal(1, outcomes.Count(succeeded => succeeded));

            var msgs = await store.AI.GetConversationMessagesAsync("same-target");
            Assert.NotNull(msgs);
            Assert.NotEmpty(msgs.Messages);
        }

        private static async Task<bool> TryForkAsync(IDocumentStore store, string token, string target)
        {
            try
            {
                await store.AI.ForkConversationAsync(token, target);
                return true;
            }
            catch (Exception)
            {
                return false;
            }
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

            // Fork from the old token (before turn 2)
            var forkResult = await store.AI.ForkConversationAsync(r2.SnapshotToken, "forked/1");

            // Fork should have turn 1 only (3 messages), original should have 4 turns (9 messages)
            var forkedMessages = await GetDetailedMessagesAsync(store, "forked/1");
            var originalMessages = await GetDetailedMessagesAsync(store, "chats/1");

            AssertExactMessageCount(forkedMessages, 1, "fork from snapshot before turn 2");
            AssertExactMessageCount(originalMessages, 4, "original after 4 turns");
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

            // Original has 3 turns, fork has 1 (from snapshot) + 1 new = 2 turns
            AssertExactMessageCount(originalMessages, 3, "original after 3 turns");
            AssertExactMessageCount(forkedMessages, 2, "forked with 1 restored + 1 new turn");
        }
    }
}
