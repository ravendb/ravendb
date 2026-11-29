using System;
using System.Threading.Tasks;
using Raven.Client.Exceptions;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentForkConversationCrudTests : AiAgentForkConversationTestBase
    {
        public AiAgentForkConversationCrudTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K1_CreateSnapshot_WithoutRunAsync()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: false);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: false);

            var snapshot = await store.AI.CreateSnapshotAsync("chats/1");
            Assert.NotNull(snapshot);
            Assert.NotNull(snapshot.Token);

            var forkResult = await store.AI.ForkConversationAsync(snapshot.Token, "from-snapshot");
            Assert.Equal("from-snapshot", forkResult.ConversationId);

            var messages = await store.AI.GetConversationMessagesAsync("from-snapshot");
            Assert.NotNull(messages);
            Assert.NotEmpty(messages.Messages);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K2_GetConversationSnapshots_ReturnsAll()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotBeforeRunning: true);

            var snapshots = await store.AI.GetConversationSnapshotsAsync("chats/1");

            Assert.True(snapshots.Count >= 2, $"Expected at least 2 snapshots, got {snapshots.Count}");

            foreach (var snapshot in snapshots)
            {
                Assert.NotNull(snapshot.Token);
                Assert.True(snapshot.CreatedAt > DateTime.MinValue);
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K3_GetConversationSnapshots_ExcludesPurgedRevisions()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotBeforeRunning: true);

            var snapshotsBefore = await store.AI.GetConversationSnapshotsAsync("chats/1");
            Assert.True(snapshotsBefore.Count > 0, "Should have snapshots before purge");

            await store.AI.PurgeConversationSnapshotsAsync("chats/1");

            var snapshotsAfter = await store.AI.GetConversationSnapshotsAsync("chats/1");
            Assert.Equal(0, snapshotsAfter.Count);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K4_GetConversationSnapshots_EmptyForNoSnapshots()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: false);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: false);

            var snapshots = await store.AI.GetConversationSnapshotsAsync("chats/1");
            Assert.Empty(snapshots);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K5_PurgeConversationSnapshots_ConversationStillWorks()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotBeforeRunning: true);

            await store.AI.PurgeConversationSnapshotsAsync("chats/1");

            var messages = await store.AI.GetConversationMessagesAsync("chats/1");
            Assert.NotNull(messages);
            Assert.NotEmpty(messages.Messages);

            var r4 = await RunTurnAsync(database, "chats/1", "turn 4 after purge", snapshotBeforeRunning: false);
            Assert.NotNull(r4.Response);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K6_PurgeConversationSnapshots_DoesNotAffectOtherConversations()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/a", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/a", "turn 2", snapshotBeforeRunning: true);

            await RunTurnAsync(database, "chats/b", "turn 1", snapshotBeforeRunning: true);
            var rB2 = await RunTurnAsync(database, "chats/b", "turn 2", snapshotBeforeRunning: true);

            await store.AI.PurgeConversationSnapshotsAsync("chats/a");

            var forkResult = await store.AI.ForkConversationAsync(rB2.SnapshotToken, "forked-b");
            Assert.Equal("forked-b", forkResult.ConversationId);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K7_PurgeConversationSnapshots_NonExistentConversation()
        {
            using var store = GetDocumentStore();

            // Should not throw
            await store.AI.PurgeConversationSnapshotsAsync("nonexistent/id");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K8_PurgeConversationSnapshots_DeletesRevisionsButPreservesConversation()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotBeforeRunning: true);

            var r3 = await RunTurnAsync(database, "chats/1", "turn 3 for token", snapshotBeforeRunning: true);
            Assert.NotNull(r3.SnapshotToken);

            var preFork = await store.AI.ForkConversationAsync(r3.SnapshotToken, "pre-purge-fork");
            Assert.Equal("pre-purge-fork", preFork.ConversationId);

            await store.AI.PurgeConversationSnapshotsAsync("chats/1");

            var ex = await Assert.ThrowsAnyAsync<Exception>(async () =>
                await store.AI.ForkConversationAsync(r3.SnapshotToken, "post-purge-fork"));
            Assert.Contains("no longer exists", ex.Message);

            var messages = await store.AI.GetConversationMessagesAsync("chats/1");
            Assert.NotNull(messages);
            Assert.NotEmpty(messages.Messages);

            var r4 = await RunTurnAsync(database, "chats/1", "turn 4 after purge", snapshotBeforeRunning: false);
            Assert.NotNull(r4.Response);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K9_RevisionsRetention_LimitsSnapshotCount()
        {
            // Test: With revisions retention set to max 3, running 5 turns with snapshots
            //        should result in only 3 snapshots being available (oldest are purged).
            // Reasoning: The standard revisions retention policy on @conversations controls
            //            how many snapshots are kept.

            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            // Configure revisions: keep at most 3 for the @conversations collection
            await store.Maintenance.SendAsync(new Raven.Client.Documents.Operations.Revisions.ConfigureRevisionsOperation(
                new Raven.Client.Documents.Operations.Revisions.RevisionsConfiguration
                {
                    Collections = new System.Collections.Generic.Dictionary<string, Raven.Client.Documents.Operations.Revisions.RevisionsCollectionConfiguration>
                    {
                        [Raven.Client.Constants.Documents.Collections.AiAgentConversationCollection] = new()
                        {
                            Disabled = false,
                            MinimumRevisionsToKeep = 3
                        }
                    }
                }));

            // Run 5 turns with snapshots
            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 4", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 5", snapshotBeforeRunning: true);

            // Only 3 snapshots should be available (retention purged the oldest)
            var snapshots = await store.AI.GetConversationSnapshotsAsync("chats/1");
            Assert.Equal(3, snapshots.Count);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K10_CreateSnapshot_WithSeveralSubConversations()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub2");

            var snapshot = await store.AI.CreateSnapshotAsync("chats/1");
            var token = ParseToken(snapshot.Token);

            Assert.Contains(token.Revisions, r => r.Id == "chats/1/sub1");
            Assert.Contains(token.Revisions, r => r.Id == "chats/1/sub2");

            var forkResult = await store.AI.ForkConversationAsync(snapshot.Token, "chats/forked");
            Assert.Equal("chats/forked", forkResult.ConversationId);

            Assert.True(DocumentExists(store, "chats/forked/sub1"));
            Assert.True(DocumentExists(store, "chats/forked/sub2"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K11_GetConversationSnapshots_TokenCoversSubConversations()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            var live = await RunTurnAsync(database, "chats/1", "turn 3", snapshotBeforeRunning: true);
            var liveToken = ParseToken(live.SnapshotToken);
            Assert.Contains(liveToken.Revisions, r => r.Id == "chats/1/sub1");

            var snapshots = await store.AI.GetConversationSnapshotsAsync("chats/1");
            var listedToken = ParseToken(snapshots[0].Token);

            Assert.Contains(listedToken.Revisions, r => r.Id == "chats/1/sub1");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K12_Fork_FromListedSnapshot_RestoresSubConversations()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            await RunTurnAsync(database, "chats/1", "turn 3", snapshotBeforeRunning: true);

            var snapshots = await store.AI.GetConversationSnapshotsAsync("chats/1");

            var forkResult = await store.AI.ForkConversationAsync(snapshots[0].Token, "chats/forked");
            Assert.Equal("chats/forked", forkResult.ConversationId);

            Assert.Contains("chats/forked/sub1", GetSubConversationIds(store, "chats/forked"));
            Assert.True(DocumentExists(store, "chats/forked/sub1"),
                "the forked conversation lists a sub-conversation that was not restored");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K13_GetConversationSnapshots_ForAConversationThatNeverExisted_IsNotFound()
        {
            using var store = GetDocumentStore();

            // null rather than an empty list, the same way GetConversationMessages reports a 404
            Assert.Null(await store.AI.GetConversationSnapshotsAsync("chats/no-such-thing"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K14_GetConversationSnapshots_ForAConversationWithoutSnapshots_IsEmpty()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: false);

            var snapshots = await store.AI.GetConversationSnapshotsAsync("chats/1");
            Assert.Empty(snapshots);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K15_GetConversationSnapshots_ForADeletedConversation_StillLists()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);

            using (var session = store.OpenAsyncSession())
            {
                session.Delete("chats/1");
                await session.SaveChangesAsync();
            }

            var snapshots = await store.AI.GetConversationSnapshotsAsync("chats/1");
            Assert.NotEmpty(snapshots);

            var forkResult = await store.AI.ForkConversationAsync(snapshots[0].Token, "restored/1");
            Assert.Equal("restored/1", forkResult.ConversationId);

            var messages = await GetDetailedMessagesAsync(store, "restored/1");
            AssertExactMessageCount(messages, 1, "restored from the snapshot taken before turn 2");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K17_AWriteDuringASnapshotTurn_IsStillRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            var clientChangeVector = GetChangeVector(store, "chats/1");

            await Assert.ThrowsAsync<ConcurrencyException>(() => RunTurnWithConcurrentWriteAsync(
                database, store, "chats/1", "turn 2", clientChangeVector, snapshotBeforeRunning: true));

            // and the same turn without a snapshot refuses it too
            await Assert.ThrowsAsync<ConcurrencyException>(() => RunTurnWithConcurrentWriteAsync(
                database, store, "chats/1", "turn 2", GetChangeVector(store, "chats/1"), snapshotBeforeRunning: false));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K18_ASnapshotHoldsTheSubConversationsAsTheyWereBeforeTheTurn()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            // a sub-conversation persists itself while the turn is in flight
            var r2 = await RunTurnTouchingDuringTheCallAsync(database, store, "chats/1", "turn 2",
                documentToTouch: "chats/1/sub1", agentValue: "changed-during-turn");

            await store.AI.ForkConversationAsync(r2.SnapshotToken, "forked/1");

            var forkedSub = GetDocumentAsJObject(store, "forked/1/sub1");
            Assert.NotNull(forkedSub);
            Assert.Equal("sub-agent", forkedSub["Agent"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K16_ATurnThatFails_LeavesASnapshotOfTheStateBeforeIt()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);

            var before = await store.AI.GetConversationSnapshotsAsync("chats/1");

            await Assert.ThrowsAnyAsync<Exception>(() =>
                RunFailingTurnAsync(database, "chats/1", "turn 3"));

            // the whole tree is frozen before the turn, so the snapshot is already there when the
            // turn fails. It names the state the turn started from, which is a real fork point.
            var after = await store.AI.GetConversationSnapshotsAsync("chats/1");
            Assert.Equal(before.Count + 1, after.Count);

            var forked = await store.AI.ForkConversationAsync(after[0].Token, "forked/1");
            var messages = await GetDetailedMessagesAsync(store, forked.ConversationId);
            AssertExactMessageCount(messages, 2, "the failing turn left nothing behind");
        }
    }
}
