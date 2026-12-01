using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using FastTests.Utils;
using Newtonsoft.Json.Linq;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.Revisions;
using Raven.Client.Exceptions;
using Raven.Server.Documents;
using Raven.Server.Documents.Handlers.AI.Agents;
using Raven.Tests.Core.Utils.Entities;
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
        public async Task K14_GetConversationSnapshots_DeleteRevisionDoesNotShortenThePage()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotBeforeRunning: true);

            // the delete leaves a delete revision, the newest one, which the list skips
            DeleteDocument(store, "chats/1");

            var all = await store.AI.GetConversationSnapshotsAsync("chats/1");
            Assert.True(all.Count >= 2, $"expected at least 2 snapshots, got {all.Count}");

            var page = await store.AI.GetConversationSnapshotsAsync("chats/1", pageSize: 2);
            Assert.Equal(2, page.Count);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K15_GetConversationSnapshots_PagingDoesNotSkipSnapshotsWithTheSameTime()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            // every revision gets the same LastModified, as when one transaction writes a document twice
            var now = DateTime.UtcNow;
            database.Time.UtcDateTime = () => now;

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotBeforeRunning: true);

            var all = await store.AI.GetConversationSnapshotsAsync("chats/1");
            Assert.True(all.Count >= 2, $"expected at least 2 snapshots, got {all.Count}");

            var paged = new List<string>();
            for (int i = 0; i <= all.Count; i++)
            {
                var page = await store.AI.GetConversationSnapshotsAsync("chats/1", paged.Count, pageSize: 1);
                if (page.Count == 0)
                    break;

                paged.AddRange(page.Select(s => s.Token));
            }

            Assert.Equal(all.Select(s => s.Token), paged);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K21_GetConversationSnapshots_ASnapshotThatCannotBeTokenised_DoesNotShiftThePages()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            // a snapshot taken before the sub-conversation exists records nothing, so its token always builds
            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            await RunTurnAsync(database, "chats/1", "turn 3", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 4", snapshotBeforeRunning: true);

            // the sub-conversation's own snapshots go and the root's stay, so the records above name nothing
            await store.AI.PurgeConversationSnapshotsAsync("chats/1/sub1");

            var all = await store.AI.GetConversationSnapshotsAsync("chats/1");
            Assert.NotEmpty(all);

            var paged = new List<string>();
            for (int i = 0; i <= all.Count; i++)
            {
                var page = await store.AI.GetConversationSnapshotsAsync("chats/1", paged.Count, pageSize: 1);
                if (page.Count == 0)
                    break;

                paged.AddRange(page.Select(s => s.Token));
            }

            Assert.Equal(all.Select(s => s.Token), paged);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K22_GetConversationSnapshots_WithAPageSizeOfZero_ReturnsNothing()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);

            Assert.NotEmpty(await store.AI.GetConversationSnapshotsAsync("chats/1"));
            Assert.Empty(await store.AI.GetConversationSnapshotsAsync("chats/1", pageSize: 0));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K9_WithARevisionsPolicy_NothingIsListed_AndTheTurnsTokenStillForks()
        {
            // The policy makes the revision for the root's change vector first, so the snapshot's
            // force-created revision is deduped away and the record never reaches the history.
            // Without the record the list has nothing to recognise, and a conversation under a
            // policy offers no fork points - only the token the turn itself returned.

            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration
            {
                Collections = new Dictionary<string, RevisionsCollectionConfiguration>
                {
                    [Constants.Documents.Collections.AiAgentConversationCollection] = new RevisionsCollectionConfiguration
                    {
                        MinimumRevisionsToKeep = 3
                    }
                }
            }));

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            var r2 = await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotBeforeRunning: true);

            var snapshots = await store.AI.GetConversationSnapshotsAsync("chats/1");
            Assert.Empty(snapshots);

            var forkResult = await store.AI.ForkConversationAsync(r2.SnapshotToken, "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);

            var messages = await GetDetailedMessagesAsync(store, "forked/1");
            AssertExactMessageCount(messages, 1, "forked from the snapshot taken before turn 2");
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
            var token = ParseToken(store, snapshot.Token);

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
            var liveToken = ParseToken(store, live.SnapshotToken);
            Assert.Contains(liveToken.Revisions, r => r.Id == "chats/1/sub1");

            var snapshots = await store.AI.GetConversationSnapshotsAsync("chats/1");
            var listedToken = ParseToken(store, snapshots[0].Token);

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

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K24_ASnapshot_OfAConversationThatIsGone_IsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            var changeVector = GetChangeVector(store, "chats/1");

            // the conversation the caller read is deleted before the snapshot command runs
            DeleteDocument(store, "chats/1");

            var cmd = new CreateConversationSnapshotCommand(database, "chats/1", changeVector);

            await Assert.ThrowsAsync<ConcurrencyException>(() => database.TxMerger.Enqueue(cmd));
            Assert.Null(cmd.SnapshotToken);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K23_ASnapshot_LeavesADocumentOutsideTheConversationAlone()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);

            using (var session = store.OpenSession())
            {
                session.Store(new Company { Name = "HR" }, "companies/1");
                session.SaveChanges();
            }

            // SubConversationIds is an ordinary field, so anyone with write access can name
            // a document the conversation does not own
            using (var session = store.OpenSession())
            {
                var root = session.Load<JObject>("chats/1");
                ((JArray)root["SubConversationIds"]).Add("companies/1");
                session.SaveChanges();
            }

            var changeVector = GetChangeVector(store, "companies/1");

            var snapshot = await store.AI.CreateSnapshotAsync("chats/1");

            // the snapshot neither wrote to it nor gave it a history
            Assert.Equal(changeVector, GetChangeVector(store, "companies/1"));
            Assert.Equal(0, CountRevisions(store, "companies/1"));

            // and the token it returned is one the fork accepts
            var fork = await store.AI.ForkConversationAsync(snapshot.Token, "forked/1");
            Assert.Equal("forked/1", fork.ConversationId);
            Assert.False(DocumentExists(store, "forked/1/companies/1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K19_PurgeConversationSnapshots_LeavesDocumentsOutsideTheConversationAlone()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            // an ordinary document whose revisions were force-created too, so purging would take
            // them if it ever looked outside the conversation
            using (var session = store.OpenSession())
            {
                session.Store(new Company { Name = "HR" }, "companies/1");
                session.SaveChanges();
            }

            using (var session = store.OpenSession())
            {
                session.Advanced.Revisions.ForceRevisionCreationFor("companies/1");
                session.SaveChanges();
            }

            Assert.Equal(1, CountRevisions(store, "companies/1"));

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);
            Assert.NotEmpty(await store.AI.GetConversationSnapshotsAsync("chats/1"));

            // SubConversationIds is an ordinary field, so anyone with write access can name
            // a document that is not a sub-conversation at all
            using (var session = store.OpenSession())
            {
                var chat = session.Load<JObject>("chats/1");
                chat["SubConversationIds"] = new JArray("companies/1");
                session.SaveChanges();
            }

            await store.AI.PurgeConversationSnapshotsAsync("chats/1");

            Assert.Equal(1, CountRevisions(store, "companies/1"));
            Assert.Empty(await store.AI.GetConversationSnapshotsAsync("chats/1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K20_PurgeConversationSnapshots_LeavesTheHistoryARevisionsPolicyKeeps()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration
            {
                Collections = new Dictionary<string, RevisionsCollectionConfiguration>
                {
                    [Constants.Documents.Collections.AiAgentConversationCollection] = new() { Disabled = false }
                }
            }));

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotBeforeRunning: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotBeforeRunning: true);
            var r3 = await RunTurnAsync(database, "chats/1", "turn 3", snapshotBeforeRunning: true);

            // the policy already has a revision for every version the conversation passed through, so
            // the snapshot creates none of its own - it names the policy's, and those are not ours to delete
            var kept = CountRevisions(store, "chats/1");
            Assert.True(kept > 0, "the policy is expected to keep a history of its own");

            await store.AI.PurgeConversationSnapshotsAsync("chats/1");

            Assert.Equal(kept, CountRevisions(store, "chats/1"));

            var forked = await store.AI.ForkConversationAsync(r3.SnapshotToken, "forked/1");
            Assert.Equal("forked/1", forked.ConversationId);
        }

        private int CountRevisions(IDocumentStore store, string documentId)
        {
            using var session = store.OpenSession();
            return session.Advanced.Revisions.GetMetadataFor(documentId, pageSize: 1024).Count;
        }
    }
}
