using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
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

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: false);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: false);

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
        public async Task K5_PurgeConversationSnapshots_ConversationStillWorks()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            await store.AI.PurgeConversationSnapshotsAsync("chats/1");

            var messages = await store.AI.GetConversationMessagesAsync("chats/1");
            Assert.NotNull(messages);
            Assert.NotEmpty(messages.Messages);

            var r4 = await RunTurnAsync(database, "chats/1", "turn 4 after purge", snapshotEachTurn: false);
            Assert.NotNull(r4.Response);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K6_PurgeConversationSnapshots_DoesNotAffectOtherConversations()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/a", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/a", "turn 2", snapshotEachTurn: true);

            await RunTurnAsync(database, "chats/b", "turn 1", snapshotEachTurn: true);
            var rB2 = await RunTurnAsync(database, "chats/b", "turn 2", snapshotEachTurn: true);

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

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var r3 = await RunTurnAsync(database, "chats/1", "turn 3 for token", snapshotEachTurn: true);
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

            var r4 = await RunTurnAsync(database, "chats/1", "turn 4 after purge", snapshotEachTurn: false);
            Assert.NotNull(r4.Response);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K9_WithARevisionsPolicy_TheTurnsTokenStillForks()
        {
            // under a policy the snapshot force-creates nothing: its token names the policy's revision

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

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            var r2 = await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync(r2.SnapshotToken, "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);

            var messages = await GetDetailedMessagesAsync(store, "forked/1");
            AssertExactMessageCount(messages, 2, "forked from the snapshot turn 2 left");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K10_CreateSnapshot_WithSeveralSubConversations()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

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
        public async Task K11_TheTurnsToken_CoversSubConversations()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            var live = await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);
            var liveToken = ParseToken(store, live.SnapshotToken);
            Assert.Contains(liveToken.Revisions, r => r.Id == "chats/1/sub1");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K12_Fork_FromATurnsSnapshot_RestoresSubConversations()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            var live = await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync(live.SnapshotToken, "chats/forked");
            Assert.Equal("chats/forked", forkResult.ConversationId);

            Assert.Contains("chats/forked/sub1", GetSubConversationIds(store, "chats/forked"));
            Assert.True(DocumentExists(store, "chats/forked/sub1"),
                "the forked conversation lists a sub-conversation that was not restored");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K17_AWriteDuringASnapshotTurn_IsStillRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            var clientChangeVector = GetChangeVector(store, "chats/1");

            await Assert.ThrowsAsync<ConcurrencyException>(() => RunTurnWithConcurrentWriteAsync(
                database, store, "chats/1", "turn 2", clientChangeVector, snapshotEachTurn: true));

            // and the same turn without a snapshot refuses it too
            await Assert.ThrowsAsync<ConcurrencyException>(() => RunTurnWithConcurrentWriteAsync(
                database, store, "chats/1", "turn 2", GetChangeVector(store, "chats/1"), snapshotEachTurn: false));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K18_ASnapshotHoldsTheSubConversationsAsTheTurnLeftThem()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            // a sub-conversation persists itself while the turn is in flight
            var r2 = await RunTurnTouchingDuringTheCallAsync(database, store, "chats/1", "turn 2",
                documentToTouch: "chats/1/sub1", agentValue: "changed-during-turn");

            await store.AI.ForkConversationAsync(r2.SnapshotToken, "forked/1");

            var forkedSub = GetDocumentAsJObject(store, "forked/1/sub1");
            Assert.NotNull(forkedSub);
            Assert.Equal("changed-during-turn", forkedSub["Agent"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K24_ASnapshot_OfAConversationThatIsGone_IsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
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

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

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

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            Assert.NotEqual(0, CountRevisions(store, "chats/1"));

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
            Assert.Equal(0, CountRevisions(store, "chats/1"));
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

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            var r3 = await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            // the policy already has a revision for every version the conversation passed through, so
            // the snapshot creates none of its own - it names the policy's, and those are not ours to delete
            var kept = CountRevisions(store, "chats/1");
            Assert.True(kept > 0, "the policy is expected to keep a history of its own");

            await store.AI.PurgeConversationSnapshotsAsync("chats/1");

            Assert.Equal(kept, CountRevisions(store, "chats/1"));

            var forked = await store.AI.ForkConversationAsync(r3.SnapshotToken, "forked/1");
            Assert.Equal("forked/1", forked.ConversationId);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K21_ARequestParkedOnAnOpenActionCall_TakesNoSnapshot()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var r1 = await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            Assert.NotNull(r1.SnapshotToken);

            var revisions = CountRevisions(store, "chats/1");

            InjectOpenActionCall(store, "chats/1", "call_pending", "UserAction", "{\"query\":\"test\"}");

            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            Assert.Equal(revisions, CountRevisions(store, "chats/1"));

            var messages = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            Assert.Equal(r1.SnapshotToken, messages[^1].SnapshotToken);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K22_ATurnRefusedWhenItIsWritten_LeavesNoSnapshotBehind()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            var revisions = CountRevisions(store, "chats/1");

            // the write is refused, so the turn reaches the end and is rolled back whole - under a
            // snapshot taken before the turn its revision would have been committed and left behind
            await Assert.ThrowsAsync<ConcurrencyException>(() => RunTurnWithConcurrentWriteAsync(
                database, store, "chats/1", "turn 2", GetChangeVector(store, "chats/1"), snapshotEachTurn: true));

            Assert.Equal(revisions, CountRevisions(store, "chats/1"));
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 1, "the failing turn left nothing behind");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K26_ATurnGivenNoExpectedChangeVector_StillRefusesAConcurrentWrite()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            await Assert.ThrowsAsync<ConcurrencyException>(() => RunTurnWithConcurrentWriteAsync(
                database, store, "chats/1", "turn 2", changeVector: null, snapshotEachTurn: true));

            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 1, "the refused turn left nothing behind");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K25_PurgeConversationSnapshots_Before_TakesOnlyTheOlderOnes()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var now = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);
            database.Time.UtcDateTime = () => now;

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            var older = await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var cutoff = now.AddMinutes(1);
            now = now.AddMinutes(2);

            var newer = await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            await store.AI.PurgeConversationSnapshotsAsync("chats/1", cutoff);

            var gone = await Assert.ThrowsAnyAsync<Exception>(() => store.AI.ForkConversationAsync(older.SnapshotToken, "forked/older"));
            Assert.Contains("no longer exists", gone.Message);

            var kept = await store.AI.ForkConversationAsync(newer.SnapshotToken, "forked/newer");
            Assert.Equal("forked/newer", kept.ConversationId);
        }

        private int CountRevisions(IDocumentStore store, string documentId)
        {
            using var session = store.OpenSession();
            return session.Advanced.Revisions.GetMetadataFor(documentId, pageSize: 1024).Count;
        }
    }
}
