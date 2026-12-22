using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations.AI.Agents;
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

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            await AQuestionAskedWhereTheStateStandsAsync(store, database, "chats/1");

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "from-snapshot");
            Assert.Equal("from-snapshot", forkResult.ConversationId);

            var messages = await store.AI.GetConversationMessagesAsync("from-snapshot");
            Assert.NotNull(messages);
            Assert.NotEmpty(messages.Messages);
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
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 3"), "forked/1");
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

            await AQuestionAskedWhereTheStateStandsAsync(store, database, "chats/1");
            var token = ParseToken(store, PointsOf(store, "chats/1").Last());

            Assert.Contains(token.Revisions, r => r.Id == "chats/1/sub1");
            Assert.Contains(token.Revisions, r => r.Id == "chats/1/sub2");

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "chats/forked");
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

            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var liveToken = ParseToken(store, PointsOf(store, "chats/1").Last());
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

            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "chats/forked");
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
        public async Task K18_APointHoldsTheSubConversationsAsTheQuestionFoundThem()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            await RunTurnTouchingDuringTheCallAsync(database, store, "chats/1", "turn 2",
                documentToTouch: "chats/1/sub1", agentValue: "as the last question found it");

            // a sub-agent commits its own conversation while the turn is in flight, so a revision made
            // when the turn is written already holds its work
            await RunTurnTouchingDuringTheCallAsync(database, store, "chats/1", "turn 3",
                documentToTouch: "chats/1/sub1", agentValue: "written by the turn being asked for");

            Assert.Equal("written by the turn being asked for", GetDocumentAsJObject(store, "chats/1/sub1")?["Agent"]?.ToString());

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");

            var forkedSub = GetDocumentAsJObject(store, "forked/1/sub1");
            Assert.NotNull(forkedSub);
            Assert.Equal("as the last question found it", forkedSub["Agent"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K27_EachPointHoldsTheSubConversationsAsItsOwnQuestionFoundThem()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            for (int turn = 2; turn <= 4; turn++)
            {
                await RunTurnTouchingDuringTheCallAsync(database, store, "chats/1", $"turn {turn}",
                    documentToTouch: "chats/1/sub1", agentValue: $"written by turn {turn}");
            }

            // the question of turn 4 found what turn 3 left, so a point that keeps naming an older
            // revision falls further behind with every turn rather than staying one turn late
            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");

            Assert.Equal("written by turn 3", GetDocumentAsJObject(store, "forked/1/sub1")?["Agent"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K29_APointHoldsTheSubConversationsAsTheQuestionFoundThem_UnderARevisionsConfiguration()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            // with revisions configured the database makes one on every write, the sub-agent's own
            // among them, so the revisions standing are no record of this conversation's turns
            await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration
            {
                Default = new RevisionsCollectionConfiguration()
            }));

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            for (int turn = 2; turn <= 4; turn++)
            {
                await RunTurnTouchingDuringTheCallAsync(database, store, "chats/1", $"turn {turn}",
                    documentToTouch: "chats/1/sub1", agentValue: $"written by turn {turn}");
            }

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");

            Assert.Equal("written by turn 3", GetDocumentAsJObject(store, "forked/1/sub1")?["Agent"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K31_TheFirstPointOfACopy_NamesTheStateItWasCopiedAt()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            for (int turn = 2; turn <= 3; turn++)
            {
                await RunTurnTouchingDuringTheCallAsync(database, store, "chats/1", $"turn {turn}",
                    documentToTouch: "chats/1/sub1", agentValue: $"written by turn {turn}");
            }

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.Equal("written by turn 2", GetDocumentAsJObject(store, "forked/1/sub1")?["Agent"]?.ToString());

            // the copy keeps no key it inherited - they name the original's revisions - so its own
            // first point stands on what the copy was restored at
            await RunTurnTouchingDuringTheCallAsync(database, store, "forked/1", "turn 4",
                documentToTouch: "forked/1/sub1", agentValue: "written by turn 4");

            await store.AI.ForkConversationAsync("forked/1", await TheLastQuestionAsync(store, "forked/1"), "forked/2");

            Assert.Equal("written by turn 2", GetDocumentAsJObject(store, "forked/2/sub1")?["Agent"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K30_APointTakenAfterARewind_NamesTheRestoredState()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            for (int turn = 2; turn <= 4; turn++)
            {
                await RunTurnTouchingDuringTheCallAsync(database, store, "chats/1", $"turn {turn}",
                    documentToTouch: "chats/1/sub1", agentValue: $"written by turn {turn}");
            }

            // back to where turn 3's question was asked: the sub-conversation holds what turn 2 left,
            // while the revisions of turns 3 and 4 stay in storage - a rewind makes none and removes none
            await store.AI.RewindConversationAsync("chats/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 3"),
                GetChangeVector(store, "chats/1"));

            Assert.Equal("written by turn 2", GetDocumentAsJObject(store, "chats/1/sub1")?["Agent"]?.ToString());

            await RunTurnTouchingDuringTheCallAsync(database, store, "chats/1", "turn 5",
                documentToTouch: "chats/1/sub1", agentValue: "written by turn 5");

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");

            Assert.Equal("written by turn 2", GetDocumentAsJObject(store, "forked/1/sub1")?["Agent"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K28_APointTakenOnACopy_NamesTheCopysOwnSubConversations()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            for (int turn = 2; turn <= 3; turn++)
            {
                await RunTurnTouchingDuringTheCallAsync(database, store, "chats/1", $"turn {turn}",
                    documentToTouch: "chats/1/sub1", agentValue: $"written by turn {turn}");
            }

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.True(DocumentExists(store, "forked/1/sub1"), "the copy was made without its sub-conversation");

            // the copy carries the points it inherited, which name the original's revisions; the point
            // this turn takes is the copy's own and has to name the copy's documents
            await RunTurnTouchingDuringTheCallAsync(database, store, "forked/1", "turn 4",
                documentToTouch: "forked/1/sub1", agentValue: "written by turn 4");

            await store.AI.RewindConversationAsync("forked/1", await TheLastQuestionAsync(store, "forked/1"),
                GetChangeVector(store, "forked/1"));

            Assert.True(DocumentExists(store, "forked/1/sub1"), "the rewind left the copy naming a sub-conversation it deleted");

            // and it holds what the copy's own question found, which is the state it was copied at
            Assert.Equal("written by turn 2", GetDocumentAsJObject(store, "forked/1/sub1")?["Agent"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K24_ASnapshot_OfAConversationThatIsGone_NamesNoRevisions()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            // the conversation the caller read is deleted before the snapshot command runs
            DeleteDocument(store, "chats/1");

            var cmd = new CreateConversationSnapshotCommand(database, "chats/1");
            await database.TxMerger.Enqueue(cmd);

            Assert.Equal(string.Empty, cmd.SnapshotToken);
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

            await AQuestionAskedWhereTheStateStandsAsync(store, database, "chats/1");

            // the snapshot neither wrote to it nor gave it a history
            Assert.Equal(changeVector, GetChangeVector(store, "companies/1"));
            Assert.Equal(0, CountRevisions(store, "companies/1"));

            // and the token it returned is one the fork accepts
            var fork = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.Equal("forked/1", fork.ConversationId);
            Assert.False(DocumentExists(store, "forked/1/companies/1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K25_ASnapshot_OfAConversationWhoseSubConversationIsGone_StillOffersAPoint()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            // a sub-conversation expires on its own while the root is given a new expiration every turn
            DeleteDocument(store, "chats/1/sub1");

            await AQuestionAskedWhereTheStateStandsAsync(store, database, "chats/1");

            var fork = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.Equal("forked/1", fork.ConversationId);
            Assert.False(DocumentExists(store, "forked/1/sub1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task K21_ARequestParkedOnAnOpenActionCall_TakesNoSnapshot()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            var points = PointsOf(store, "chats/1");
            var revisions = CountRevisions(store, "chats/1");

            InjectOpenActionCall(store, "chats/1", "call_pending", "UserAction", "{\"query\":\"test\"}");

            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            // the conversation already held a call the user has to answer, so the request parked
            // without a turn of its own: no revision, and still the one point turn 1 left
            Assert.Equal(revisions, CountRevisions(store, "chats/1"));
            Assert.Equal(points, PointsOf(store, "chats/1"));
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
    }
}
