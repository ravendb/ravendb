using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations.Revisions;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentForkConversationRevisionTests : AiAgentForkConversationTestBase
    {
        public AiAgentForkConversationRevisionTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task E3_Fork_AfterEnforceRevisionsConfiguration_Fails()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(
                new RevisionsConfiguration
                {
                    Default = new RevisionsCollectionConfiguration
                    {
                        Disabled = false,
                        MinimumRevisionsToKeep = 0
                    }
                }));

            var enforceOp = await store.Operations.SendAsync(
                new EnforceRevisionsConfigurationOperation(
                    new EnforceRevisionsConfigurationOperation.Parameters
                    {
                        IncludeForceCreated = true
                    }));

            await enforceOp.WaitForCompletionAsync(TimeSpan.FromSeconds(30));

            var ex = await Assert.ThrowsAnyAsync<Exception>(async () =>
                await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1"));

            Assert.Contains("no longer exists", ex.Message);
        }

        [RavenTheory(RavenTestCategory.Ai)]
        [InlineData(false)]
        [InlineData(true)]
        public async Task E4_ACopyLosesItsInheritedPoints_OnlyWhenTheDeletePurgesTheRevisions(bool purgeOnDelete)
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration
            {
                Collections = new Dictionary<string, RevisionsCollectionConfiguration>
                {
                    [Raven.Client.Constants.Documents.Collections.AiAgentConversationCollection] = new RevisionsCollectionConfiguration
                    {
                        PurgeOnDelete = purgeOnDelete
                    }
                }
            }));

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            // the copy is taken where turn 3 was asked, so it holds the first two
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");
            var questionOfTurnTwo = await SeqOfTheQuestionAsync(store, "forked/1", "turn 2");

            DeleteDocument(store, "chats/1");

            if (purgeOnDelete)
            {
                var ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                    store.AI.RewindConversationAsync("forked/1", questionOfTurnTwo, GetChangeVector(store, "forked/1")));
                Assert.Contains("no longer exists", ex.Message);
                return;
            }

            await store.AI.RewindConversationAsync("forked/1", questionOfTurnTwo, GetChangeVector(store, "forked/1"));
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "forked/1"), 1, "the copy, back at the state turn 1 left");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task E5_ACopyLosesAnInheritedPoint_WhenTheOriginalKeepsTalkingUnderAPolicy()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration
            {
                Collections = new Dictionary<string, RevisionsCollectionConfiguration>
                {
                    [Raven.Client.Constants.Documents.Collections.AiAgentConversationCollection] = new RevisionsCollectionConfiguration
                    {
                        MinimumRevisionsToKeep = 2
                    }
                }
            }));

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");
            var questionOfTurnTwo = await SeqOfTheQuestionAsync(store, "forked/1", "turn 2");

            // two more turns on the original, and MinimumRevisionsToKeep: 2 evicts the revision its point names
            await RunTurnAsync(database, "chats/1", "turn 4", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 5", snapshotEachTurn: true);

            // the copy still carries the point it inherited - it names the original's revisions - and
            // only the revision is gone
            Assert.Contains(PointsOf(store, "forked/1"), p => p.StartsWith("chats/1."));

            var ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.RewindConversationAsync("forked/1", questionOfTurnTwo, GetChangeVector(store, "forked/1")));
            Assert.Contains("no longer exists", ex.Message);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task E6_ACopyPushedBackOntoItsOriginal_LeavesBothAbleToComeBackPastTheFork()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration
            {
                Collections = new Dictionary<string, RevisionsCollectionConfiguration>
                {
                    // high enough that nothing is evicted: an eviction here would break the inherited
                    // point for a reason that has nothing to do with what is under test
                    [Raven.Client.Constants.Documents.Collections.AiAgentConversationCollection] = new RevisionsCollectionConfiguration
                    {
                        MinimumRevisionsToKeep = 10
                    }
                }
            }));

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");
            var questionOfTurnTwo = await SeqOfTheQuestionAsync(store, "forked/1", "turn 2");

            // the original moves on, so what the copy puts back is genuinely different content and
            // the write cannot be deduplicated away
            await RunTurnAsync(database, "chats/1", "turn 4", snapshotEachTurn: true);

            var revisions = CountRevisions(store, "chats/1");

            // the request names forked/1 as its source, but the document written is chats/1, and that
            // write is versioned like any other: the state it puts back is what the next question of
            // chats/1 will be asked at, and only a revision of it can be named
            await store.AI.ForkConversationAsync("forked/1", await TheLastQuestionAsync(store, "forked/1"), "chats/1", expectedChangeVector: GetChangeVector(store, "chats/1"));

            Assert.Equal(revisions + 1, CountRevisions(store, "chats/1"));

            await RunTurnAsync(database, "chats/1", "turn 5", snapshotEachTurn: true);
            var copyOfTheOriginal = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "copy-of-chats-1");
            Assert.Equal("copy-of-chats-1", copyOfTheOriginal.ConversationId);
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "copy-of-chats-1"), 1, "the original, back at what the push-back left it");

            // and the copy can still come back past the fork
            await store.AI.RewindConversationAsync("forked/1", questionOfTurnTwo, GetChangeVector(store, "forked/1"));
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "forked/1"), 1, "the copy, back at the state turn 1 left");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task E7_AConversationInACollectionThatKeepsNoRevisions_KeepsNoPointsAndSaysSo()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            // the shape a database has out of the box, which the test base otherwise replaces
            await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration()));

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            Assert.Equal(0, CountRevisions(store, "chats/1"));

            // the first question is the one exception - what stood before it is the opening, which no
            // revision ever held - so it is the second that has nothing to name its state by
            var questionOfTurnTwo = await SeqOfTheQuestionAsync(store, "chats/1", "turn 2");

            var ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.RewindConversationAsync("chats/1", questionOfTurnTwo, GetChangeVector(store, "chats/1")));

            Assert.Contains("kept no point", ex.Message);
        }
    }
}
