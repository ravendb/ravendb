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

            // CanRewindToHere only says a point is named, not that its revision is still there
            Assert.True((await GetDetailedMessagesAsync(store, "forked/1")).Messages
                .Single(m => m.Seq == questionOfTurnTwo).CanRewindToHere);

            var ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.RewindConversationAsync("forked/1", questionOfTurnTwo, GetChangeVector(store, "forked/1")));
            Assert.Contains("no longer exists", ex.Message);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task E6_ACopyPushedBackOntoItsOriginal_DoesNotVersionOverThePointItRestores()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration
            {
                Collections = new Dictionary<string, RevisionsCollectionConfiguration>
                {
                    // high enough that nothing is evicted: what is under test is whether a revision
                    // is created at all, and an eviction would hide that in the count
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

            // the request names forked/1 as its source, but the document being written is chats/1 -
            // the one whose revisions the point names, so this write must not version it
            await store.AI.ForkConversationAsync("forked/1", await TheLastQuestionAsync(store, "forked/1"), "chats/1", expectedChangeVector: GetChangeVector(store, "chats/1"));

            Assert.Equal(revisions, CountRevisions(store, "chats/1"));

            // and the copy can still come back past the fork
            await store.AI.RewindConversationAsync("forked/1", questionOfTurnTwo, GetChangeVector(store, "forked/1"));
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "forked/1"), 1, "the copy, back at the state turn 1 left");
        }
    }
}
