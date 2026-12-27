using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.Revisions;
using Raven.Server.Documents;
using Raven.Server.ServerWide.Context;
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
        public async Task ItWorks_EvenWhenRevisionsAreDisabledForConversations()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await ConfigureRevisionsAsync(store, new RevisionsCollectionConfiguration { Disabled = true });

            for (var i = 1; i <= 3; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i}", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 3"), "forked/1");
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "forked/1"), 2, "forked before turn 3");

            await store.AI.RewindConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 2"));
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 1, "back before turn 2");

            await RunTurnAsync(database, "chats/1", "asked again", snapshotEachTurn: true);
            Assert.NotNull(await TokenOfTheQuestionAsync(store, "chats/1", "asked again"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task WithoutTheFlag_NoRevisionsAreCreated()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            for (var i = 1; i <= 3; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i}", snapshotEachTurn: false);

            Assert.Equal(0, CountRevisions(store, "chats/1"));

            DeleteDocument(store, "chats/1");
            Assert.Empty(RevisionsBin(database));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task ARevisionsConfiguration_DecidesHowManyAreKept()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await ConfigureRevisionsAsync(store, new RevisionsCollectionConfiguration { MinimumRevisionsToKeep = 2 });

            for (var i = 1; i <= 5; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i}", snapshotEachTurn: true);

            Assert.Equal(2, CountRevisions(store, "chats/1"));

            await store.AI.RewindConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 5"));
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 4, "back before turn 5");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task AFailedTurn_LeavesTheConversationAtTheSameVersion()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            var before = GetChangeVector(store, "chats/1");

            // the client still has this version, and would get a conflict on its next try
            await Assert.ThrowsAnyAsync<Exception>(() => RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true,
                duringTheCall: () => throw new InvalidOperationException("the model is down")));

            Assert.Equal(before, GetChangeVector(store, "chats/1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task WhereRevisionsAreNotKeyedByTheirHash_TheFlagIsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            database.SupportedFeatures.SupportedFeatureTypes.HashedRevisionPk = false;

            var refused = await Assert.ThrowsAnyAsync<Exception>(() => RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true));
            Assert.Contains(Raven.Client.Constants.DatabaseRecord.SupportedFeatures.HashedRevisionPk, refused.Message);
            Assert.False(DocumentExists(store, "chats/1"));

            // a conversation that asks for no snapshots is unaffected
            await RunTurnAsync(database, "chats/2", "turn 1", snapshotEachTurn: false);
            Assert.True(DocumentExists(store, "chats/2"));
        }

        private static Task ConfigureRevisionsAsync(IDocumentStore store, RevisionsCollectionConfiguration configuration) =>
            store.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration
            {
                Collections = new Dictionary<string, RevisionsCollectionConfiguration>
                {
                    [Raven.Client.Constants.Documents.Collections.AiAgentConversationCollection] = configuration
                }
            }));

        private static List<string> RevisionsBin(DocumentDatabase database)
        {
            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            using (context.OpenReadTransaction())
                return database.DocumentsStorage.RevisionsStorage.GetRevisionsBinEntries(context, 0, long.MaxValue).Select(revision => revision.Id.ToString()).ToList();
        }
    }
}
