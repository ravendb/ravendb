using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations.AI.Agents;
using Newtonsoft.Json.Linq;
using Raven.Server.Documents.Handlers.AI.Agents;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentForkConversationBasicTests : AiAgentForkConversationTestBase
    {
        public AiAgentForkConversationBasicTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task A1_EveryQuestionTheConversationWasAsked_CanBeComeBackTo()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "Hello", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "and again", snapshotEachTurn: true);

            var messages = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;

            Assert.True(messages.Single(m => m.Role == AiMessageRole.User && m.Content?.Contains("Hello") == true).CanRewindToHere);
            Assert.True(messages.Single(m => m.Role == AiMessageRole.User && m.Content?.Contains("and again") == true).CanRewindToHere);
            Assert.DoesNotContain(messages.Where(m => m.Role != AiMessageRole.User), m => m.CanRewindToHere);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task A2_EveryQuestion_KeepsAPointOfItsOwn()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var points = PointsOf(store, "chats/1");

            Assert.Equal(3, points.Count);
            Assert.Equal(3, points.Distinct().Count());

            // nothing stood before the first question, so its point is the conversation's opening
            Assert.Equal(string.Empty, points[0]);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task A3_ForkToNewId_CreatesIndependentConversation()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 3"), "forked/1");

            Assert.Equal("forked/1", forkResult.ConversationId);
            Assert.NotNull(forkResult.ChangeVector);

            var forkedMessages = await GetDetailedMessagesAsync(store, "forked/1");
            var originalMessages = await GetDetailedMessagesAsync(store, "chats/1");

            Assert.NotNull(forkedMessages);
            Assert.NotNull(originalMessages);

            AssertExactMessageCount(forkedMessages, 2, "forked from the snapshot turn 2 left");
            AssertExactMessageCount(originalMessages, 3, "original after 3 turns");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task A4_ForkToExplicitId()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 2"), "forked-chats/my-fork");
            Assert.Equal("forked-chats/my-fork", forkResult.ConversationId);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task A5_ForkToClusterIdentity()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 2"), "forks|");

            Assert.NotNull(forkResult.ConversationId);
            Assert.StartsWith("forks/", forkResult.ConversationId);
            Assert.NotNull(forkResult.ChangeVector);

            using (var session = store.OpenAsyncSession())
            {
                var doc = await session.LoadAsync<object>(forkResult.ConversationId);
                Assert.NotNull(doc);
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task A6_ForkPreservesParameters()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            {
                var parameters = new Dictionary<string, object> { ["company"] = "companies/90-A" };

                await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, parameters: parameters);
                await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, parameters: parameters);

                var forkResult = await store.AI.ForkConversationAsync("chats/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 2"), "forked/1");
                Assert.Equal("forked/1", forkResult.ConversationId);

                var forkedDoc = GetDocumentAsJObject(store, "forked/1");
                Assert.NotNull(forkedDoc);
                var forkedParams = forkedDoc[nameof(ConversationDocument.Parameters)] as JObject;
                Assert.NotNull(forkedParams);

                var companyParam = forkedParams["company"] as JObject;
                Assert.NotNull(companyParam);
                Assert.Equal("companies/90-A", companyParam["Value"]?.ToString());
            }
        }
    }
}
