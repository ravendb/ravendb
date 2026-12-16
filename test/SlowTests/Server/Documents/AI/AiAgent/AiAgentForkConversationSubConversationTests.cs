using System.Linq;
using System.Threading.Tasks;
using Newtonsoft.Json.Linq;
using Raven.Client.Exceptions;
using Raven.Server.Documents.Handlers.AI.Agents;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentForkConversationSubConversationTests : AiAgentForkConversationTestBase
    {
        public AiAgentForkConversationSubConversationTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task C1_Fork_AdjustsSubConversationIds()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/Search/abc");

            await TakeASnapshotTheConversationOffersAsync(store, database, "chats/1");

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);

            // Verify SubConversationIds via client API (exposed on GetConversationMessagesAsync)
            var forkedMessages = await GetDetailedMessagesAsync(store, "forked/1");
            Assert.NotNull(forkedMessages.SubConversationIds);
            Assert.NotEmpty(forkedMessages.SubConversationIds);
            Assert.Contains("forked/1/Search/abc", forkedMessages.SubConversationIds);
            Assert.DoesNotContain("chats/1/Search/abc", forkedMessages.SubConversationIds);

            Assert.True(DocumentExists(store, "forked/1/Search/abc"));
            Assert.True(DocumentExists(store, "chats/1/Search/abc"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public void C2_Fork_PrefixReplacementIsExact()
        {
            Assert.Equal("new/id", ForkConversationCommand.AdjustId("chats/42", "chats/42", "new/id"));
            Assert.Equal("new/id/Search/abc", ForkConversationCommand.AdjustId("chats/42/Search/abc", "chats/42", "new/id"));
            Assert.Equal("new/id/chats/42/Search/abc",
                ForkConversationCommand.AdjustId("chats/42/chats/42/Search/abc", "chats/42", "new/id"));
            Assert.Equal("other/1/sub", ForkConversationCommand.AdjustId("other/1/sub", "chats/42", "new/id"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task C8_Fork_AdjustsTheSubConversationIdsOfMessages()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            // the message a sub-agent's action call leaves in its parent (ConversationHandler, "sub-agent-action-call")
            using (var session = store.OpenSession())
            {
                var root = session.Load<JObject>("chats/1");
                ((JArray)root["Messages"]).Add(new JObject
                {
                    ["role"] = "internal",
                    ["type"] = "sub-agent-action-call",
                    ["content"] = "[sub-agent called action-tool 'lookup']",
                    ["toolName"] = "lookup",
                    ["subConversationId"] = "chats/1/sub1"
                });
                session.SaveChanges();
            }

            await TakeASnapshotTheConversationOffersAsync(store, database, "chats/1");
            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");

            var forked = GetDocumentAsJObject(store, "forked/1");
            Assert.Contains("forked/1/sub1", forked["SubConversationIds"].Values<string>());

            var message = forked["Messages"].Single(m => m["type"]?.ToString() == "sub-agent-action-call");
            Assert.Equal("forked/1/sub1", message["subConversationId"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task C4_Fork_CleanupUsesSubConversationIds()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            // Create a rogue document not tracked in SubConversationIds
            PutRogueDocument(store, "chats/1/Rogue/xyz");

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "chats/1", expectedChangeVector: GetChangeVector(store, "chats/1"));
            Assert.Equal("chats/1", forkResult.ConversationId);

            // Rogue document survives because it is not tracked in SubConversationIds
            Assert.True(DocumentExists(store, "chats/1/Rogue/xyz"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task C6_Fork_NestedSubConversations()
        {
            Assert.Equal("new/A/hash", ForkConversationCommand.AdjustId("old/A/hash", "old", "new"));
            Assert.Equal("new/A/hash/B/hash2", ForkConversationCommand.AdjustId("old/A/hash/B/hash2", "old", "new"));
            Assert.Equal("forked/1/sub1/hash/sub2/hash2",
                ForkConversationCommand.AdjustId("chats/1/sub1/hash/sub2/hash2", "chats/1", "forked/1"));

            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/A");

            await TakeASnapshotTheConversationOffersAsync(store, database, "chats/1");

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);

            // Verify via client API that SubConversationIds is adjusted
            var forkedMessages = await GetDetailedMessagesAsync(store, "forked/1");
            Assert.NotNull(forkedMessages.SubConversationIds);
            Assert.NotEmpty(forkedMessages.SubConversationIds);
            Assert.Contains("forked/1/A", forkedMessages.SubConversationIds);

            Assert.True(DocumentExists(store, "forked/1"));
            Assert.True(DocumentExists(store, "forked/1/A"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task C7_Fork_IntoItsOwnSubConversation_IsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/Search/abc");

            await TakeASnapshotTheConversationOffersAsync(store, database, "chats/1");

            var lastQuestion = await TheLastQuestionAsync(store, "chats/1");
            var ex = await Assert.ThrowsAsync<BadRequestException>(() =>
                store.AI.ForkConversationAsync("chats/1", lastQuestion, "chats/1/Search/abc", expectedChangeVector: GetChangeVector(store, "chats/1/Search/abc")));

            Assert.Contains("one of its own", ex.Message);

            // nothing was written: the sub-conversation still holds its own content, and the
            // level below it - where the source tree would have been nested - stays empty
            Assert.Equal("sub-agent", GetDocumentAsJObject(store, "chats/1/Search/abc")["Agent"]?.ToString());
            Assert.False(DocumentExists(store, "chats/1/Search/abc/Search/abc"));
            Assert.Contains("chats/1/Search/abc", GetSubConversationIds(store, "chats/1"));

            // the same snapshot still forks to a target outside the conversation
            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);
            Assert.True(DocumentExists(store, "forked/1/Search/abc"));
        }
    }
}
