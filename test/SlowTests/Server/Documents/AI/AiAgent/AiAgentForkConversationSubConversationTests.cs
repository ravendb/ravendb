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
        public void ReplaceRoot_ReplacesOnlyTheLeadingId()
        {
            Assert.Equal("new/id", SnapshotToken.ReplaceRoot("chats/42", "chats/42", "new/id"));
            Assert.Equal("new/id/Search/abc", SnapshotToken.ReplaceRoot("chats/42/Search/abc", "chats/42", "new/id"));
            Assert.Equal("new/id/Search/abc/Lookup/def", SnapshotToken.ReplaceRoot("chats/42/Search/abc/Lookup/def", "chats/42", "new/id"));
            Assert.Equal("new/id/chats/42/Search/abc", SnapshotToken.ReplaceRoot("chats/42/chats/42/Search/abc", "chats/42", "new/id"));
            Assert.Equal("chats/421/Search/abc", SnapshotToken.ReplaceRoot("chats/421/Search/abc", "chats/42", "new/id"));
            Assert.Equal("other/1/sub", SnapshotToken.ReplaceRoot("other/1/sub", "chats/42", "new/id"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task Fork_MovesTheSubConversationIdsOfMessages()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            // the message a sub-agent's action call leaves in its parent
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

            await AddQuestionWithTokenAsync(store, database, "chats/1");
            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");

            var forked = GetDocumentAsJObject(store, "forked/1");
            Assert.Contains("forked/1/sub1", forked["SubConversationIds"].Values<string>());

            var message = forked["Messages"].Single(m => m["type"]?.ToString() == "sub-agent-action-call");
            Assert.Equal("forked/1/sub1", message["subConversationId"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task Rewind_LeavesUntrackedDocumentsAlone()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            PutRogueDocument(store, "chats/1/Rogue/xyz");

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "chats/1", expectedChangeVector: GetChangeVector(store, "chats/1"));
            Assert.Equal("chats/1", forkResult.ConversationId);

            Assert.True(DocumentExists(store, "chats/1/Rogue/xyz"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task Fork_IntoItsOwnSubConversation_IsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/Search/abc");

            await AddQuestionWithTokenAsync(store, database, "chats/1");

            var lastQuestion = await TokenOfTheLastQuestionAsync(store, "chats/1");
            var ex = await Assert.ThrowsAsync<BadRequestException>(() =>
                store.AI.ForkConversationAsync("chats/1", lastQuestion, "chats/1/Search/abc", expectedChangeVector: GetChangeVector(store, "chats/1/Search/abc")));

            Assert.Contains("one of its own", ex.Message);

            Assert.Equal("sub-agent", GetDocumentAsJObject(store, "chats/1/Search/abc")["Agent"]?.ToString());
            Assert.False(DocumentExists(store, "chats/1/Search/abc/Search/abc"));
            Assert.Contains("chats/1/Search/abc", GetSubConversationIds(store, "chats/1"));

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);
            Assert.True(DocumentExists(store, "forked/1/Search/abc"));
        }

        [RavenTheory(RavenTestCategory.Ai)]
        [InlineData("forked/1/sub1")]
        [InlineData("chats/2/sub1")]
        public async Task Fork_IntoAnExistingSubConversation_IsRefused(string target)
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);
            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");

            await RunTurnAsync(database, "chats/2", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/2", "chats/2/sub1");

            // the fork holds this question too, but the revisions of its token are those of chats/1
            var token = await TokenOfTheQuestionAsync(store, "forked/1", "turn 2");
            var ex = await Assert.ThrowsAsync<BadRequestException>(() => store.AI.ForkConversationAsync("forked/1", token, target));

            Assert.Contains("is a sub-conversation of another conversation", ex.Message);
            Assert.Equal("sub-agent", GetDocumentAsJObject(store, target)["Agent"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task ASubConversation_CannotBeRewoundOrForkedOnItsOwn()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            // the hash at the end of the id can have a slash in it
            const string subId = "chats/1/Search/ab/c=";
            await RunTurnAsync(database, subId, "asked by the parent", snapshotEachTurn: true);
            await RunTurnAsync(database, subId, "asked again", snapshotEachTurn: true);
            var token = TokensOf(store, subId).Last();
            Assert.StartsWith(subId + ".", token);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            using (var session = store.OpenSession())
            {
                ((JArray)session.Load<JObject>("chats/1")["SubConversationIds"]).Add(subId);
                session.SaveChanges();
            }

            Assert.All((await GetDetailedMessagesAsync(store, subId)).Messages, m => Assert.Null(m.SnapshotToken));

            var before = GetChangeVector(store, subId);
            foreach (var t in new[] { token, string.Empty })
            {
                var rewind = await Assert.ThrowsAsync<BadRequestException>(() => store.AI.RewindConversationAsync(subId, t));
                Assert.Contains("is a sub-conversation", rewind.Message);

                var fork = await Assert.ThrowsAsync<BadRequestException>(() => store.AI.ForkConversationAsync(subId, t, "forked/1"));
                Assert.Contains("is a sub-conversation", fork.Message);
            }

            Assert.Equal(before, GetChangeVector(store, subId));
            Assert.False(DocumentExists(store, "forked/1"));
        }
    }
}
