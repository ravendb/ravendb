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
        public async Task ForkToTheStart_IntoItsOwnSubConversation_IsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            var ex = await Assert.ThrowsAsync<BadRequestException>(() => store.AI.ForkConversationAsync("chats/1", "", "chats/1/sub"));
            Assert.Contains("one of its own", ex.Message);
            Assert.False(DocumentExists(store, "chats/1/sub"));
        }

        [RavenTheory(RavenTestCategory.Ai)]
        [InlineData("chats/1", "chats/1/sub1", "one of its own")]
        [InlineData("forked/1", "chats/1/sub1", "one of its own")]
        [InlineData("forked/1", "forked/1/sub1", "is a sub-conversation of another conversation")]
        [InlineData("forked/1", "chats/2/sub1", "is a sub-conversation of another conversation")]
        public async Task Fork_IntoASubConversation_IsRefused(string source, string target, string message)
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
            var token = await TokenOfTheQuestionAsync(store, source, "turn 2");
            var before = GetChangeVector(store, target);

            var ex = await Assert.ThrowsAsync<BadRequestException>(() => store.AI.ForkConversationAsync(source, token, target));
            Assert.Contains(message, ex.Message);
            Assert.Equal(before, GetChangeVector(store, target));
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
            var token = await TokenOfTheLastQuestionAsync(store, subId);
            Assert.StartsWith("v1." + subId + ".", token);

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
