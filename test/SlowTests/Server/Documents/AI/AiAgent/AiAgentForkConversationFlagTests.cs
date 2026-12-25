using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents.AI;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Server.Documents.Handlers.AI.Agents;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentForkConversationFlagTests : AiAgentForkConversationTestBase
    {
        public AiAgentForkConversationFlagTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task TheFlag_CannotBeRaisedMidConversation()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: false);

            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            Assert.Empty(TokensOf(store, "chats/1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task TheFlag_CannotBeLoweredMidConversation()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: false);

            Assert.Equal(3, TokensOf(store, "chats/1").Count);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 3"), "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task AFork_KeepsTheFlagOfItsSource()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);

            var inherited = TokensOf(store, "forked/1");

            var result = await RunTurnAsync(database, "forked/1", "new direction", snapshotEachTurn: false);
            Assert.NotNull(result.Response);

            Assert.Equal(inherited.Count + 1, TokensOf(store, "forked/1").Count);
            Assert.StartsWith("forked/1.", TokensOf(store, "forked/1").Last());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task ASubConversation_HasNoTokens()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/Search/abc", withMessages: true);

            Assert.True((await GetDetailedMessagesAsync(store, "chats/1")).Messages.Any(m => m.SnapshotToken != null));

            var sub = await GetDetailedMessagesAsync(store, "chats/1/Search/abc");
            Assert.Contains(sub.Messages, m => m.Role == AiMessageRole.User);
            Assert.DoesNotContain(sub.Messages, m => m.SnapshotToken != null);
            Assert.Empty(TokensOf(store, "chats/1/Search/abc"));
        }

        [RavenTheory(RavenTestCategory.Ai)]
        [InlineData(true)]
        [InlineData(false)]
        public void TheFlag_IsReadFromTheRequest(bool snapshotEachTurn)
        {
            using var context = JsonOperationContext.ShortTermSingleUse();
            using var body = context.ReadObject(new DynamicJsonValue
            {
                ["UserPrompt"] = "hello",
                ["CreationOptions"] = new AiConversationCreationOptions { SnapshotEachTurn = snapshotEachTurn }.ToJson()
            }, "request");

            // reading the body uses nothing of the request handler
            var processor = (AiAgentProcessor)System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(typeof(AiAgentProcessor));
            Assert.Equal(snapshotEachTurn, processor.ReadJsonBody(body).CreationOptions.SnapshotEachTurn);
        }
    }
}
