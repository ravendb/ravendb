using System;
using System.Threading.Tasks;
using Raven.Client.Documents.AI;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentForkConversationIdTests : AiAgentForkConversationTestBase
    {
        public AiAgentForkConversationIdTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task Fork_WithoutAnId_GetsAGuid()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), null);

            Assert.NotNull(forkResult.ConversationId);
            Assert.NotEmpty(forkResult.ConversationId);
            Assert.NotEqual("chats/1", forkResult.ConversationId);
            Assert.True(Guid.TryParse(forkResult.ConversationId, out _),
                $"Expected GUID format but got: {forkResult.ConversationId}");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task Fork_ToAnExistingId_ReplacesIt()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "conversation 1 turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "conversation 1 turn 2", snapshotEachTurn: true);

            await RunTurnAsync(database, "chats/existing", "different conversation", snapshotEachTurn: false);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "chats/existing", expectedChangeVector: GetChangeVector(store, "chats/existing"));

            Assert.Equal("chats/existing", forkResult.ConversationId);
            Assert.NotNull(forkResult.ChangeVector);

            var messages = await GetDetailedMessagesAsync(store, "chats/existing");
            Assert.NotNull(messages);
            Assert.NotEmpty(messages.Messages);
            AssertExactMessageCount(messages, 1, "overwritten with the fork, which ends before turn 2");
            Assert.Contains(messages.Messages, m => m.Content?.Contains("conversation 1 turn 1") == true);
            Assert.DoesNotContain(messages.Messages, m => m.Content?.Contains("different conversation") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task Fork_ToAClusterIdentity_GetsSequentialIds()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "source/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "source/1", "turn 2", snapshotEachTurn: true);

            var first = await store.AI.ForkConversationAsync("source/1", await TokenOfTheLastQuestionAsync(store, "source/1"), "chats|");
            Assert.Equal("chats/1", first.ConversationId);

            var second = await store.AI.ForkConversationAsync("source/1", await TokenOfTheLastQuestionAsync(store, "source/1"), "chats|");
            Assert.Equal("chats/2", second.ConversationId);

            foreach (var id in new[] { "chats/1", "chats/2" })
            {
                var messages = await GetDetailedMessagesAsync(store, id);
                AssertExactMessageCount(messages, 1, $"{id}: the fork ends before turn 2");
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task Fork_ToAPrefix_GetsAServerSideId()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "source/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "source/1", "turn 2", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("source/1", await TokenOfTheLastQuestionAsync(store, "source/1"), "chats/");

            Assert.StartsWith("chats/", forkResult.ConversationId);
            Assert.EndsWith($"-{database.ServerStore.NodeTag}", forkResult.ConversationId);

            var messages = await GetDetailedMessagesAsync(store, forkResult.ConversationId);
            AssertExactMessageCount(messages, 1, "the fork ends before turn 2");
        }
    }
}
