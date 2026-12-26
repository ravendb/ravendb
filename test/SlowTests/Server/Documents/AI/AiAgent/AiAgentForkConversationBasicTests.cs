using System;
using System.Threading.Tasks;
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
        public async Task Fork_ToANewId_LeavesTheSourceAlone()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 3"), "forked/1");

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
        public async Task Fork_GetsTheIdItAsksFor()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "source/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "source/1", "turn 2", snapshotEachTurn: true);
            var token = await TokenOfTheLastQuestionAsync(store, "source/1");

            var noId = await store.AI.ForkConversationAsync("source/1", token);
            Assert.True(Guid.TryParse(noId.ConversationId, out _), $"Expected a GUID but got: {noId.ConversationId}");

            Assert.Equal("chats/1", (await store.AI.ForkConversationAsync("source/1", token, "chats|")).ConversationId);
            Assert.Equal("chats/2", (await store.AI.ForkConversationAsync("source/1", token, "chats|")).ConversationId);

            var prefix = await store.AI.ForkConversationAsync("source/1", token, "chats/");
            Assert.StartsWith("chats/", prefix.ConversationId);
            Assert.EndsWith($"-{database.ServerStore.NodeTag}", prefix.ConversationId);

            foreach (var id in new[] { noId.ConversationId, "chats/1", "chats/2", prefix.ConversationId })
                AssertExactMessageCount(await GetDetailedMessagesAsync(store, id), 1, $"{id}: the fork ends before turn 2");
        }
    }
}
