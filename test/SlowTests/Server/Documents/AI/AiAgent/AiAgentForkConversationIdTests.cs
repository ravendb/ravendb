using System;
using System.Threading.Tasks;
using Raven.Client.Documents.AI;
using Raven.Client.Exceptions;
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
        public async Task J1_Fork_NewConversationIdIsNull_GetsGuid()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), null);

            Assert.NotNull(forkResult.ConversationId);
            Assert.NotEmpty(forkResult.ConversationId);
            Assert.NotEqual("chats/1", forkResult.ConversationId);
            Assert.True(Guid.TryParse(forkResult.ConversationId, out _),
                $"Expected GUID format but got: {forkResult.ConversationId}");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task J2_Fork_ToIdThatAlreadyExists_Overwrites()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "conversation 1 turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "conversation 1 turn 2", snapshotEachTurn: true);

            await RunTurnAsync(database, "chats/existing", "different conversation", snapshotEachTurn: false);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "chats/existing", expectedChangeVector: GetChangeVector(store, "chats/existing"));

            Assert.Equal("chats/existing", forkResult.ConversationId);
            Assert.NotNull(forkResult.ChangeVector);

            // Verify the document was overwritten and has the forked content via client API
            var messages = await GetDetailedMessagesAsync(store, "chats/existing");
            Assert.NotNull(messages);
            Assert.NotEmpty(messages.Messages);
            AssertExactMessageCount(messages, 1, "overwritten with the copy, which stands where turn 2 was asked");
            Assert.Contains(messages.Messages, m => m.Content?.Contains("conversation 1 turn 1") == true);
            Assert.DoesNotContain(messages.Messages, m => m.Content?.Contains("different conversation") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task J3_Fork_ToIdWithDifferentPrefix()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/42", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/42", "turn 2", snapshotEachTurn: true);

            CreateSubConversationDoc(store, "chats/42", "chats/42/Search/abc");

            await AQuestionAskedWhereTheStateStandsAsync(store, database, "chats/42");

            var forkResult = await store.AI.ForkConversationAsync("chats/42", await TheLastQuestionAsync(store, "chats/42"), "copies/fork-1");
            Assert.Equal("copies/fork-1", forkResult.ConversationId);

            Assert.True(DocumentExists(store, "copies/fork-1"));
            Assert.True(DocumentExists(store, "copies/fork-1/Search/abc"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task J4_Fork_ToIdThatAlreadyExists_WithoutChangeVector_Overwrites()
        {
            // A null expectedChangeVector means the caller does not care, the same as a put
            // with no change vector anywhere else. An empty string is how you ask for the
            // target to be new, and J4b covers that.
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "conversation 1 turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "conversation 1 turn 2", snapshotEachTurn: true);

            await RunTurnAsync(database, "chats/existing", "different conversation", snapshotEachTurn: false);

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "chats/existing");

            var after = await GetDetailedMessagesAsync(store, "chats/existing");
            AssertExactMessageCount(after, 1, "the fork replaced what was there");
            Assert.Contains(after.Messages, m => m.Content?.Contains("conversation 1 turn 1") == true);
            Assert.DoesNotContain(after.Messages, m => m.Content?.Contains("different conversation") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task J4b_Fork_ToIdThatAlreadyExists_WithAnEmptyChangeVector_IsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "conversation 1 turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "conversation 1 turn 2", snapshotEachTurn: true);

            await RunTurnAsync(database, "chats/existing", "different conversation", snapshotEachTurn: false);
            var before = await GetDetailedMessagesAsync(store, "chats/existing");

            var lastQuestion = await TheLastQuestionAsync(store, "chats/1");
            await Assert.ThrowsAsync<ConcurrencyException>(() =>
                store.AI.ForkConversationAsync("chats/1", lastQuestion, "chats/existing", expectedChangeVector: string.Empty));

            var after = await GetDetailedMessagesAsync(store, "chats/existing");
            Assert.Equal(before.Messages.Count, after.Messages.Count);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task J5_Fork_ToClusterIdentity_GetsSequentialIds()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "source/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "source/1", "turn 2", snapshotEachTurn: true);

            var first = await store.AI.ForkConversationAsync("source/1", await TheLastQuestionAsync(store, "source/1"), "chats|");
            Assert.Equal("chats/1", first.ConversationId);

            var second = await store.AI.ForkConversationAsync("source/1", await TheLastQuestionAsync(store, "source/1"), "chats|");
            Assert.Equal("chats/2", second.ConversationId);

            foreach (var id in new[] { "chats/1", "chats/2" })
            {
                var messages = await GetDetailedMessagesAsync(store, id);
                AssertExactMessageCount(messages, 1, $"{id}: the copy stands where turn 2 was asked");
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task J6_Fork_ToIdEndingWithSeparator_GetsServerSideId()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "source/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "source/1", "turn 2", snapshotEachTurn: true);

            var forkResult = await store.AI.ForkConversationAsync("source/1", await TheLastQuestionAsync(store, "source/1"), "chats/");

            Assert.StartsWith("chats/", forkResult.ConversationId);
            Assert.EndsWith($"-{database.ServerStore.NodeTag}", forkResult.ConversationId);

            var messages = await GetDetailedMessagesAsync(store, forkResult.ConversationId);
            AssertExactMessageCount(messages, 1, "the copy stands where turn 2 was asked");
        }
    }
}
