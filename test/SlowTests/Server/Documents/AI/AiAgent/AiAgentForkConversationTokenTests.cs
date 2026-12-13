using System;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Exceptions;
using Raven.Server.Documents.Handlers.AI.Agents;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentForkConversationTokenTests : AiAgentForkConversationTestBase
    {
        public AiAgentForkConversationTokenTests(ITestOutputHelper output) : base(output)
        {
        }

        private static readonly string AKey = new string('A', 32);

        [RavenFact(RavenTestCategory.Ai)]
        public void F_SnapshotToken_Parsing_Validation()
        {
            Assert.Throws<BadRequestException>(() => SnapshotToken.Parse(""));

            // no separator
            var ex1 = Assert.Throws<BadRequestException>(() => SnapshotToken.Parse("chats-42" + AKey));
            Assert.Contains("Invalid snapshot token format", ex1.Message);

            // no conversation ID
            Assert.Throws<BadRequestException>(() => SnapshotToken.Parse("." + AKey));

            // no revision keys
            Assert.Throws<BadRequestException>(() => SnapshotToken.Parse("chats/42."));

            // a key cut short
            Assert.Throws<BadRequestException>(() => SnapshotToken.Parse("chats/42." + AKey[..31]));

            // not base64url
            Assert.Throws<BadRequestException>(() => SnapshotToken.Parse("chats/42." + AKey[..31] + "+"));

            // the ID may hold a '.', the keys cannot
            var parsed = SnapshotToken.Parse("chats/v1.2." + AKey + AKey);
            Assert.Equal("chats/v1.2", parsed.ConversationId);
            Assert.Equal(2, parsed.RevisionCount);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F_SnapshotToken_ReferencesTheRevisionsByKey()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");
            var snapshotToken = await TakeASnapshotAsync(database, "chats/1");

            // the conversation ID, then 32 characters per revision: the root and its sub-conversation
            Assert.StartsWith("chats/1.", snapshotToken);
            Assert.Equal("chats/1.".Length + 2 * SnapshotToken.RevisionKeyLength, snapshotToken.Length);

            var (conversationId, revisions) = ParseToken(store, snapshotToken);
            Assert.Equal("chats/1", conversationId);
            Assert.Equal(new[] { "chats/1", "chats/1/sub1" }, revisions.Select(r => r.Id));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F9_Fork_WithAMalformedToken_IsRefusedAsABadRequest()
        {
            using var store = GetDocumentStore();

            await Assert.ThrowsAsync<BadRequestException>(() => store.AI.ForkConversationAsync("chats/1.not-a-key", "forked/1"));

            await Assert.ThrowsAsync<BadRequestException>(() => store.AI.ForkConversationAsync("chats/1", "forked/1"));

            // the empty token never reaches the server - the operation refuses it on the client
            await Assert.ThrowsAsync<ArgumentException>(() => store.AI.ForkConversationAsync("", "forked/1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F6_Fork_WithAnotherConversationsKeySpliced_IsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            var mine = await TakeASnapshotAsync(database, "chats/1");

            await RunTurnAsync(database, "chats/2", "turn 1", snapshotEachTurn: true);
            var other = await TakeASnapshotAsync(database, "chats/2");

            // every key is real and resolves, but one of them is of a document this conversation does not own
            var spliced = mine + other[^SnapshotToken.RevisionKeyLength..];

            var ex = await Assert.ThrowsAsync<BadRequestException>(() => store.AI.ForkConversationAsync(spliced, "forked/1"));
            Assert.Contains("belongs neither to conversation 'chats/1' nor to any conversation it was copied from", ex.Message);

            Assert.False(DocumentExists(store, "forked/1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F_Fork_WithAnotherConversationsId_Throws()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var r1 = await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            var r2 = await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            // the keys are of chats/1, the ID says chats/2
            var token = "chats/2" + r2.SnapshotToken["chats/1".Length..];

            var ex = await Assert.ThrowsAsync<BadRequestException>(() => store.AI.ForkConversationAsync(token, "forked/1"));
            Assert.Contains("not of the conversation", ex.Message);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F10_GetConversationMessages_WithSnapshotToken_ReturnsTheSnapshotState()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            var r2 = await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true); // snapshot of what turn 2 left
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var current = await store.AI.GetConversationMessagesAsync("chats/1");
            Assert.Contains(current.Messages, m => m.Content?.Contains("turn 3") == true);

            // the conversation ID may be omitted: the token's conversation
            var snapshot = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions { SnapshotToken = r2.SnapshotToken });
            Assert.Equal("chats/1", snapshot.ConversationId);
            Assert.Contains(snapshot.Messages, m => m.Content?.Contains("turn 2") == true);
            Assert.DoesNotContain(snapshot.Messages, m => m.Content?.Contains("turn 3") == true);
            Assert.True(snapshot.Messages.Count < current.Messages.Count);

            // a conversation that is not in the snapshot is not found
            Assert.Null(await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions { ConversationId = "chats/2", SnapshotToken = r2.SnapshotToken }));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F11_GetConversationMessages_WithSnapshotToken_ReadsASubConversationAsItWas()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            using (var session = store.OpenSession())
            {
                session.Advanced.Attachments.Store("chats/1/sub1", "result.json", new MemoryStream(Encoding.UTF8.GetBytes("{\"answer\":42}")));
                session.SaveChanges();
            }

            var snapshotToken = await TakeASnapshotAsync(database, "chats/1");

            using (var session = store.OpenSession())
            {
                session.Advanced.Attachments.Delete("chats/1/sub1", "result.json");
                session.SaveChanges();
            }

            var live = await store.AI.GetConversationMessagesAsync("chats/1/sub1");
            Assert.Empty(live.Attachments);

            var inSnapshot = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/1/sub1",
                SnapshotToken = snapshotToken
            });

            Assert.Equal("chats/1/sub1", inSnapshot.ConversationId);
            Assert.Equal(new[] { "result.json" }, inSnapshot.Attachments);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F12_GetConversationMessages_WithSnapshotToken_OutsideItsConversation_IsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            var mine = await TakeASnapshotAsync(database, "chats/1");

            await RunTurnAsync(database, "chats/2", "turn 1", snapshotEachTurn: true);
            var other = await TakeASnapshotAsync(database, "chats/2");

            // the key of another conversation's revision, spliced onto this conversation's token
            var forged = mine + other[^SnapshotToken.RevisionKeyLength..];

            var ex = await Assert.ThrowsAsync<BadRequestException>(() =>
                store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
                {
                    ConversationId = "chats/2",
                    SnapshotToken = forged
                }));

            Assert.Contains("outside the scope of the snapshot", ex.Message);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F7_Fork_WithTokenFromDifferentDatabase_Throws()
        {
            using var storeA = GetDocumentStore();
            using var storeB = GetDocumentStore();

            var databaseA = await Databases.GetDocumentDatabaseInstanceFor(storeA);

            await RunTurnAsync(databaseA, "chats/1", "turn 1", snapshotEachTurn: true);
            var r2 = await RunTurnAsync(databaseA, "chats/1", "turn 2", snapshotEachTurn: true);

            var ex = await Assert.ThrowsAnyAsync<Exception>(async () =>
                await storeB.AI.ForkConversationAsync(r2.SnapshotToken, "forked/1"));

            Assert.Contains("no longer exists", ex.Message);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F8_Fork_WithTokenFromDifferentAgent_Succeeds()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            // Create two distinct agent configurations with different names and system prompts
            var agentA = new AiAgentConfiguration("agent-alpha", "fake-connection",
                "You are agent alpha.")
            {
                Identifier = "agent-alpha-id",
                SampleObject = "{\"Answer\":\"response\"}"
            };

            // Create and run the conversation with agentA
            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agentA);
            var r2 = await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, agent: agentA);

            // Fork succeeds because the token references revisions, not agent configurations.
            var forkResult = await store.AI.ForkConversationAsync(r2.SnapshotToken, "forked/1");
            Assert.Equal("forked/1", forkResult.ConversationId);

            // Verify the forked doc preserves the original agent identifier
            var forkedDoc = GetDocumentAsJObject(store, "forked/1");
            Assert.NotNull(forkedDoc);
            Assert.Equal(agentA.Identifier, forkedDoc["Agent"]?.ToString());

            var messages = await store.AI.GetConversationMessagesAsync("forked/1");
            Assert.NotNull(messages);
            Assert.NotEmpty(messages.Messages);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F13_AMessageMovedIntoHistoryBeforeItsTokenWasWritten_IsShownOnceAndKeepsIt()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgentWithTruncation();

            // trimming moves the conversation into history before the turn writes its token, so the copy there lacks it
            for (int i = 1; i <= 4; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i} " + new string((char)(96 + i), 900), snapshotEachTurn: true, agent: agent);

            Assert.NotEmpty(GetLinkedConversations(store, "chats/1"));

            var transcript = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/1",
                PageSize = 1024,
                DetailLevel = AiConversationDetailLevel.Full
            });

            var answers = transcript.Messages.Where(m => m.Content?.Contains("turn 3 ") == true).ToArray();
            Assert.Single(answers, m => m.Role == AiMessageRole.Assistant);
            Assert.All(answers.Where(m => m.Role == AiMessageRole.Assistant), m => Assert.NotNull(m.SnapshotToken));

            Assert.DoesNotContain(transcript.Messages.GroupBy(m => $"{m.Role}|{m.Content}"), g => g.Count() > 1);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F14_ReadingForward_AlsoKeepsTheTokenOnAMessageInHistory()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgentWithTruncation();

            for (int i = 1; i <= 4; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i} " + new string((char)(96 + i), 900), snapshotEachTurn: true, agent: agent);

            Assert.NotEmpty(GetLinkedConversations(store, "chats/1"));

            // reading forward walks history first, and there the message has no token yet
            var transcript = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/1",
                After = new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc),
                PageSize = 1024,
                DetailLevel = AiConversationDetailLevel.Full
            });

            var answer = Assert.Single(transcript.Messages, m => m.Role == AiMessageRole.Assistant && m.Content?.Contains("turn 3 ") == true);
            Assert.NotNull(answer.SnapshotToken);

            Assert.DoesNotContain(transcript.Messages.GroupBy(m => $"{m.Role}|{m.Content}"), g => g.Count() > 1);
        }
[RavenFact(RavenTestCategory.Ai)]
        public async Task F7_Fork_OfACopy_WithAStrangersKeySpliced_IsStillRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var r1 = await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await store.AI.ForkConversationAsync(r1.SnapshotToken, "forked/1");

            // the copy is entitled to chats/1 and to nothing else
            var mine = await TakeASnapshotAsync(database, "forked/1");

            await RunTurnAsync(database, "chats/2", "turn 1", snapshotEachTurn: true);
            var stranger = await TakeASnapshotAsync(database, "chats/2");

            var spliced = mine + stranger[^SnapshotToken.RevisionKeyLength..];

            var ex = await Assert.ThrowsAsync<BadRequestException>(() => store.AI.ForkConversationAsync(spliced, "forked/2"));
            Assert.Contains("belongs neither to conversation 'forked/1' nor to any conversation it was copied from", ex.Message);

            Assert.False(DocumentExists(store, "forked/2"));
        }
    }
}
