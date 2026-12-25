using System;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Newtonsoft.Json.Linq;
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
        public void Parse_ValidatesTheFormat()
        {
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
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task TheToken_NamesTheRevisionsByKey()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");
            await AddQuestionWithTokenAsync(store, database, "chats/1");
            var snapshotToken = TokensOf(store, "chats/1").Last();

            // the conversation ID, then 32 characters per revision: the root and its sub-conversation
            Assert.StartsWith("chats/1.", snapshotToken);
            Assert.Equal("chats/1.".Length + 2 * SnapshotToken.RevisionKeyLength, snapshotToken.Length);

            var (conversationId, revisions) = ParseToken(store, snapshotToken);
            Assert.Equal("chats/1", conversationId);
            Assert.Equal(new[] { "chats/1", "chats/1/sub1" }, revisions);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task ReadingAtAToken_ReturnsTheStateBeforeTheMessage()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true); // snapshot of what turn 2 left
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var current = await store.AI.GetConversationMessagesAsync("chats/1");
            Assert.Contains(current.Messages, m => m.Content?.Contains("turn 3") == true);

            var snapshot = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/1",
                SnapshotToken = await TokenOfTheQuestionAsync(store, "chats/1", "turn 3")
            });
            Assert.Equal("chats/1", snapshot.ConversationId);
            Assert.Contains(snapshot.Messages, m => m.Content?.Contains("turn 2") == true);
            Assert.DoesNotContain(snapshot.Messages, m => m.Content?.Contains("turn 3") == true);
            Assert.True(snapshot.Messages.Count < current.Messages.Count);

            Assert.Null(await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/2",
                SnapshotToken = await TokenOfTheQuestionAsync(store, "chats/1", "turn 3")
            }));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task ReadingAtAToken_ReadsASubConversation()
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

            await AddQuestionWithTokenAsync(store, database, "chats/1");

            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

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
                SnapshotToken = await TokenOfTheQuestionAsync(store, "chats/1", "turn 2")
            });

            Assert.Equal("chats/1/sub1", inSnapshot.ConversationId);
            Assert.Equal(new[] { "result.json" }, inSnapshot.Attachments);
        }

        [RavenTheory(RavenTestCategory.Ai)]
        [InlineData(false)]
        [InlineData(true)]
        public async Task AMessageInHistoryAndLive_IsReadOnce(bool forward)
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgentWithTruncation();
            for (int i = 1; i <= 4; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i} ", snapshotEachTurn: true, agent: agent);

            // turn 3 is both in a history document and in the live one
            Assert.True(HistoryHoldsAMessageContaining(store, "chats/1", "turn 3 "));
            Assert.Contains("turn 3 ", GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)].ToString());

            var transcript = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/1",
                After = forward ? new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc) : null,
                PageSize = 1024,
                DetailLevel = AiConversationDetailLevel.Full
            });

            for (int i = 1; i <= 4; i++)
                Assert.Single(transcript.Messages, m => m.Role == AiMessageRole.User && m.Content?.Contains($"turn {i} ") == true);

            Assert.DoesNotContain(transcript.Messages.GroupBy(m => $"{m.Role}|{m.Content}"), g => g.Count() > 1);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task ReadingAtTheStart_IsEmpty()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            using (var session = store.OpenSession())
            {
                session.Advanced.Attachments.Store("chats/1", "notes.txt", new MemoryStream(Encoding.UTF8.GetBytes("notes")), "text/plain");
                session.SaveChanges();
            }

            var changeVector = GetChangeVector(store, "chats/1");

            var start = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/1",
                SnapshotToken = await TokenOfTheQuestionAsync(store, "chats/1", "turn 1"),
                DetailLevel = AiConversationDetailLevel.Full
            });

            Assert.Equal("chats/1", start.ConversationId);
            Assert.Empty(start.Messages);
            Assert.Empty(start.SubConversationIds);
            Assert.Empty(start.Attachments);
            Assert.Equal(0, start.TotalUsage.TotalTokens);

            Assert.Equal(changeVector, GetChangeVector(store, "chats/1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task ReadingAForkAtATokenFromItsSource()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");
            var questionOfTurnTwo = await TokenOfTheQuestionAsync(store, "forked/1", "turn 2");

            var atTheFirstTurn = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "forked/1",
                SnapshotToken = questionOfTurnTwo,
                PageSize = 100
            });

            Assert.NotNull(atTheFirstTurn);
            Assert.Equal("forked/1", atTheFirstTurn.ConversationId);
            Assert.Contains(atTheFirstTurn.Messages, m => m.Content?.Contains("turn 1") == true);
            Assert.DoesNotContain(atTheFirstTurn.Messages, m => m.Content?.Contains("turn 2") == true);

            Assert.Contains("forked/1/sub1", atTheFirstTurn.SubConversationIds);
            Assert.DoesNotContain("chats/1/sub1", atTheFirstTurn.SubConversationIds);

            var theSubConversation = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "forked/1/sub1",
                SnapshotToken = questionOfTurnTwo,
                PageSize = 100
            });

            Assert.NotNull(theSubConversation);
            Assert.Equal("forked/1/sub1", theSubConversation.ConversationId);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task TheTokenAndTheMessageNumber_AreNotSentToTheModel()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            JObject sent = null;
            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, onRequest: payload => sent = payload);

            var messages = (JArray)sent["messages"];
            Assert.Contains(messages, m => m["content"]?.ToString().Contains("turn 1") == true);
            Assert.All(messages.Children<JObject>(), m =>
            {
                Assert.False(m.ContainsKey("snapshotToken"));
                Assert.False(m.ContainsKey(ConversationDocument.SeqProperty));
            });
        }
    }
}
