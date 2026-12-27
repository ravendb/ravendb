using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Newtonsoft.Json.Linq;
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
            // no version
            var ex1 = Assert.Throws<BadRequestException>(() => SnapshotToken.Parse("chats/42." + AKey));
            Assert.Contains("not issued in a format this server reads", ex1.Message);

            // a version this server does not read
            Assert.Throws<BadRequestException>(() => SnapshotToken.Parse("v2.chats/42." + AKey));

            // no separator at all
            Assert.Throws<BadRequestException>(() => SnapshotToken.Parse("chats-42" + AKey));

            // no conversation ID
            var ex2 = Assert.Throws<BadRequestException>(() => SnapshotToken.Parse("v1.." + AKey));
            Assert.Contains("Invalid snapshot token format", ex2.Message);

            // no revision keys
            Assert.Throws<BadRequestException>(() => SnapshotToken.Parse("v1.chats/42."));

            // a key cut short
            Assert.Throws<BadRequestException>(() => SnapshotToken.Parse("v1.chats/42." + AKey[..31]));

            // not base64url
            Assert.Throws<BadRequestException>(() => SnapshotToken.Parse("v1.chats/42." + AKey[..31] + "+"));

            // the ID may hold a '.', the keys cannot
            var parsed = SnapshotToken.Parse("v1.chats/v1.2." + AKey + AKey);
            Assert.Equal("chats/v1.2", parsed.ConversationId);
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

        [RavenTheory(RavenTestCategory.Ai)]
        [InlineData("chats/1")]
        [InlineData("forked/1")]
        public async Task ReadingAtAToken_ReturnsTheStateBeforeTheMessage(string id)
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
            await SaveRevisionsAsync(store, "chats/1");

            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);
            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");

            using (var session = store.OpenSession())
            {
                session.Advanced.Attachments.Delete(id + "/sub1", "result.json");
                session.SaveChanges();
            }

            // a fork reads the revisions of the conversation it was made from, under its own ids
            var token = await TokenOfTheQuestionAsync(store, id, "turn 2");

            var root = await ReadAsync(id);
            Assert.Equal(id, root.ConversationId);
            Assert.Contains(root.Messages, m => m.Content == "turn 1");
            Assert.DoesNotContain(root.Messages, m => m.Content == "turn 2");
            Assert.Equal([id + "/sub1"], root.SubConversationIds);

            var sub = await ReadAsync(id + "/sub1");
            Assert.Equal(id + "/sub1", sub.ConversationId);
            Assert.Equal(["result.json"], sub.Attachments);

            Assert.Null(await ReadAsync("chats/2"));

            Task<AiConversationMessagesResult> ReadAsync(string conversationId) =>
                store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions { ConversationId = conversationId, SnapshotToken = token });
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
        public async Task ATokenTakenAfterARewind_NamesTheRestoredState()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            for (int turn = 2; turn <= 4; turn++)
            {
                var written = $"written by turn {turn}";
                await RunTurnAsync(database, "chats/1", $"turn {turn}", snapshotEachTurn: true, duringTheCall: () => TheSubAgentWrites(written));
            }

            await store.AI.RewindConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 3"),
                GetChangeVector(store, "chats/1"));

            Assert.Equal("written by turn 2", GetDocumentAsJObject(store, "chats/1/sub1")?["Agent"]?.ToString());

            await RunTurnAsync(database, "chats/1", "turn 5", snapshotEachTurn: true, duringTheCall: () => TheSubAgentWrites("written by turn 5"));

            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");

            Assert.Equal("written by turn 2", GetDocumentAsJObject(store, "forked/1/sub1")?["Agent"]?.ToString());

            void TheSubAgentWrites(string text)
            {
                using var session = store.OpenSession();
                session.Load<JObject>("chats/1/sub1")["Agent"] = text;
                session.SaveChanges();

                // as the sub-agent does when it saves its own turn
                session.Advanced.Revisions.ForceRevisionCreationFor("chats/1/sub1");
                session.SaveChanges();
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task AMissingSubConversation_DoesNotPreventAToken()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            // a sub-conversation can expire before its root
            DeleteDocument(store, "chats/1/sub1");

            await AddQuestionWithTokenAsync(store, database, "chats/1");

            var fork = await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.Equal("forked/1", fork.ConversationId);
            Assert.False(DocumentExists(store, "forked/1/sub1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task TheServersOwnFields_AreNotSentToTheModel()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var requests = new List<JObject>();
            for (var i = 1; i <= 2; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i}", snapshotEachTurn: true, agent: CreateSummarizingAgent(), onRequest: requests.Add);

            var messages = requests.SelectMany(r => r["messages"].Children<JObject>()).ToList();
            Assert.Contains(messages, m => m["content"]?.ToString() == "turn 2");
            Assert.Contains(messages, m => m["role"]?.ToString() == "assistant" && m["content"]?.ToString() == "turn 1 - response");
            Assert.All(messages, m =>
            {
                Assert.False(m.ContainsKey("snapshotToken"));
                Assert.False(m.ContainsKey(ConversationDocument.SeqProperty));
                Assert.False(m.ContainsKey(ConversationDocument.SummaryProperty));
            });
        }
    }
}
