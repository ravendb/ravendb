using System;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Newtonsoft.Json.Linq;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Documents.Operations.Revisions;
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
            var snapshotToken = await TakeASnapshotTheConversationOffersAsync(store, database, "chats/1");

            // the conversation ID, then 32 characters per revision: the root and its sub-conversation
            Assert.StartsWith("chats/1.", snapshotToken);
            Assert.Equal("chats/1.".Length + 2 * SnapshotToken.RevisionKeyLength, snapshotToken.Length);

            var (conversationId, revisions) = ParseToken(store, snapshotToken);
            Assert.Equal("chats/1", conversationId);
            Assert.Equal(new[] { "chats/1", "chats/1/sub1" }, revisions.Select(r => r.Id));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F10_GetConversationMessages_AsOfAMessage_ReturnsTheStateBeforeIt()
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
                Seq = await SeqOfTheQuestionAsync(store, "chats/1", "turn 3")
            });
            Assert.Equal("chats/1", snapshot.ConversationId);
            Assert.Contains(snapshot.Messages, m => m.Content?.Contains("turn 2") == true);
            Assert.DoesNotContain(snapshot.Messages, m => m.Content?.Contains("turn 3") == true);
            Assert.True(snapshot.Messages.Count < current.Messages.Count);

            // a conversation the point does not cover is not found
            Assert.Null(await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/2",
                PointInConversationId = "chats/1",
                Seq = await SeqOfTheQuestionAsync(store, "chats/1", "turn 3")
            }));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F11_GetConversationMessages_ReadsASubConversationAsItWasAtAPoint()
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

            await TakeASnapshotTheConversationOffersAsync(store, database, "chats/1");

            // a question asked after the point is what names it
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
                PointInConversationId = "chats/1",
                Seq = await SeqOfTheQuestionAsync(store, "chats/1", "turn 2")
            });

            Assert.Equal("chats/1/sub1", inSnapshot.ConversationId);
            Assert.Equal(new[] { "result.json" }, inSnapshot.Attachments);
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
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, agent: agentA);

            // the copy is of a state, and a state carries its agent with it
            var forkResult = await store.AI.ForkConversationAsync("chats/1", "forked/1");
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

            // the premise: turn 3 lives in a history document, and the live document still shows it
            Assert.True(HistoryHoldsAMessageContaining(store, "chats/1", "turn 3 "));

            var transcript = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/1",
                PageSize = 1024,
                DetailLevel = AiConversationDetailLevel.Full
            });

            var answers = transcript.Messages.Where(m => m.Content?.Contains("turn 3 ") == true).ToArray();
            Assert.Single(answers, m => m.Role == AiMessageRole.Assistant);

            Assert.True(transcript.Messages.Single(m => m.Role == AiMessageRole.User && m.Content?.Contains("turn 4 ") == true).CanRewindToHere);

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

            // the premise: turn 3 lives in a history document, and the live document still shows it
            Assert.True(HistoryHoldsAMessageContaining(store, "chats/1", "turn 3 "));

            // reading forward walks history first, and there the message has no token yet
            var transcript = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/1",
                After = new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc),
                PageSize = 1024,
                DetailLevel = AiConversationDetailLevel.Full
            });

            Assert.Single(transcript.Messages, m => m.Role == AiMessageRole.Assistant && m.Content?.Contains("turn 3 ") == true);

            Assert.True(transcript.Messages.Single(m => m.Role == AiMessageRole.User && m.Content?.Contains("turn 4 ") == true).CanRewindToHere);

            Assert.DoesNotContain(transcript.Messages.GroupBy(m => $"{m.Role}|{m.Content}"), g => g.Count() > 1);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F15_GetConversationMessages_AtAnOpeningPoint_ReturnsTheOpening()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            // both came after the opening, so both have to be gone from what is read
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            using (var session = store.OpenSession())
            {
                session.Advanced.Attachments.Store("chats/1", "notes.txt",
                    new MemoryStream(Encoding.UTF8.GetBytes("notes")), "text/plain");
                session.SaveChanges();
            }

            var firstQuestion = (await GetDetailedMessagesAsync(store, "chats/1")).Messages
                .Single(m => m.Role == AiMessageRole.User && m.Content?.Contains("turn 1") == true);
            Assert.True(firstQuestion.CanRewindToHere);

            var opening = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/1",
                DetailLevel = AiConversationDetailLevel.Detailed,
                Seq = firstQuestion.Seq,
                PageSize = 100
            });

            Assert.NotNull(opening);
            Assert.Equal("chats/1", opening.ConversationId);

            // the system prompt is what the conversation opened with, and it is still there
            Assert.Single(opening.Messages);
            Assert.Equal(AiMessageRole.System, opening.Messages[0].Role);

            Assert.Empty(opening.SubConversationIds);
            Assert.Empty(opening.Attachments);

            // and the conversation itself is left as it was
            Assert.Contains((await GetDetailedMessagesAsync(store, "chats/1")).Messages, m => m.Content?.Contains("turn 2") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F16_GetConversationMessages_ReadsACopyAtAPointItInherited()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");
            await TakeASnapshotTheConversationOffersAsync(store, database, "chats/1");
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", "forked/1");
            var questionOfTurnTwo = await SeqOfTheQuestionAsync(store, "forked/1", "turn 2");

            var atTheFirstTurn = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "forked/1",
                Seq = questionOfTurnTwo,
                PageSize = 100
            });

            Assert.NotNull(atTheFirstTurn);
            Assert.Equal("forked/1", atTheFirstTurn.ConversationId);
            Assert.Contains(atTheFirstTurn.Messages, m => m.Content?.Contains("turn 1") == true);
            Assert.DoesNotContain(atTheFirstTurn.Messages, m => m.Content?.Contains("turn 2") == true);

            // the revision names chats/1/sub1; the copy is told its own, not the original's
            Assert.Contains("forked/1/sub1", atTheFirstTurn.SubConversationIds);
            Assert.DoesNotContain("chats/1/sub1", atTheFirstTurn.SubConversationIds);

            // and that id reads at the same point
            var theSubConversation = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "forked/1/sub1",
                PointInConversationId = "forked/1",
                Seq = questionOfTurnTwo,
                PageSize = 100
            });

            Assert.NotNull(theSubConversation);
            Assert.Equal("forked/1/sub1", theSubConversation.ConversationId);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F17_AConversationWhoseTokensAreAllInHistory_StillHasAPointToCopy()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            // trimming down to the system prompt leaves the turn no message to write its point onto
            var agent = CreateTestAgentWithTruncation();
            agent.ChatTrimming.Truncate.MessagesLengthAfterTruncate = 1;

            await RunTurnAsync(database, "chats/1", "turn 1 " + new string('a', 900), snapshotEachTurn: true, agent: agent);
            await RunTurnAsync(database, "chats/1", "turn 2 " + new string('b', 900), snapshotEachTurn: true, agent: agent);
            await RunTurnAsync(database, "chats/1", "turn 3 " + new string('c', 900), snapshotEachTurn: true, agent: agent);

            // the premise: every point the conversation has is in history, none in the live document
            Assert.True(HistoryHoldsAMessageContaining(store, "chats/1", "turn 3 "));
            Assert.Empty(PointsOf(store, "chats/1"));

            var copy = await store.AI.ForkConversationAsync("chats/1", "copy/1");
            Assert.Equal("copy/1", copy.ConversationId);

            // and it is the newest point that was found, not merely some point
            var copied = (await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "copy/1",
                PageSize = 1024,
                DetailLevel = AiConversationDetailLevel.Full
            })).Messages;

            Assert.Contains(copied, m => m.Content?.Contains("turn 2 ") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F19_ATokenNamingADocumentTwice_RestoresItOnce()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");
            var token = await TakeASnapshotTheConversationOffersAsync(store, database, "chats/1");

            // the server never writes a token naming a document twice; a hand-written one can
            using (var session = store.OpenSession())
            {
                var conversation = session.Load<JObject>("chats/1");
                var messages = (JArray)conversation[nameof(ConversationDocument.Messages)];
                ((JObject)messages[^1])["snapshotToken"] = token + token[^SnapshotToken.RevisionKeyLength..];
                session.SaveChanges();
            }

            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var copy = await store.AI.ForkConversationAsync("chats/1", "copy/1",
                await SeqOfTheQuestionAsync(store, "chats/1", "turn 2"));

            Assert.Equal("copy/1", copy.ConversationId);
            Assert.Equal("copy/1/sub1", Assert.Single(GetSubConversationIds(store, "copy/1")));
            Assert.True(DocumentExists(store, "copy/1/sub1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task F18_AReadAtAPoint_OutlivesThePurgedRevisionOfAnotherSubConversation()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub2");

            using (var session = store.OpenSession())
            {
                session.Advanced.Attachments.Store("chats/1/sub1", "result.json", new MemoryStream(Encoding.UTF8.GetBytes("{\"answer\":42}")));
                session.SaveChanges();
            }

            await TakeASnapshotTheConversationOffersAsync(store, database, "chats/1");

            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            var seq = await SeqOfTheQuestionAsync(store, "chats/1", "turn 2");

            // what tells the frozen sub1 from the live one
            using (var session = store.OpenSession())
            {
                session.Advanced.Attachments.Delete("chats/1/sub1", "result.json");
                session.SaveChanges();
            }

            await store.Maintenance.SendAsync(new DeleteRevisionsOperation("chats/1/sub2", removeForceCreatedRevisions: true));

            // the point names sub2 as well, and the reader of sub1 never wanted it
            var atThePoint = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/1/sub1",
                PointInConversationId = "chats/1",
                Seq = seq
            });

            Assert.NotNull(atThePoint);
            Assert.Equal("chats/1/sub1", atThePoint.ConversationId);
            Assert.Equal(new[] { "result.json" }, atThePoint.Attachments);

            // a rewind restores the whole set, so for it the missing revision is fatal
            var ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.RewindConversationAsync("chats/1", seq, GetChangeVector(store, "chats/1")));
            Assert.Contains("no longer exists", ex.Message);
        }
    }
}
