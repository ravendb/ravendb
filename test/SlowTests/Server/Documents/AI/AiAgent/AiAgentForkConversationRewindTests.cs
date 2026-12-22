using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Newtonsoft.Json.Linq;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Documents.Operations.Revisions;
using Raven.Client.Exceptions;
using Raven.Client.Exceptions.Documents;
using Raven.Server.Documents.Handlers.AI.Agents;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentForkConversationRewindTests : AiAgentForkConversationTestBase
    {
        public AiAgentForkConversationRewindTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B1_RewindInPlace_RestoresConversationState()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var beforeRewind = await GetDetailedMessagesAsync(store, "chats/1");
            AssertExactMessageCount(beforeRewind, 3, "before rewind: 3 turns");

            var forkResult = await store.AI.RewindConversationAsync("chats/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 3"), GetChangeVector(store, "chats/1"));
            Assert.Equal("chats/1", forkResult.ConversationId);

            var afterRewind = await GetDetailedMessagesAsync(store, "chats/1");
            AssertExactMessageCount(afterRewind, 2, "after rewind to the state turn 2 left");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B2_RewindInPlace_DeletesOrphanedSubConversations()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub2");

            Assert.True(DocumentExists(store, "chats/1/sub1"));
            Assert.True(DocumentExists(store, "chats/1/sub2"));

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "chats/1", expectedChangeVector: GetChangeVector(store, "chats/1"));
            Assert.Equal("chats/1", forkResult.ConversationId);

            Assert.False(DocumentExists(store, "chats/1/sub1"));
            Assert.False(DocumentExists(store, "chats/1/sub2"));
        }

        // Rewind deletes the current sub-conversations before it writes them again from the token.
        // With PurgeOnDelete, that delete also purges the revisions the token points at.
        [RavenTheory(RavenTestCategory.Ai)]
        [InlineData(false)]
        [InlineData(true)]
        public async Task B7_RewindInPlace_KeepsSubConversationAttachmentsAndTheToken(bool purgeOnDelete)
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration
            {
                Collections = new Dictionary<string, RevisionsCollectionConfiguration>
                {
                    [Raven.Client.Constants.Documents.Collections.AiAgentConversationCollection] = new RevisionsCollectionConfiguration
                    {
                        PurgeOnDelete = purgeOnDelete
                    }
                }
            }));

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            using (var session = store.OpenSession())
            {
                session.Advanced.Attachments.Store("chats/1/sub1", "result.json", new MemoryStream(Encoding.UTF8.GetBytes("{\"answer\":42}")));
                session.SaveChanges();
            }

            await AQuestionAskedWhereTheStateStandsAsync(store, database, "chats/1");

            using (var session = store.OpenSession())
            {
                session.Load<JObject>("chats/1/sub1")["Agent"] = "changed after the snapshot";
                session.SaveChanges();
            }

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "chats/1", expectedChangeVector: GetChangeVector(store, "chats/1"));

            using (var session = store.OpenSession())
            {
                Assert.Equal("sub-agent", session.Load<JObject>("chats/1/sub1")["Agent"]?.ToString());

                using var attachment = session.Advanced.Attachments.Get("chats/1/sub1", "result.json");
                Assert.NotNull(attachment);
                Assert.Equal("{\"answer\":42}", new StreamReader(attachment.Stream).ReadToEnd());
            }

            var restored = await AQuestionAskedWhereTheStateStandsAsync(store, database, "chats/1");
            var fork = await store.AI.ForkConversationAsync("chats/1", restored, "forked/1");
            Assert.Equal("forked/1", fork.ConversationId);
            Assert.True(DocumentExists(store, "forked/1/sub1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B9_ATurnRefusedByARewindThatCommitsDuringIt_DoesNotUndoIt()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");
            Assert.Contains("chats/1/sub1", GetSubConversationIds(store, "chats/1"));

            // the turn sends no change vector, which is what a client that picked the conversation
            // up by its id does
            var lastQuestion = await TheLastQuestionAsync(store, "chats/1");
            await Assert.ThrowsAsync<ConcurrencyException>(() => RunTurnAsync(database, "chats/1", "turn 3",
                duringTheCall: () => store.AI.ForkConversationAsync("chats/1", lastQuestion, "chats/1", expectedChangeVector: GetChangeVector(store, "chats/1")).GetAwaiter().GetResult()));

            // the rewind stands: the sub-conversation it removed is gone and the root does not name it
            Assert.False(DocumentExists(store, "chats/1/sub1"));
            Assert.DoesNotContain("chats/1/sub1", GetSubConversationIds(store, "chats/1"));

            var messages = await GetDetailedMessagesAsync(store, "chats/1");
            Assert.DoesNotContain(messages.Messages, m => m.Content?.Contains("turn 3") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B10_EveryQuestion_CarriesThePointOfTheStateItWasAskedAt()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var transcript = await GetDetailedMessagesAsync(store, "chats/1");
            var messages = transcript.Messages;

            // one point per question, and none on an answer
            Assert.Equal(messages.Count(m => m.Role == AiMessageRole.User), PointsOf(store, "chats/1").Count);

            await store.AI.RewindConversationAsync("chats/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 2"), GetChangeVector(store, "chats/1"));

            var afterRewind = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            Assert.Equal("turn 1 - response", JObject.Parse(afterRewind[^1].Content)["Answer"]?.ToString());
            Assert.DoesNotContain(afterRewind, m => m.Content.Contains("turn 2"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B12_ARewindInPlace_BringsBackThePointsOfTheTurnsItRestores()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            await store.AI.RewindConversationAsync("chats/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 3"), GetChangeVector(store, "chats/1"));

            // the questions the restored turns carry their points on came back with them
            var copy = await store.AI.ForkConversationAsync("chats/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 2"), "copy/1");
            Assert.Equal("copy/1", copy.ConversationId);

            var copied = (await GetDetailedMessagesAsync(store, "copy/1")).Messages;
            Assert.Equal("turn 1 - response", JObject.Parse(copied[^1].Content)["Answer"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B14_ARewindUnderARevisionsPolicy_KeepsThePointItLandsOn()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration
            {
                Collections = new Dictionary<string, RevisionsCollectionConfiguration>
                {
                    [Raven.Client.Constants.Documents.Collections.AiAgentConversationCollection] = new RevisionsCollectionConfiguration
                    {
                        MinimumRevisionsToKeep = 3
                    }
                }
            }));

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            await store.AI.RewindConversationAsync("chats/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 3"), GetChangeVector(store, "chats/1"));

            // naming the last question names the oldest point the restored state carries, so the rewind
            // creating a revision of its own would have evicted exactly the one needed here
            var again = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "copy/1");
            Assert.Equal("copy/1", again.ConversationId);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B15_TrimmingThatTakesTheWholeTurn_SendsThePointIntoHistoryWithItsQuestion()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Truncate = new AiAgentTruncateChat { MessagesLengthBeforeTruncate = 2, MessagesLengthAfterTruncate = 1 },
                History = new AiAgentHistoryConfiguration()
            };

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent);

            var transcript = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/1",
                PageSize = 1024,
                DetailLevel = AiConversationDetailLevel.Full
            });

            // the live document kept nothing, and the point went into history with its question
            Assert.Empty(PointsOf(store, "chats/1"));
            Assert.True(HistoryHoldsThePointOf(store, "chats/1", "turn 1"));

            Assert.Single(transcript.Messages, m => m.HasPoint);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B16_ARewindToAStateWithoutAttachments_LeavesNoneBehind()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            using (var session = store.OpenAsyncSession())
            {
                session.Advanced.Attachments.Store("chats/1", "file.txt",
                    new MemoryStream(Encoding.UTF8.GetBytes("content")), "text/plain");
                await session.SaveChangesAsync();
            }

            // the snapshot was taken before the attachment existed, so the rewind has to drop it -
            // and leave nothing in the document naming it
            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "chats/1", expectedChangeVector: GetChangeVector(store, "chats/1"));

            using (var session = store.OpenAsyncSession())
            {
                var entity = await session.LoadAsync<object>("chats/1");
                Assert.Empty(session.Advanced.Attachments.GetNames(entity));
                Assert.Null(await session.Advanced.Attachments.GetAsync("chats/1", "file.txt"));
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B17_AForkAtTheFirstQuestionOfATrimmedConversation_CopiesItsOpening()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.Parameters = [new AiAgentParameter("customerId") { Description = "the customer" }];
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Truncate = new AiAgentTruncateChat { MessagesLengthBeforeTruncate = 3, MessagesLengthAfterTruncate = 1 },
                History = new AiAgentHistoryConfiguration()
            };
            var parameters = new Dictionary<string, object> { ["customerId"] = "42" };

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent, parameters: parameters);
            Assert.True(HistoryHoldsThePointOf(store, "chats/1", "turn 1"), "the trim left the question in the live document");

            // the trim takes the question into history but leaves the opening where it is, so the
            // state the question was asked in is still there to copy
            var lastQuestion = await TheLastQuestionAsync(store, "chats/1");
            await store.AI.ForkConversationAsync("chats/1", lastQuestion, "copy/1");

            var messages = (JArray)GetDocumentAsJObject(store, "copy/1")[nameof(ConversationDocument.Messages)];
            Assert.Equal(2, messages.Count);
            Assert.Equal("system", messages[0]["role"]?.ToString());
            Assert.True(messages[1]["opening"]?.Value<bool>());

            // and it reads as the opening too: the history the source kept is not the copy's to show
            var copy = await GetDetailedMessagesAsync(store, "copy/1");
            Assert.DoesNotContain(copy.Messages, AQuestionOfTheUsers);
            Assert.DoesNotContain(copy.Messages, m => m.Content?.Contains("turn 1") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B18_ATurnThatTakesItsFirstSnapshot_ReportsTheVersionItWrote()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Truncate = new AiAgentTruncateChat { MessagesLengthBeforeTruncate = 2, MessagesLengthAfterTruncate = 1 },
                History = new AiAgentHistoryConfiguration()
            };

            // taking the first snapshot writes the document again to add HasRevisions, so the version
            // the turn reports is not the one its own put returned
            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent);

            Assert.Equal(GetChangeVector(store, "chats/1"), LastReportedChangeVector);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B19_ACopyUnderANewId_StillVersionsTheStateItWasGiven()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration
            {
                Collections = new Dictionary<string, RevisionsCollectionConfiguration>
                {
                    [Raven.Client.Constants.Documents.Collections.AiAgentConversationCollection] = new RevisionsCollectionConfiguration
                    {
                        MinimumRevisionsToKeep = 5
                    }
                }
            }));

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            // a rewind skips versioning its own write, because that could evict the revision its token
            // names - a copy names the source's revisions and has nothing to protect
            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "copy/1");

            using var session = store.OpenSession();
            Assert.NotEmpty(session.Advanced.Revisions.GetMetadataFor("copy/1", pageSize: 1024));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B13_ACopyKeepsThePointsOfTheConversationItCameFrom()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");

            var forked = (await GetDetailedMessagesAsync(store, "forked/1")).Messages;

            // its own turns give it its own
            await RunTurnAsync(database, "forked/1", "turn 4", snapshotEachTurn: true);
            Assert.StartsWith("forked/1.", PointsOf(store, "forked/1").Last());

            await store.AI.RewindConversationAsync("forked/1", await SeqOfTheQuestionAsync(store, "forked/1", "turn 2"),
                GetChangeVector(store, "forked/1"));

            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "forked/1"), 1, "the copy, back at the state turn 1 left");

            // and the conversation it was copied from is left alone
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 3, "the source is left alone");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B4_RewindInPlace_PreservesHistoryDocuments()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgentWithTruncation();

            // three turns overflow the agent's 5-message threshold, so truncation moves the earlier ones into history
            for (int i = 1; i <= 3; i++)
            {
                await RunTurnAsync(database, "chats/1", $"turn {i} " + new string((char)(96 + i), 900), snapshotEachTurn: true, agent: agent);
            }
            await RunTurnAsync(database, "chats/1", "turn 4", snapshotEachTurn: true, agent: agent);

            List<string> historyIds = GetLinkedConversations(store, "chats/1");
            Assert.NotEmpty(historyIds);

            var forkResult = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "chats/1", expectedChangeVector: GetChangeVector(store, "chats/1"));
            Assert.Equal("chats/1", forkResult.ConversationId);

            foreach (string historyId in historyIds)
            {
                Assert.True(DocumentExists(store, historyId));
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B5_RewindInPlace_WithSeveralSubConversations()
        {
            // Several shapes in one run: the fork reads the revisions before the cleanup deletes
            // documents, and whether the released memory has been taken over by then depends on
            // what else the transaction did.
            await RewindAndAssert(subsInSnapshot: 2, nested: false);
            await RewindAndAssert(subsInSnapshot: 5, nested: false);
            await RewindAndAssert(subsInSnapshot: 2, nested: true);
        }

        private async Task RewindAndAssert(int subsInSnapshot, bool nested)
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            for (var i = 1; i <= subsInSnapshot; i++)
                CreateSubConversationDoc(store, "chats/1", "chats/1/sub" + i);

            if (nested)
                CreateSubConversationDoc(store, "chats/1/sub1", "chats/1/sub1/nested");

            await AQuestionAskedWhereTheStateStandsAsync(store, database, "chats/1");

            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var forkResult = await store.AI.RewindConversationAsync("chats/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 2"), GetChangeVector(store, "chats/1"));
            Assert.Equal("chats/1", forkResult.ConversationId);

            for (var i = 1; i <= subsInSnapshot; i++)
                Assert.True(DocumentExists(store, "chats/1/sub" + i), "sub" + i + " should have been restored");

            Assert.False(DocumentExists(store, "chats/1/later"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B6_RewindInPlace_LeavesTheSameTreeAsForkingToANewId()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/Search/ab");
            CreateSubConversationDoc(store, "chats/1", "chats/1/Summarize/cd");

            // the question of turn 2 takes the point of the two that exist by then
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/Lookup/ef");

            var backTo = await SeqOfTheQuestionAsync(store, "chats/1", "turn 2");
            await store.AI.ForkConversationAsync("chats/1", backTo, "chats/copy");
            await store.AI.RewindConversationAsync("chats/1", backTo, GetChangeVector(store, "chats/1"));

            var rewound = DescribeTree(store, "chats/1");
            Assert.Equal(DescribeTree(store, "chats/copy"), rewound);

            // the descriptions agreeing is not enough: both would read "(missing)" if neither
            // tree had been restored
            foreach (var id in new[] { "chats/1/Search/ab", "chats/1/Summarize/cd", "chats/copy/Search/ab", "chats/copy/Summarize/cd" })
                Assert.True(DocumentExists(store, id), $"{id} was not restored");

            Assert.DoesNotContain("/Lookup/ef", rewound);
        }

        private string DescribeTree(IDocumentStore store, string conversationId)
        {
            var description = new StringBuilder();

            description.AppendLine("root:").AppendLine(Normalize(GetDocumentAsJObject(store, conversationId), conversationId));

            foreach (var subId in GetSubConversationIds(store, conversationId).OrderBy(x => x, StringComparer.Ordinal))
            {
                var sub = GetDocumentAsJObject(store, subId);
                description.AppendLine($"sub {subId.Substring(conversationId.Length)}:")
                    .AppendLine(sub == null ? "(missing)" : Normalize(sub, conversationId));
            }

            return description.ToString();
        }

        private static string Normalize(JObject document, string conversationId)
        {
            var copy = (JObject)document.DeepClone();

            // Stamped when written rather than copied, or shared instead of copied
            copy.Remove("@metadata");
            copy.Remove("Id");
            copy.Remove("CreatedAt");
            copy.Remove("LastMessageAt");
            copy.Remove("LinkedConversations");

            // a revision key names a revision of one document, so a copy's can never read as the
            // original's; that the copy records its own is K31's to say
            copy.Remove("SubConversationRevisions");
            if (copy["Messages"] is JArray messages)
            {
                foreach (var message in messages.OfType<JObject>())
                {
                    message.Remove("date");

                    // both trees carry the same token, and only the original's id is rewritten below
                    message.Remove("snapshotToken");
                }
            }

            // Forking rewrites ids, and rewritten properties are re-serialised at the end
            return SortKeys(copy).ToString(Newtonsoft.Json.Formatting.Indented).Replace(conversationId, "<conversation>");
        }

        private static JToken SortKeys(JToken token)
        {
            switch (token)
            {
                case JObject o:
                    var sorted = new JObject();
                    foreach (var property in o.Properties().OrderBy(p => p.Name, StringComparer.Ordinal))
                        sorted.Add(property.Name, SortKeys(property.Value));
                    return sorted;

                case JArray a:
                    var items = new JArray();
                    foreach (var item in a)
                        items.Add(SortKeys(item));
                    return items;

                default:
                    return token;
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B20_RewindingByAMessage_DropsThatMessageAndEverythingAfter()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var before = await GetDetailedMessagesAsync(store, "chats/1");
            var questionOfTurnThree = before.Messages[^2];
            Assert.Equal(AiMessageRole.User, questionOfTurnThree.Role);

            await store.AI.RewindConversationAsync("chats/1", questionOfTurnThree.Seq, GetChangeVector(store, "chats/1"));

            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 2, "the third turn is gone, the second is not");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B21_RewindingByTheFirstQuestion_LeavesTheSystemPromptAlone()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var before = await GetDetailedMessagesAsync(store, "chats/1");
            var firstQuestion = before.Messages[1];
            Assert.Equal(AiMessageRole.User, firstQuestion.Role);

            await store.AI.RewindConversationAsync("chats/1", firstQuestion.Seq, GetChangeVector(store, "chats/1"));

            var after = await GetDetailedMessagesAsync(store, "chats/1");
            AssertExactMessageCount(after, 0, "nothing is left but the system prompt");
            Assert.Equal(AiMessageRole.System, after.Messages[0].Role);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B22_ARewoundConversation_CarriesOnFromWhereItLanded()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var before = await GetDetailedMessagesAsync(store, "chats/1");
            await store.AI.RewindConversationAsync("chats/1", before.Messages[^2].Seq, GetChangeVector(store, "chats/1"));

            await RunTurnAsync(database, "chats/1", "turn 2 again", snapshotEachTurn: true);

            var after = await GetDetailedMessagesAsync(store, "chats/1");
            AssertExactMessageCount(after, 2, "the replacement turn took the place of the one dropped");
            Assert.Contains("turn 2 again", after.Messages[^2].Content);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B23_RewindingTwice_WalksBackOneTurnAtATime()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var before = await GetDetailedMessagesAsync(store, "chats/1");
            await store.AI.RewindConversationAsync("chats/1", before.Messages[^2].Seq, GetChangeVector(store, "chats/1"));

            var afterTheFirst = await GetDetailedMessagesAsync(store, "chats/1");
            AssertExactMessageCount(afterTheFirst, 2, "two turns left");

            await store.AI.RewindConversationAsync("chats/1", afterTheFirst.Messages[^2].Seq, GetChangeVector(store, "chats/1"));

            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 1, "one turn left");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B24_ATurnFinishedByAnActionResponse_AddsNoPointOfItsOwn()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            InjectOpenActionCall(store, "chats/1", "call_pending", "UserAction", "{\"query\":\"test\"}");
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var points = PointsOf(store, "chats/1");

            await RunActionResponseTurnAsync(database, "chats/1", "call_pending", "done", snapshotEachTurn: true);

            // the answer carries the turn further rather than starting one, and a point belongs to the
            // question that was asked - which already has its own
            Assert.Equal(points, PointsOf(store, "chats/1"));

            var copy = await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "copy/1");
            Assert.Equal("copy/1", copy.ConversationId);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B25_RewindingTheTurnAfterAnActionCall_LandsBetweenThem()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            InjectOpenActionCall(store, "chats/1", "call_pending", "UserAction", "{\"query\":\"test\"}");
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunActionResponseTurnAsync(database, "chats/1", "call_pending", "done", snapshotEachTurn: true);

            var afterTheSecondTurn = (await GetDetailedMessagesAsync(store, "chats/1")).Messages.Count;

            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var before = await GetDetailedMessagesAsync(store, "chats/1");
            var questionOfTurnThree = before.Messages[^2];
            Assert.Equal(AiMessageRole.User, questionOfTurnThree.Role);

            await store.AI.RewindConversationAsync("chats/1", questionOfTurnThree.Seq, GetChangeVector(store, "chats/1"));

            var after = await GetDetailedMessagesAsync(store, "chats/1");
            Assert.Equal(afterTheSecondTurn, after.Messages.Count);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B26_ARewindByAMessageWhosePointIsInHistory_FindsItThere()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Truncate = new AiAgentTruncateChat { MessagesLengthBeforeTruncate = 4, MessagesLengthAfterTruncate = 2 },
                History = new AiAgentHistoryConfiguration()
            };

            for (int i = 1; i <= 4; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i}", snapshotEachTurn: true, agent: agent);

            Assert.NotEmpty(GetLinkedConversations(store, "chats/1"));

            var before = await GetDetailedMessagesAsync(store, "chats/1");
            var questionOfTheLastTurn = before.Messages.Last(m => m.Role == AiMessageRole.User);

            await store.AI.RewindConversationAsync("chats/1", questionOfTheLastTurn.Seq, GetChangeVector(store, "chats/1"));

            // the point it landed on came from history, so the conversation keeps its earlier turns
            var after = await GetDetailedMessagesAsync(store, "chats/1");
            Assert.Contains(after.Messages, m => m.Content?.Contains("turn 3") == true);
            Assert.DoesNotContain(after.Messages, m => m.Content?.Contains("turn 4") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B27_ARewindToTheSystemPrompt_TakesTheSubConversationsAndAttachmentsWithIt()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");
            using (var session = store.OpenAsyncSession())
            {
                session.Advanced.Attachments.Store("chats/1", "notes.txt",
                    new MemoryStream(Encoding.UTF8.GetBytes("hello")), "text/plain");
                await session.SaveChangesAsync();
            }

            InjectOpenActionCall(store, "chats/1", "call_pending", "UserAction", "{}");

            var before = await GetDetailedMessagesAsync(store, "chats/1");
            var firstQuestion = before.Messages[1];
            Assert.Equal(AiMessageRole.User, firstQuestion.Role);

            await store.AI.RewindConversationAsync("chats/1", firstQuestion.Seq, GetChangeVector(store, "chats/1"));

            Assert.False(DocumentExists(store, "chats/1/sub1"), "the sub-conversation went with the turns");
            using (var session = store.OpenAsyncSession())
            {
                var entity = await session.LoadAsync<object>("chats/1");
                Assert.Empty(session.Advanced.Attachments.GetNames(entity));
                Assert.Null(await session.Advanced.Attachments.GetAsync("chats/1", "notes.txt"));
            }

            Assert.Empty(GetSubConversationIds(store, "chats/1"));

            Assert.False(HasOpenActionCalls(store, "chats/1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B28_ARewindToAMessageThatIsNotTheUsers_IsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var messages = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            var answer = messages[^1];
            Assert.Equal(AiMessageRole.Assistant, answer.Role);

            var ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.RewindConversationAsync("chats/1", answer.Seq, GetChangeVector(store, "chats/1")));

            Assert.Contains("not one of the user's", ex.Message);
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 2, "the refused rewind changed nothing");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B29_ARewindToAMessageThatIsNotThere_IsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            var ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.RewindConversationAsync("chats/1", 9999, GetChangeVector(store, "chats/1")));

            Assert.Contains("no message numbered", ex.Message);
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 1, "the refused rewind changed nothing");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B30_ARewindWithNoPointBeforeIt_IsRefusedRatherThanEmptyingTheConversation()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            // no snapshots at all, so no message carries a point
            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: false);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: false);

            var transcript = await GetDetailedMessagesAsync(store, "chats/1");
            var messages = transcript.Messages;

            Assert.DoesNotContain(transcript.Messages, m => m.HasPoint);

            var questionOfTurnTwo = messages[^2];
            Assert.Equal(AiMessageRole.User, questionOfTurnTwo.Role);

            var ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.RewindConversationAsync("chats/1", questionOfTurnTwo.Seq, GetChangeVector(store, "chats/1")));

            Assert.Contains("keeps no points", ex.Message);

            var firstQuestion = messages.First(m => m.Role == AiMessageRole.User);
            var refusedAtTheOpening = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.RewindConversationAsync("chats/1", firstQuestion.Seq, GetChangeVector(store, "chats/1")));
            Assert.Contains("keeps no points", refusedAtTheOpening.Message);

            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 2, "the conversation is untouched");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B31_ARewindToTheFirstQuestion_KeepsTheAgentsParameters()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.Parameters = [new AiAgentParameter("customerId") { Description = "the customer" }];

            var parameters = new Dictionary<string, object> { ["customerId"] = "42" };

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent, parameters: parameters);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, agent: agent, parameters: parameters);

            var before = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            var firstQuestion = before.First(m => m.Role == AiMessageRole.User && m.Content?.Contains("turn 1") == true);

            await store.AI.RewindConversationAsync("chats/1", firstQuestion.Seq, GetChangeVector(store, "chats/1"));

            var after = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            Assert.Contains(after, m => m.Content?.Contains("customerId = 42") == true);
            Assert.DoesNotContain(after, m => m.Content?.Contains("turn 1") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B34_AConversationWhoseParametersAreNotSentToTheModel_StillComesBackToItsOpening()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            // sendToModel: false, so no parameters block is written and the opening is the system prompt alone.
            var agent = CreateTestAgent();
            agent.Parameters = [new AiAgentParameter("customerId", "the customer", sendToModel: false)];
            var parameters = new Dictionary<string, object> { ["customerId"] = "42" };

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent, parameters: parameters);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, agent: agent, parameters: parameters);

            var messages = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            Assert.DoesNotContain(messages, m => m.Content?.Contains("customerId") == true);

            var firstQuestion = messages.Single(m => m.Role == AiMessageRole.User && m.Content?.Contains("turn 1") == true);
            await store.AI.RewindConversationAsync("chats/1", firstQuestion.Seq, GetChangeVector(store, "chats/1"));

            var after = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            Assert.Equal(AiMessageRole.System, Assert.Single(after).Role);

            // and the parameters are still the conversation's, they were only kept from the model
            Assert.Equal("42", (await GetDetailedMessagesAsync(store, "chats/1")).Parameters["customerId"]);
        }

        /// <summary>The conversation's parameters, kept as the user's because that is the role a provider takes.</summary>
        private static bool TheBlockOfParameters(AiConversationMessage message) =>
            message.Role == AiMessageRole.User && message.Content?.StartsWith("AI Agent Parameters:") == true;

        /// <summary>A question of the user's, which the block of parameters is not.</summary>
        private static bool AQuestionOfTheUsers(AiConversationMessage message) =>
            message.Role == AiMessageRole.User && TheBlockOfParameters(message) == false;

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B35_ARewindToAMessageTheConversationOpensWith_IsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.Parameters = [new AiAgentParameter("customerId") { Description = "the customer" }];
            var parameters = new Dictionary<string, object> { ["customerId"] = "42" };

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent, parameters: parameters);

            var messages = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            var parametersBlock = Assert.Single(messages, TheBlockOfParameters);
            Assert.Contains("customerId = 42", parametersBlock.Content);

            var ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.RewindConversationAsync("chats/1", parametersBlock.Seq, GetChangeVector(store, "chats/1")));

            Assert.Contains("is one the conversation opens with", ex.Message);
            Assert.Equal(messages.Count, (await GetDetailedMessagesAsync(store, "chats/1")).Messages.Count);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B37_ATurnTheModelEndsByCallingAUserActionTool_StillKeepsThePointItsQuestionWasAskedAt()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.Actions = [new AiAgentToolAction("UserAction", "something only the user can run") { ParametersSampleObject = "{}" }];

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent,
                answer: MockLlm.CreateToolCallResponse("UserAction"));

            Assert.True(HasOpenActionCalls(store, "chats/1"), "the model left a call for the user to answer");

            // the point is taken when the question arrives, before the model is asked, so parking keeps it;
            // nothing stood before the conversation, so it is the opening and there is no revision to show
            Assert.Equal(string.Empty, Assert.Single(PointsOf(store, "chats/1")));
            Assert.Equal(0, CountRevisions(store, "chats/1"));

        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B38_ARewindOfAConversationThatIsNotThere_SaysSo()
        {
            using var store = GetDocumentStore();

            var ex = await Assert.ThrowsAsync<DocumentDoesNotExistException>(() =>
                store.AI.RewindConversationAsync("chats/1", 1));

            Assert.Contains("chats/1", ex.Message);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B39_ARewindToAQuestionTakenBySummarization_StillFindsItsPoint()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Tokens = new AiAgentSummarizationByTokens { MaxTokensBeforeSummarization = 0 },
                History = new AiAgentHistoryConfiguration()
            };

            // every turn ends in a summary, which replaces the opening messages with fresh ones
            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, agent: agent);

            Assert.NotEmpty(GetLinkedConversations(store, "chats/1"));
            // the summary quotes the answers, so the question is pinned by its role, not by its text
            Assert.DoesNotContain(GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)],
                m => m["role"]?.ToString() == "user");

            var before = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            var questionOfTurnTwo = before.Single(m => m.Role == AiMessageRole.User && m.Content?.Contains("turn 2") == true);

            await store.AI.RewindConversationAsync("chats/1", questionOfTurnTwo.Seq, GetChangeVector(store, "chats/1"));

            var after = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            Assert.DoesNotContain(after, m => m.Content?.Contains("turn 2") == true);
            Assert.Contains(after, m => m.Content?.Contains("turn 1") == true);

            // the state the point named: the opening the summary wrote, and the summary itself
            var live = GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)];
            Assert.Equal(2, live.Count());
            Assert.DoesNotContain(live, m => m["role"]?.ToString() == "user");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B40_ARewindToTheFirstQuestion_KeepsTheInitialContextTheConversationOpensWith()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            using (var session = store.OpenAsyncSession())
            {
                await session.StoreAsync(new { Username = "jane", FirstName = "Jane" }, "users/1");
                await session.SaveChangesAsync();
            }

            var agent = CreateTestAgent();
            agent.Parameters = [new AiAgentParameter("username", "the current user")];
            agent.Queries =
            [
                new AiAgentToolQuery
                {
                    Name = "GetUserDetails",
                    Description = "Gets the current user's first name",
                    ParametersSampleObject = "{}",
                    Query = "from @all_docs where Username = $username select FirstName",
                    Options = new AiAgentToolQueryOptions { AddToInitialContext = true, AllowModelQueries = false }
                }
            ];

            var parameters = new Dictionary<string, object> { ["username"] = "jane" };

            // the query runs before the first question, so the opening is longer than a prompt
            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent, parameters: parameters);

            var messages = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            var firstQuestion = messages.Single(m => m.Role == AiMessageRole.User && m.Content?.Contains("turn 1") == true);

            await store.AI.RewindConversationAsync("chats/1", firstQuestion.Seq, GetChangeVector(store, "chats/1"));

            // the system prompt, the block of parameters, the query the agent ran and its result
            var after = GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)];
            Assert.Equal(4, after.Count());
            Assert.Contains(after, m => m["role"]?.ToString() == "tool");
            Assert.Contains("Jane", after.ToString());
            Assert.DoesNotContain("turn 1", after.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B41_ARewindToAFirstQuestionCarryingAnArtificialAction_KeepsTheActionItCameWith()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            // the caller hands the conversation a tool call and its answer along with the question,
            // so the first question is not the message right after the system prompt
            await RunTurnCarryingAnArtificialActionAsync(database, "chats/1", "turn 1", "weather", "sunny", snapshotEachTurn: true);

            var messages = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            var firstQuestion = messages.Single(m => m.Role == AiMessageRole.User && m.Content?.Contains("turn 1") == true);

            await store.AI.RewindConversationAsync("chats/1", firstQuestion.Seq, GetChangeVector(store, "chats/1"));

            var after = GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)];
            Assert.DoesNotContain("turn 1", after.ToString());
            Assert.Contains(after, m => m["role"]?.ToString() == "tool");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B42_AConversationTakenBackToItsOpening_CanBeTakenThereAgain()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            var firstQuestion = (await GetDetailedMessagesAsync(store, "chats/1")).Messages
                .Single(m => m.Role == AiMessageRole.User);
            await store.AI.RewindConversationAsync("chats/1", firstQuestion.Seq, GetChangeVector(store, "chats/1"));

            // the next question keeps the point it was asked at, and that is the opening again
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var questionOfTurnTwo = (await GetDetailedMessagesAsync(store, "chats/1")).Messages
                .Single(m => m.Role == AiMessageRole.User);
            Assert.True(questionOfTurnTwo.Seq > firstQuestion.Seq);

            await store.AI.RewindConversationAsync("chats/1", questionOfTurnTwo.Seq, GetChangeVector(store, "chats/1"));

            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 0, "back at the opening a second time");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B43_ASummaryKeepsTheOpeningTheConversationWasGiven()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.Parameters = [new AiAgentParameter("customerId") { Description = "the customer" }];
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Tokens = new AiAgentSummarizationByTokens { MaxTokensBeforeSummarization = 0 },
                History = new AiAgentHistoryConfiguration()
            };
            var parameters = new Dictionary<string, object> { ["customerId"] = "42" };

            // every turn ends in a summary, and a summary used to write the conversation an opening of
            // its own, numbered above the questions it replaced
            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent, parameters: parameters);

            var opening = (await GetDetailedMessagesAsync(store, "chats/1")).Messages
                .Single(TheBlockOfParameters);

            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, agent: agent, parameters: parameters);

            var blocks = (await GetDetailedMessagesAsync(store, "chats/1")).Messages
                .Where(TheBlockOfParameters).ToList();

            Assert.Equal(opening.Seq, Assert.Single(blocks).Seq);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B44_ARewindToAQuestionASummaryTookAway_TakesTheConversationBackToItsOpening()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Tokens = new AiAgentSummarizationByTokens { MaxTokensBeforeSummarization = 0 },
                History = new AiAgentHistoryConfiguration()
            };

            // the summary takes the question away and leaves the opening it was asked at, numbered as
            // it always was, which is what coming back to the first question needs
            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent);

            var question = (await GetDetailedMessagesAsync(store, "chats/1")).Messages.Single(m => m.Role == AiMessageRole.User);

            await store.AI.RewindConversationAsync("chats/1", question.Seq, GetChangeVector(store, "chats/1"));

            var messages = (JArray)GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)];
            Assert.Single(messages);
            Assert.Equal("system", messages[0]["role"]?.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B66_ARewindToTheFirstQuestion_KeepsTheInitialContextThroughTrimming()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            using (var session = store.OpenAsyncSession())
            {
                await session.StoreAsync(new { Username = "jane", FirstName = "Jane" }, "users/1");
                await session.SaveChangesAsync();
            }

            var agent = CreateTestAgent();
            agent.Parameters = [new AiAgentParameter("username", "the current user")];
            agent.Queries =
            [
                new AiAgentToolQuery
                {
                    Name = "GetUserDetails",
                    Description = "Gets the current user's first name",
                    ParametersSampleObject = "{}",
                    Query = "from @all_docs where Username = $username select FirstName",
                    Options = new AiAgentToolQueryOptions { AddToInitialContext = true, AllowModelQueries = false }
                }
            ];
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Truncate = new AiAgentTruncateChat { MessagesLengthBeforeTruncate = 4, MessagesLengthAfterTruncate = 2 },
                History = new AiAgentHistoryConfiguration()
            };

            var parameters = new Dictionary<string, object> { ["username"] = "jane" };

            for (int i = 1; i <= 3; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i}", snapshotEachTurn: true, agent: agent, parameters: parameters);

            // the agent runs its query before the first question, so that result is part of the state
            // the question was asked in - and an agent cannot run it again, it is done once at creation
            Assert.True(HistoryHoldsThePointOf(store, "chats/1", "turn 1"), "the trim left the first question in the live document");

            var firstQuestion = (await GetDetailedMessagesAsync(store, "chats/1")).Messages.First(AQuestionOfTheUsers);
            Assert.Contains("turn 1", firstQuestion.Content);

            await store.AI.RewindConversationAsync("chats/1", firstQuestion.Seq, GetChangeVector(store, "chats/1"));

            var after = GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)];
            Assert.Contains("Jane", after.ToString());

            // and the conversation really came back: what it was asked after that question is gone
            Assert.DoesNotContain("turn 2", after.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B69_ReadingATrimmedConversationAtItsOpening_ShowsTheOpeningAlone()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Truncate = new AiAgentTruncateChat { MessagesLengthBeforeTruncate = 4, MessagesLengthAfterTruncate = 2 },
                History = new AiAgentHistoryConfiguration()
            };

            for (int i = 1; i <= 3; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i}", snapshotEachTurn: true, agent: agent);

            Assert.True(HistoryHoldsThePointOf(store, "chats/1", "turn 1"), "the trim left the first question in the live document");

            // reading at the opening cuts the live document back the way the rewind does, and the
            // history it named belongs to what was cut
            var firstQuestion = (await GetDetailedMessagesAsync(store, "chats/1")).Messages.First(m => m.Role == AiMessageRole.User);

            var atTheOpening = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/1",
                Seq = firstQuestion.Seq,
                DetailLevel = AiConversationDetailLevel.Detailed,
                PageSize = 100
            });

            AssertExactMessageCount(atTheOpening, 0, "read at the opening");
            Assert.Empty(atTheOpening.Attachments);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B67_ATranscriptOfASummarisedConversation_ComesBackInOrder()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.Parameters = [new AiAgentParameter("customerId") { Description = "the customer" }];
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Tokens = new AiAgentSummarizationByTokens { MaxTokensBeforeSummarization = 0 },
                History = new AiAgentHistoryConfiguration()
            };
            var parameters = new Dictionary<string, object> { ["customerId"] = "42" };

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent, parameters: parameters);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, agent: agent, parameters: parameters);

            Assert.NotEmpty(GetLinkedConversations(store, "chats/1"));

            // the opening keeps the numbers it was given, and the history copy holds those messages too;
            // whichever copy the reader takes, the transcript it returns is oldest first
            var messages = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;

            Assert.Equal(messages.Select(m => m.Timestamp).OrderBy(timestamp => timestamp), messages.Select(m => m.Timestamp));
            Assert.Equal(messages.Select(m => m.Seq).OrderBy(seq => seq), messages.Select(m => m.Seq));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B71_ASummaryStopsSendingAParameterTheAgentStoppedSending()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.Parameters = [new AiAgentParameter("ssn") { Description = "the customer's social security number" }];
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Tokens = new AiAgentSummarizationByTokens { MaxTokensBeforeSummarization = 0 },
                History = new AiAgentHistoryConfiguration()
            };
            var parameters = new Dictionary<string, object> { ["ssn"] = "123-45-6789" };

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent, parameters: parameters);
            Assert.Contains("123-45-6789", GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)].ToString());

            // the value is hidden from the model from now on, and a conversation already under way
            // has to stop sending it - the block carries the value, the prompt only describes it
            agent.Parameters[0].SendToModel = false;
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, agent: agent, parameters: parameters);

            var messages = (JArray)GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)];
            Assert.DoesNotContain("123-45-6789", messages.ToString());
            Assert.DoesNotContain("social security", messages.ToString());

            // and the conversation keeps the value it was given: it is only the model that stops seeing it
            Assert.Equal("123-45-6789", (await GetDetailedMessagesAsync(store, "chats/1")).Parameters["ssn"]);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B68_ASummaryBringsTheAgentsPromptUpToDate_WithoutRenumberingTheOpening()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = new AiAgentConfiguration("test-agent", "fake-connection", "the prompt it was created with")
            {
                SampleObject = "{\"Answer\":\"response\"}",
                Parameters = [new AiAgentParameter("customerId") { Description = "the customer being served" }],
                ChatTrimming = new AiAgentChatTrimmingConfiguration
                {
                    Tokens = new AiAgentSummarizationByTokens { MaxTokensBeforeSummarization = 0 },
                    History = new AiAgentHistoryConfiguration()
                }
            };
            var parameters = new Dictionary<string, object> { ["customerId"] = "42" };

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent, parameters: parameters);

            // the opening is kept through a summary rather than written again, and writing it again is
            // what used to carry an edited prompt into a conversation already under way
            agent.SystemPrompt = "the prompt as it reads now";
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, agent: agent, parameters: parameters);

            var messages = (JArray)GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)];
            Assert.Contains("the prompt as it reads now", messages[0]["content"]?.ToString());
            Assert.Equal(1, messages[0][ConversationDocument.SeqProperty]?.Value<long>());

            // the prompt is rewritten whole, so what it says about the parameters is rewritten with it
            Assert.Contains("the customer being served", messages[0]["content"]?.ToString());
        }

        // two message counts, because the trim takes a different route to each: with two it clears
        // everything after the opening in one go, with three it walks the messages one at a time
        [RavenTheory(RavenTestCategory.Ai)]
        [InlineData(2)]
        [InlineData(3)]
        public async Task B65_TruncationKeepsTheOpening_ParametersIncluded(int messagesLengthAfterTruncate)
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.Parameters = [new AiAgentParameter("customerId") { Description = "the customer" }];
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Truncate = new AiAgentTruncateChat
                {
                    MessagesLengthBeforeTruncate = 4,
                    MessagesLengthAfterTruncate = messagesLengthAfterTruncate
                }
            };
            var parameters = new Dictionary<string, object> { ["customerId"] = "42" };

            for (int i = 1; i <= 3; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i}", snapshotEachTurn: true, agent: agent, parameters: parameters);

            // truncation cuts from the front, where the opening stands: the system prompt was always
            // spared, the block of parameters next to it was not
            var messages = (JArray)GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)];
            var theParameters = Assert.Single(messages.Children<JObject>(), m => m["opening"]?.Value<bool>() == true);

            Assert.Equal(2, theParameters[ConversationDocument.SeqProperty]?.Value<long>());
            Assert.DoesNotContain(messages.Children<JObject>(), m => m["content"]?.ToString().Contains("turn 1") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B45_ARewindInAConversationTrimmedWithNoHistory_FindsThePointThatSurvivedTheTrim()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Truncate = new AiAgentTruncateChat { MessagesLengthBeforeTruncate = 4, MessagesLengthAfterTruncate = 2 }
            };

            for (int i = 1; i <= 3; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i}", snapshotEachTurn: true, agent: agent);

            Assert.Empty(GetLinkedConversations(store, "chats/1"));

            var before = await GetDetailedMessagesAsync(store, "chats/1");
            Assert.DoesNotContain(before.Messages, m => m.Content?.Contains("turn 1") == true);

            var earliestQuestion = before.Messages.First(m => m.Role == AiMessageRole.User);

            // truncation without history drops the earlier messages for good, but the point of the
            // turn before still sits on a message that survived the trim
            await store.AI.RewindConversationAsync("chats/1", earliestQuestion.Seq, GetChangeVector(store, "chats/1"));

            var after = await GetDetailedMessagesAsync(store, "chats/1");
            Assert.DoesNotContain(after.Messages, m => m.Content?.Contains("turn 3") == true);
            Assert.Contains(after.Messages, m => m.Content?.Contains("turn 2") == true);

            // and what truncation took is not brought back by coming here
            Assert.DoesNotContain(after.Messages, m => m.Content?.Contains("turn 1") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B46_ARewindToAQuestionAskedAfterASummary_TakesTheConversationBackToIt()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Tokens = new AiAgentSummarizationByTokens { MaxTokensBeforeSummarization = 0 },
                History = new AiAgentHistoryConfiguration()
            };

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent);

            // the turn ends in a summary, and its point lands on that summary - which the live
            // document keeps, so the question that follows has a point before it
            var live = GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)];
            Assert.Equal(2, live.Count());

            // the next turn runs without trimming, so its question stays in the live document
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, agent: CreateTestAgent());

            var questionOfTurnTwo = (await GetDetailedMessagesAsync(store, "chats/1")).Messages
                .Single(m => m.Role == AiMessageRole.User && m.Content?.Contains("turn 2") == true);

            await store.AI.RewindConversationAsync("chats/1", questionOfTurnTwo.Seq, GetChangeVector(store, "chats/1"));

            // back to exactly what the summary left, not merely to as many messages
            var after = GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)];
            Assert.DoesNotContain("turn 2", after.ToString());
            Assert.Equal(live.ToString(), after.ToString());
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B47_ARewindOfAHistoryDocument_IsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgentWithTruncation();
            for (int i = 1; i <= 4; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i}", snapshotEachTurn: false, agent: agent);

            // a history document is an ordinary document and parses as a conversation, but rewinding one would
            // take the live conversation's sub-conversations with it
            var historyId = GetLinkedConversations(store, "chats/1").First();
            var history = (await GetDetailedMessagesAsync(store, historyId)).Messages;

            var ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.RewindConversationAsync(historyId, history.First(m => m.Role == AiMessageRole.User).Seq));

            Assert.Contains("is not a conversation", ex.Message);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B48_ARewindToTheFirstQuestion_SurvivesTheTrimmingThatTookItAway()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Truncate = new AiAgentTruncateChat { MessagesLengthBeforeTruncate = 4, MessagesLengthAfterTruncate = 2 },
                History = new AiAgentHistoryConfiguration()
            };

            for (int i = 1; i <= 3; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i}", snapshotEachTurn: true, agent: agent);

            // the question itself is in a history document by now; what it was asked at - the opening -
            // is still in the live one, because trimming is not allowed to take that
            Assert.True(HistoryHoldsThePointOf(store, "chats/1", "turn 1"), "the trim left the first question in the live document");

            var firstQuestion = (await GetDetailedMessagesAsync(store, "chats/1")).Messages.First(m => m.Role == AiMessageRole.User);
            Assert.Contains("turn 1", firstQuestion.Content);

            await store.AI.RewindConversationAsync("chats/1", firstQuestion.Seq, GetChangeVector(store, "chats/1"));

            var messages = (JArray)GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)];
            Assert.Single(messages);
            Assert.Equal("system", messages[0]["role"]?.ToString());

            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 0, "back at the opening");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B49_AConversationWrittenBeforeMessagesCarriedANumber_IsStillReadWhole()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: false);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: false);

            var before = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;

            // what an older build left behind: the messages are there, the numbers are not
            using (var session = store.OpenSession())
            {
                var conversation = session.Load<JObject>("chats/1");
                foreach (var message in conversation[nameof(ConversationDocument.Messages)])
                    ((JObject)message).Remove(ConversationDocument.SeqProperty);

                session.SaveChanges();
            }

            var after = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            Assert.Equal(before.Count, after.Count);
            Assert.Contains(after, m => m.Content?.Contains("turn 1") == true);
            Assert.Contains(after, m => m.Content?.Contains("turn 2") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B50_ARewindToAMessageNothingComesBefore_IsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            // a conversation document can be written by hand, and then its first message is whatever
            // was put there - cutting at it would leave nothing at all
            using (var session = store.OpenSession())
            {
                var conversation = session.Load<JObject>("chats/1");
                ((JArray)conversation[nameof(ConversationDocument.Messages)]).RemoveAt(0);
                session.SaveChanges();
            }

            var question = (await GetDetailedMessagesAsync(store, "chats/1")).Messages.Single(m => m.Role == AiMessageRole.User);

            var ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.RewindConversationAsync("chats/1", question.Seq, GetChangeVector(store, "chats/1")));

            Assert.Contains("is the first conversation", ex.Message);
            Assert.NotEmpty(GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)]);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B70_ReadingAtAnOpeningTheConversationNoLongerHolds_IsRefusedToo()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            using (var session = store.OpenSession())
            {
                var conversation = session.Load<JObject>("chats/1");
                ((JArray)conversation[nameof(ConversationDocument.Messages)]).RemoveAt(0);
                session.SaveChanges();
            }

            var question = (await GetDetailedMessagesAsync(store, "chats/1")).Messages.Single(m => m.Role == AiMessageRole.User);

            // the opening is cut out of the live document on the way out as well as on the way back,
            // so a read at that point meets the same refusal the rewind does
            var ex = await Assert.ThrowsAnyAsync<Exception>(() => store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/1",
                Seq = question.Seq,
                DetailLevel = AiConversationDetailLevel.Detailed,
                PageSize = 100
            }));

            Assert.Contains("is the first conversation", ex.Message);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B53_ARewindUnderSummarization_FindsThePointOfTheTurnBefore()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Tokens = new AiAgentSummarizationByTokens { MaxTokensBeforeSummarization = 0 },
                History = new AiAgentHistoryConfiguration()
            };

            for (int i = 1; i <= 3; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i}", snapshotEachTurn: true, agent: agent);

            Assert.NotEmpty(GetLinkedConversations(store, "chats/1"));

            // every question is in history: the summary leaves the live document without one
            Assert.DoesNotContain(GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)],
                m => m["role"]?.ToString() == "user");

            var before = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            var questionOfTurnThree = before.Single(m => m.Role == AiMessageRole.User && m.Content?.Contains("turn 3") == true);

            await store.AI.RewindConversationAsync("chats/1", questionOfTurnThree.Seq, GetChangeVector(store, "chats/1"));

            var after = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            Assert.DoesNotContain(after, m => m.Content?.Contains("turn 3") == true);
            Assert.Contains(after, m => m.Content?.Contains("turn 2") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B54_ARewind_LeavesADocumentOutsideTheConversationAlone()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            using (var session = store.OpenSession())
            {
                session.Store(new Raven.Tests.Core.Utils.Entities.Company { Name = "HR" }, "companies/1");
                session.SaveChanges();
            }

            // SubConversationIds is an ordinary field, so anyone with write access can name
            // a document the conversation does not own
            using (var session = store.OpenSession())
            {
                var root = session.Load<JObject>("chats/1");
                ((JArray)root["SubConversationIds"]).Add("companies/1");
                session.SaveChanges();
            }

            var changeVector = GetChangeVector(store, "companies/1");

            await store.AI.RewindConversationAsync("chats/1", await SeqOfTheQuestionAsync(store, "chats/1", "turn 2"), GetChangeVector(store, "chats/1"));

            Assert.True(DocumentExists(store, "companies/1"));
            Assert.Equal(changeVector, GetChangeVector(store, "companies/1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B55_AForkToThePointBeforeTheFirstQuestion_CopiesTheSourcesOpening()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var fork = await store.AI.ForkConversationAsync("chats/1",
                await SeqOfTheQuestionAsync(store, "chats/1", "turn 1"), "copy/1");

            Assert.Equal("copy/1", fork.ConversationId);
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "copy/1"), 0, "the copy holds the opening and nothing else");
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 2, "the source is left alone");

            // this path writes the source's live document rather than a revision, and the setting
            // that decides whether the copy can ever be rewound has to come with it
            await RunTurnAsync(database, "copy/1", "a turn of its own", snapshotEachTurn: false);
            Assert.NotEmpty(PointsOf(store, "copy/1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B56_AForkToThePointBeforeTheFirstQuestion_OverwritesTheTargetRatherThanCuttingIt()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true,
                parameters: new Dictionary<string, object> { ["company"] = "companies/1" });

            // a conversation the caller names only as the target
            await RunTurnAsync(database, "chats/other", "other turn 1", snapshotEachTurn: true,
                parameters: new Dictionary<string, object> { ["company"] = "companies/2" });

            await store.AI.ForkConversationAsync("chats/1",
                await SeqOfTheQuestionAsync(store, "chats/1", "turn 1"), "chats/other");

            // the target carries the source's opening, not its own cut at a number that means nothing to it
            var target = await GetDetailedMessagesAsync(store, "chats/other");
            Assert.Equal("companies/1", target.Parameters["company"]);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B57_ATranscriptOffersAPointThatLandedOnAMessageItDoesNotShow()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Tokens = new AiAgentSummarizationByTokens { MaxTokensBeforeSummarization = 0 },
                History = new AiAgentHistoryConfiguration()
            };

            // the turn ends in a summary, so the point lands on a message no detail level below Full shows
            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent);

            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, agent: agent);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true, agent: agent);

            var questionOfTurnThree = (await GetDetailedMessagesAsync(store, "chats/1")).Messages
                .Single(m => m.Role == AiMessageRole.User && m.Content?.Contains("turn 3") == true);

            // the point landed on it although no detail level below Full shows the message after it
            await store.AI.RewindConversationAsync("chats/1", questionOfTurnThree.Seq, GetChangeVector(store, "chats/1"));
            Assert.DoesNotContain((await GetDetailedMessagesAsync(store, "chats/1")).Messages,
                m => m.Content?.Contains("turn 3") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B58_ACopyRestoresAPreForkPointUnderItsOwnIds()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            // the question of turn 2 takes the point of the state the sub-conversation was added to
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.True(DocumentExists(store, "forked/1/sub1"));

            await store.AI.RewindConversationAsync("forked/1", await SeqOfTheQuestionAsync(store, "forked/1", "turn 2"),
                GetChangeVector(store, "forked/1"));

            // the point names chats/1 and chats/1/sub1; both come back under the copy's own ids
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "forked/1"), 1, "the copy, back at the state turn 1 left");
            Assert.Contains("forked/1/sub1", GetSubConversationIds(store, "forked/1"));
            Assert.DoesNotContain("chats/1/sub1", GetSubConversationIds(store, "forked/1"));
            Assert.True(DocumentExists(store, "forked/1/sub1"));

            Assert.True(DocumentExists(store, "chats/1/sub1"));
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 3, "the source is left alone");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B59_ACopyStandsAtThePointItWasMadeFrom()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");
            await RunTurnAsync(database, "forked/1", "turn 3", snapshotEachTurn: true);

            await store.AI.RewindConversationAsync("forked/1", await SeqOfTheQuestionAsync(store, "forked/1", "turn 3"),
                GetChangeVector(store, "forked/1"));

            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "forked/1"), 1, "the copy, back at the point it was made from");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B63_AForkOrARewindThatNamesNoQuestion_IsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            // messages are numbered from 1, so a zero is a caller that sent no number at all
            var refusedCopy = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.ForkConversationAsync("chats/1", seq: 0, "copy/1"));
            Assert.Contains("numbered from 1", refusedCopy.Message);
            Assert.False(DocumentExists(store, "copy/1"));

            var refusedRewind = await Assert.ThrowsAnyAsync<Exception>(() =>
                store.AI.RewindConversationAsync("chats/1", seq: 0, GetChangeVector(store, "chats/1")));
            Assert.Contains("numbered from 1", refusedRewind.Message);
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 2, "the conversation is left alone");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B64_AQuestionThatCancelsAnOpenCall_KeepsAPointOfItsOwn()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            InjectOpenActionCall(store, "chats/1", "call_pending", "UserAction", "{\"query\":\"test\"}");

            // the caller gives up on the open call and asks something else: a question of its own,
            // not an answer carrying the parked turn further
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, cancelPendingActionTools: true);

            var questionOfTurnTwo = await SeqOfTheQuestionAsync(store, "chats/1", "turn 2");
            await store.AI.RewindConversationAsync("chats/1", questionOfTurnTwo, GetChangeVector(store, "chats/1"));

            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 1, "back to the state turn 2 was asked in");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B60_AForkOfAConversationThatIsNotThere_SaysSo()
        {
            using var store = GetDocumentStore();

            var ex = await Assert.ThrowsAsync<DocumentDoesNotExistException>(() =>
                store.AI.ForkConversationAsync("chats/1", seq: 2, "copy/1"));

            Assert.Contains("chats/1", ex.Message);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B62_AForkOverADocumentOfAnotherCollection_IsRefusedAndLeavesItWhole()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            PutRogueDocument(store, "orders/5");

            using (var session = store.OpenSession())
            {
                session.Advanced.Attachments.Store("orders/5", "invoice.pdf", new MemoryStream(Encoding.UTF8.GetBytes("invoice")));
                session.SaveChanges();
            }

            var lastQuestion = await TheLastQuestionAsync(store, "chats/1");
            var ex = await Assert.ThrowsAsync<DocumentCollectionMismatchException>(() =>
                store.AI.ForkConversationAsync("chats/1", lastQuestion, "orders/5"));
            Assert.Contains("orders/5", ex.Message);

            // the fork strips the target's attachments before it writes, and the whole command is one
            // transaction, so a target it turns out not to be allowed to write keeps them
            Assert.True(GetDocumentAsJObject(store, "orders/5")["Rogue"]?.Value<bool>());

            using (var session = store.OpenSession())
            {
                var names = session.Advanced.Attachments.GetNames(session.Load<JObject>("orders/5"));
                Assert.Equal("invoice.pdf", Assert.Single(names).Name);
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B61_AForkIntoASubConversationOfTheConversationThePointCameFrom_IsRefused()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/Search/abc");

            // the question of turn 2 takes the point of the state the sub-conversation was added to
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", await TheLastQuestionAsync(store, "chats/1"), "forked/1");

            var questionOfTurnTwo = await SeqOfTheQuestionAsync(store, "forked/1", "turn 2");

            // the copy's point was taken from chats/1, so chats/1's subtree is what the target must avoid
            var ex = await Assert.ThrowsAsync<BadRequestException>(() =>
                store.AI.ForkConversationAsync("forked/1", questionOfTurnTwo, "chats/1/Search/abc"));
            Assert.Contains("sub-conversations", ex.Message);

            Assert.Equal("sub-agent", GetDocumentAsJObject(store, "chats/1/Search/abc")["Agent"]?.ToString());
            Assert.False(DocumentExists(store, "chats/1/Search/abc/Search/abc"));
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 3, "the original is left alone");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B72_ASummaryOfAConversationThatOpenedWithoutParameters_LeavesItWithout()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.Parameters = [new AiAgentParameter("customerId") { Description = "the customer", SendToModel = false }];
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Tokens = new AiAgentSummarizationByTokens { MaxTokensBeforeSummarization = 0 },
                History = new AiAgentHistoryConfiguration()
            };
            var parameters = new Dictionary<string, object> { ["customerId"] = "42" };

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent, parameters: parameters);

            // the model is told about the parameter only now, so the conversation under way opened
            // without a block: the numbers and the dates of its opening are spent, and a block written
            // now would carry the moment it was written rather than the moment the conversation opened
            agent.Parameters[0].SendToModel = true;
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, agent: agent, parameters: parameters);

            var messages = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;

            Assert.DoesNotContain(messages, TheBlockOfParameters);
            Assert.Equal(messages.Select(m => m.Timestamp).OrderBy(timestamp => timestamp), messages.Select(m => m.Timestamp));
            Assert.Equal(messages.Select(m => m.Seq).OrderBy(seq => seq), messages.Select(m => m.Seq));

            // the prompt still says what the agent now describes, which is the half a summary can refresh
            Assert.Contains("the customer", messages[0].Content);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B73_ReadingAtTheOpening_ReportsWhatItCostAndWhenItEnded()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var live = await GetDetailedMessagesAsync(store, "chats/1");
            Assert.True(live.TotalUsage.TotalTokens > 0, "the turns cost something to run");

            var atTheOpening = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/1",
                Seq = await SeqOfTheQuestionAsync(store, "chats/1", "turn 1"),
                DetailLevel = AiConversationDetailLevel.Detailed,
                PageSize = 100
            });

            // nothing was asked of a model to arrive at the opening, and the conversation stood at the
            // moment the last of its opening messages was written
            Assert.Equal(0, atTheOpening.TotalUsage.TotalTokens);
            Assert.Equal(atTheOpening.Messages[^1].Timestamp, atTheOpening.LastMessageAt);
            Assert.True(atTheOpening.LastMessageAt < live.LastMessageAt);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B74_ReadingAtAPointWhoseRevisionIsGone_SaysSoRatherThanThatThereIsNoConversation()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var questionOfTurnThree = await SeqOfTheQuestionAsync(store, "chats/1", "turn 3");

            // what a retention policy does to a revision the point names, done at once
            await store.Maintenance.SendAsync(new DeleteRevisionsOperation(["chats/1"], removeForceCreatedRevisions: true));

            var ex = await Assert.ThrowsAsync<BadRequestException>(() =>
                store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
                {
                    ConversationId = "chats/1",
                    Seq = questionOfTurnThree,
                    DetailLevel = AiConversationDetailLevel.Detailed,
                    PageSize = 100
                }));

            Assert.Contains("no longer exists", ex.Message);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task B75_TwoCopiesMadeAtTheSameQuestion_GoTheirOwnWays()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var questionOfTurnTwo = await SeqOfTheQuestionAsync(store, "chats/1", "turn 2");

            // a fork leaves the conversation it was made from alone, so one question can be carried on
            // from as many times as the caller likes
            await store.AI.ForkConversationAsync("chats/1", questionOfTurnTwo, "copy/a");
            await store.AI.ForkConversationAsync("chats/1", questionOfTurnTwo, "copy/b");

            await RunTurnAsync(database, "copy/a", "the way a");
            await RunTurnAsync(database, "copy/b", "the way b");

            var a = await GetDetailedMessagesAsync(store, "copy/a");
            var b = await GetDetailedMessagesAsync(store, "copy/b");

            Assert.Contains(a.Messages, m => m.Content?.Contains("the way a") == true);
            Assert.DoesNotContain(a.Messages, m => m.Content?.Contains("the way b") == true);
            Assert.Contains(b.Messages, m => m.Content?.Contains("the way b") == true);
            Assert.DoesNotContain(b.Messages, m => m.Content?.Contains("the way a") == true);

            // both stand where the question was asked: it and the turn after it are not theirs
            foreach (var copy in new[] { a, b })
            {
                Assert.DoesNotContain(copy.Messages, m => m.Content?.Contains("turn 2") == true);
                Assert.DoesNotContain(copy.Messages, m => m.Content?.Contains("turn 3") == true);
                AssertExactMessageCount(copy, 2, "the copy holds the turn before the question and its own");
            }

            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 3, "the source is left alone");
        }

    }
}
