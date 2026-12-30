using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Newtonsoft.Json.Linq;
using Raven.Client.Documents;
using Raven.Client.Documents.Conventions;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Documents.Operations.Revisions;
using Raven.Client.Documents.Smuggler;
using Raven.Client.Exceptions;
using Raven.Client.Exceptions.Documents;
using Raven.Server;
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
        public async Task ARewindDuringATurn_IsNotUndoneByIt()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");
            Assert.Contains("chats/1/sub1", GetSubConversationIds(store, "chats/1"));

            var lastQuestion = await TokenOfTheLastQuestionAsync(store, "chats/1");
            await Assert.ThrowsAsync<ConcurrencyException>(() => RunTurnAsync(database, "chats/1", "turn 3",
                duringTheCall: () => store.AI.ForkConversationAsync("chats/1", lastQuestion, "chats/1", expectedChangeVector: GetChangeVector(store, "chats/1")).GetAwaiter().GetResult()));

            Assert.False(DocumentExists(store, "chats/1/sub1"));
            Assert.DoesNotContain("chats/1/sub1", GetSubConversationIds(store, "chats/1"));

            var messages = await GetDetailedMessagesAsync(store, "chats/1");
            Assert.DoesNotContain(messages.Messages, m => m.Content?.Contains("turn 3") == true);
        }

        [RavenFact(RavenTestCategory.Ai | RavenTestCategory.Cluster)]
        public async Task Rewind_RemovesAttachmentsAddedLater_OnTheOtherNodeToo()
        {
            var (nodes, leader) = await CreateRaftCluster(2);
            using var clusterStore = GetDocumentStore(new Options { Server = leader, ReplicationFactor = 2 });
            using var store = StoreOf(leader, clusterStore.Database);
            using var otherStore = StoreOf(nodes.Single(n => n != leader), clusterStore.Database);
            var database = await Databases.GetDocumentDatabaseInstanceFor(leader, store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, attachment: "upload");
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            using (var session = store.OpenAsyncSession())
            {
                session.Advanced.Attachments.Store("chats/1", "file.txt",
                    new MemoryStream(Encoding.UTF8.GetBytes("content")), "text/plain");
                await session.SaveChangesAsync();
            }
            Assert.True(await WaitForValueAsync(() => AttachmentExistsAsync(otherStore, "file.txt"), true, 30_000));

            await store.AI.RewindConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 2"));

            Assert.False(await WaitForValueAsync(() => AttachmentExistsAsync(otherStore, "file.txt"), false, 30_000));
            Assert.True(await WaitForValueAsync(() => AttachmentExistsAsync(otherStore, "notes.txt"), true, 30_000));
        }

        private static IDocumentStore StoreOf(RavenServer node, string database) => new DocumentStore
        {
            Urls = [node.WebUrl],
            Database = database,
            Conventions = new DocumentConventions { DisableTopologyUpdates = true }
        }.Initialize();

        private static async Task<bool> AttachmentExistsAsync(IDocumentStore store, string name)
        {
            using var session = store.OpenAsyncSession();
            return await session.Advanced.Attachments.ExistsAsync("chats/1", name);
        }

        [RavenTheory(RavenTestCategory.Ai)]
        [InlineData(2, false)]
        [InlineData(5, false)]
        [InlineData(2, true)]
        public Task Rewind_WithSeveralSubConversations(int subsInSnapshot, bool nested) => RewindAndAssert(subsInSnapshot, nested);

        private async Task RewindAndAssert(int subsInSnapshot, bool nested)
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            var subs = new List<string>();
            for (var i = 1; i <= subsInSnapshot; i++)
            {
                subs.Add("chats/1/sub" + i);
                CreateSubConversationDoc(store, "chats/1", "chats/1/sub" + i);
            }

            if (nested)
            {
                subs.Add("chats/1/sub1/nested");
                CreateSubConversationDoc(store, "chats/1/sub1", "chats/1/sub1/nested");
            }

            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            using (var session = store.OpenSession())
            {
                foreach (var id in subs)
                    session.Load<JObject>(id)["Agent"] = "changed later";
                session.SaveChanges();
            }
            CreateSubConversationDoc(store, "chats/1", "chats/1/later");

            var forkResult = await store.AI.RewindConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 2"), GetChangeVector(store, "chats/1"));
            Assert.Equal("chats/1", forkResult.ConversationId);

            foreach (var id in subs)
                Assert.Equal("sub-agent", GetDocumentAsJObject(store, id)?["Agent"]?.ToString());

            Assert.False(DocumentExists(store, "chats/1/later"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task OnlyAQuestion_HasAToken_WhenATurnLeavesAnOpenCall()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.Actions = [new AiAgentToolAction("UserAction", "something only the user can run") { ParametersSampleObject = "{}" }];
            var callTheUser = MockLlm.CreateToolCallResponse("UserAction");

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent, answer: callTheUser);
            Assert.True(HasOpenActionCalls(store, "chats/1"), "the model left a call for the user to answer");
            Assert.Equal(string.Empty, Assert.Single(TokensOf(store, "chats/1")));

            await RunActionResponseTurnAsync(database, "chats/1", "call_mock", "done", snapshotEachTurn: true);
            Assert.False(HasOpenActionCalls(store, "chats/1"));
            Assert.Equal(string.Empty, Assert.Single(TokensOf(store, "chats/1")));

            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true, agent: agent, answer: callTheUser);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true, agent: agent, cancelPendingActionTools: true);
            Assert.False(HasOpenActionCalls(store, "chats/1"));

            await store.AI.RewindConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 3"));
            Assert.True(HasOpenActionCalls(store, "chats/1"), "turn 3 canceled the call, so before it the call is open");
            Assert.DoesNotContain((await GetDetailedMessagesAsync(store, "chats/1")).Messages, m => m.Content == "turn 3");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task RewindToTheStart_StartsTheConversationOver()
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

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, agent: agent, attachment: "upload",
                parameters: new Dictionary<string, object> { ["username"] = "jane" });
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");
            InjectOpenActionCall(store, "chats/1", "call_pending", "UserAction", "{}");

            for (var i = 1; i <= 2; i++)
            {
                var question = (await GetDetailedMessagesAsync(store, "chats/1")).Messages.Single(m => m.SnapshotToken != null);
                Assert.Equal(string.Empty, question.SnapshotToken);
                await store.AI.RewindConversationAsync("chats/1", question.SnapshotToken);

                var start = await GetDetailedMessagesAsync(store, "chats/1");
                Assert.Empty(start.Messages);
                Assert.Empty(start.SubConversationIds);
                Assert.Empty(start.Attachments);
                Assert.False(HasOpenActionCalls(store, "chats/1"));
                Assert.False(DocumentExists(store, "chats/1/sub1"));

                // no parameters are given again: the conversation still has them, and runs the initial query with them
                await RunTurnAsync(database, "chats/1", $"asked again {i}", snapshotEachTurn: true, agent: agent, attachment: "upload");
                CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");
                InjectOpenActionCall(store, "chats/1", "call_pending", "UserAction", "{}");

                var after = GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)];
                Assert.Contains(after, m => m["role"]?.ToString() == "tool" && m["content"].ToString().Contains("Jane"));
                Assert.Contains("username = jane", after.ToString());
                Assert.DoesNotContain("turn 1", after.ToString());
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task ARewindThatLeavesASubConversationUnchanged_StillAllowsTheNextToken()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1", withMessages: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            // the first rewind gives the hand-made sub-conversation the fields the server writes, so
            // the second one writes it again with exactly the content it already has
            await store.AI.RewindConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 2"));
            await RunTurnAsync(database, "chats/1", "turn 2 again", snapshotEachTurn: true);
            await store.AI.RewindConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 2 again"));

            await RunTurnAsync(database, "chats/1", "asked again", snapshotEachTurn: true);
            Assert.NotNull(await TokenOfTheQuestionAsync(store, "chats/1", "asked again"));
        }

        [RavenTheory(RavenTestCategory.Ai)]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Rewind_RestoresSubConversationsWithTheirAttachments(bool purgeOnDelete)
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

            await AddQuestionWithTokenAsync(store, database, "chats/1");

            using (var session = store.OpenSession())
            {
                session.Load<JObject>("chats/1/sub1")["Agent"] = "changed after the snapshot";
                session.SaveChanges();
            }

            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "chats/1", expectedChangeVector: GetChangeVector(store, "chats/1"));

            using (var session = store.OpenSession())
            {
                Assert.Equal("sub-agent", session.Load<JObject>("chats/1/sub1")["Agent"]?.ToString());

                using var attachment = session.Advanced.Attachments.Get("chats/1/sub1", "result.json");
                Assert.NotNull(attachment);
                Assert.Equal("{\"answer\":42}", new StreamReader(attachment.Stream).ReadToEnd());
            }

            var restored = await AddQuestionWithTokenAsync(store, database, "chats/1");
            var fork = await store.AI.ForkConversationAsync("chats/1", restored, "forked/1");
            Assert.Equal("forked/1", fork.ConversationId);
            Assert.True(DocumentExists(store, "forked/1/sub1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task AForkRewoundPastWhereItWasMade_RestoresUnderItsOwnIds()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/sub1");

            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "forked/1");
            Assert.True(DocumentExists(store, "forked/1/sub1"));

            await store.AI.RewindConversationAsync("forked/1", await TokenOfTheQuestionAsync(store, "forked/1", "turn 2"),
                GetChangeVector(store, "forked/1"));

            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "forked/1"), 1, "the fork, back before turn 2");
            Assert.Contains("forked/1/sub1", GetSubConversationIds(store, "forked/1"));
            Assert.DoesNotContain("chats/1/sub1", GetSubConversationIds(store, "forked/1"));
            Assert.True(DocumentExists(store, "forked/1/sub1"));

            Assert.True(DocumentExists(store, "chats/1/sub1"));
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 3, "the source is left alone");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task RewindingTwice_WalksBackOneTurnAtATime()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var before = await GetDetailedMessagesAsync(store, "chats/1");
            await store.AI.RewindConversationAsync("chats/1", before.Messages[^2].SnapshotToken, GetChangeVector(store, "chats/1"));

            var afterTheFirst = await GetDetailedMessagesAsync(store, "chats/1");
            AssertExactMessageCount(afterTheFirst, 2, "two turns left");

            await store.AI.RewindConversationAsync("chats/1", afterTheFirst.Messages[^2].SnapshotToken, GetChangeVector(store, "chats/1"));

            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 1, "one turn left");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task TwoForksOfTheSameQuestion_AreIndependent()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var questionOfTurnTwo = await TokenOfTheQuestionAsync(store, "chats/1", "turn 2");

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

            foreach (var fork in new[] { a, b })
            {
                Assert.DoesNotContain(fork.Messages, m => m.Content?.Contains("turn 2") == true);
                Assert.DoesNotContain(fork.Messages, m => m.Content?.Contains("turn 3") == true);
                AssertExactMessageCount(fork, 2, "it holds the turn before the question and its own");
            }

            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 3, "the source is left alone");
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task Rewind_RemovesAttachmentsAddedLater()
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

            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheLastQuestionAsync(store, "chats/1"), "chats/1", expectedChangeVector: GetChangeVector(store, "chats/1"));

            using (var session = store.OpenAsyncSession())
            {
                var entity = await session.LoadAsync<object>("chats/1");
                Assert.Empty(session.Advanced.Attachments.GetNames(entity));
                Assert.Null(await session.Advanced.Attachments.GetAsync("chats/1", "file.txt"));
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task ATurnOfAttachmentsAlone_HasAToken()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            // nothing was typed: the list of attachments is what the user said this turn
            await RunTurnAsync(database, "chats/1", prompt: null, snapshotEachTurn: true, attachment: "upload");

            var carrying = (await GetDetailedMessagesAsync(store, "chats/1")).Messages.Where(m => m.SnapshotToken != null).ToList();
            Assert.Equal(2, carrying.Count);
            Assert.StartsWith("v1.chats/1.", carrying[1].SnapshotToken);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task RewindAndFork_RefuseWhatTheyCannotRestore()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "mine 1", snapshotEachTurn: true, agent: CreateSummarizingAgent());
            await RunTurnAsync(database, "chats/1", "mine 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/2", "theirs 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/2", "theirs 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/3", "no snapshots");
            Assert.All((await GetDetailedMessagesAsync(store, "chats/3")).Messages, m => Assert.Null(m.SnapshotToken));

            var mine = await TokenOfTheQuestionAsync(store, "chats/1", "mine 2");
            var theirs = await TokenOfTheQuestionAsync(store, "chats/2", "theirs 2");
            var history = GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.LinkedConversations)].Single().ToString();
            var before = GetChangeVector(store, "chats/1");

            await AssertRefusedAsync<DocumentDoesNotExistException>("chats/4", "", "chats/4");
            await AssertRefusedAsync<BadRequestException>(history, "", "is not a conversation");
            await AssertRefusedAsync<BadRequestException>("chats/3", "", "takes no snapshots");
            await AssertRefusedAsync<BadRequestException>("chats/1", null, "No snapshot token");
            await AssertRefusedAsync<BadRequestException>("chats/1", "not a token", "not issued in a format this server reads");
            await AssertRefusedAsync<BadRequestException>("chats/1", "v1.chats/1.", "Invalid snapshot token format");
            await AssertRefusedAsync<BadRequestException>("chats/1", theirs, "is not of conversation 'chats/1'");
            await AssertRefusedAsync<BadRequestException>("chats/1", mine + theirs["v1.chats/2.".Length..], "is not part of the conversation 'chats/1'");

            Assert.Equal(before, GetChangeVector(store, "chats/1"));
            Assert.False(DocumentExists(store, "copy/1"));

            async Task AssertRefusedAsync<TException>(string id, string token, string message) where TException : Exception
            {
                var rewind = await Assert.ThrowsAsync<TException>(() => store.AI.RewindConversationAsync(id, token));
                Assert.Contains(message, rewind.Message);
                var fork = await Assert.ThrowsAsync<TException>(() => store.AI.ForkConversationAsync(id, token, "copy/1"));
                Assert.Contains(message, fork.Message);
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task DocumentsOutsideTheConversation_AreLeftAlone()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            // SubConversationIds is an ordinary field and can name a document the conversation does not own
            using (var session = store.OpenSession())
            {
                session.Store(new Raven.Tests.Core.Utils.Entities.Company { Name = "HR" }, "companies/1");
                ((JArray)session.Load<JObject>("chats/1")["SubConversationIds"]).Add("companies/1");
                session.SaveChanges();
            }

            var changeVector = GetChangeVector(store, "companies/1");
            PutRogueDocument(store, "chats/1/Rogue/xyz");

            await SaveRevisionsAsync(store, "chats/1");
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            var token = await TokenOfTheQuestionAsync(store, "chats/1", "turn 2");

            await store.AI.ForkConversationAsync("chats/1", token, "forked/1");
            await store.AI.RewindConversationAsync("chats/1", token);

            Assert.Equal(changeVector, GetChangeVector(store, "companies/1"));
            Assert.True(DocumentExists(store, "chats/1/Rogue/xyz"));
        }

        [RavenTheory(RavenTestCategory.Ai)]
        [InlineData(true)]
        [InlineData(false)]
        public async Task OnlyTheFirstMessageOfATurn_HasAToken(bool upload)
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            using (var session = store.OpenSession())
            {
                session.Store(new { Name = "notes" }, "docs/1");
                session.Advanced.Attachments.Store("docs/1", "notes.txt", new System.IO.MemoryStream("notes"u8.ToArray()), "text/plain");
                session.SaveChanges();
            }

            // the prompt is followed by a second user message that lists the attachments
            var changeVector = await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true, attachment: upload ? "upload" : "docs/1");
            Assert.Equal(GetChangeVector(store, "chats/1"), changeVector);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var messages = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            Assert.Equal(3, messages.Count(m => m.Role == AiMessageRole.User));

            var carrying = messages.Where(m => m.SnapshotToken != null).ToList();
            Assert.Equal(2, carrying.Count);
            Assert.Contains("turn 1", carrying[0].Content);
            Assert.Equal(string.Empty, carrying[0].SnapshotToken);
            Assert.Contains("turn 2", carrying[1].Content);
            Assert.StartsWith("v1.chats/1.", carrying[1].SnapshotToken);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task Rewind_KeepsCountersAndTimeSeries()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            using (var session = store.OpenSession())
            {
                session.CountersFor("chats/1").Increment("likes", 3);
                session.TimeSeriesFor("chats/1", "heartrate").Append(DateTime.UtcNow, 70);
                session.SaveChanges();
            }

            await SaveRevisionsAsync(store, "chats/1");
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await store.AI.RewindConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 2"));

            using (var session = store.OpenSession())
            {
                var conversation = session.Load<JObject>("chats/1");
                Assert.Equal("likes", Assert.Single(session.Advanced.GetCountersFor(conversation)));
                Assert.Equal("heartrate", Assert.Single(session.Advanced.GetTimeSeriesFor(conversation)));
                Assert.Equal(3, session.CountersFor("chats/1").Get("likes"));
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task RewindAsync_CanBeRetriedAfterAConflict()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            var chat = store.AI.Conversation("test-agent", "chats/1", null, GetChangeVector(store, "chats/1"));

            // someone else asks a question
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var token = await TokenOfTheQuestionAsync(store, "chats/1", "turn 2");
            await Assert.ThrowsAsync<ConcurrencyException>(() => chat.RewindAsync(token));
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 3, "the refused rewind changes nothing");

            await chat.RewindAsync(token);
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 1, "the retry goes through");

            await chat.RewindAsync(token); // it knows the version the last one left
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task RewindAsync_ClearsPendingToolCalls()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);

            var chat = store.AI.Conversation("test-agent", "chats/1", null);

            // what a run that ended with ActionRequired leaves on the instance
            var requests = PrivateField("_actionRequests");
            requests.SetValue(chat, new List<AiAgentActionRequest> { new() { Name = "SendEmail", ToolId = "call-1" } });
            chat.AddActionResponse("call-1", "sent");

            await chat.RewindAsync(await TokenOfTheQuestionAsync(store, "chats/1", "turn 2"));

            Assert.Throws<InvalidOperationException>(() => chat.RequiredActions());
            Assert.Empty((System.Collections.IDictionary)PrivateField("_actionResponses").GetValue(chat));

            System.Reflection.FieldInfo PrivateField(string name) =>
                chat.GetType().GetField(name, System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task ATokenCanBeUsedAgain_AndALaterOneGoesForward()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            for (var i = 1; i <= 3; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i}", snapshotEachTurn: true);

            var second = await TokenOfTheQuestionAsync(store, "chats/1", "turn 2");
            var third = await TokenOfTheQuestionAsync(store, "chats/1", "turn 3");

            await store.AI.RewindConversationAsync("chats/1", second);
            await store.AI.RewindConversationAsync("chats/1", second);
            AssertExactMessageCount(await GetDetailedMessagesAsync(store, "chats/1"), 1, "the same rewind twice");

            await RunTurnAsync(database, "chats/1", "asked again", snapshotEachTurn: true);
            Assert.NotNull(await TokenOfTheQuestionAsync(store, "chats/1", "asked again"));

            await store.AI.RewindConversationAsync("chats/1", third);
            var messages = (await GetDetailedMessagesAsync(store, "chats/1")).Messages;
            Assert.Contains(messages, x => x.Content?.Contains("turn 2") == true);
            Assert.DoesNotContain(messages, x => x.Content?.Contains("asked again") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task AFork_HasTokensOfItsOwn_AlsoForTheHistoryItShares()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateSummarizingAgent();

            for (var i = 1; i <= 3; i++)
                await RunTurnAsync(database, "chats/1", $"turn {i}", snapshotEachTurn: true, agent: agent);

            await store.AI.ForkConversationAsync("chats/1", await TokenOfTheQuestionAsync(store, "chats/1", "turn 3"), "copy/1");

            // the question is only in the history document the two conversations share
            Assert.DoesNotContain("turn 2", GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)].ToString());
            Assert.True(HistoryHoldsAMessageContaining(store, "chats/1", "turn 2"));

            var original = await TokenOfTheQuestionAsync(store, "chats/1", "turn 2");
            var copied = await TokenOfTheQuestionAsync(store, "copy/1", "turn 2");
            Assert.StartsWith("v1.chats/1.", original);
            Assert.Equal(original.Replace("chats/1.", "copy/1."), copied);

            var refused = await Assert.ThrowsAsync<BadRequestException>(() => store.AI.RewindConversationAsync("copy/1", original));
            Assert.Contains("is not of conversation 'copy/1'", refused.Message);
            await store.AI.RewindConversationAsync("copy/1", copied);

            Assert.DoesNotContain((await GetDetailedMessagesAsync(store, "copy/1")).Messages, x => x.Content?.Contains("turn 2") == true);
            Assert.Contains((await GetDetailedMessagesAsync(store, "chats/1")).Messages, x => x.Content?.Contains("turn 3") == true);
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task Fork_OverADocumentOfAnotherCollection_IsRefused()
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

            var lastQuestion = await TokenOfTheLastQuestionAsync(store, "chats/1");
            var ex = await Assert.ThrowsAsync<DocumentCollectionMismatchException>(() =>
                store.AI.ForkConversationAsync("chats/1", lastQuestion, "orders/5"));
            Assert.Contains("orders/5", ex.Message);

            // the fork removes the target's attachments before it finds out it cannot write there,
            // and the whole command is one transaction, so they are back
            Assert.True(GetDocumentAsJObject(store, "orders/5")["Rogue"]?.Value<bool>());

            using (var session = store.OpenSession())
            {
                var names = session.Advanced.Attachments.GetNames(session.Load<JObject>("orders/5"));
                Assert.Equal("invoice.pdf", Assert.Single(names).Name);
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task WhenTheRevisionIsGone_SaysSo()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(database, "chats/1", "turn 3", snapshotEachTurn: true);

            var questionOfTurnThree = await TokenOfTheQuestionAsync(store, "chats/1", "turn 3");

            await store.Maintenance.SendAsync(new DeleteRevisionsOperation(["chats/1"], removeForceCreatedRevisions: true));

            var ex = await Assert.ThrowsAsync<BadRequestException>(() =>
                store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
                {
                    ConversationId = "chats/1",
                    SnapshotToken = questionOfTurnThree,
                    DetailLevel = AiConversationDetailLevel.Detailed,
                    PageSize = 100
                }));

            Assert.Contains("no longer exists", ex.Message);

            var before = GetChangeVector(store, "chats/1");
            var onTheWayBack = await Assert.ThrowsAsync<BadRequestException>(() => store.AI.RewindConversationAsync("chats/1", questionOfTurnThree));
            Assert.Contains("no longer exists", onTheWayBack.Message);
            Assert.Equal(before, GetChangeVector(store, "chats/1"));
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task AnImportedConversation_HasATokenForEveryQuestion()
        {
            using var source = GetDocumentStore();
            using var target = GetDocumentStore();
            var sourceDatabase = await Databases.GetDocumentDatabaseInstanceFor(source);
            var targetDatabase = await Databases.GetDocumentDatabaseInstanceFor(target);

            await RunTurnAsync(sourceDatabase, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(source, "chats/1", "chats/1/sub1", withMessages: true);

            var export = await source.Smuggler.ExportAsync(new DatabaseSmugglerExportOptions(), target.Smuggler);
            await export.WaitForCompletionAsync(TimeSpan.FromMinutes(1));

            // the import gives the documents new change vectors, and the sub-conversation has no turn of its own here
            await RunTurnAsync(targetDatabase, "chats/1", "turn 2", snapshotEachTurn: true);
            await RunTurnAsync(targetDatabase, "chats/1", "turn 3", snapshotEachTurn: true);
            Assert.NotNull(await TokenOfTheQuestionAsync(target, "chats/1", "turn 3"));

            DeleteDocument(target, "chats/1/sub1");
            await target.AI.RewindConversationAsync("chats/1", await TokenOfTheQuestionAsync(target, "chats/1", "turn 2"));

            AssertExactMessageCount(await GetDetailedMessagesAsync(target, "chats/1"), 1, "back before turn 2");
            Assert.Contains((await GetDetailedMessagesAsync(target, "chats/1/sub1")).Messages, m => m.Content == "what the parent asked");
        }
    }
}
