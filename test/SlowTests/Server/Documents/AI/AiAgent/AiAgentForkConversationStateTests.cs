using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Newtonsoft.Json.Linq;
using Raven.Client;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Server.Documents.Handlers.AI.Agents;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent
{
    public class AiAgentForkConversationStateTests : AiAgentForkConversationTestBase
    {
        public AiAgentForkConversationStateTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenTheory(RavenTestCategory.Ai)]
        [InlineData("forked/1")]
        [InlineData("chats/1")]
        public async Task AFork_KeepsEverythingButTheIdsOfItsSubConversations(string target)
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);
            CreateSubConversationDoc(store, "chats/1", "chats/1/Search/abc", withMessages: true);
            InjectOpenActionCall(store, "chats/1", "call-1", "Search", "{\"q\":\"x\"}", "chats/1/Search/abc");

            using (var session = store.OpenSession())
            {
                session.Advanced.Attachments.Store("chats/1", "notes.txt", new MemoryStream(Encoding.UTF8.GetBytes("notes")), "text/plain");
                session.Advanced.Attachments.Store("chats/1/Search/abc", "sub.txt", new MemoryStream(Encoding.UTF8.GetBytes("sub")), "text/plain");
                session.SaveChanges();
            }

            var before = GetDocumentAsJObject(store, "chats/1");
            var subBefore = GetDocumentAsJObject(store, "chats/1/Search/abc");
            var token = await AddQuestionWithTokenAsync(store, database, "chats/1");

            await store.AI.ForkConversationAsync("chats/1", token, target);

            AssertSame(before, GetDocumentAsJObject(store, target));
            AssertSame(subBefore, GetDocumentAsJObject(store, target + "/Search/abc"));

            using (var session = store.OpenSession())
            {
                using var notes = session.Advanced.Attachments.Get(target, "notes.txt");
                using var sub = session.Advanced.Attachments.Get(target + "/Search/abc", "sub.txt");
                Assert.Equal("notes", new StreamReader(notes.Stream).ReadToEnd());
                Assert.Equal("sub", new StreamReader(sub.Stream).ReadToEnd());
                Assert.Equal("notes.txt", Assert.Single(session.Advanced.Attachments.GetNames(session.Load<JObject>(target))).Name);
            }

            void AssertSame(JObject expected, JObject actual)
            {
                foreach (var document in new[] { expected, actual })
                {
                    document.Remove(Constants.Documents.Metadata.Key);
                    document.Remove("Id"); // added by the session

                    // the hand-made call has no type, the server always writes it
                    foreach (var call in document["OpenActionCalls"].Values<JProperty>())
                        ((JObject)call.Value).Remove("Type");
                }

                var moved = JObject.Parse(expected.ToString().Replace("chats/1/Search/abc", target + "/Search/abc"));
                actual = JObject.Parse(actual.ToString()); // so that dates are read the same way on both sides

                // a field the document never had is written with its default
                foreach (var property in actual.Properties().Where(p => moved.ContainsKey(p.Name) == false).ToList())
                    property.Remove();

                Assert.True(JToken.DeepEquals(moved, actual), $"expected:\n{moved}\nactual:\n{actual}");
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task AFork_GetsAFreshExpiration()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: true);

            using (var session = store.OpenSession())
            {
                session.Load<JObject>("chats/1")["Expires"] = "01:00:00";
                session.SaveChanges();
            }

            await SaveRevisionsAsync(store, "chats/1");
            await RunTurnAsync(database, "chats/1", "turn 2", snapshotEachTurn: true);
            var token = await TokenOfTheQuestionAsync(store, "chats/1", "turn 2");

            var before = DateTime.UtcNow;
            await store.AI.ForkConversationAsync("chats/1", token, "forked/1");

            using (var session = store.OpenSession())
            {
                var fork = session.Load<JObject>("forked/1");
                Assert.Equal(TimeSpan.FromHours(1), TimeSpan.Parse(fork[nameof(ConversationDocument.Expires)].ToString()));

                var expires = DateTime.Parse(session.Advanced.GetMetadataFor(fork)[Constants.Documents.Metadata.Expires].ToString(), null, System.Globalization.DateTimeStyles.RoundtripKind);
                Assert.InRange(expires, before.AddHours(1), DateTime.UtcNow.AddHours(1));
            }
        }

        [RavenFact(RavenTestCategory.Ai)]
        public async Task ASummary_KeepsTheParameterValues()
        {
            using var store = GetDocumentStore();
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            var agent = CreateTestAgent();
            agent.Parameters = [new AiAgentParameter("customerId") { Description = "the customer" }];
            agent.ChatTrimming = new AiAgentChatTrimmingConfiguration
            {
                Tokens = new AiAgentSummarizationByTokens { MaxTokensBeforeSummarization = 0 }
            };

            await RunTurnAsync(database, "chats/1", "turn 1", snapshotEachTurn: false, agent: agent,
                parameters: new Dictionary<string, object> { ["customerId"] = "customers/42-A" });

            var messages = (JArray)GetDocumentAsJObject(store, "chats/1")[nameof(ConversationDocument.Messages)];
            Assert.Contains(messages, m => m[ConversationDocument.SummaryProperty]?.Value<bool>() == true);
            Assert.Contains(messages, m => m["content"]?.ToString().Contains("customerId = customers/42-A") == true);
        }
    }
}
