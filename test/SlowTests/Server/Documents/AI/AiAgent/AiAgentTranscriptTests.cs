using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Newtonsoft.Json.Linq;
using Raven.Client.Documents;
using Raven.Client.Documents.AI;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Server.Documents.Handlers.AI.Agents;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent;

public class AiAgentTranscriptTests(ITestOutputHelper output) : RavenTestBase(output)
{
    private const string Prompt = "You are a test AI agent.";

    [RavenTheory(RavenTestCategory.Ai)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheSystemPromptIsShownOnce_AfterSeveralSummaries(bool forward)
    {
        using var store = GetDocumentStore();
        await RunAsync(store, Summarizing(), turns: 3);

        var detailed = await ReadAsync(store, AiConversationDetailLevel.Detailed, forward);
        Assert.Single(detailed.Messages, m => m.Role == AiMessageRole.System);
        Assert.Equal(["turn 1", "turn 2", "turn 3"], Questions(detailed));

        // three history documents and the live one
        var full = await ReadAsync(store, AiConversationDetailLevel.Full, forward);
        Assert.Equal(4, full.Messages.Count(m => m.Role == AiMessageRole.System));
    }

    [RavenFact(RavenTestCategory.Ai)]
    public async Task TheSystemPromptIsShownOnce_AcrossPages()
    {
        using var store = GetDocumentStore();
        await RunAsync(store, Summarizing(), turns: 3);

        var messages = new List<AiConversationMessage>();
        DateTime? before = null;
        while (true)
        {
            var page = await store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
            {
                ConversationId = "chats/1", DetailLevel = AiConversationDetailLevel.Detailed, PageSize = 2, Before = before
            });
            messages.InsertRange(0, page.Messages);
            if (page.HasMoreMessages == false)
                break;
            before = page.Messages[0].Timestamp;
        }

        Assert.Equal(7, messages.Count);
        Assert.Single(messages, m => m.Role == AiMessageRole.System);
    }

    [RavenTheory(RavenTestCategory.Ai)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheSystemPromptIsShownOnce_AfterATruncation(bool forward)
    {
        using var store = GetDocumentStore();
        await RunAsync(store, new AiAgentChatTrimmingConfiguration
        {
            Truncate = new AiAgentTruncateChat { MessagesLengthBeforeTruncate = 4, MessagesLengthAfterTruncate = 2 },
            History = new AiAgentHistoryConfiguration()
        }, turns: 4);

        var detailed = await ReadAsync(store, AiConversationDetailLevel.Detailed, forward);
        Assert.Single(detailed.Messages, m => m.Role == AiMessageRole.System);
        Assert.Equal(["turn 1", "turn 2", "turn 3", "turn 4"], Questions(detailed));
    }

    [RavenTheory(RavenTestCategory.Ai)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheParametersAreShownOnlyAtTheFullLevel(bool summarize)
    {
        using var store = GetDocumentStore();
        await RunAsync(store, summarize ? Summarizing() : null, turns: 2);

        foreach (var level in new[] { AiConversationDetailLevel.Simple, AiConversationDetailLevel.Detailed })
        {
            var result = await ReadAsync(store, level);
            Assert.DoesNotContain(result.Messages, m => m.Content?.Contains("customerId") == true && m.Role != AiMessageRole.System);
            Assert.Equal(["turn 1", "turn 2"], Questions(result));
            Assert.Equal("42", result.Parameters["customerId"]);
        }

        var full = await ReadAsync(store, AiConversationDetailLevel.Full);
        Assert.All(full.Messages.Where(m => m.Content?.Contains("customerId = 42") == true), m => Assert.Equal(AiMessageRole.Internal, m.Role));
        Assert.Contains(full.Messages, m => m.Content?.Contains("customerId = 42") == true);
    }

    [RavenFact(RavenTestCategory.Ai)]
    public async Task TheSummaryMarkIsNotSentToTheModel()
    {
        using var store = GetDocumentStore();
        var requests = new List<JObject>();
        await RunAsync(store, Summarizing(), turns: 2, requests.Add);

        var messages = requests.SelectMany(r => r["messages"].Children<JObject>()).ToList();
        Assert.Contains(messages, m => m["role"]?.ToString() == "assistant");
        Assert.All(messages, m => Assert.False(m.ContainsKey(ConversationDocument.SummaryProperty)));
    }

    private static AiAgentChatTrimmingConfiguration Summarizing() => new()
    {
        Tokens = new AiAgentSummarizationByTokens { MaxTokensBeforeSummarization = 0 },
        History = new AiAgentHistoryConfiguration()
    };

    private static IEnumerable<string> Questions(AiConversationMessagesResult result) =>
        result.Messages.Where(m => m.Role == AiMessageRole.User).Select(m => m.Content);

    private static Task<AiConversationMessagesResult> ReadAsync(IDocumentStore store, AiConversationDetailLevel level, bool forward = false) =>
        store.AI.GetConversationMessagesAsync(new GetConversationMessagesOptions
        {
            ConversationId = "chats/1", DetailLevel = level, PageSize = 100, After = forward ? new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc) : null
        });

    private async Task RunAsync(IDocumentStore store, AiAgentChatTrimmingConfiguration trimming, int turns, Action<JObject> onRequest = null)
    {
        var database = await Databases.GetDocumentDatabaseInstanceFor(store);
        var agent = new AiAgentConfiguration("test-agent", "fake-connection", Prompt)
        {
            Identifier = "test-agent",
            SampleObject = "{\"Answer\":\"response\"}",
            Parameters = [new AiAgentParameter("customerId", "the customer")],
            ChatTrimming = trimming
        };

        for (var i = 1; i <= turns; i++)
        {
            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            {
                var options = new AiConversationCreationOptions().AddParameter("customerId", "42");
                context.ReadObject(options.ToJson(), "options").TryGet(nameof(AiConversationCreationOptions.Parameters), out BlittableJsonReaderObject parameters);

                var handler = new MockLlmConversationHandler(Server.ServerStore, database, onRequest: payload =>
                {
                    onRequest?.Invoke(payload);
                    return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(MockLlm.CreateAnswerResponse("\"an answer\"")) };
                })
                {
                    Authentication = null
                };

                handler.Initialize(agent, "chats/1", new RequestBody { Parameters = parameters, CreationOptions = options, UserPrompt = $"turn {i}" }, changeVector: null);
                await handler.HandleRequestAsync(context, CancellationToken.None);
            }
        }
    }
}
