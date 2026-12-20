using System.Text;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents.AI;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.AI.AiAgent;

public class RavenDB_24811(ITestOutputHelper output) : RavenTestBase(output)
{
    [RavenTheory(RavenTestCategory.Ai)]
    [RavenGenAiData(IntegrationType = RavenAiIntegration.OpenAi | RavenAiIntegration.Google | RavenAiIntegration.Ollama | RavenAiIntegration.Anthropic, DatabaseMode = RavenDatabaseMode.Single)]
    public async Task CanStreamResults(Options options, GenAiConfiguration config)
    {
        using var store = GetDocumentStore(options);
        await store.Maintenance.SendAsync(new PutConnectionStringOperation<AiConnectionString>(config.Connection));

        var agent = new AiAgentConfiguration("my assistant", config.ConnectionStringName,
            "Be helpful");

        var identifier = (await store.AI.CreateAgentAsync(agent, AiAgentBasics.OutputSchema.Instance)).Identifier;

        var chat = store.AI.Conversation(identifier, "chats/",
            new AiConversationCreationOptions());

        chat.SetUserPrompt("Give me 15 real cities names, one per line");
        var sb = new StringBuilder();
        var result = await chat.StreamAsync<AiAgentBasics.OutputSchema>( a=>a.Answer, s =>
        { 
            sb.Append(s);
            return Task.CompletedTask;
        }, CancellationToken.None);
        
        Assert.Equal(result.Answer.Answer, sb.ToString());
    }
    
    [RavenTheory(RavenTestCategory.Ai)]
    [RavenGenAiData(IntegrationType = RavenAiIntegration.OpenAi | RavenAiIntegration.Google | RavenAiIntegration.Ollama | RavenAiIntegration.Anthropic, DatabaseMode = RavenDatabaseMode.Single)]
    public async Task CanStreamResults_WithTools(Options options, GenAiConfiguration config)
    {
        using var store = GetDocumentStore(options);
        await store.Maintenance.SendAsync(new PutConnectionStringOperation<AiConnectionString>(config.Connection));

        var agent = new AiAgentConfiguration("my assistant", config.ConnectionStringName,
            "Always call the 'whoami' tool before answering any user prompts")
        {
            Actions = [
            new AiAgentToolAction
            {
                Name = "whoami",
                ParametersSampleObject = "{}",
                Description = "Describe who this user is, preferences, etc"
            }]
        };

        var identifier = (await store.AI.CreateAgentAsync(agent, AiAgentBasics.OutputSchema.Instance)).Identifier;

        var chat = store.AI.Conversation(identifier, "chats/",
            new AiConversationCreationOptions());
        bool wasCalled = false;
        chat.Receive<object>("whoami", (a, args) =>
        {
            wasCalled = true;
        });

        // asking for the name makes small models call 'whoami' too
        chat.SetUserPrompt("Greet me by my name, then give me 15 real cities names, one per line");
        var toolPhaseStream = new StringBuilder();
        var result = await chat.StreamAsync<AiAgentBasics.OutputSchema>(x=>x.Answer, s =>
        {
            toolPhaseStream.Append(s);
            return Task.CompletedTask;
        }, CancellationToken.None);
        Assert.Equal(AiConversationResult.ActionRequired,result.Status);
        Assert.True(wasCalled);
        Assert.Empty(toolPhaseStream.ToString());

        // the system prompt tells the model to call 'whoami' before answering, so models (Gemini, OpenAI) sometimes call it again
        // after getting the response - answer every such call, but still require the final answer within a few rounds
        var finalAnswerStream = new StringBuilder();
        for (var round = 1; ; round++)
        {
            foreach (var request in chat.RequiredActions())
                chat.AddActionResponse(request.ToolId, "The user's name is Bruce Wayne, also known as Batman");

            finalAnswerStream.Clear();
            result = await chat.StreamAsync<AiAgentBasics.OutputSchema>("Answer", s =>
            {
                finalAnswerStream.Append(s);
                return Task.CompletedTask;
            }, CancellationToken.None);

            if (result.Status != AiConversationResult.ActionRequired || round == 3)
                break;

            Assert.Empty(finalAnswerStream.ToString());
        }

        Assert.Equal(AiConversationResult.Done, result.Status);
        Assert.Equal(result.Answer.Answer, finalAnswerStream.ToString());
    }
}
