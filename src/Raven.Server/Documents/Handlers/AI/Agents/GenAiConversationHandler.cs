using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations.AI;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;

namespace Raven.Server.Documents.Handlers.AI.Agents;

internal class GenAiConversationHandler(ServerStore server, DocumentDatabase database, GenAiConfiguration configuration) : ConversationHandler(server, database)
{
    private readonly DocumentDatabase _database = database;

    public async Task<GenAiHandlerResult> HandleRequestAsync(TimeSpan cancelAfter, CancellationToken shutdown)
    {
        using var token = new OperationCancelToken(cancelAfter, shutdown);
        using var _ = _database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context);

        // the parameters is a BlittableJsonReaderObject which use a shared underlying context that is not thread safe, so we need to clone it for concurrent read
        _request.Parameters = _request.Parameters?.CloneForConcurrentRead(context);

        var response = await HandleRequestAsync(context, token.Token);
        var result = new GenAiHandlerResult
        {
            Response = response.Response.ToString(), 
            Usage = _document.TotalUsage,
        };

        if (configuration.TestMode)
            result.ConversationDocument = _document.ToBlittable(context).ToString();
                
        return result;
    }

    // Without tools a GenAI task makes one call per document, so no later call reuses the prompt.
    protected internal override bool MayRepeatPrompt(List<BlittableJsonReaderObject> tools) => tools is { Count: > 0 };

    protected override Task<string> TryPersistAsync(JsonOperationContext context, List<BlittableJsonReaderObject> historyDocs, bool withSnapshot = false)
    {
        if (configuration.EnableTracing == false || configuration.TestMode)
            return Task.FromResult(_document.Id);

        return base.TryPersistAsync(context, null);
    }
}

public class GenAiHandlerResult
{
    public string Response;

    public AiUsage Usage;

    public string ConversationDocument;
}
