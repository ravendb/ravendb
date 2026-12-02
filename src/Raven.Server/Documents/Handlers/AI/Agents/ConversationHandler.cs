using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features.Authentication;
using Newtonsoft.Json;
using Raven.Client.Documents.AI;
using Raven.Client.Documents.Commands.Batches;
using Raven.Client.Documents.Commands.MultiGet;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Documents.Queries;
using Raven.Client.Exceptions;
using Raven.Client.Extensions;
using Raven.Client.Json.Serialization;
using Raven.Server.Documents.AI;
using Raven.Server.Documents.Queries;
using Raven.Server.Documents.Queries.AST;
using Raven.Server.Documents.ETL.Providers.AI;
using Raven.Server.Documents.Handlers.Processors.MultiGet;
using Raven.Server.Extensions;
using Raven.Server.NotificationCenter.Notifications.Details;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Raven.Server.Web;
using Sparrow;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Sparrow.Server.Json.Sync;
using GetRequest = Raven.Client.Documents.Commands.MultiGet.GetRequest;

namespace Raven.Server.Documents.Handlers.AI.Agents;

public partial class ConversationHandler(ServerStore server, DocumentDatabase database)
{
    internal static Action<string, AiUsage> OnUpdateUsage;

    public const int DefaultMaxModelIterationsPerCall = 16;
    private const int DefaultMaxTokensBeforeSummarization = 32 * 1024;
    private const int DefaultMaxTokensAfterSummarization = 1024;
    private const string QueryVirtualSubConversationId = "_QueryTools_";

    protected ConversationDocument _document;
    protected string _conversationId;
    protected RequestBody _request;
    private AiAgentConfiguration _configuration;
    private string _changeVector;
    private string _raftId;
    private bool? _debugOverride;
    private bool _cancelPendingActionTools;
    protected int _maxModelIterationsPerCall;
    internal List<string> _persistedAttachmentsNames;
    private string _snapshotToken;
    private bool _isNewConversation;
    private bool _requireSnapshot;
    private BlittableJsonReaderObject _lastMessageBeforeTheTurn;
    private string _schema;
    public string Schema => _schema;
    public required RavenServer.AuthenticateConnection Authentication;
    public void Initialize(AiAgentConfiguration configuration, string conversationId, RequestBody body, string changeVector, string raftId = null, bool? debugOverride = null, bool cancelPendingActionTools = false)
    {
        _conversationId = conversationId;
        _request = body;
        _configuration = configuration;
        _changeVector = changeVector;
        _raftId = raftId;
        _debugOverride = debugOverride;
        _maxModelIterationsPerCall = GetMaxModelIterationsPerCall(body, configuration);
        _cancelPendingActionTools = cancelPendingActionTools;
        _schema = GetSchema(configuration, body.OutputOptions);
    }

    private static string GetSchema(AiAgentConfiguration configuration, AiServerOutputOptions opts)
    {
        if (opts != null)
        {
            if (opts.NoSchema)
                return null;

            if (string.IsNullOrWhiteSpace(opts.OutputSchema) == false)
                return opts.OutputSchema;

            if (string.IsNullOrWhiteSpace(opts.SampleObject) == false)
                return ChatCompletionClient.GetSchemaFromSampleObject(opts.SampleObject);
        }

        // take from the agent configuration, if exists.
        return ChatCompletionClient.GetSchemaForRequest(configuration.OutputSchema, configuration.SampleObject);
    }


    protected virtual async Task InitializeDocumentAsync(DocumentsOperationContext context, CancellationToken token)
    {
        var agentId = _configuration.Identifier;

        using var __ = context.OpenReadTransaction();
        var conversation = database.DocumentsStorage.Get(context, _conversationId);

        ValidateDeclaredParametersAreSupplied(conversation);

        if (conversation == null)
        {
            if (string.IsNullOrEmpty(_changeVector) == false)
            {
                throw new ConcurrencyException(
                    $"The conversation '{_conversationId}' doesn't exists.")
                {
                    ExpectedChangeVector = _changeVector,
                    ActualChangeVector = string.Empty,
                    Id = _conversationId
                };
            }

            if (RequestBody.HasUserPrompt(_request.Content) == false && _request.Attachments is { Count: > 0 } == false && _request.AttachmentCommands?.ParsedCommands is {Count: > 0} == false)
            {
                throw new InvalidOperationException(
                    $"Cannot start a new conversation '{_conversationId}' without a user prompt.");
            }

            ValidateParameterValues(_request.Parameters);
            _isNewConversation = true;
            _document = new ConversationDocument(agentId, _request.Parameters);
            _document.Id = await GetDocumentIdAsync();

            if (_request.CreationOptions.ExpirationInSec.HasValue)
            {
                _document.Expires = TimeSpan.FromSeconds(_request.CreationOptions.ExpirationInSec.Value);
            }

            _document.Initialize(context, _configuration, resetRemainingToolIterations: true, _maxModelIterationsPerCall);
            if (_document.InitialOperations(context, _configuration) is { } queries)
            {
                // run initial tool calls...
                await HandleQueryAndAgentCallsAsync(context, queries, token);
            }
        }
        else
        {
            _document = ConversationDocument.ToDocument(_conversationId, conversation.Data, _maxModelIterationsPerCall);
            if (_document.Agent != agentId)
            {
                throw new InvalidOperationException(
                    $"The conversation '{_conversationId}' is assigned to agent '{_document.Agent}', " +
                    $"but the request is for agent '{agentId}'.");
            }

            if (_changeVector != null && conversation.ChangeVector != _changeVector)
            {
                throw new ConcurrencyException(
                    $"The conversation '{_conversationId}' was updated and doesn't match the expected change vector. Reload the conversation and try again.")
                {
                    ExpectedChangeVector = _changeVector,
                    ActualChangeVector = conversation.ChangeVector,
                    Id = _conversationId
                };
            }

            // the turn writes back the conversation it read, so it is written against that version:
            // anything that commits while the model is answering is a conflict, not something to overwrite
            _document.ChangeVector = conversation.ChangeVector;

            // the boundary this turn's snapshot restores to - held by the message itself, since
            // trimming can take messages out of the list while the turn runs
            if (_document.Messages.Count > 0)
                _lastMessageBeforeTheTurn = _document.Messages[_document.Messages.Count - 1];

            // Determined here, created later: TryHandleActionResponses has to reject an invalid
            // request first, so that it leaves no revisions behind.
            _requireSnapshot = IsSnapshotRequired();
        }

        if (_debugOverride.HasValue)
            _document.Debug = _debugOverride.Value;

        if (_request.AttachmentCommands?.ParsedCommands is { Count: >0})
        {
            using var it = _request.AttachmentCommands.AttachmentStreams?.GetEnumerator() ?? default;
            foreach (var cmd in _request.AttachmentCommands.ParsedCommands)
            {
                switch (cmd.Type)
                {
                    case CommandType.AttachmentCOPY:
                        cmd.DestinationId = _document.Id;
                        ConversationHandlerAttachments.RetrieveAndAddAttachment(database, context, _request, _conversationId, cmd.Name, cmd.Id);
                        break;
                    case CommandType.AttachmentPUT:
                        cmd.Id = _document.Id;
                        if (it.MoveNext() == false) 
                            throw new InvalidOperationException($"Missing attachment stream for '{cmd.Name}' in conversation '{_conversationId}'.");

                        it.Current.Stream.Position =0;

                        ConversationHandlerAttachments.AddPutAttachmentFromStream(_request, it.Current.Stream, cmd.Name, cmd.ContentType);
                        break;

                    default:
                        throw new NotSupportedException($"{cmd.Type} is not supported");
                }
            }
        }
        _persistedAttachmentsNames = ConversationHandlerAttachments.GetConversationPersistedAttachmentsNames(database, context, _document.Id);
    }

    // runs before any work on the conversation, so that a missing value can never be filled in by the model
    private void ValidateDeclaredParametersAreSupplied(Document conversation)
    {
        var suppliedParameters = conversation == null
            ? _request.Parameters
            : conversation.Data.TryGet(nameof(ConversationDocument.Parameters), out BlittableJsonReaderObject storedParameters) ? storedParameters : null;

        ValidateDeclaredParametersAreSupplied(suppliedParameters);
    }

    // the test-conversation endpoint builds the document itself, so it has no Document to read the parameters from
    protected void ValidateDeclaredParametersAreSupplied(BlittableJsonReaderObject suppliedParameters)
    {
        foreach (var declared in _configuration.Parameters ?? [])
        {
            if (suppliedParameters == null || suppliedParameters.TryGetMember(declared.Name, out _) == false)
                throw new MissingAiAgentParameterException($"Parameter '{declared.Name}' is missing.");
        }
    }

    private void ValidateParameterValues(BlittableJsonReaderObject requestParameters)
    {
        // Validate that the provided parameter values match the expected types in the configuration.

        if (_configuration.Parameters == null || requestParameters == null)
            return;

        var queryParameterNames = (_configuration.Queries ?? [])
            .Select(q => (q.Name, Parameters: GetQueryParameterNames(q.Query)))
            .ToList();

        foreach (var configParam in _configuration.Parameters)
        {
            if (requestParameters.TryGetMember(configParam.Name, out object value) == false)
                continue;

            value = GetAiConversationParameter(configParam.Name, value).Value;
            var expectedType = configParam.Type;

            if (expectedType == AiAgentParameterValueType.Default)
            {
                if (value is not BlittableJsonReaderArray { Length: 0 } &&
                    TryGetValueType(value, out _, out var unsupported) == false)
                    AssertNoQueryBindsName(queryParameterNames, configParam.Name, unsupported);

                continue;
            }

            if (value is BlittableJsonReaderArray { Length: 0 })
            {
                if (expectedType is not (AiAgentParameterValueType.ArrayOfString or 
                                            AiAgentParameterValueType.ArrayOfBoolean or 
                                            AiAgentParameterValueType.ArrayOfNumber))
                    throw new InvalidCastException(
                        $"Parameter '{configParam.Name}' has invalid type. " +
                        $"Expected: {expectedType}, " +
                        $"Actual: Array (Empty), " +
                        $"Value: {value}");

                continue;
            }

            if (TryGetValueType(value, out var actualType, out var unsupportedType) == false)
                throw new InvalidCastException(
                    $"Parameter '{configParam.Name}' has unsupported type. " +
                    $"Actual: {unsupportedType}");

            if (actualType != expectedType)
                throw new InvalidCastException(
                    $"Parameter '{configParam.Name}' has invalid type. " +
                    $"Expected: {expectedType}, " +
                    $"Actual: {actualType}, " +
                    $"Value: {value}");
        }
    }

    internal static HashSet<string> GetQueryParameterNames(string query) =>
        QueryMetadata.ParseQuery(query, QueryType.Select).Parameters
            .Select(x => x.Value)
            .ToHashSet(StringComparer.Ordinal);

    internal static void AssertNoQueryBindsName(IEnumerable<(string Name, HashSet<string> Parameters)> queries, string name, string unsupportedType)
    {
        if (queries.FirstOrDefault(q => q.Parameters.Contains(name)).Name is not { } query)
            return;

        throw new UnsupportedAiQueryParameterException(
            $"Query '{query}' uses the parameter ${name}, but the value for '{name}' holds {unsupportedType}, " +
            $"and a query parameter only takes a scalar value. Supply a scalar for '{name}', or stop " +
            $"referencing ${name} in the query.");
    }

    internal static bool TryGetValueType(object value, out AiAgentParameterValueType type, out string unsupportedType)
    {
        type = default;
        unsupportedType = null;

        switch (value)
        {
            case null:
                type = AiAgentParameterValueType.Null;
                return true;
            case string:
            case LazyStringValue:
            case LazyCompressedStringValue:
                type = AiAgentParameterValueType.String;
                return true;

            case int:
            case long:
            case float:
            case double:
            case decimal:
            case LazyNumberValue:
            case byte:
            case short:
            case sbyte:
            case ushort:
            case uint:
            case ulong:
                type = AiAgentParameterValueType.Number;
                return true;

            case bool:
                type = AiAgentParameterValueType.Boolean;
                return true;

            case BlittableJsonReaderArray array:
                if (array.Length == 0)
                    return true; // empty array: a provided empty query value (no element type to infer)

                bool first = true;
                var elementType = AiAgentParameterValueType.Default;

                // make sure all elements have the same type
                // make sure all elements have a valid type
                foreach (var element in array)
                {
                    if (TryGetValueType(element, out var curType, out var elementUnsupportedType) == false)
                    {
                        unsupportedType = $"Array contains an element of unsupported type '{elementUnsupportedType}'.";
                        return false;
                    }

                    if (curType is AiAgentParameterValueType.ArrayOfBoolean or AiAgentParameterValueType.ArrayOfNumber or AiAgentParameterValueType.ArrayOfString)
                    {
                        unsupportedType = "Array of arrays.";
                        return false;
                    }

                    if (first)
                    {
                        first = false;
                        elementType = curType;
                        continue;
                    }

                    if (elementType != curType)
                    {
                        unsupportedType = $"Array of mixed element types: '{elementType}' and '{curType}'.";
                        return false;
                    }
                }

                type = elementType switch
                {
                    AiAgentParameterValueType.String => AiAgentParameterValueType.ArrayOfString,
                    AiAgentParameterValueType.Number => AiAgentParameterValueType.ArrayOfNumber,
                    AiAgentParameterValueType.Boolean => AiAgentParameterValueType.ArrayOfBoolean,
                    _ => default
                };

                if (type == default)
                {
                    unsupportedType = $"Array of unsupported element type '{elementType}'.";
                    return false;
                }

                return true;
            case BlittableJsonReaderObject:
                unsupportedType = "Object";
                return false;
            default:
                unsupportedType = value.GetType().Name;
                return false;
        }
    }

    public static AiConversationParameter GetAiConversationParameter(string paramName, object paramValue)
    {
        var sendToModel = true; // At the conversation level
        var realValue = paramValue;
        if (paramValue is BlittableJsonReaderObject obj)
        {
            // Backward compatibility:
            // * Old payload format:
            // {
            //     "maxBudgetNis": 3500
            // }
            // * New payload format:
            // {
            //     "maxBudgetNis": {
            //         "value": 3500,
            //         "sendToModel": true
            //     }
            // }
            // If the parameter is not an object with a "value" field, we assume it's the old format and use the value directly.

            if (obj.TryGetMember(nameof(AiConversationParameter.Value), out realValue) == false)
            {
                // Should never reach here - Object parameters are not supported
                throw new InvalidCastException(
                    $"Parameter '{paramName}' has unsupported type. " +
                    $"Actual: Object");
            }
            if (obj.TryGet(nameof(AiConversationParameter.SendToModel), out sendToModel) == false)
                sendToModel = true; //default
        }

        return new AiConversationParameter
        {
            Value = realValue,
            SendToModel = sendToModel
        };
    }



    private ChatCompletionClient _client;

    public void SetClient([NotNull] ChatCompletionClient client) => _client = client;

    protected internal virtual ChatCompletionClient CreateClient()
    {
        if (_client != null)
            return _client;

        var connection = GetAiConnectionString();
        return _client = ChatCompletionClient.CreateChatCompletionClient(database.DocumentsStorage.ContextPool, connection);
    }

    // An agent conversation sends its prompt again on the next turn.
    protected internal virtual bool MayRepeatPrompt(List<BlittableJsonReaderObject> tools) => true;

    internal List<AiToolDescriptor> BuildToolDescriptors(JsonOperationContext context, AiAgentConfiguration configuration)
    {
        // TryGetUserTools recognises the call through the configuration. Added once: this runs for the turn and again for the summary.
        if (_persistedAttachmentsNames is { Count: > 0 } &&
            configuration.Actions.Exists(a => a.Name == ChatCompletionClient.Constants.ToolNames.RetrieveAttachment) == false)
        {
            configuration.Actions.Add(new AiAgentToolAction
            {
                Name = ChatCompletionClient.Constants.ToolNames.RetrieveAttachment,
                Description =
                    $"Retrieves one or more attachments by their names. Use this to re-read files. {Environment.NewLine} Available Attachments: {string.Join(", ", _persistedAttachmentsNames)}",
                ParametersSampleObject = "{\"names\": [\"**ATTENTION IMPORTANT INSTRUCTION**: use **ONLY** the names from the tool description\"]}",
            });
        }

        var tools = new List<AiToolDescriptor>();

        foreach (var q in configuration.Queries ?? [])
        {
            if (q.ShouldAllowModelQueries() == false)
                continue;

            var paramsSchema = ChatCompletionClient.GetSchemaForTool(q.ParametersSchema, q.ParametersSampleObject);
            tools.Add(new AiToolDescriptor(q.Name, q.Description, paramsSchema));
        }

        foreach (var a in configuration.Actions ?? [])
        {
            var paramsSchema = ChatCompletionClient.GetSchemaForTool(a.ParametersSchema, a.ParametersSampleObject);
            tools.Add(new AiToolDescriptor(a.Name, a.Description, paramsSchema));
        }

        foreach (var subAgent in configuration.SubAgents ?? [])
        {
            var subAgentConfiguration = GetAiAgentConfiguration(subAgent.Identifier);
            var parameters = BuildSubAgentParameters(context, configuration, subAgentConfiguration);
            var paramsSchema = GetSchemaForSubAgentTool(context, parameters);
            var description = new StringBuilder(subAgent.Description).AppendLine();
            subAgentConfiguration.AppendCapabilities(description);
            tools.Add(new AiToolDescriptor(subAgent.Identifier, description.ToString(), paramsSchema));
        }

        return tools;
    }

    public static int GetMaxModelIterationsPerCall(RequestBody body, AiAgentConfiguration configuration)
        => body.CreationOptions.MaxModelIterationsPerCall ?? configuration.MaxModelIterationsPerCall ?? DefaultMaxModelIterationsPerCall;

    public async Task<AiInternalConversationResult> StreamingTalkAsync(
        JsonOperationContext context,
        string firstStreamPropertyPath,
        Func<Memory<byte>, Task> streaming,
        CancellationToken token)
    {
        using var talker = new Talker(this, context, _configuration, _schema, _document, firstStreamPropertyPath, streaming);
        return await RunInternalAsync(context, talker, token);
    }
        
    public async Task<AiInternalConversationResult> TalkAsync(
        JsonOperationContext context,
        CancellationToken token)
    {
        using var talker = new Talker(this, context, _configuration, _schema, _document, firstStreamPropertyPath: null, streaming: null);
        return await RunInternalAsync(context, talker, token);
    }

    private TimeSpan _elapsed;

    private async Task<AiInternalConversationResult> RunInternalAsync(
        JsonOperationContext context,
        Talker talker, CancellationToken token)
    {
        talker.Init();
        var toolsIterations = 0;

        // Resolve deferred attachments before talking to the model
        await ResolveDeferredAttachmentsAsync(_request.Attachments, token);

        AiResponse r = default;
        List<BlittableJsonReaderObject> historyDocs = default;
        bool shouldContinueConversation = true;
        var sw = Stopwatch.StartNew();

        var pendingAlertsDetails = new List<ExceededTokenThresholdDetails>();
        bool isFirstIteration = true;
        var debugTraces = new AiDebugTraceCollector(_document.Debug, database);

        try
        {
            while (shouldContinueConversation)
            {
                token.ThrowIfCancellationRequested();

                var attachments = _request.Attachments ?? new List<AiAttachment>();

                database.ForTestingPurposes?.BeforeAiAgentTalk?.Invoke(talker.Document);

                var request = talker.CreateRequest(attachments);
                r = await talker.RunAsync(database.DocumentsStorage.ContextPool, request, debugTraces, token);

                var currentTurnUsage = AiUsage.GetUsageDifference(talker.AiUsage, _document.CurrentUsage);
                //we want that message only on when we upload an attachment and not when the internal tool is called.
                if (isFirstIteration && _request.AttachmentCommands?.ParsedCommands.Count > 0)
                {
                    AddMessageWithAttachmentsName(context, isFirstIteration);
                }

                isFirstIteration = false;

                bool isNoSchema = r.Type is AiResponseType.Result && _schema == null;
                _document.AddMessage(context, r.Message, currentTurnUsage, isNoSchema);
                _document.UpdateUsage(talker.AiUsage);
                OnUpdateUsage?.Invoke(database.Name, currentTurnUsage);

                if (currentTurnUsage.PromptTokens > database.Configuration.Ai.ToolsTokenUsageThreshold)
                {
                    if (_document.TryGetDetailsOfRecentToolCall(_configuration, out var toolCalls))
                    {
                        pendingAlertsDetails.Add(ExceededTokenThresholdDetails.Add(
                                database.NotificationCenter,
                                _configuration.Name,
                                _conversationId,
                                currentTurnUsage.PromptTokens,
                                database.Configuration.Ai.ToolsTokenUsageThreshold,
                                toolCalls
                            )
                        );
                    }
                }

                toolsIterations++;
                if (r.Type is AiResponseType.Result)
                {
                    _document.RemainingToolIterations = _maxModelIterationsPerCall;
                    shouldContinueConversation = false;
                }
                else
                {
                    var iterations = await HandleQueryAndAgentCallsAsync(context, r.ToolCalls, token);
                    toolsIterations += iterations;
                    if (TryGetUserTools(context, r.ToolCalls))
                    {
                        shouldContinueConversation = false;
                    }
                    else
                    {
                        //should close the tool calls that were handled internally
                        HandleInternalSystemActions(context, _document.OpenActionCalls.Values.ToList(), token);
                    }
                }

                _document.CurrentUsage = talker.AiUsage;

                // check if we should summarize or truncate the chat history
                var reductionResult = await TryReduceChatSizeAsync(context, talker.Client, talker.AiUsage, token);
                if (reductionResult != null)
                {
                    historyDocs ??= [];
                    historyDocs.Add(reductionResult);
                }
            }

            _elapsed = sw.Elapsed;
            _conversationId = await TryPersistAsync(context, historyDocs);
        }
        finally
        {
            await debugTraces.PersistAsync(_document);
        }

        foreach (ExceededTokenThresholdDetails pendingAlertDetails in pendingAlertsDetails)
        {
            pendingAlertDetails.ConversationId = _conversationId;
            database.NotificationCenter.Add(
                ExceededTokenThresholdDetails.CreateAlert(pendingAlertDetails, database.Name));
        }

        return new AiInternalConversationResult
        {
            Response = r.Result,
            Usage = talker.AiUsage,
            ToolsIterations = toolsIterations,
            SnapshotToken = _snapshotToken
        };
    }

    private void AddMessageWithAttachmentsName(JsonOperationContext context, bool isFirstIteration)
    {
        var attachmentNames = string.Join(", ", _request.AttachmentCommands.ParsedCommands.Select(c => c.Name));
        _document.AddMessage(context, context.ReadObject(new DynamicJsonValue
        {
            [ChatCompletionClient.Constants.ResponseFields.Role] = ChatCompletionClient.Constants.RequestFields.RoleUserValue,
            [ChatCompletionClient.Constants.ResponseFields.Content] = $"[Attachments: {attachmentNames}]"
        }, "user/attachments-msg"), usage: null); // usage: null
    }

    private void HandleInternalSystemActions(JsonOperationContext context, List<AiAgentActionRequest> toolCalls, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();

        if (ConversationHandlerAttachments.NeedsReadTransactionForInternalActions(toolCalls) == false)
            return;

        using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext docContext))
        using (docContext.OpenReadTransaction())
        {
            ConversationHandlerAttachments.HandleInternalSystemActions(database, context, docContext, _document, _request, _conversationId, toolCalls);
        }
    }

    private async Task<BlittableJsonReaderObject> TryReduceChatSizeAsync(JsonOperationContext context, ChatCompletionClient client, AiUsage aiUsage, CancellationToken token)
    {
        var reduction = _configuration.ChatTrimming;
        if (reduction == null || _document.OpenActionCalls.Count > 0)
            return null;

        // do not use reduction if attachments are being added in the current request.
        // Attachments cause single-turn spike in token usage.
        // which usually trigger chat reduction that is not needed
        // as the raw file data is not persisted on the messages we send to the LLM.
        if (_request.AttachmentCommands?.ParsedCommands.Count > 0)
            return null;

        TimeSpan? historyExpiration = reduction.History?.HistoryExpirationInSec == null
            ? null
            : TimeSpan.FromSeconds(reduction.History.HistoryExpirationInSec.Value);

        if (reduction.Truncate != null)
        {
            if (_document.Messages.Count > reduction.Truncate.MessagesLengthBeforeTruncate)
            {
                var truncateCount = _document.Messages.Count - reduction.Truncate.MessagesLengthAfterTruncate;
                truncateCount = int.Min(truncateCount, _document.Messages.Count - 1); // prevent System.ArgumentException (out of bounds)

                // Avoid splitting a tool call group (assistant with tool_calls + subsequent tool responses).
                // If the cut point lands inside a group, advance past the tool responses to keep the group together.
                int cutIndex = 1 + truncateCount; // first message to keep (0 is system prompt)
                while (cutIndex < _document.Messages.Count)
                {
                    var msg = _document.Messages[cutIndex];
                    if (msg.TryGet(ChatCompletionClient.Constants.RequestFields.Role, out string role) &&
                        role == ChatCompletionClient.Constants.RequestFields.RoleToolValue)
                    {
                        cutIndex++;
                        truncateCount++;
                    }
                    else
                        break;
                }

                truncateCount = int.Min(truncateCount, _document.Messages.Count - 1);
                if (truncateCount > 0)
                {
                    var chatBefore = reduction.History == null ? null : _document.ToHistoryBlittable(context, _configuration, historyExpiration);
                    TrimMessages(_document.Messages, truncateCount);
                    return chatBefore;
                }
            }
        }
        else if (reduction.Tokens != null)
        {
            reduction.Tokens.MaxTokensBeforeSummarization = _configuration.ChatTrimming.Tokens.MaxTokensBeforeSummarization ??
                                                            DefaultMaxTokensBeforeSummarization;
            reduction.Tokens.MaxTokensAfterSummarization = _configuration.ChatTrimming.Tokens.MaxTokensAfterSummarization ??
                                                           DefaultMaxTokensAfterSummarization;

            if (aiUsage.TotalTokens > reduction.Tokens.MaxTokensBeforeSummarization)
            {
                var chatBefore = reduction.History == null ? null : _document.ToHistoryBlittable(context, _configuration, historyExpiration);
                await SummarizeAsync(context, client, _configuration, _document, token);
                return chatBefore;
            }
        }

        return null; // if reduction wasn't executed -> no history to persist (return null)
    }

    /// <summary>
    /// Removes up to <paramref name="truncateCount"/> messages from the beginning of the conversation in place,
    /// while always preserving the system prompt at index 0.
    ///
    /// If an assistant message containing <c>tool_calls</c> is removed, all matching
    /// <c>role = "tool"</c> result messages are also removed to keep the conversation valid.
    ///
    /// This cleanup is required because OpenAI chat APIs reject orphaned tool messages:
    /// a <c>role = "tool"</c> message must always have a corresponding preceding assistant
    /// message containing the matching <c>tool_calls</c> entry.
    /// </summary>
    private static void TrimMessages(
        ConversationDocument.MessagesList messages,
        int truncateCount)
    {
        if (messages == null || messages.Count <= 1 || truncateCount <= 0)
            return;

        // Never remove the system prompt at index 0
        if (truncateCount >= messages.Count - 1)
        {
            messages.RemoveRange(1, messages.Count - 1);
            return;
        }

        var removedCount = 0;
        var toolCallIds = new HashSet<string>();

        int i;
        // Bound by messages.Count (re-evaluated each iteration) so the access below is always safe
        // as the list shrinks. The break condition stops us once we've scheduled enough removals;
        // we don't bound by n+1 because that's the *original* target and the list is shrinking.
        for (i = 1; i < messages.Count; i++)
        {
            if (removedCount + toolCallIds.Count >= truncateCount)
                break;

            var message = messages[i];

            // Message may already be removed because it was deleted as part of tool cleanup
            messages.RemoveAt(i);
            removedCount++;
            i--;

            if (message.TryGet(ChatCompletionClient.Constants.ResponseFields.Role, out string role) == false)
                continue;

            if (role == ChatCompletionClient.Constants.RequestFields.RoleAssistantValue)
            {
                // Check if assistant message contains tool_calls
                if (message.TryGet(ChatCompletionClient.Constants.ResponseFields.ToolCalls, out BlittableJsonReaderArray toolCalls) &&
                    toolCalls != null)
                {
                    foreach (BlittableJsonReaderObject toolCall in toolCalls)
                    {
                        if (toolCall.TryGet(ChatCompletionClient.Constants.ResponseFields.Id, out string id) &&
                            string.IsNullOrWhiteSpace(id) == false)
                        {
                            toolCallIds.Add(id);
                        }
                    }
                }

                continue;
            }
            if (role == ChatCompletionClient.Constants.RequestFields.RoleToolValue)
            {
                if (message.TryGet(ChatCompletionClient.Constants.ResponseFields.ToolCallId, out string toolCallId) == false)
                    continue;

                toolCallIds.Remove(toolCallId);
            }
        }

        if (toolCallIds.Count > 0)
        {
            // Bound by messages.Count (current size after the first pass) — not n+1, which
            // is the original target and would over-shoot the now-shrunken list.
            for (int j = i; j < messages.Count; j++)
            {
                var message = messages[j];
                if (message.TryGet(ChatCompletionClient.Constants.ResponseFields.Role, out string role) == false ||
                    role != ChatCompletionClient.Constants.RequestFields.RoleToolValue ||
                    message.TryGet(ChatCompletionClient.Constants.ResponseFields.ToolCallId, out string toolCallId) == false)
                    continue;

                if (toolCallIds.Contains(toolCallId))
                {
                    toolCallIds.Remove(toolCallId);
                    messages.RemoveAt(j);
                    j--;

                    if (toolCallIds.Count == 0)
                        break;
                }
            }
        }
    }

    private async Task SummarizeAsync(JsonOperationContext context, ChatCompletionClient client, AiAgentConfiguration configuration, ConversationDocument oldChat, CancellationToken token)
    {
        var summarization = configuration.ChatTrimming.Tokens;
        var systemPrompt = oldChat.Messages.FirstOrDefault();
        if (systemPrompt == null)
            throw new InvalidOperationException("Cannot perform summarization: the conversation's original system prompt is null.");

        if (systemPrompt.TryGet(ChatCompletionClient.Constants.RequestFields.Content, out string _) == false)
            throw new InvalidOperationException($"Cannot perform summarization: the conversation's original system prompt has no '{ChatCompletionClient.Constants.RequestFields.Content}' field.");

        var beginningPrompt = string.IsNullOrEmpty(summarization.SummarizationTaskBeginningPrompt)
            ? database.Configuration.Ai.SummarizationTaskBeginningPrompt
            : summarization.SummarizationTaskBeginningPrompt;
        beginningPrompt += $" The original system prompt was: {systemPrompt}, the rest of follows";


        var messages = new List<BlittableJsonReaderObject>()
        {
            context.ReadObject(
                new DynamicJsonValue
                {
                    [ChatCompletionClient.Constants.RequestFields.Role] = ChatCompletionClient.Constants.RequestFields.RoleSystemValue,
                    [ChatCompletionClient.Constants.RequestFields.Content] = beginningPrompt,
                }, "system/summary/msg"),
        };
        messages.AddRange(oldChat.Messages.Skip(1));

        var endPrompt = string.IsNullOrEmpty(summarization.SummarizationTaskEndPrompt)
            ? database.Configuration.Ai.SummarizationTaskEndPrompt
            : summarization.SummarizationTaskEndPrompt;

        messages.Add(context.ReadObject(
            new DynamicJsonValue
            {
                [ChatCompletionClient.Constants.RequestFields.Role] = ChatCompletionClient.Constants.RequestFields.RoleUserValue,
                [ChatCompletionClient.Constants.RequestFields.Content] = endPrompt,
                [ChatCompletionClient.Constants.RequestFields.MaxCompletionToken] = summarization.MaxTokensAfterSummarization
            }, "system/summary/final/msg"));

        var usage = new AiUsage();
        var request = new AiChatRequest
        {
            Messages = messages,
            Tools = client.PrepareTools(context, BuildToolDescriptors(context, configuration)),
            UseTools = false,
            Schema = SummarizationOutputSchema
        };
        var result = await client.CompleteAsync(context, request, usage, traces: null, token);

        if (result.Result is not BlittableJsonReaderObject resultObj || resultObj.TryGet(nameof(SummarizationSampleObject.Answer), out string messagesSummary) == false)
            throw new UnexpectedResponseException($"Unable to get a summary from response of agent '{oldChat.Agent}'.") { RequestId = null };

        oldChat.Messages.Clear();

        oldChat.Initialize(context, configuration, resetRemainingToolIterations: false, _maxModelIterationsPerCall);
        oldChat.AddMessage(context,
            context.ReadObject(
                new DynamicJsonValue
                {
                    [ChatCompletionClient.Constants.RequestFields.Role] = ChatCompletionClient.Constants.RequestFields.RoleAssistantValue,
                    [ChatCompletionClient.Constants.RequestFields.Content] = summarization.ResultPrefix + messagesSummary,
                    [ConversationDocument.SummaryProperty] = true
                },
                "system/msg"), usage);

        oldChat.UpdateUsage(usage);
        OnUpdateUsage?.Invoke($"summary/{database.Name}", usage);

        oldChat.CurrentUsage = new AiUsage();
    }

    private bool TryGetUserTools(JsonOperationContext context, List<AiToolCall> toolCalls)
    {
        foreach (var call in toolCalls)
        {
            if (FindToolFrom(_configuration, call.Name) is not AiAgentToolAction)
                continue;

            _document.OpenActionCalls.Add(call.Id, new AiAgentActionRequest
            {
                ToolId = call.Id,
                Name = call.Name,
                Arguments = CreateParameters(context, call, _document.Parameters).ToString(),
                Type = AiAgentActionRequestType.UserAction
            });
        }

        foreach (var openActionCall in _document.OpenActionCalls)
        {
            if (openActionCall.Value.IsInternalToolCall() == false)
            {
                return true; //we have at least one user tool to handle
            }
        }
        // no user tools to handle - all were internal system actions/ there are no actions
        return false;
    }

    public static BlittableJsonReaderObject CreateParameters(JsonOperationContext context, AiToolCall call, BlittableJsonReaderObject parameters)
    {
        var args = context.Sync.ReadForMemory(call.Arguments, "call/args");
        if (parameters is null)
            return args;

        args.Modifications = new DynamicJsonValue();
        BlittableJsonReaderObject.PropertyDetails prop = default;
        for (int i = 0; i < parameters.Count; i++)
        {
            // Important: we *override* any parameter from the model with the user provided values
            // to ensure the safety & security of this feature. Model cannot override those values, period.
            parameters.GetPropertyByIndex(i, ref prop);
            args.Modifications[prop.Name] = GetAiConversationParameter(prop.Name, prop.Value).Value;
        }

        return context.ReadObject(args, "args");
    }

    public AiConnectionString GetAiConnectionString()
    {
        var name = _configuration.ConnectionStringName;
        using (server.ContextPool.AllocateOperationContext(out TransactionOperationContext serverCtx))
        using (serverCtx.OpenReadTransaction())
        {
            return server.Cluster.ReadRawDatabaseRecord(serverCtx, database.Name).GetAiConnectionString(name)
                   ?? throw new InvalidOperationException("Cannot find connection string: " + name);
        }
    }

    public Task<int> HandleQueryAndAgentCallsAsync(JsonOperationContext context, List<AiToolCall> toolCalls, CancellationToken token)
    {
        if (toolCalls.Count == 0)
            return Task.FromResult(0);

        Dictionary<string, List<(AiToolCall, DynamicJsonValue)>> reqs = [];
        foreach (var call in toolCalls)
        {
            switch (FindToolFrom(_configuration, call.Name))
            {
                case AiAgentToolQuery q:
                    BuildQueryRequest(context, _document, reqs, q, call);
                    break;
                case AiAgentToolSubAgent agent:
                    BuildAgentRequest(context, _document, call, agent, reqs);
                    break;
            }
        }

        if (reqs.Count is 0)
            return Task.FromResult(0);

        return ExecuteSubAgentAndQueryRequestsAsync(context, reqs, token);
    }

    private static void RemoveNonEssentialFieldsFromMetadata(BlittableJsonReaderArray queryResult)
    {
        foreach (BlittableJsonReaderObject doc in queryResult)
        {
            if (doc.TryGet(Client.Constants.Documents.Metadata.Key, out BlittableJsonReaderObject metadata))
            {
                var modifications = metadata.Modifications = new DynamicJsonValue(metadata);
                modifications.Remove(Client.Constants.Documents.Metadata.ChangeVector);
                modifications.Remove(Client.Constants.Documents.Metadata.IndexScore);
                modifications.Remove(Client.Constants.Documents.Metadata.Counters);
                modifications.Remove(Client.Constants.Documents.Metadata.TimeSeries);
                modifications.Remove(Client.Constants.Documents.Metadata.Attachments);
                modifications.Remove(Client.Constants.Documents.Metadata.Flags);
                modifications.Remove(Client.Constants.Documents.Metadata.Projection);
                modifications.Remove(Client.Constants.Documents.Metadata.RavenClrType);
                modifications.Remove(Client.Constants.Documents.Metadata.Collection);
            }
        }
    }

    private void BuildQueryRequest(JsonOperationContext context, ConversationDocument document, Dictionary<string, List<(AiToolCall, DynamicJsonValue)>> reqs, AiAgentToolQuery q, AiToolCall call)
    {
        reqs.GetOrAdd(QueryVirtualSubConversationId).Add((call, new DynamicJsonValue
            {
                [nameof(GetRequest.Url)] = $"/databases/{database.Name}/queries",
                [nameof(GetRequest.Query)] = null,
                [nameof(GetRequest.Method)] = "POST",
                [nameof(GetRequest.Content)] = new DynamicJsonValue
                {
                    [nameof(IndexQuery.Query)] = q.Query,
                    [nameof(IndexQuery.QueryParameters)] = CreateParameters(context, call, document.Parameters)
                }
            }));
    }

    private object FindToolFrom(AiAgentConfiguration self, string name)
    {
        var query = self.FindQuery(name);
        if (query != null)
            return query;

        var subAgent = self.FindSubAgent(name);
        if (subAgent != null)
            return subAgent;

        var action = self.FindAction(name);
        return action;
    }

    public AiAgentConfiguration GetAiAgentConfiguration(string identifier)
    {
        using (server.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext ctx))
        using (ctx.OpenReadTransaction())
        using (var record = server.Cluster.ReadRawDatabaseRecord(ctx, database.Name))
        {
            if (record.TryGetAiAgent(identifier, out var configuration) == false)
                throw new ArgumentException($"AI Agent '{identifier}' doesn't exists");

            return configuration;
        }
    }


    internal static async Task<(string Token, DateTime CreatedAt, string RootChangeVector)> CreateSnapshotForConversationAsync(DocumentDatabase db, string conversationId)
    {
        var cmd = new CreateConversationSnapshotCommand(db, conversationId);
        await db.TxMerger.Enqueue(cmd);
        return (cmd.SnapshotToken, cmd.CreatedAt, cmd.RootChangeVector);
    }

    private bool IsSnapshotRequired()
    {
        if (_request.CreationOptions?.SnapshotBeforeRunning != true || _isNewConversation)
            return false;

        return RequestBody.HasUserPrompt(_request.Content) ||
               _request.Attachments is { Count: > 0 } ||
               _request.AttachmentCommands?.ParsedCommands is { Count: > 0 } ||
               _request.ArtificialActions is { Length: > 0 };
    }

    private async Task CreateSnapshotIfRequiredAsync()
    {
        if (_requireSnapshot == false)
            return;

        var cmd = new CreateConversationSnapshotCommand(database, _document.Id, _document.ChangeVector);
        await database.TxMerger.Enqueue(cmd);

        _snapshotToken = cmd.SnapshotToken;

        PutTheSnapshotOnTheLastMessageBeforeTheTurn();

        // taking a snapshot sometimes has to write the document itself
        if (cmd.RootChangeVector != null)
            _document.ChangeVector = cmd.RootChangeVector;
    }

    protected virtual async Task<string> TryPersistAsync(JsonOperationContext context, List<BlittableJsonReaderObject> historyDocs)
    {
        var changeVectorLsv = context.GetLazyString(_document.ChangeVector);
        var cmd = new PutConversationCommand(_document, historyDocs, changeVectorLsv, _configuration, database)
        {
            Attachments = _request.AttachmentCommands
        };
        await database.TxMerger.Enqueue(cmd);

        _document.ChangeVector = cmd.PutResult.ChangeVector;
        return cmd.PutResult.Id;
    }

    /// <summary>
    /// The snapshot froze the conversation with the previous turn written and this one not yet started,
    /// so the point it restores sits right after the last message of the previous turn, and that message
    /// carries the token. Written here rather than when the turn is persisted: trimming happens in
    /// between, and it copies the messages into a history document - a token added after that copy
    /// would be missing from it, which both loses the token when the message is trimmed away and
    /// leaves two different copies of a message that stays, which the transcript then shows twice.
    /// A later snapshot of the same point replaces an earlier one: it is the more accurate of the two.
    /// </summary>
    private void PutTheSnapshotOnTheLastMessageBeforeTheTurn()
    {
        if (_snapshotToken == null || _lastMessageBeforeTheTurn == null)
            return;

        _lastMessageBeforeTheTurn.Modifications ??= new DynamicJsonValue(_lastMessageBeforeTheTurn);
        _lastMessageBeforeTheTurn.Modifications[ChatCompletionClient.Constants.ResponseFields.SnapshotToken] = _snapshotToken;
    }

    private async Task<string> GetDocumentIdAsync()
    {
        var id = _conversationId;
        if (id[^1] == '|')
        {
            var r = await server.GenerateClusterIdentityAsync(id, database.IdentityPartsSeparator, database.Name, _raftId ?? Guid.NewGuid().ToString());
            id = r.ClusterId;
        }

        return database.DocumentsStorage.DocumentPut.BuildDocumentId(id, database.DocumentsStorage.GenerateNextEtag(), out _);
    }

    private async Task<bool> TryHandleActionResponsesAsync(JsonOperationContext context, CancellationToken token)
    {
        if (_cancelPendingActionTools)
        {
            var cancelledActionResponses = new List<AiAgentActionResponse>();
            foreach (var actionCall in _document.OpenActionCalls)
            {
                var id = actionCall.Key;
                cancelledActionResponses.Add(new AiAgentActionResponse
                {
                    ToolId = id,
                    Content = "This action was canceled by the user"
                });
            }

            context.ReadObject(new DynamicJsonValue()
                {
                    ["array"] = new DynamicJsonArray(cancelledActionResponses.Select(x => x.ToJson()))
                }, "ai-agent/action-responses")
                .TryGet("array", out BlittableJsonReaderArray actionResponses);
            _request.ActionResponses = actionResponses;
        }

        var hasActionResponse = _request.ActionResponses is { Length: > 0 } ;
        var hasUserPrompt = RequestBody.HasUserPrompt(_request.Content) ||
                            _request.ArtificialActions is { Length: > 0 } || // equivalent to user prompt, since it is both tool & response in one shot
                            _request.Attachments is { Count: > 0 }; // Attachments-only request counts as enough "user input" (no text prompt required) to advance with the conversation.

        if (hasActionResponse && hasUserPrompt && _cancelPendingActionTools == false)
            throw new InvalidOperationException($"Cannot have a conversation '{_conversationId}' with open action calls and user prompt.");

        Dictionary<string, SubAgentActionResponse> subAgentsActions = null;

        if (_request.ActionResponses != null)
        {
            foreach (BlittableJsonReaderObject tool in _request.ActionResponses)
            {
                var t = JsonDeserializationClient.ActionResponse(tool);
                var split = t.ToolId.Split('$', 2); // split by first '$'
                var rootToolId = split[0];

                if (_document.OpenActionCalls.TryGetValue(rootToolId, out var action) == false)
                    throw new InvalidOperationException($"{rootToolId} is an unknown action ID for conversation '{_conversationId}'");

                if (action.IsInternalToolCall())
                {
                    continue;
                }

                if (action.SubConversationId == null)
                {
                    if (_document.OpenActionCalls.Remove(t.ToolId) == false)
                        throw new InvalidOperationException($"{t.ToolId} is an unknown action ID for conversation '{_conversationId}'");

                    _document.AddMessage(context, context.ReadObject(
                        new DynamicJsonValue
                        {
                            [ChatCompletionClient.Constants.ResponseFields.ToolCallId] = t.ToolId,
                            [ChatCompletionClient.Constants.ResponseFields.Role] = ChatCompletionClient.Constants.RequestFields.RoleToolValue,
                            [ChatCompletionClient.Constants.ResponseFields.Content] = t.Content
                        },
                        "user/tool"), usage: null);
                }
                else
                {
                    subAgentsActions ??= new Dictionary<string, SubAgentActionResponse>();

                    // Aggregate sub-agent responses per root tool call (one group per sub-agent call).
                    var subAgent = GetOrAddSubAgentsActionResponses(subAgentsActions, action, rootToolId); // get or add from subAgentsActions

                    if (_cancelPendingActionTools)
                    {
                        continue;
                    }

                    var childToolId = split[1];
                    Debug.Assert(action.Type == AiAgentActionRequestType.SubAgent, "action.Type != AiAgentActionRequestType.SubAgent");

                    subAgent.Responses.Add(new AiAgentActionResponse
                    {
                        ToolId = childToolId, // sub call ID
                        Content = t.Content,
                    });
                }
            }

            await HandleSubAgentCallsAsync(context, subAgentsActions, token);
        }

        if (_request.ArtificialActions != null)
        {
            foreach (BlittableJsonReaderObject tool in _request.ArtificialActions)
            {
                var t = JsonDeserializationClient.AiAgentArtificialAction(tool);
                t.Validate();

                string id = Guid.NewGuid().ToString("N");
                _document.AddArtificialToolCall(context, [new AiToolCall(id, t.ToolId, "{}")]);
                _document.AddToolResponse(context, id, t.Content);
            }
        }

        if (_document.OpenActionCalls.Any(x => x.Value.Type != AiAgentActionRequestType.SubAgent) || _childUserCalls.Count > 0)
        {
            Debug.Assert(_document.OpenActionCalls.Any(x => x.Value.Type == AiAgentActionRequestType.SubAgent) == _childUserCalls.Count > 0,
                "_document.OpenActionCalls.Any(x => x.Value.Type == AiAgentActionRequestType.SubAgent) != _childUserCalls.Count > 0");
           
            foreach (var openCall in _document.OpenActionCalls.Values)
            {
                if (openCall.IsInternalToolCall() == false)
                {
                    // We have pending tool-call results from the user;
                    // skip reduction - persist the document now without history,
                    // ensuring we can recover if TalkAsync fails.
                    await TryPersistAsync(context, historyDocs: null);
                    return false;
                }
            }
            HandleInternalSystemActions(context, _document.OpenActionCalls.Values.ToList(), token);
        }

        if (hasActionResponse == false && hasUserPrompt == false && _request.Attachments == null)
            throw new InvalidOperationException($"Cannot have a conversation '{_conversationId}' without open action calls or user prompt.");

        if (RequestBody.HasUserPrompt(_request.Content))
        {
            _document.AddMessage(context, context.ReadObject(new DynamicJsonValue
            {
                [ChatCompletionClient.Constants.ResponseFields.Role] = ChatCompletionClient.Constants.RequestFields.RoleUserValue,
                [ChatCompletionClient.Constants.ResponseFields.Content] = _request.Content
            }, "user/msg"), usage: null);
        }

        return true;
    }

    private string GetToolResultContent(BlittableJsonReaderArray result)
    {
        using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out JsonOperationContext clone))
        {
            RemoveNonEssentialFieldsFromMetadata(result);
            return result.Clone(clone).ToString();
        }
    }

    private async Task<int> ExecuteSubAgentAndQueryRequestsAsync(JsonOperationContext context, Dictionary<string, List<(AiToolCall Call, DynamicJsonValue Req)>> reqs, CancellationToken token)
    {
        List<Task<SubConversationResult>> tasks = [];
        foreach (var (conversationId, conversationReqs) in reqs)
        {
            if (conversationId != QueryVirtualSubConversationId)
                _document.SubConversationIds.Add(conversationId);
            tasks.Add(ExecuteSingleSubConversationToolCallsAsync(conversationId, conversationReqs, token));
        }

        try
        {
            await Task.WhenAll(tasks);
        }
        catch
        {
            // explicitly ignoring this, since we'll handle the error after this
        }

        List<Exception> exceptions = new();
        var toolsIterations = 0;
        foreach (var t in tasks)
        {
            try
            {
                var r = await t;
                toolsIterations += r.ToolsIterations;
                using (r.Disposable)
                {
                    ProcessSubConversationResult(context, r);
                }
            }
            catch (Exception ex)
            {
                exceptions.Add(ex);
            }
        }

        if (exceptions.Count > 0)
            throw new AggregateException(exceptions).ExtractSingleInnerException();

        _document.RemainingToolIterations = int.Max(_document.RemainingToolIterations - toolsIterations, 0);
        return toolsIterations;
    }

    protected virtual void ProcessSubConversationResult(JsonOperationContext context, SubConversationResult r)
    {
        foreach (var m in r.Messages)
        {
            _document.AddMessage(context, m.Clone(context), usage: null);
        }

        foreach (var callId in r.OpenToolCallsToRemove)
        {
            _document.OpenActionCalls.Remove(callId, out _);
        }

        foreach (var (key, value) in r.ChildUserCalls)
        {
            AddChildrenUserCall(_childUserCalls, key, value);
            _document.Messages.Add(context.ReadObject(
                new DynamicJsonValue
                {
                    [ChatCompletionClient.Constants.ResponseFields.Role] = ChatCompletionClient.Constants.RequestFields.RoleInternalValue,
                    [ChatCompletionClient.Constants.ResponseFields.Type] = "sub-agent-action-call",
                    [ChatCompletionClient.Constants.ResponseFields.Content] = $"[sub-agent called action-tool '{value.Name}']",
                    [ChatCompletionClient.Constants.ResponseFields.ToolName] = value.Name,
                    [ChatCompletionClient.Constants.ResponseFields.SubConversationId] = value.SubConversationId,
                }, "tool-call/sub-agent-action-tool"));
        }
    }

    private async Task<SubConversationResult> ExecuteSingleSubConversationToolCallsAsync(string conversationId, List<(AiToolCall Call, DynamicJsonValue Req)> requests, CancellationToken token)
    {
        IDisposable disposable = null;

        try
        {
            disposable = database.DocumentsStorage.ContextPool.AllocateOperationContext(out JsonOperationContext context);

            var result = new SubConversationResult(disposable);

            await foreach (var (getRequestResult, i) in ExecuteMultiRequestsAsync(context, new DynamicJsonArray(requests.Select(x => x.Req)), token))
            {
                var currentCall = requests[i].Call;
                var toolCall = FindToolFrom(_configuration, currentCall.Name);
                if (toolCall == null)
                    throw new InvalidOperationException($"Ai-Agent has no tool in name '{currentCall.Name}'");

                switch (toolCall)
                {
                    case AiAgentToolSubAgent:
                        try
                        {
                            var subAgentResult = getRequestResult.Invoke();
                            if (TryCloseSubAgentCall(context, conversationId, subAgentResult, currentCall, result) == false)
                                return result;
                        }
                        catch (MissingAiAgentParameterException)
                        {
                            // Missing parameter detected in sub-agent execution
                            throw;
                        }
                        catch (QueryToolFailedException)
                        {
                            // A query tool failed inside the sub-agent (e.g. a non-existing index) - surface it to the user
                            throw;
                        }
                        catch (Exception e)
                        {
                            result.Messages.Add(context.ReadObject(
                                    new DynamicJsonValue
                                    {
                                        [ChatCompletionClient.Constants.ResponseFields.ToolCallId] = currentCall.Id,
                                        [ChatCompletionClient.Constants.ResponseFields.Role] = ChatCompletionClient.Constants.RequestFields.RoleToolValue,
                                        [ChatCompletionClient.Constants.ResponseFields.Content] = "Error has been occurred during the tool call execution: " + AiConversation.AiActionContext<object>.CreateErrorMessageForLlm(e),
                                        [ChatCompletionClient.Constants.ResponseFields.SubConversationId] = conversationId,
                                    }, "tool-call/response"));
                            result.OpenToolCallsToRemove.Add(currentCall.Id);
                        }
                        break;
                    case AiAgentToolQuery:
                    {
                        BlittableJsonReaderObject requestResult;
                        try
                        {
                            requestResult = getRequestResult.Invoke();
                        }
                        catch (Exception e)
                        {
                            // Wrap query failures (e.g. a non-existing index) so they propagate to the user instead of being swallowed into a tool message.
                            throw new QueryToolFailedException($"Query tool '{currentCall.Name}' failed to execute. (Query - Id: {currentCall.Id})", e);
                        }

                        if (requestResult.TryGet(nameof(QueryResult.Results), out BlittableJsonReaderArray queryResult) is false)
                            throw new InvalidOperationException($"Query output is missing the '{nameof(QueryResult.Results)}' field. (Query - Id: {currentCall.Id}, Name: {currentCall.Name})");

                        result.Messages.Add(context.ReadObject(
                            new DynamicJsonValue
                            {
                                [ChatCompletionClient.Constants.ResponseFields.ToolCallId] = currentCall.Id,
                                [ChatCompletionClient.Constants.ResponseFields.Role] = ChatCompletionClient.Constants.RequestFields.RoleToolValue,
                                [ChatCompletionClient.Constants.ResponseFields.Content] = GetToolResultContent(queryResult)
                            }, "tool-call/response"));
                        break;
                    }
                    default:
                        throw new InvalidOperationException(
                            $"Type mismatch for tool '{currentCall.Name}' in sub-conversation '{conversationId}'. " +
                            $"Expected type: '{nameof(AiAgentToolSubAgent)}' or '{nameof(AiAgentToolQuery)}', Actual type: '{toolCall.GetType().Name}'.");
                }
            }

            return result;
        }
        catch
        {
            disposable?.Dispose();
            throw;
        }
    }

    private async IAsyncEnumerable<(Func<BlittableJsonReaderObject>, int)> ExecuteMultiRequestsAsync(JsonOperationContext context, DynamicJsonArray reqs, [EnumeratorCancellation] CancellationToken token)
    {
        var multiGetHandler = new MultiGetHandler();
        multiGetHandler.Init(new RequestHandlerContext
        {
            Database = database,
            RavenServer = server.Server,
            HttpContext = new DefaultHttpContext()
            {
                RequestAborted = token
            }
        });

        multiGetHandler.HttpContext.Features.Set<IHttpAuthenticationFeature>(Authentication);

        using (var reqsBlittable = context.ReadObject(new DynamicJsonValue { ["Requests"] = reqs }, "ai-agent/multi-query"))
        using (var handler = new MultiGetHandlerProcessorForPost(multiGetHandler))
        using (var memoryStream = RecyclableMemoryStreamFactory.GetRecyclableStream())
        {
            token.ThrowIfCancellationRequested();
            await handler.ExecuteMultiGetAsync(context, reqsBlittable, memoryStream);
            memoryStream.Position = 0;
            using var resp = context.Sync.ReadForMemory(memoryStream, "query/response");
            if (resp.TryGet("Results", out BlittableJsonReaderArray results) is false)
                throw new InvalidOperationException("Missing Results from multi-get reply");

            for (int i = 0; i < results.Length; i++)
            {
                var response = (BlittableJsonReaderObject)results[i];
                if (response.TryGet(nameof(GetResponse.StatusCode), out int statusCode) == false)
                    throw new InvalidOperationException("Missing status code");

                response.TryGet(nameof(GetResponse.Result), out BlittableJsonReaderObject requestResult);
                if (statusCode == 200 && requestResult == null)
                    throw new InvalidOperationException("Missing Result from query request output");

                var index = i;
                yield return (() =>
                {
                    if (statusCode != 200)
                    {
                        if (requestResult != null)
                            throw ExceptionDispatcher.Get(requestResult, (HttpStatusCode)statusCode);

                        // Failed sub-request with no body (e.g. query against a non-existing index -> 404).
                        // Synthesize a schema to surface the real failure instead of dereferencing a null result.
                        var (requestUrl, request) = GetRequestAndUrl(context, reqs, index);
                        var msg = $"The request to '{requestUrl}' failed with status code {statusCode} and returned an empty response body. Request: {request}";

                        var schema = new ExceptionDispatcher.ExceptionSchema
                        {
                            Url = requestUrl,
                            Type = typeof(RavenException).FullName,
                            Message = msg,
                            Error = msg
                        };
                        throw ExceptionDispatcher.Get(schema, (HttpStatusCode)statusCode);
                    }
                    return requestResult;
                }, i);
            }
        }
    }

    private static (string Url, string Request) GetRequestAndUrl(JsonOperationContext context, DynamicJsonArray reqs, int index)
    {
        var request = reqs.Items[index] as DynamicJsonValue;
        var reqBjro = context.ReadObject(request, "ai-agent/failed-request");
        reqBjro.TryGet(nameof(GetRequest.Url), out string url);
        return (url, reqBjro.ToString());
    }

    public async Task<AiInternalConversationResult> HandleRequestAsync(
        DocumentsOperationContext context,
        CancellationToken token)
    {
        await InitializeDocumentAsync(context, token);

        if (await TryHandleActionResponsesAsync(context, token) is false)
            return AiInternalConversationResult.Default;

        await CreateSnapshotIfRequiredAsync();

        return await TalkAsync(context, token: token);
    }

    public async Task<AiInternalConversationResult> HandleStreamingRequestAsync(
        DocumentsOperationContext context,
        Stream outputStream,
        string streamPropertyPath,
        CancellationToken token)
    {
        await InitializeDocumentAsync(context, token);

        if (await TryHandleActionResponsesAsync(context, token) is false)
            return AiInternalConversationResult.Default;

        await CreateSnapshotIfRequiredAsync();

        await using var writer = new AsyncBlittableJsonTextWriter(context, outputStream);
        return await StreamingTalkAsync(context, streamPropertyPath, async (data) =>
        {
            using LazyStringValue s = context.GetLazyString(data.Span, longLived: false);
            writer.WriteString(s);
            writer.WriteRawString("\r\n"u8);
            await writer.FlushAsync(token);
        }, token: token);
    }

    private async Task ResolveDeferredAttachmentsAsync(List<AiAttachment> attachments, CancellationToken token)
    {
        if (attachments == null)
            return;

        var remote = database.DocumentsStorage.AttachmentsStorage.RemoteAttachmentsStorage;

        foreach (var attachment in attachments)
        {
            if (attachment.Source == AiAttachmentSource.Deferred)
            {
                var sw = Stopwatch.StartNew();
                // Resolve the attachment data asynchronously
                attachment.Data = await remote.GetAttachmentDataAsBase64Async(attachment.RemoteStorageId, attachment.Data, attachment.Type, token);
                attachment.DownloadDurationInMs = sw.ElapsedMilliseconds;
                attachment.Source = AiAttachmentSource.FromAttachment;
            }
        }
    }

    private static readonly string SummarizationOutputSchema = ChatCompletionClient.GetSchemaFromSampleObject(JsonConvert.SerializeObject(new SummarizationSampleObject()));

    private class SummarizationSampleObject
    {
        public string Answer = "Summary of the following chat messages history";
    }

    public virtual DynamicJsonValue GetConversationResponse(JsonOperationContext context, object response, int toolsIterations)
    {
        var result = new DynamicJsonValue
        {
            [nameof(ConversationResult<object>.ConversationId)] = _conversationId,
            [nameof(ConversationResult<object>.ChangeVector)] = _document.ChangeVector,
            [nameof(ConversationResult<object>.Response)] = response,
            [nameof(ConversationResult<object>.ActionRequests)] = new DynamicJsonArray(GetUserActions()),
            [nameof(ConversationResult<object>.TotalUsage)] = _document.TotalUsage.ToJson(),
            [nameof(ConversationResult<object>.Usage)] = _document.CurrentUsage.ToJson(),
            [nameof(ConversationResult<object>.Elapsed)] = _elapsed,
            [nameof(ConversationResult<object>.ToolsIterations)] = toolsIterations
        };

        if (_snapshotToken != null)
            result[nameof(ConversationResult<object>.SnapshotToken)] = _snapshotToken;

        return result;
    }

    private IEnumerable<DynamicJsonValue> GetUserActions()
    {
        foreach (var action in _childUserCalls)
        {
            action.Value.ToolId = $"{action.Value.ToolId}${action.Key}";
            yield return action.Value.ToJson();
        }

        foreach (var action in _document.OpenActionCalls)
        {
            if (action.Value.IsInternalToolCall())
                continue;

            if (action.Value.Type == AiAgentActionRequestType.SubAgent)
                continue;

            // replace with the actual tool call ID
            // for non-sub-agent user actions, it is identical
            action.Value.ToolId = action.Key;
            yield return action.Value.ToJson();
        }
    }
}
