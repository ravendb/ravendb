using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using JetBrains.Annotations;
using Raven.Client;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Exceptions;
using Raven.Client.Json.Serialization;
using Raven.Server.Documents.AI;
using Raven.Server.NotificationCenter.Notifications.Details;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.Handlers.AI.Agents;

public partial class ConversationDocument([NotNull] string agent, BlittableJsonReaderObject parameters)
{
    public const string SubAgentUserPromptKey = "subAgentUserPrompt";

    public string Agent = agent;

    public BlittableJsonReaderObject Parameters = parameters;
    public MessagesList Messages { get; private set; } = new();
    public List<string> LinkedConversations = [];

    public Dictionary<string, AiAgentActionRequest> OpenActionCalls = [];
    public AiUsage TotalUsage = new AiUsage();
    public AiUsage CurrentUsage = new AiUsage();
    public string ChangeVector;
    public string Id;

    public DateTime LastMessageAt;

    /// <summary>
    /// Kept on the document rather than read off the live messages: trimming takes them from the
    /// front and a summary replaces them outright, and a copy kept in history still carries the number.
    /// </summary>
    public long LastMessageSeq;

    public DateTime CreatedAt = DateTime.UtcNow;
    public TimeSpan? Expires;

    public int RemainingToolIterations;

    public bool Debug;

    /// <summary>
    /// Settled when the conversation is created: a turn cannot start taking points halfway, nor stop.
    /// </summary>
    public bool SnapshotEachTurn;

    public HashSet<string> SubConversationIds = new (StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// The revision of each sub-conversation as this conversation was last written, by the key a
    /// snapshot token names it with. A sub-conversation is written by its own turn, inside this one,
    /// so the state a question finds can only be frozen by the request before it - and recorded here,
    /// because the revisions of a document are no record of this conversation's turns: a revisions
    /// configuration adds to them, and a rewind leaves behind the ones it discarded.
    /// </summary>
    public Dictionary<string, string> SubConversationRevisions = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// The agent's parameters that go to the model, the conversation's own among them. One the agent
    /// declares to be sent and the conversation was not given is missing, and the conversation cannot run.
    /// </summary>
    private List<AiAgentParameter> TheParametersTheModelIsToldAbout(AiAgentConfiguration configuration)
    {
        List<AiAgentParameter> modelParameters = [];
        var configParams = configuration.Parameters ?? [];

        foreach (var p in configParams)
        {
            // Skip parameters that should not be sent to the model
            if (p.SendToModel == false)
                continue;

            if (Parameters == null || Parameters.TryGet(p.Name, out object value) == false)
                throw new MissingAiAgentParameterException($"Parameter '{p.Name}' is missing.");

            var param = ConversationHandler.GetAiConversationParameter(p.Name, value);
            if (param.SendToModel)
                modelParameters.Add(p);
        }

        // Additional Parameters (that are not defined in the configuration, but still should be sent to the model)
        if (Parameters != null)
        {
            foreach (var paramName in Parameters.GetPropertyNames())
            {
                if (configParams.Any(p => p.Name == paramName))
                    continue;

                var param = ConversationHandler.GetAiConversationParameter(paramName, Parameters[paramName]);
                if (param.SendToModel)
                    modelParameters.Add(new AiAgentParameter(paramName));
            }
        }

        return modelParameters;
    }

    /// <summary>
    /// The system prompt as the agent reads now, with the description of the parameters the model is
    /// told about. A conversation is given it when it is created and again when it is summarised, so
    /// an agent whose prompt was edited reaches the conversations already under way.
    /// </summary>
    private string TheSystemPrompt(AiAgentConfiguration configuration, List<AiAgentParameter> modelParameters)
    {
        var promptMessage = configuration.SystemPrompt;
        if (TryCreateParameterDescriptionMessage(modelParameters, out string message))
            promptMessage += "\n" + message;

        return promptMessage;
    }

    /// <summary>
    /// Rewrites what the conversation opens with from the agent as it reads now, keeping the numbers
    /// and the dates those messages were given. The prompt says which parameters the model is told
    /// about and the block below it says what they are, so they are rewritten together: an agent that
    /// stops sending a parameter has to stop sending its value, not only its description.
    /// </summary>
    public void RefreshTheOpening(JsonOperationContext context, AiAgentConfiguration configuration)
    {
        if (Messages.Count == 0)
            return;

        var modelParameters = TheParametersTheModelIsToldAbout(configuration);

        var systemPrompt = Messages[0];
        systemPrompt.Modifications ??= new DynamicJsonValue(systemPrompt);
        systemPrompt.Modifications[ChatCompletionClient.Constants.RequestFields.Content] = TheSystemPrompt(configuration, modelParameters);

        Messages[0] = context.ReadObject(systemPrompt, "system/msg");

        var theBlockOfParameters = Messages.Count > 1 && IsTheUsers(Messages[1]) && OpensTheConversation(Messages[1]) ? 1 : -1;

        if (theBlockOfParameters < 0)
        {
            // a conversation that opened without a block does not grow one: the numbers and dates the
            // opening was given are spent, and a block written now would carry the moment it was
            // written - after everything the opening holds, and after the question a rewind to the
            // conversation's first question brings back
            return;
        }

        if (modelParameters.Count == 0)
        {
            // nothing to tell the model any more: the block goes, and the gap it leaves in the numbers
            // is the kind trimming leaves anyway
            Messages.RemoveAt(theBlockOfParameters);
            return;
        }

        var block = Messages[theBlockOfParameters];
        block.Modifications ??= new DynamicJsonValue(block);
        block.Modifications[ChatCompletionClient.Constants.RequestFields.Content] = ParametersToString(modelParameters);

        Messages[theBlockOfParameters] = context.ReadObject(block, "system/msg");
    }

    public void Initialize(JsonOperationContext context, AiAgentConfiguration configuration, int maxModelIterationsPerCall)
    {
        if (Messages.Count > 0)
            throw new InvalidOperationException("conversation document is already initialized. Cannot re-initialize.");

        var modelParameters = TheParametersTheModelIsToldAbout(configuration);

        AddMessage(context, context.ReadObject(new DynamicJsonValue
        {
            [ChatCompletionClient.Constants.RequestFields.Role] = ChatCompletionClient.Constants.RequestFields.RoleSystemValue,
            [ChatCompletionClient.Constants.RequestFields.Content] = TheSystemPrompt(configuration, modelParameters)
        }, "system/msg"), usage: null);

        if (modelParameters.Count > 0)
        {
            AddMessage(context, context.ReadObject(new DynamicJsonValue
            {
                [ChatCompletionClient.Constants.RequestFields.Role] = ChatCompletionClient.Constants.RequestFields.RoleUserValue,
                [ChatCompletionClient.Constants.RequestFields.Content] = ParametersToString(modelParameters),
                [OpeningProperty] = true
            }, "system/msg"), usage: null);
        }

        RemainingToolIterations = maxModelIterationsPerCall;
    }

    public List<AiToolCall> InitialOperations(JsonOperationContext context, AiAgentConfiguration configuration)
    {
        List<AiToolCall> result = null;

        foreach (AiAgentToolQuery query in configuration.Queries ?? [])
        {
            if (query.ShouldAddToInitialContext() == false)
                continue;

            result ??= [];
            result.Add(new AiToolCall(Guid.NewGuid().ToString("N"), query.Name, "{}"));
        }

        if (result is null)
            return null;

        // here we generate artificial tools calls, so the model will have a better grasp
        // of what information we are actually giving it
        AddArtificialToolCall(context, result);

        return result;
    }

    public void AddToolResponse(JsonOperationContext context, string toolId, string content)
    {
        AddMessage(context, context.ReadObject(
            new DynamicJsonValue
            {
                ["tool_call_id"] = toolId,
                ["role"] = "tool",
                ["content"] = content
            },
            "user/tool"), usage: null);
    }

    public void AddArtificialToolCall(JsonOperationContext context, List<AiToolCall> result)
    {
        var tools = new DynamicJsonArray();
        foreach (AiToolCall call in result)
        {
            tools.Add(new DynamicJsonValue
            {
                [ChatCompletionClient.Constants.ResponseFields.Id] = call.Id,
                [ChatCompletionClient.Constants.ResponseFields.Type] = ChatCompletionClient.Constants.ResponseFields.Function,
                [ChatCompletionClient.Constants.ResponseFields.Function] = new DynamicJsonValue
                {
                    [ChatCompletionClient.Constants.ResponseFields.Name] = call.Name,
                    [ChatCompletionClient.Constants.ResponseFields.Arguments] = call.Arguments
                }
            });
        }

        AddMessage(context, context.ReadObject(new DynamicJsonValue
        {
            [ChatCompletionClient.Constants.RequestFields.Role] = ChatCompletionClient.Constants.RequestFields.RoleAssistantValue,
            [ChatCompletionClient.Constants.ResponseFields.ToolCalls] = tools
        }, "tools/msg"), usage: null);
    }

    private string ParametersToString(List<AiAgentParameter> parameters)
    {
        var sb = new StringBuilder("AI Agent Parameters:\n");
        foreach (var parameter in parameters)
        {
            var value = ConversationHandler.GetAiConversationParameter(parameter.Name, Parameters[parameter.Name]).Value;
            sb.AppendLine($"{parameter.Name} = {value?.ToString() ?? "null"}");
        }

        return sb.ToString();
    }

    /// <summary>
    /// Counts what the agent ran before the conversation was asked anything as part of its opening:
    /// trimming leaves the opening alone, and a rewind to the first question comes back to it.
    /// </summary>
    public void TheOpeningGoesOnFrom(JsonOperationContext context, int index)
    {
        for (var i = index; i < Messages.Count; i++)
        {
            var message = Messages[i];
            message.Modifications ??= new DynamicJsonValue(message);
            message.Modifications[OpeningProperty] = true;

            // written now rather than left pending: trimming reads the flag off the message, and it
            // can run before the turn that adds these is written
            Messages[i] = context.ReadObject(message, "opening/msg");
        }
    }

    /// <summary>
    /// The index after what the conversation opens with: its system prompt, the block describing the
    /// parameters the model is told about, and whatever the agent ran before it was asked anything.
    /// </summary>
    public static int WhereTheOpeningEnds(MessagesList messages)
    {
        var afterTheOpening = messages.Count == 0 ? 0 : 1;
        while (afterTheOpening < messages.Count && OpensTheConversation(messages[afterTheOpening]))
            afterTheOpening++;

        return afterTheOpening;
    }

    public void KeepOnlyTheOpening()
    {
        var afterTheOpening = WhereTheOpeningEnds(Messages);
        Messages.RemoveRange(afterTheOpening, Messages.Count - afterTheOpening);
    }

    /// <summary>
    /// Back to where the conversation's first question was asked, which is everything standing before
    /// it: what the agent opens with, and whatever initial context it ran. The one state no revision
    /// holds, which is why trimming is not allowed to take the opening away.
    /// </summary>
    public void TakeBackToTheOpening(long seq)
    {
        var afterTheOpening = 0;
        while (afterTheOpening < Messages.Count &&
               (Messages[afterTheOpening].TryGet(SeqProperty, out long messageSeq) == false || messageSeq < seq))
        {
            afterTheOpening++;
        }

        if (afterTheOpening == 0)
        {
            throw new BadRequestException(
                $"Message {seq} is the first conversation '{Id}' holds, so nothing stands before it: what comes back " +
                "at a conversation's first question is the opening it was created with, and there is none here.");
        }

        Messages.RemoveRange(afterTheOpening, Messages.Count - afterTheOpening);

        // history documents are written by trimming, which happens inside a turn: at the opening the
        // conversation had none, and leaving them named would read the cut messages back in
        LinkedConversations.Clear();
        OpenActionCalls.Clear();
        SubConversationIds.Clear();
        SubConversationRevisions.Clear();
        CurrentUsage = new AiUsage();

        // nothing was asked of a model to arrive at the opening, and the conversation stands at the
        // moment its last opening message was written - a reader is told what the state was, not what
        // the conversation went on to spend
        TotalUsage = new AiUsage();
        if (Messages[^1].TryGet(DateProperty, out DateTime theOpeningEndedAt))
            LastMessageAt = theOpeningEndedAt;
    }

    public static bool IsTheUsers(BlittableJsonReaderObject message)
    {
        return message.TryGet(ChatCompletionClient.Constants.RequestFields.Role, out string role) &&
               role == ChatCompletionClient.Constants.RequestFields.RoleUserValue;
    }

    public static bool OpensTheConversation(BlittableJsonReaderObject message)
    {
        return message.TryGet(OpeningProperty, out bool opening) && opening;
    }

    public void EnsureInitialized()
    {
        if (Messages.Count == 0)
            throw new InvalidOperationException("conversation document is not initialized. Call Initialize() first.");
    }

    public BlittableJsonReaderObject ToBlittable(JsonOperationContext context)
    {
        var metadata = new DynamicJsonValue
        {
            [Constants.Documents.Metadata.Collection] = Constants.Documents.Collections.AiAgentConversationCollection,
        };

        if (Expires.HasValue)
        {
            metadata[Constants.Documents.Metadata.Expires] = DateTime.UtcNow.Add(Expires.Value);
        }

        var conversation = ToJson();
        conversation[Constants.Documents.Metadata.Key] = metadata;

        return context.ReadObject(conversation, "create-conversion");
    }

    public BlittableJsonReaderObject ToHistoryBlittable(JsonOperationContext context, AiAgentConfiguration configuration, TimeSpan? expiration = null)
    {
        var metadata = new DynamicJsonValue
        {
            [Constants.Documents.Metadata.Collection] = Constants.Documents.Collections.AiAgentConversationHistoryCollection,
        };

        if (expiration.HasValue)
        {
            metadata[Constants.Documents.Metadata.Expires] = DateTime.UtcNow.Add(expiration.Value);
        }

        var conversation = ToJson();

        conversation[Constants.Documents.Metadata.Key] = metadata;
        conversation[nameof(LinkedConversations)] = new DynamicJsonArray
        {
            Id
        };
        return context.ReadObject(conversation, "create-conversion");
    }

    public DynamicJsonValue ToJson()
    {
        var json = new DynamicJsonValue
        {
            [nameof(Agent)] = Agent,
            [nameof(Parameters)] = Parameters,
            [nameof(Messages)] = Messages.AsSerializable(),
            [nameof(LinkedConversations)] = LinkedConversations,
            [nameof(TotalUsage)] = TotalUsage.ToJson(),
            [nameof(OpenActionCalls)] = DynamicJsonValue.Convert(OpenActionCalls),
            [nameof(LastMessageAt)] = LastMessageAt,
            [nameof(LastMessageSeq)] = LastMessageSeq,
            [nameof(CreatedAt)] = CreatedAt,
            [nameof(Expires)] = Expires,
            [nameof(CurrentUsage)] = CurrentUsage,
            [nameof(RemainingToolIterations)] = RemainingToolIterations,
            [nameof(SubConversationIds)] = new DynamicJsonArray(SubConversationIds)
        };

        // a conversation with no sub-conversations records none, and that is most of them: the field
        // is written only where it says something
        if (SubConversationRevisions.Count > 0)
            json[nameof(SubConversationRevisions)] = DynamicJsonValue.Convert(SubConversationRevisions);

        if (Debug)
            json[nameof(Debug)] = true;

        if (SnapshotEachTurn)
            json[nameof(SnapshotEachTurn)] = true;

        return json;
    }

    public const string DateProperty = "date";
    public const string SeqProperty = "seq";

    /// <summary>
    /// On what the conversation opens with: the block of the agent's parameters, and whatever the
    /// agent ran before it was asked anything. On the parameters block it is also what keeps a rewind
    /// from taking it for a question, that being the one opening message of the user's role.
    /// </summary>
    public const string OpeningProperty = "opening";
    public const string UsageProperty = "usage";
    public const string SummaryProperty = "summary";
    public const string OutputSchemaProperty = "output_schema";

    public void AddMessage(JsonOperationContext context, BlittableJsonReaderObject msg, AiUsage usage, bool isNoSchema = false)
    {
        var currentDate = DateTime.UtcNow;
        if (currentDate <= LastMessageAt)
            currentDate = LastMessageAt.AddTicks(1);

        msg.Modifications ??= new DynamicJsonValue(msg);
        msg.Modifications[DateProperty] = currentDate;
        msg.Modifications[SeqProperty] = ++LastMessageSeq;
        if (usage != null)
            msg.Modifications[UsageProperty] = usage.ToJson();
        if (isNoSchema)
            msg.Modifications[OutputSchemaProperty] = "none";
        Messages.Add(msg);
        LastMessageAt = currentDate;
    }

    public static ConversationDocument ToDocument(string id, BlittableJsonReaderObject document, int maxModelIterationsPerCall, bool cloneMessages = true)
    {
        if (document.TryGet(nameof(Agent), out string agent) == false)
            throw new ArgumentException($"Missing Agent in '{id}' conversation document");
        if (document.TryGet(nameof(Parameters), out BlittableJsonReaderObject parameters) == false)
            throw new ArgumentException($"Missing Parameters in '{id}' conversation document");
        if (document.TryGet(nameof(Messages), out BlittableJsonReaderArray messages) == false)
            throw new ArgumentException($"Missing Messages in '{id}' conversation document");
        if (document.TryGet(nameof(LinkedConversations), out BlittableJsonReaderArray historyDocs) == false)
            throw new ArgumentException($"Missing HistoryDocuments in '{id}' conversation document");
        if (document.TryGet(nameof(TotalUsage), out BlittableJsonReaderObject usage) == false)
            throw new ArgumentException($"AI Usage in '{id}' conversation document");
        if (document.TryGet(nameof(OpenActionCalls), out BlittableJsonReaderObject openToolCalls) == false)
            throw new ArgumentException($"Missing Open Tool Calls in '{id}' conversation document");
        if (document.TryGet(nameof(LastMessageAt), out DateTime lastMessageAt) == false)
            throw new ArgumentException($"Missing LastMessageAt in '{id}' conversation document");
        document.TryGet(nameof(LastMessageSeq), out long lastMessageSeq);
        if (document.TryGet(nameof(CreatedAt), out DateTime createAt) == false)
            throw new ArgumentException($"Missing CreatedAt in '{id}' conversation document");
        if (document.TryGet(nameof(Expires), out TimeSpan? expires) == false)
            throw new ArgumentException($"Missing Expires in '{id}' conversation document");
        if (document.TryGet(nameof(RemainingToolIterations), out int remainingToolIterations) == false)
            remainingToolIterations = maxModelIterationsPerCall;

        document.TryGet(nameof(Debug), out bool debug);
        document.TryGet(nameof(SnapshotEachTurn), out bool snapshotEachTurn);

        var openTools = new Dictionary<string, AiAgentActionRequest>();
        foreach (var callId in openToolCalls.GetPropertyNames())
        {
            var call = JsonDeserializationClient.ActionRequest(openToolCalls[callId] as BlittableJsonReaderObject);
            openTools.Add(callId, call);
        }

        var conversation = new ConversationDocument(agent, parameters?.CloneOnTheSameContext())
        {
            Id = id,
            Messages = new MessagesList(messages, cloneArray: cloneMessages),
            LinkedConversations = historyDocs.Items.Select(s => s.ToString()).ToList(),
            TotalUsage = JsonDeserializationClient.AiUsage(usage),
            OpenActionCalls = openTools,
            LastMessageAt = lastMessageAt,
            LastMessageSeq = lastMessageSeq,
            CreatedAt = createAt,
            Expires = expires,
            RemainingToolIterations = remainingToolIterations,
            Debug = debug,
            SnapshotEachTurn = snapshotEachTurn
        };

        if (document.TryGet(nameof(CurrentUsage), out BlittableJsonReaderObject currentUsageBlittable))
        {
            conversation.CurrentUsage = JsonDeserializationClient.AiUsage(currentUsageBlittable);
        }

        if (document.TryGet(nameof(SubConversationIds), out BlittableJsonReaderArray subConversationIds))
        {
            conversation.SubConversationIds = subConversationIds.Items.Select(m => ((LazyStringValue)m).ToString(CultureInfo.InvariantCulture)).ToHashSet(StringComparer.OrdinalIgnoreCase);
        }

        if (document.TryGet(nameof(SubConversationRevisions), out BlittableJsonReaderObject subConversationRevisions) && subConversationRevisions != null)
        {
            foreach (var subId in subConversationRevisions.GetPropertyNames())
            {
                if (subConversationRevisions.TryGet(subId, out string revisionKey))
                    conversation.SubConversationRevisions[subId] = revisionKey;
            }
        }

        // Eagerly materialize messages to decouple from the original document's
        // underlying memory, which may be backed by a read transaction that will be
        // disposed before the messages are mutated (AddMessage, RemoveRange, etc.).
        conversation.Messages.Materialize();

        return conversation;
    }

    private static bool TryCreateParameterDescriptionMessage(List<AiAgentParameter> parameters, out string message)
    {
        var hasDescription = false;
        var sb = new StringBuilder();
        sb.AppendLine("\nThe parameters for this conversation are described as follows:");
        foreach (var parameter in parameters)
        {
            if (string.IsNullOrEmpty(parameter.Description))
                continue;

            hasDescription = true;
            sb.AppendLine($"- {parameter.Name}: {parameter.Description}");
        }

        message = sb.ToString();
        return hasDescription;
    }

    public void UpdateUsage(AiUsage usage)
    {
        if (TotalUsage is null)
        {
            TotalUsage = usage;
            return;
        }

        TotalUsage.Add(usage);
    }

    public bool TryGetDetailsOfRecentToolCall(AiAgentConfiguration configuration, out List<ExceededTokenThresholdDetails.ToolCallDetails> toolCalls)
    {
        toolCalls = null;

        var lastMessage = Messages.LastOrDefault();
        if (lastMessage?.TryGet(ChatCompletionClient.Constants.ResponseFields.ToolCalls, out BlittableJsonReaderArray _) == true)
            return false;

        for (var i = Messages.Count - 1; i >= 0; i--)
        {
            var m = Messages[i];

            if (m.TryGet(ChatCompletionClient.Constants.RequestFields.Role, out string role) == false)
            {
                continue;
            }

            switch (role)
            {
                case ChatCompletionClient.Constants.RequestFields.RoleUserValue:
                    return false;

                case ChatCompletionClient.Constants.RequestFields.RoleAssistantValue:
                    if (m.TryGet(ChatCompletionClient.Constants.ResponseFields.ToolCalls, out BlittableJsonReaderArray toolCallsArray))
                    {
                        toolCalls = [];
                        foreach (BlittableJsonReaderObject call in toolCallsArray)
                        {
                            call.TryGet(ChatCompletionClient.Constants.JsonSchemaFields.Id, out string id);
                            call.TryGet(ChatCompletionClient.Constants.JsonSchemaFields.Function, out BlittableJsonReaderObject function);
                            function.TryGet(ChatCompletionClient.Constants.JsonSchemaFields.Name, out string name);
                            function.TryGet(ChatCompletionClient.Constants.JsonSchemaFields.Arguments, out string arguments);

                            ToolType toolType = GetToolType(configuration, name);

                            var tc = new ExceededTokenThresholdDetails.ToolCallDetails
                            {
                                Id = id,
                                Name = name,
                                Type = toolType,
                                Arguments = arguments
                            };

                            if (toolType == ToolType.Query)
                            {
                                var q = configuration.FindQuery(name);
                                if (q != null)
                                {
                                    tc.Query = q.Query;
                                }
                            }
                            toolCalls.Add(tc);
                        }
                        return true;
                    }
                    break;

                default:
                    continue;
            }
        }

        return false;
    }

    private static ToolType GetToolType(AiAgentConfiguration configuration, string name)
    {
        if (configuration.FindAction(name) != null)
            return ToolType.Action;

        if (configuration.FindQuery(name) != null)
            return ToolType.Query;

        if (configuration.FindSubAgent(name) != null)
            return ToolType.SubAgent;

        return ToolType.Unknown;
    }
}
