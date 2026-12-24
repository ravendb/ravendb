using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using Sparrow.Json.Parsing;

namespace Raven.Client.Documents.AI;

/// <summary>
/// Options used when creating or continuing an AI conversation.
/// Allows passing required parameters for the agent tools and controlling
/// conversation expiration.
/// </summary>
public class AiConversationCreationOptions : IDynamicJson
{
    /// <summary>
    /// Conversation-level parameters passed to the agent.
    /// Each parameter defines a value and whether it should be sent to the model.
    /// </summary>
    public Dictionary<string, AiConversationParameter> Parameters { get; set; }

    /// <summary>
    /// Optional conversation expiration in seconds.
    /// When specified, the server may expire the conversation document after this interval.
    /// </summary>
    public int? ExpirationInSec { get; set; }
    public int? MaxModelIterationsPerCall { get; set; }

    /// <summary>
    /// When set to <c>true</c>, every question the conversation is asked keeps the state it was asked
    /// in - the conversation document and all its sub-conversations - so the conversation can be taken
    /// back to it. A conversation created without it keeps no points and cannot be rewound at all.
    ///
    /// <para>
    /// It is settled when the conversation is created and belongs to it from then on: a later turn
    /// cannot start taking points halfway through, nor stop, and what it passes here is not read.
    /// A copy keeps the setting of the conversation it was made from, so writing a copy over an
    /// existing conversation brings the setting with it.
    /// </para>
    ///
    /// <para>
    /// It does not descend: a sub-conversation never takes points of its own, and is named as part of
    /// its root's. A sub-conversation comes back when its root is taken back, not on its own.
    /// </para>
    ///
    /// <para>
    /// The point belongs to the question, and is taken before the model is asked: a turn the model
    /// parks on a tool the caller has to run keeps it, and the call that finishes that turn adds
    /// none of its own.
    /// </para>
    ///
    /// <para>
    /// The point is taken in the turn's own transaction, so a turn that is refused leaves none
    /// behind.
    /// </para>
    ///
    /// <para>
    /// <strong>Important:</strong> a point names document revisions, and the only revisions that exist
    /// are the ones the database's own configuration writes. Configure a <c>RevisionsConfiguration</c>
    /// covering the <c>@conversations</c> collection, or only the conversation's first question keeps a
    /// point - the opening, which no revision holds - and taking it back to any later question fails.
    /// How far back it can be taken is the retention depth: <c>MinimumRevisionsToKeep</c> and
    /// <c>MinimumRevisionAgeToKeep</c> decide when the revision a point names is evicted, and a rewind
    /// takes a slot of its own, since the state it puts back has to be nameable too.
    /// </para>
    ///
    /// Default is <c>false</c>.
    /// </summary>
    public bool SnapshotEachTurn { get; set; }

    public AiConversationCreationOptions()
    {
    }

    /// <summary>
    /// Adds a named parameter and value to the <see cref="Parameters"/> dictionary.
    /// </summary>
    /// <param name="name">The parameter name.</param>
    /// <param name="value">The parameter value.</param>
    /// <returns>This instance for fluent configuration.</returns>
    public AiConversationCreationOptions AddParameter(string name, object value, AiConversationParameterOptions options = null)
    {
        if (value is not string && value is IEnumerable ie)
            value = new DynamicJsonArray(ie);
        Parameters ??= new Dictionary<string, AiConversationParameter>();
        Parameters.Add(name, new AiConversationParameter { Value = value, SendToModel = options?.SendToModel ?? true});
        return this;
    }

    public AiConversationCreationOptions(Dictionary<string, AiConversationParameter> parameters)
    {
        Parameters = parameters ?? new ();
    }

    public AiConversationCreationOptions(Dictionary<string, object> parameters)
    {
        Parameters = parameters?.ToDictionary(kv => kv.Key, kv => new AiConversationParameter { Value = kv.Value, SendToModel = true}) ?? new ();
    }

    /// <summary>
    /// Serializes the options to a JSON structure.
    /// </summary>
    public DynamicJsonValue ToJson()
    {
        return new DynamicJsonValue
        {
            [nameof(ExpirationInSec)] = ExpirationInSec,
            [nameof(MaxModelIterationsPerCall)] = MaxModelIterationsPerCall,
            [nameof(SnapshotEachTurn)] = SnapshotEachTurn,
            [nameof(Parameters)] = Parameters != null ? DynamicJsonValue.Convert(Parameters) : null,
        };
    }
}

/// <summary>
/// Optional configuration for a conversation parameter.
/// Allows controlling how the parameter is handled when sent to the model.
/// </summary>
public class AiConversationParameterOptions
{
    /// <summary>
    /// Determines whether the parameter should be sent to the model.
    /// 
    /// The parameter will be included in the model input only if:
    /// <list type="bullet">
    /// <item><description>This flag is set to <c>true</c>.</description></item>
    /// <item><description>The parameter is also allowed by the agent configuration.</description></item>
    /// </list>
    /// 
    /// When set to <c>false</c>, the parameter remains available for internal use
    /// (e.g., queries, actions, or sub-agents) but is not exposed to the model.
    /// 
    /// Default is <c>true</c>.
    /// </summary>
    public bool SendToModel { get; set; } = true;
}

/// <summary>
/// Represents a single conversation parameter, including its value
/// and whether it should be sent to the model.
/// </summary>
public class AiConversationParameter : IDynamicJson
{
    /// <summary>
    /// The parameter value.
    /// </summary>
    public object Value { get; set; }

    /// <summary>
    /// Controls whether this parameter is sent to the model at the conversation level.
    /// The parameter will be included only if it is also allowed in the agent configuration
    /// (SendToModel = true or unset there) and this flag is true.
    /// Default is true.
    /// </summary>
    public bool SendToModel { get; set; } = true;
    public DynamicJsonValue ToJson()
    {
        var json = Value as IDynamicJson;
        var val = json == null ? (object)Value : json.ToJson();

        return new DynamicJsonValue
        {
            [nameof(Value)] = val,
            [nameof(SendToModel)] = SendToModel
        };
    }
}
