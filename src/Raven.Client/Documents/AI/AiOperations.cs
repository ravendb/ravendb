using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Util;
using Sparrow.Json;

namespace Raven.Client.Documents.AI;

/// <summary>
/// Manages AI agents and conversation interactions in a specific RavenDB database.
/// </summary>
public class AiOperations
{
    private readonly string _databaseName;
    internal IDocumentStore _store;
    internal readonly MaintenanceOperationExecutor _executor;

    /// <summary>
    /// Initializes a new instance of <see cref="AiOperations"/> for a given document store and optional database name.
    /// </summary>
    /// <param name="store">The RavenDB document store.</param>
    /// <param name="databaseName">The name of the database. If null, uses the default database from the store.</param>
    public AiOperations(IDocumentStore store, string databaseName = null)
    {
        ValidationMethods.AssertNotNullOrEmpty(store, nameof(store));

        _databaseName = databaseName ?? store.Database;
        _store = store;
        _executor = _store.Maintenance.ForDatabase(_databaseName);
    }

    internal IDisposable AllocateOperationContext(out JsonOperationContext context) => _executor.RequestExecutor.ContextPool.AllocateOperationContext(out context);

    /// <summary>
    /// Returns a <see cref="AiOperations"/> for a different database.
    /// </summary>
    /// <param name="databaseName">The name of the target database.</param>
    /// <returns>A new or existing <see cref="AiOperations"/> instance.</returns>
    public AiOperations ForDatabase(string databaseName)
    {
        if (string.Equals(_databaseName, databaseName, StringComparison.OrdinalIgnoreCase))
            return this;

        return new AiOperations(_store, databaseName);
    }

    /// <summary>
    /// Asynchronously creates or updates an AI agent configuration (with the given schema) on the database.
    /// </summary>
    /// <typeparam name="TSchema">The schema type the AI agent should use.</typeparam>
    /// <param name="configuration">The configuration to assign to the agent.</param>
    /// <returns>The result of the creation or update operation.</returns>
    public Task<AiAgentConfigurationResult> CreateAgentAsync<TSchema>(AiAgentConfiguration configuration, TSchema sampleObject, CancellationToken token = default)
    {
        return _executor.SendAsync(AddOrUpdateAiAgentOperation.Create(configuration, sampleObject), token);
    }

    /// <summary>
    /// Creates or updates an AI agent configuration (with the given schema) on the database.
    /// </summary>
    /// <param name="configuration">The configuration to assign to the agent.</param>
    /// <returns>The result of the creation or update operation.</returns>
    public AiAgentConfigurationResult CreateAgent(AiAgentConfiguration configuration)
    {
        return AsyncHelpers.RunSync(() => CreateAgentAsync(configuration));
    }
    
    /// <summary>
    /// Asynchronously creates or updates an AI agent configuration (with the given schema) on the database.
    /// </summary>
    /// <param name="configuration">The configuration to assign to the agent.</param>
    /// <returns>The result of the creation or update operation.</returns>
    public Task<AiAgentConfigurationResult> CreateAgentAsync(AiAgentConfiguration configuration, CancellationToken token = default)
    {
        return _executor.SendAsync(new AddOrUpdateAiAgentOperation(configuration), token);
    }
    

    /// <summary>
    /// Creates or updates an AI agent configuration (with the given schema) on the database.
    /// </summary>
    /// <typeparam name="TSchema">The schema type the AI agent should use.</typeparam>
    /// <param name="configuration">The configuration to assign to the agent.</param>
    /// <returns>The result of the creation or update operation.</returns>
    public AiAgentConfigurationResult CreateAgent<TSchema>(AiAgentConfiguration configuration, TSchema sampleObject) where TSchema : new()
    {
        return AsyncHelpers.RunSync(() => CreateAgentAsync(configuration, sampleObject));
    }

    /// <summary>
    /// Asynchronously deletes an AI agent from the database.
    /// </summary>
    /// <param name="agentId">The ID of the AI agent to delete.</param>
    /// <returns>The result of the delete operation.</returns>
    public Task<AiAgentConfigurationResult> DeleteAgentAsync(string agentId, CancellationToken token = default)
    {
        return _executor.SendAsync(new DeleteAiAgentOperation(agentId), token);
    }

    /// <summary>
    /// Deletes an AI agent from the database.
    /// </summary>
    /// <param name="agentId">The ID of the AI agent to delete.</param>
    /// <returns>The result of the delete operation.</returns>
    public AiAgentConfigurationResult DeleteAgent(string agentId)
    {
        return AsyncHelpers.RunSync(() => DeleteAgentAsync(agentId));
    }

    /// <summary>
    /// Retrieves the AI agent configuration for a specific agent asynchronously.
    /// </summary>
    /// <param name="agentId">The ID of the AI agent to retrieve.</param>
    public async Task<AiAgentConfiguration> GetAgentAsync(string agentId, CancellationToken token = default)
    {
        var r = await _executor.SendAsync(new GetAiAgentsOperation(agentId), token).ConfigureAwait(false);
        return r.AiAgents?.SingleOrDefault();
    }

    /// <summary>
    /// Retrieves all AI agents and their configurations.
    /// </summary>
    /// <returns>A response containing all AI agents.</returns>
    public Task<GetAiAgentsResponse> GetAgentsAsync(CancellationToken token = default) => _executor.SendAsync(new GetAiAgentsOperation(), token);

    /// <summary>
    /// Retrieves the AI agent configuration for a specific agent.
    /// </summary>
    /// <param name="agentId">The ID of the AI agent to retrieve.</param>
    public AiAgentConfiguration GetAgent(string agentId) => AsyncHelpers.RunSync(() => GetAgentAsync(agentId));
    
    /// <summary>
    /// Retrieves all AI agents and their configurations.
    /// </summary>
    /// <returns>A response containing all AI agents.</returns>
    public GetAiAgentsResponse GetAgents() => AsyncHelpers.RunSync(() => GetAgentsAsync());

    /// <summary>
    /// Opens a conversation with an AI agent.
    /// </summary>
    /// <param name="agentId">The ID of the AI agent to start a conversation with.</param>
    /// <param name="conversationId">The unique identifier for the conversation.</param>
    /// <param name="creationOptions">Options for creating the conversation.</param>
    /// <param name="changeVector">An optional change vector for concurrency control.</param>
    public IAiConversationOperations Conversation(string agentId, string conversationId, AiConversationCreationOptions creationOptions, string changeVector = null) =>
        new AiConversation(this, agentId, conversationId, creationOptions, changeVector);

    internal IAiConversationOperations Conversation(string agentId, string conversationId, AiConversationCreationOptions creationOptions, bool? debug, string changeVector = null, bool cancelPendingActionTools = false) =>
        new AiConversation(this, agentId, conversationId, creationOptions, changeVector, debug, cancelPendingActionTools);

    /// <summary>
    /// Reads messages from an AI conversation. Returns the most recent messages by default.
    /// </summary>
    /// <param name="conversationId">The conversation document ID.</param>
    /// <param name="token">Cancellation token.</param>
    public Task<AiConversationMessagesResult> GetConversationMessagesAsync(string conversationId, CancellationToken token = default)
    {
        return _executor.SendAsync(new GetConversationMessagesOperation(conversationId), token);
    }

    /// <summary>
    /// Reads messages from an AI conversation with full control over paging and filtering.
    /// </summary>
    /// <param name="parameters">Parameters controlling paging (Before/After timestamps), page size, and view filter.</param>
    /// <param name="token">Cancellation token.</param>
    public Task<AiConversationMessagesResult> GetConversationMessagesAsync(GetConversationMessagesOptions parameters, CancellationToken token = default)
    {
        return _executor.SendAsync(new GetConversationMessagesOperation(parameters), token);
    }

    /// <summary>
    /// Reads messages from an AI conversation. Returns the most recent messages by default.
    /// </summary>
    /// <param name="conversationId">The conversation document ID.</param>
    public AiConversationMessagesResult GetConversationMessages(string conversationId)
    {
        return AsyncHelpers.RunSync(() => GetConversationMessagesAsync(conversationId));
    }

    /// <summary>
    /// Reads messages from an AI conversation with full control over paging and filtering.
    /// </summary>
    /// <param name="parameters">Parameters controlling paging (Before/After timestamps), page size, and view filter.</param>
    public AiConversationMessagesResult GetConversationMessages(GetConversationMessagesOptions parameters)
    {
        return AsyncHelpers.RunSync(() => GetConversationMessagesAsync(parameters));
    }

    /// <summary>
    /// Copies a conversation into a new one, as it was at one of its points.
    ///
    /// <para>
    /// Sub-conversation documents (including nested sub-conversations) are copied from their
    /// revisions and linked to the new parent. Existing history documents are shared between the
    /// original and the copy, and so are the points on the messages the copy inherits: they name
    /// the original's revisions, and the copy comes back to them under its own IDs, for as long
    /// as those revisions exist.
    /// </para>
    ///
    /// <para>
    /// If <paramref name="newConversationId"/> resolves to an ID that already exists (whether
    /// the original conversation or a different one), the existing document is overwritten with
    /// the copied state, and <paramref name="expectedChangeVector"/> decides whether that is
    /// checked first. Any sub-conversations tracked by the overwritten document that the copy
    /// does not have are deleted.
    /// </para>
    ///
    /// <para>
    /// The target may not be a sub-conversation of the source, nor of the conversation the point was
    /// taken from when the two differ: the copy would land the root on top of it. The source
    /// conversation itself is allowed: with a <paramref name="seq"/> that is the long way of writing
    /// <see cref="RewindConversationAsync"/>, and without one it puts the conversation back to the
    /// most recent point it still carries.
    /// </para>
    ///
    /// <para>
    /// <strong>Important:</strong> the revisions the point names have to still exist. If a
    /// revisions policy has removed them, this fails naming the missing one. A copy's inherited
    /// points name the revisions of the conversation it was made from, and it has no claim on
    /// them: whatever removes one of those - that conversation's own turns under
    /// <c>MinimumRevisionsToKeep</c>, an explicit purge, deleting it under <c>PurgeOnDelete</c> -
    /// takes the inherited point with it, without the copy being touched or told.
    /// </para>
    /// </summary>
    /// <param name="sourceConversationId">The conversation to copy.</param>
    /// <param name="newConversationId">
    /// The document ID for the copy. Follows the same conventions as <see cref="Conversation"/>:
    /// <list type="bullet">
    ///   <item>An explicit ID (e.g. <c>"chats/42"</c>) creates a document with that exact ID.</item>
    ///   <item>A prefix ending with <c>"/"</c> (e.g. <c>"chats/"</c>) auto-generates a numeric suffix.</item>
    ///   <item>A prefix ending with <c>"|"</c> (e.g. <c>"chats|"</c>) uses cluster-wide identity generation.</item>
    ///   <item>When <c>null</c>, the server generates a GUID-based ID.</item>
    /// </list>
    /// </param>
    /// <param name="seq">
    /// The message to copy the conversation as it was before, named by its
    /// <see cref="AiConversationMessage.Seq"/> and the user's own. When <c>null</c>, the
    /// conversation is copied at the most recent point it still carries, which is the one its last
    /// turn left unless trimming has since taken that message away.
    /// </param>
    /// <param name="expectedChangeVector">
    /// Concurrency guard for the target conversation document, with the three meanings a change
    /// vector has everywhere else: <c>null</c> does not check and overwrites whatever is there,
    /// an empty string requires the target not to exist, and a change vector requires it to match.
    /// The check applies to the root conversation document, not to its sub-conversations.
    /// </param>
    /// <param name="token">A cancellation token.</param>
    /// <returns>
    /// An <see cref="AiForkConversationResult"/> containing the copy's ID and change vector. Use
    /// these to open it via <see cref="Conversation"/>.
    /// </returns>
    public Task<AiForkConversationResult> ForkConversationAsync(
        string sourceConversationId,
        string newConversationId = null,
        long? seq = null,
        string expectedChangeVector = null,
        CancellationToken token = default)
    {
        return _executor.SendAsync(new ForkConversationOperation(sourceConversationId, newConversationId, seq, expectedChangeVector), token);
    }

    /// <inheritdoc cref="ForkConversationAsync"/>
    public AiForkConversationResult ForkConversation(
        string sourceConversationId,
        string newConversationId = null,
        long? seq = null,
        string expectedChangeVector = null)
    {
        return AsyncHelpers.RunSync(() => ForkConversationAsync(sourceConversationId, newConversationId, seq, expectedChangeVector));
    }

    /// <summary>
    /// Takes the conversation back to the state the named message was written into: that message and
    /// everything after it are discarded, along with the sub-conversations and attachments that came
    /// with them. The message is named by its <see cref="AiConversationMessage.Seq"/> and has to be the user's own.
    /// With no earlier point the rewind is refused, unless the conversation still holds every message
    /// before the named one, which takes it back to its opening. A conversation created without
    /// <see cref="AiConversationCreationOptions.SnapshotEachTurn"/> keeps no points and is always refused.
    /// </summary>
    /// <remarks>
    /// Coming back to a point restores the state whole, numbering included, so a number read before a
    /// rewind can belong to another message after it. Pass the version you read to be told, rather than
    /// to have another message dropped in its place.
    /// </remarks>
    /// <param name="conversationId">The conversation to rewind.</param>
    /// <param name="seq">The message to discard, and with it everything after.</param>
    /// <param name="expectedChangeVector">The version the caller is working from, or null not to check.</param>
    /// <param name="token">A cancellation token.</param>
    public Task<AiForkConversationResult> RewindConversationAsync(
        string conversationId,
        long seq,
        string expectedChangeVector = null,
        CancellationToken token = default)
    {
        return _executor.SendAsync(new RewindConversationOperation(conversationId, seq, expectedChangeVector), token);
    }

    /// <inheritdoc cref="RewindConversationAsync"/>
    public AiForkConversationResult RewindConversation(string conversationId, long seq, string expectedChangeVector = null)
    {
        return AsyncHelpers.RunSync(() => RewindConversationAsync(conversationId, seq, expectedChangeVector));
    }
}
