using Raven.Client.Documents;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Exceptions;
using Raven.Quill.Agents;
using Raven.Quill.Contracts;
using Raven.Quill.Endpoints.Helpers;
using Raven.Quill.Logging;
using Raven.Quill.Wizard;

namespace Raven.Quill.Raven;

public static class AiAgentRegistrar
{
    public sealed record RegisterResult(string Identifier);

    private const string DefaultSampleObject = """{"reply":""}""";

    // Raven's agent op requires OutputSchema or SampleObject; seed a minimal one
    public static void EnsureDefaultOutputShape(AiAgentConfiguration config)
    {
        if (string.IsNullOrWhiteSpace(config.SampleObject) && string.IsNullOrWhiteSpace(config.OutputSchema))
            config.SampleObject = DefaultSampleObject;
    }

    public static async Task<RegisterResult> RegisterAsync(
        IDocumentStore store,
        AiAgentConfiguration config,
        string targetDatabase,
        CancellationToken ct = default)
    {
        EnsureDefaultOutputShape(config);

        var result = await store.AI.ForDatabase(targetDatabase).CreateAgentAsync(config, ct);
        return new RegisterResult(result.Identifier);
    }

    internal static async Task<(string? AgentId, ApiErrorResponse? Error)> ProvisionAsync<TCategory>(
        IDocumentStore store, App app, EditAgentRequest request, QuillLogger<TCategory> logger, HttpContext ctx, CancellationToken ct)
    {
        var error = await AgentConfigValidator.ValidateAndPrepareAsync(store, app.Slug, request, ct);
        if (error is not null)
            return (null, error);

        var body = request.Configuration;

        if (logger.IsInfoEnabled)
            logger.Info(
                $"Provisioning agent for app slug={app.Slug} name={body.Name} " +
                $"identifier={(string.IsNullOrWhiteSpace(body.Identifier) ? "(server-assigned)" : body.Identifier)} " +
                $"cs={body.ConnectionStringName} queries={body.Queries?.Count ?? 0}, " +
                $"webhooks={request.ActionBindings?.Count ?? 0}");

        try
        {
            var result = await RegisterAsync(store, body, app.Database, ct);
            await RegisterBindingsAsync(store, app.Database, result.Identifier, request.ActionBindings, ct);
            if (logger.AuditEnabled)
                logger.Audit("POST",
                    $"AiAgentConfiguration '{result.Identifier}' in App '{app.Slug}' " +
                    $"actions=[{AgentActionBindings.DescribeTargetsForAudit(request.ActionBindings)}]",
                    ctx);
            return (result.Identifier, null);
        }
        // report RavenDB validation as an error instead of a leaked 500
        catch (RavenException ex)
        {
            if (logger.IsWarnEnabled)
                logger.Warn(ex,
                    $"Agent provisioning rejected by RavenDB for app slug={app.Slug} name={body.Name}");
            return (null, new ApiErrorResponse($"agent configuration rejected: {RavenErrorText.Reason(ex)}"));
        }
    }

    public static async Task RegisterBindingsAsync(
        IDocumentStore store, string database, string agentId,
        Dictionary<string, WebhookBinding>? bindings, CancellationToken ct)
    {
        using var session = store.OpenAsyncSession(database);
        var id = AgentActionBindings.IdFor(agentId);

        if (bindings is not { Count: > 0 })
        {
            session.Delete(id);
        }
        else
        {
            var doc = new AgentActionBindings
            {
                Bindings = bindings
            };
            await session.StoreAsync(doc, id, ct);
        }

        await session.SaveChangesAsync(ct);
    }
}
