using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Http.Features;
using Raven.Client.Documents;
using Raven.Client.Exceptions.Database;
using Raven.Quill.Channels;
using Raven.Quill.Endpoints.Helpers;
using Raven.Quill.Logging;
using Raven.Quill.WhatsApp;

namespace Raven.Quill.Endpoints;

internal static class WhatsAppWebhookEndpoints
{
    internal const string RateLimitPolicy = "whatsapp-webhook";
    internal const int MaxBodyBytes = 3 * 1024 * 1024;
    private const string Route = "/apps/{slug}/whatsapp/{channelId}";

    public static void Map(WebApplication app)
    {
        app.MapGet(Route, VerifyAsync).AllowAnonymous().RequireRateLimiting(RateLimitPolicy).ExcludeFromDescription();
        app.MapPost(Route, ReceiveAsync).AllowAnonymous().RequireRateLimiting(RateLimitPolicy).ExcludeFromDescription();
    }

    private static async Task<IResult> VerifyAsync(
        string slug, string channelId, IDocumentStore store, QuillLogger<WhatsAppWebhookLogger> logger, HttpContext ctx)
    {
        var (_, channel) = await LoadChannelAsync(store, slug, channelId, ctx.RequestAborted);
        if (channel?.WhatsApp is not { } settings)
            return UnknownAddress(logger);

        var query = ctx.Request.Query;
        if (query["hub.mode"] != "subscribe" || query["hub.challenge"].Count != 1 ||
            query["hub.challenge"][0] is not { Length: > 0 } challenge)
        {
            if (logger.IsDebugEnabled)
                logger.Debug($"Refused a call to the address of WhatsApp channel {channel.ShortId}: it is not Meta's check of the address");
            return Results.BadRequest();
        }

        var supplied = query["hub.verify_token"];
        if (settings.VerifyToken.Length == 0 || supplied.Count != 1 ||
            CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes(settings.VerifyToken), Encoding.UTF8.GetBytes(supplied.ToString())) == false)
        {
            if (logger.IsWarnEnabled)
                logger.Warn($"Refused Meta's check of the address of WhatsApp channel {channel.ShortId}: wrong verify token");
            return Results.StatusCode(StatusCodes.Status403Forbidden);
        }

        ctx.Response.Headers.CacheControl = "no-store";
        return Results.Text(challenge, "text/plain");
    }

    private static async Task<IResult> ReceiveAsync(
        string slug, string channelId, IDocumentStore store, ChannelManager manager,
        QuillLogger<WhatsAppWebhookLogger> logger, HttpContext ctx)
    {
        var ct = ctx.RequestAborted;
        var (database, channel) = await LoadChannelAsync(store, slug, channelId, ct);
        if (channel?.WhatsApp is not { } settings)
            return UnknownAddress(logger);

        var signature = ctx.Request.Headers["X-Hub-Signature-256"];
        if (signature.Count != 1 || WhatsAppWebhookPayload.TryReadSignature(signature[0], out var digest) == false)
            return RejectSignature();

        if (ctx.Request.ContentLength > MaxBodyBytes)
            return TooLarge();

        var size = ctx.Features.Get<IHttpMaxRequestBodySizeFeature>();
        if (size is { IsReadOnly: false } && (size.MaxRequestBodySize is null || size.MaxRequestBodySize > MaxBodyBytes))
            size.MaxRequestBodySize = MaxBodyBytes;

        using var body = new MemoryStream();
        var buffer = new byte[8192];
        int read;
        while ((read = await ctx.Request.Body.ReadAsync(buffer, ct)) != 0)
        {
            if (body.Length + read > MaxBodyBytes)
                return TooLarge();

            body.Write(buffer, 0, read);
        }

        var payload = body.GetBuffer().AsMemory(0, (int)body.Length);
        if (settings.AppSecret.Length == 0 || WhatsAppWebhookPayload.HasValidSignature(payload.Span, settings.AppSecret, digest) == false)
            return RejectSignature();

        WhatsAppEvents events;
        try
        {
            events = WhatsAppWebhookPayload.Read(payload, settings, DateTimeOffset.UtcNow);
        }
        catch (JsonException e)
        {
            if (logger.IsWarnEnabled)
                logger.Warn($"Refused an unparseable WhatsApp delivery for channel {channel.ShortId}: {e.Message}");
            return Results.BadRequest();
        }

        foreach (var reason in events.Ignored)
        {
            if (logger.IsInfoEnabled)
                logger.Info($"Ignored a WhatsApp message for channel {channel.ShortId}: {reason}");
        }

        if (events.Messages.Count == 0 && events.SendErrors.Count == 0)
        {
            if (events.Ignored.Count == 0 && logger.IsDebugEnabled)
                logger.Debug($"Nothing to do in a WhatsApp delivery for channel {channel.ShortId}: it has only notices, such as \"read\"");
            return Results.Ok();
        }

        if (channel.Enabled == false)
        {
            if (logger.IsInfoEnabled)
                logger.Info($"Ignored a WhatsApp delivery for channel {channel.ShortId}: the channel is disabled");
            return Results.Ok();
        }

        if (WhatsAppRuntime.Current(manager, database!, channel) is not { } runtime)
            return SendAgain();

        runtime.MarkSendErrors(events.SendErrors);

        if (events.Messages.Count > 0 && await runtime.ReceiveAsync(store, events.Messages, ct) == false)
            return SendAgain();

        return Results.Ok();

        IResult RejectSignature()
        {
            WhatsAppRuntime.Current(manager, database!, channel)?.MarkSignatureFailure();
            if (logger.IsWarnEnabled)
                logger.Warn($"Refused a WhatsApp delivery for channel {channel.ShortId}: the signature is missing or wrong (wrong app secret?)");
            return Results.StatusCode(StatusCodes.Status403Forbidden);
        }

        IResult TooLarge()
        {
            if (logger.IsWarnEnabled)
                logger.Warn($"Refused a WhatsApp delivery for channel {channel.ShortId}: it is larger than {MaxBodyBytes} bytes");
            return Results.StatusCode(StatusCodes.Status413PayloadTooLarge);
        }

        IResult SendAgain()
        {
            if (logger.IsWarnEnabled)
                logger.Warn($"WhatsApp channel {channel.ShortId} cannot take a delivery now, so Meta will send it again");
            return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
        }
    }

    // The line does not have the address, because a caller can write anything in it
    private static IResult UnknownAddress(QuillLogger<WhatsAppWebhookLogger> logger)
    {
        if (logger.IsDebugEnabled)
            logger.Debug("Refused a WhatsApp call to an address that belongs to no channel");
        return Results.NotFound();
    }

    private static async Task<(string? Database, Channel? Channel)> LoadChannelAsync(
        IDocumentStore store, string slug, string channelId, CancellationToken ct)
    {
        if (Guid.TryParseExact(channelId, "N", out var id) == false)
            return default;

        var app = await AppLookup.LoadAppAsync(store, slug, ct);
        if (app is null)
            return default;

        try
        {
            using var session = store.OpenAsyncSession(app.Database);
            var channel = await session.LoadAsync<Channel>(Channel.IdPrefix + id.ToString("N"), ct);
            return channel is { Type: ChannelType.WhatsApp } ? (app.Database, channel) : default;
        }
        catch (DatabaseDoesNotExistException)
        {
            return default;
        }
    }

    internal sealed class WhatsAppWebhookLogger;
}
