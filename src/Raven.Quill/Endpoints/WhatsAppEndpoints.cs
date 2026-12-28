using Raven.Client.Documents;
using Raven.Quill.Channels;
using Raven.Quill.Contracts;
using Raven.Quill.Endpoints.Helpers;
using Raven.Quill.Raven;
using Raven.Quill.WhatsApp;

namespace Raven.Quill.Endpoints;

internal static class WhatsAppEndpoints
{
    public static void Map(WebApplication app)
    {
        var group = app.MapGroup("/api/apps/{slug}").WithTags("whatsapp").RequireAuthorization();
        group.MapGet("/whatsapp/health", GetHealthAsync)
            .WithName("whatsapp.health")
            .WithDescription("Per-channel WhatsApp status: whether Meta accepts the access token, and the last message, send error and signature failure.")
            .Produces<WhatsAppChannelHealthResponse[]>()
            .Produces<ApiErrorResponse>(StatusCodes.Status404NotFound);
    }

    private static async Task<IResult> GetHealthAsync(
        string slug, IDocumentStore store, WhatsAppApiClient client, ChannelManager manager, CancellationToken ct)
    {
        var app = await AppLookup.LoadAppAsync(store, slug, ct);
        if (app is null)
            return Results.NotFound(new ApiErrorResponse($"no app with slug '{slug}'"));

        using var session = store.OpenAsyncSession(app.Database);
        var channels = await session.LoadAllStartingWithAsync<Channel>(Channel.IdPrefix, ct);
        var rows = new List<Task<WhatsAppChannelHealthResponse>>();
        foreach (var channel in channels.OrderByDescending(c => c.CreatedAt))
        {
            if (channel is { Type: ChannelType.WhatsApp, WhatsApp: { } settings })
                rows.Add(CheckAsync(channel, settings));
        }

        return Results.Ok(await Task.WhenAll(rows));

        async Task<WhatsAppChannelHealthResponse> CheckAsync(Channel channel, WhatsAppSettings settings)
        {
            var (tokenValid, tokenError) = await CheckTokenAsync(client, settings, ct);
            var runtime = WhatsAppRuntime.Current(manager, app.Database, channel);
            var health = runtime?.Health.Snapshot();
            // a settings change starts a new runtime, which knows nothing about the messages before it
            var live = health is not null &&
                (health.LastInboundAt is not null || await WhatsAppReceipt.ExistsAsync(store, app.Database, channel.ShortId, ct));
            return new WhatsAppChannelHealthResponse(
                channel.ShortId, channel.Enabled, tokenValid, tokenError, live, health?.LastInboundAt,
                runtime?.LastSignatureFailureAt, health?.LastSendErrorAt, health?.LastSendError, settings.AccessTokenExpiresAt);
        }
    }

    private static async Task<(bool? Valid, string? Error)> CheckTokenAsync(
        WhatsAppApiClient client, WhatsAppSettings settings, CancellationToken ct)
    {
        try
        {
            await client.InspectTokenAsync(settings, ct);
            return (true, null);
        }
        catch (WhatsAppApiException e)
        {
            return (WhatsAppApiErrors.IsRefusal(e) ? false : null, e.Message);
        }
    }
}
