using Raven.Client.Documents;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Documents.Session;
using Raven.Client.Exceptions;
using Raven.Client.Exceptions.Database;
using Raven.Quill.Agents;
using Raven.Quill.Channels;
using Raven.Quill.Contracts;
using Raven.Quill.Endpoints.Helpers;
using Raven.Quill.Discord;
using Raven.Quill.Raven;
using Raven.Quill.Slack;
using Raven.Quill.Telegram;
using Raven.Quill.Logging;
using Raven.Quill.WhatsApp;
using Raven.Quill.Wizard;
using TelegramUser = Telegram.Bot.Types.User;

namespace Raven.Quill.Endpoints;

public static class ChannelsEndpoints
{
    private const int MaxAllowedOrigins = 32;
    private const int MaxOriginLength = 256;
    private const int MaxDisplayNameLength = 200;

    public static void Map(WebApplication app)
    {
        var group = app.MapGroup("/api/apps/{slug}").WithTags("channels").RequireAuthorization();

        group.MapPost("/setup/channel", ProvisionChannelAsync)
            .WithName("channels.create")
            .WithDescription(
                "Registers a channel for the app. allowedOrigins is required; entries are " +
                "normalized to scheme://authority (max 32). An explicit empty list is the " +
                "opt-in contract: the embed page emits no CSP frame-ancestors header and is " +
                "embeddable from any site. Each POST creates a new channel; multiple channels " +
                "may target the same agent (e.g. different sites, origins, or themes). " +
                "Edit via PUT /channels/{id}, remove via DELETE /channels/{id}.")
            .Accepts<ProvisionChannelRequest>("application/json")
            .Produces<ProvisionChannelResponse>()
            .Produces<ApiErrorResponse>(StatusCodes.Status400BadRequest)
            .Produces<ApiErrorResponse>(StatusCodes.Status404NotFound);

        group.MapGet("/channels", ListChannelsAsync)
            .WithName("channels.list")
            .Produces<ChannelSummaryResponse[]>()
            .Produces<ApiErrorResponse>(StatusCodes.Status404NotFound);

        group.MapPut("/channels/{channelId}", UpdateChannelAsync)
            .WithName("channels.update")
            .Accepts<UpdateChannelRequest>("application/json")
            .Produces<ChannelSummaryResponse>()
            .Produces<ApiErrorResponse>(StatusCodes.Status400BadRequest)
            .Produces<ApiErrorResponse>(StatusCodes.Status404NotFound);

        group.MapDelete("/channels/{channelId}", DeleteChannelAsync)
            .WithName("channels.delete")
            .Produces(StatusCodes.Status204NoContent)
            .Produces<ApiErrorResponse>(StatusCodes.Status404NotFound);
    }


    private static async Task<IResult> ProvisionChannelAsync(
        string slug,
        ProvisionChannelRequest body,
        IDocumentStore store,
        ChannelManager channelManager,
        TelegramBotClientFactory botFactory,
        ISlackClient slackClient,
        DiscordSdk discord,
        WhatsAppApiClient whatsApp,
        QuillLogger<ChannelsLogger> logger,
        HttpContext ctx,
        CancellationToken ct)
    {
        if (body is null || string.IsNullOrWhiteSpace(body.AgentId))
            return Results.BadRequest(new ApiErrorResponse("agentId is required"));

        // load App first: unknown slug => 404, don't leak which agentIds exist
        var app = await AppLookup.LoadAppAsync(store, slug, ct);
        if (app is null)
            return Results.NotFound(new ApiErrorResponse($"no app with slug '{slug}'"));

        if (body.Type is { } type &&
            RejectForeignSettings(type, body) is { } foreignSettings)
            return foreignSettings;

        return body.Type switch
        {
            ChannelType.IFrame => await ProvisionIFrameAsync(app, body, store, logger, ctx, ct),
            ChannelType.Telegram => await ProvisionTelegramAsync(app, body, store, channelManager, botFactory, logger, ctx, ct),
            ChannelType.WhatsApp => await ProvisionWhatsAppAsync(app, body, store, whatsApp, channelManager, logger, ct),
            ChannelType.Slack => await ProvisionSlackAsync(app, body, store, slackClient, channelManager, logger, ct),
            ChannelType.Discord => await ProvisionDiscordAsync(app, body, store, discord, channelManager, logger, ct),
            null => Results.BadRequest(new ApiErrorResponse("type is required")),
            _ => Results.BadRequest(new ApiErrorResponse($"unsupported channel type '{body.Type}'")),
        };
    }

    private static IResult? RejectForeignSettings(ChannelType type, ProvisionChannelRequest body) =>
        RejectForeignSettings(
            type,
            (ChannelType.Telegram, body.Telegram),
            (ChannelType.Slack, body.Slack),
            (ChannelType.Discord, body.Discord),
            (ChannelType.WhatsApp, body.WhatsApp));

    private static IResult? RejectForeignSettings(ChannelType type, UpdateChannelRequest body) =>
        RejectForeignSettings(
            type,
            (ChannelType.Telegram, body.Telegram),
            (ChannelType.Slack, body.Slack),
            (ChannelType.Discord, body.Discord),
            (ChannelType.WhatsApp, body.WhatsApp));

    private static IResult? RejectForeignSettings(
        ChannelType type, params (ChannelType Owner, object? Settings)[] supplied)
    {
        foreach (var (owner, settings) in supplied)
        {
            if (settings is not null && owner != type)
                return Results.BadRequest(new ApiErrorResponse(
                    $"{owner.ToString().ToLowerInvariant()} settings apply to {owner} channels only"));
        }

        return null;
    }

    private static async Task<IResult> ProvisionIFrameAsync(
        App app,
        ProvisionChannelRequest body,
        IDocumentStore store,
        QuillLogger<ChannelsLogger> logger,
        HttpContext ctx,
        CancellationToken ct)
    {
        var config = await AgentLookup.FindAsync(store, app.Database, body.AgentId, ct);
        if (config is null)
            return Results.BadRequest(new ApiErrorResponse($"unknown agentId '{body.AgentId}'"));

        // open embed must be explicit (allowedOrigins: []); an omitted list => 400
        if (body.AllowedOrigins is null)
            return Results.BadRequest(new ApiErrorResponse(
                "allowedOrigins is required; pass an empty array to make the embed page embeddable from anywhere"));

        var origins = body.AllowedOrigins;
        if (TryNormalizeOrigins(origins, out var originError) == false)
            return Results.BadRequest(new ApiErrorResponse(originError!));

        if (TryValidateDisplayName(body.DisplayName, out var nameError) == false)
            return Results.BadRequest(new ApiErrorResponse(nameError!));

        using var session = store.OpenAsyncSession(app.Database);

        var channelId = Guid.NewGuid().ToString("N");

        await session.StoreAsync(new Channel
        {
            Id = Channel.IdPrefix + channelId,
            Type = ChannelType.IFrame,
            DisplayName = body.DisplayName!,
            AgentId = config.Identifier,
            AllowedOrigins = origins,
            Enabled = true,
            CreatedAt = DateTime.UtcNow,
        }, ct);

        await session.SaveChangesAsync(ct);

        if (logger.IsInfoEnabled)
            logger.Info(
                $"Provisioned embedded chat channel slug={app.Slug} channelId={channelId} " +
                $"agentId={config.Identifier}");

        if (logger.AuditEnabled)
            logger.Audit("POST",
                $"Channel '{channelId}' in App '{app.Slug}' type={ChannelType.IFrame} " +
                $"agent='{config.Identifier}' origins=[{string.Join(", ", origins)}]",
                ctx);

        return Results.Ok(new ProvisionChannelResponse(channelId));
    }

    private static async Task<IResult> ProvisionTelegramAsync(
        App app,
        ProvisionChannelRequest body,
        IDocumentStore store,
        ChannelManager channelManager,
        TelegramBotClientFactory botFactory,
        QuillLogger<ChannelsLogger> logger,
        HttpContext ctx,
        CancellationToken ct)
    {
        var config = await AgentLookup.FindAsync(store, app.Database, body.AgentId, ct);
        if (config is null)
            return Results.BadRequest(new ApiErrorResponse($"unknown agentId '{body.AgentId}'"));

        if (string.IsNullOrWhiteSpace(body.Telegram?.BotToken))
            return Results.BadRequest(new ApiErrorResponse("telegram.botToken is required for a Telegram channel"));

        if (body.AllowedOrigins is { Length: > 0 })
            return Results.BadRequest(new ApiErrorResponse("allowedOrigins does not apply to Telegram channels"));

        if (TryValidateDisplayName(body.DisplayName, out var nameError) == false)
            return Results.BadRequest(new ApiErrorResponse(nameError!));

        if (ChannelParameterBindings.TryResolve(config, ChannelType.Telegram, body.Telegram.ParameterBindings, out var bindings, out var paramError) == false)
            return Results.BadRequest(new ApiErrorResponse(paramError!, Code: "missing_parameters"));

        var botToken = body.Telegram.BotToken.Trim();
        var (bot, botError) = await botFactory.ValidateBotTokenAsync(botToken, ct);
        if (bot is null)
            return Results.BadRequest(new ApiErrorResponse(botError!));

        var channelId = Guid.NewGuid().ToString("N");
        var channel = new Channel
        {
            Id = Channel.IdPrefix + channelId,
            Type = ChannelType.Telegram,
            DisplayName = body.DisplayName!,
            AgentId = config.Identifier,
            AllowedOrigins = [],
            Enabled = true,
            CreatedAt = DateTime.UtcNow,
            Telegram = new TelegramSettings
            {
                BotToken = botToken,
                BotId = bot.Id,
                BotUsername = bot.Username ?? "",
                ParameterBindings = bindings,
            },
        };

        var (reserved, owner, reservationCv) = await TryReserveBotAsync(store, bot.Id, app.Database, channel.Id!, ct);
        if (reserved == false)
            return Results.BadRequest(new ApiErrorResponse(AlreadyConnected(bot.Username, owner)));

        // reserved before the channel exists: a crash here leaves an orphan the next attempt reclaims
        try
        {
            using var session = store.OpenAsyncSession(app.Database);
            await session.StoreAsync(channel, ct);
            await session.SaveChangesAsync(ct);
        }
        catch
        {
            await TryReleaseBotAsync(store, bot.Id, app.Database, channel.Id!);
            throw;
        }

        if (await ConfirmTelegramReservationAsync(store, bot.Id, app.Database, channel.Id!, reservationCv!, ct) == false)
        {
            try
            {
                using var session = store.OpenAsyncSession(app.Database);
                session.Delete(channel.Id!);
                await session.SaveChangesAsync(ct);
            }
            catch (Exception e)
            {
                if (logger.IsWarnEnabled)
                    logger.Warn($"Telegram channel {channelId} was not rolled back after losing the bot reservation: {e.Message}");
            }

            await TryReleaseBotAsync(store, bot.Id, app.Database, channel.Id!);
            return Results.BadRequest(new ApiErrorResponse(AlreadyConnected(bot.Username, null)));
        }

        if (logger.IsInfoEnabled)
            logger.Info(
                $"Provisioned Telegram channel slug={app.Slug} channelId={channelId} " +
                $"agentId={config.Identifier} bot=@{bot.Username}");

        if (logger.AuditEnabled)
            logger.Audit("PROVISION", $"Channel '{channelId}' in App '{app.Slug}'", ctx);

        channelManager.Wake();

        return Results.Ok(new ProvisionChannelResponse(channelId));
    }

    private static async Task<IResult> ProvisionWhatsAppAsync(
        App app,
        ProvisionChannelRequest body,
        IDocumentStore store,
        WhatsAppApiClient whatsApp,
        ChannelManager channelManager,
        QuillLogger<ChannelsLogger> logger,
        CancellationToken ct)
    {
        var config = await AgentLookup.FindAsync(store, app.Database, body.AgentId, ct);
        if (config is null)
            return Results.BadRequest(new ApiErrorResponse($"unknown agentId '{body.AgentId}'"));

        if (body.AllowedOrigins is { Length: > 0 })
            return Results.BadRequest(new ApiErrorResponse("allowedOrigins does not apply to WhatsApp channels"));

        var settings = new WhatsAppSettings
        {
            AccessToken = body.WhatsApp?.AccessToken?.Trim() ?? "",
            PhoneNumberId = body.WhatsApp?.PhoneNumberId?.Trim() ?? "",
            MessagingAccountId = body.WhatsApp?.MessagingAccountId?.Trim() ?? "",
            AppSecret = body.WhatsApp?.AppSecret?.Trim() ?? "",
            VerifyToken = Guid.NewGuid().ToString("N"),
            ConnectedAt = DateTime.UtcNow,
        };
        if (WhatsAppConnection.ValidateFormat(settings) is { } formatError)
            return Results.BadRequest(new ApiErrorResponse(formatError));

        if (TryValidateDisplayName(body.DisplayName, out var nameError) == false)
            return Results.BadRequest(new ApiErrorResponse(nameError!));

        if (ChannelParameterBindings.TryResolve(config, ChannelType.WhatsApp, body.WhatsApp!.ParameterBindings, out var bindings, out var paramError) == false)
            return Results.BadRequest(new ApiErrorResponse(paramError!, Code: "missing_parameters"));

        settings.ParameterBindings = bindings;

        if (await WhatsAppConnection.ValidateWithMetaAsync(whatsApp, settings, ct) is { } metaError)
            return Results.BadRequest(new ApiErrorResponse(metaError));

        var channelId = Guid.NewGuid().ToString("N");
        var channel = new Channel
        {
            Id = Channel.IdPrefix + channelId,
            Type = ChannelType.WhatsApp,
            DisplayName = body.DisplayName!,
            AgentId = config.Identifier,
            AllowedOrigins = [],
            Enabled = true,
            CreatedAt = DateTime.UtcNow,
            WhatsApp = settings,
        };

        var (reserved, owner, reservationCv) = await TryReserveWhatsAppNumberAsync(
            store, settings.PhoneNumberId, app.Database, channel.Id!, ct);
        if (reserved == false)
            return Results.BadRequest(new ApiErrorResponse(
                WhatsAppNumberAlreadyConnected(settings.DisplayPhoneNumber, owner)));

        // only after the reservation: a refused request must not change anything at Meta
        if (await WhatsAppConnection.SubscribeAppAsync(whatsApp, settings, ct) is { } subscribeError)
        {
            await TryReleaseWhatsAppAsync(store, settings.PhoneNumberId, app.Database, channel.Id!);
            return Results.BadRequest(new ApiErrorResponse(subscribeError));
        }

        try
        {
            using var session = store.OpenAsyncSession(app.Database);
            await session.StoreAsync(channel, ct);
            await session.SaveChangesAsync(ct);
        }
        catch
        {
            await TryReleaseWhatsAppAsync(store, settings.PhoneNumberId, app.Database, channel.Id!);
            throw;
        }

        if (await ConfirmWhatsAppReservationAsync(
                store, settings.PhoneNumberId, app.Database, channel.Id!, reservationCv!, ct) == false)
        {
            try
            {
                using var session = store.OpenAsyncSession(app.Database);
                session.Delete(channel.Id!);
                await session.SaveChangesAsync(ct);
            }
            catch (Exception e)
            {
                if (logger.IsWarnEnabled)
                    logger.Warn($"WhatsApp channel {channelId} was not rolled back after losing the number reservation: {e.Message}");
            }

            await TryReleaseWhatsAppAsync(store, settings.PhoneNumberId, app.Database, channel.Id!);
            return Results.BadRequest(new ApiErrorResponse(
                WhatsAppNumberAlreadyConnected(settings.DisplayPhoneNumber, null)));
        }

        channelManager.Wake();

        if (logger.IsInfoEnabled)
            logger.Info($"Provisioned WhatsApp channel slug={app.Slug} channelId={channelId} agentId={config.Identifier} phoneNumberId={settings.PhoneNumberId} messagingAccountId={settings.MessagingAccountId}");

        return Results.Ok(new ProvisionChannelResponse(channelId));
    }

    private static async Task<IResult> ProvisionSlackAsync(
        App app,
        ProvisionChannelRequest body,
        IDocumentStore store,
        ISlackClient slackClient,
        ChannelManager channelManager,
        QuillLogger<ChannelsLogger> logger,
        CancellationToken ct)
    {
        var config = await AgentLookup.FindAsync(store, app.Database, body.AgentId, ct);
        if (config is null)
            return Results.BadRequest(new ApiErrorResponse($"unknown agentId '{body.AgentId}'"));

        if (body.AllowedOrigins is { Length: > 0 })
            return Results.BadRequest(new ApiErrorResponse("allowedOrigins does not apply to Slack channels"));

        var botToken = body.Slack?.BotToken?.Trim();
        if (string.IsNullOrEmpty(botToken))
            return Results.BadRequest(new ApiErrorResponse("slack.botToken is required for a Slack channel"));

        if (botToken.StartsWith("xoxb-", StringComparison.Ordinal) == false)
            return Results.BadRequest(new ApiErrorResponse(
                "slack.botToken must be the bot token (xoxb-) from the Slack app's OAuth page"));

        var appToken = body.Slack!.AppToken?.Trim();
        if (string.IsNullOrEmpty(appToken))
            return Results.BadRequest(new ApiErrorResponse("slack.appToken is required for a Slack channel"));

        if (appToken.StartsWith("xapp-", StringComparison.Ordinal) == false)
            return Results.BadRequest(new ApiErrorResponse(
                "slack.appToken must be the app-level token (xapp-) from the Slack app's Basic Information page"));

        if (TryValidateDisplayName(body.DisplayName, out var nameError) == false)
            return Results.BadRequest(new ApiErrorResponse(nameError!));

        if (ChannelParameterBindings.TryResolve(config, ChannelType.Slack, body.Slack.ParameterBindings, out var bindings, out var paramError) == false)
            return Results.BadRequest(new ApiErrorResponse(paramError!, Code: "missing_parameters"));

        SlackAuthInfo auth;
        try
        {
            auth = await slackClient.AuthTestAsync(botToken, ct);
        }
        catch (Exception e) when (SlackApiErrors.IsApiFailure(e))
        {
            return Results.BadRequest(new ApiErrorResponse(SlackApiErrors.DescribeBotTokenError(e)));
        }

        if (await ValidateSlackAppTokenAsync(slackClient, appToken, ct) is { } appTokenError)
            return Results.BadRequest(new ApiErrorResponse(appTokenError));

        var channelId = Guid.NewGuid().ToString("N");
        var channel = new Channel
        {
            Id = Channel.IdPrefix + channelId,
            Type = ChannelType.Slack,
            DisplayName = body.DisplayName!,
            AgentId = config.Identifier,
            AllowedOrigins = [],
            Enabled = true,
            CreatedAt = DateTime.UtcNow,
            Slack = new SlackSettings
            {
                TeamId = auth.TeamId,
                TeamName = auth.TeamName,
                BotUserId = auth.BotUserId,
                BotToken = botToken,
                AppToken = appToken,
                ConnectedAt = DateTime.UtcNow,
                ParameterBindings = bindings,
            },
        };

        var (reserved, owner, reservationCv) = await TryReserveSlackBotAsync(
            store, auth.TeamId, auth.BotUserId, app.Database, channel.Id!, ct);
        if (reserved == false)
            return Results.BadRequest(new ApiErrorResponse(SlackBotAlreadyConnected(auth.TeamName, auth.BotUserId, owner)));

        var (appTokenReserved, appTokenOwner, appTokenCv) = await TryReserveSlackAppTokenAsync(
            store, appToken, app.Database, channel.Id!, ct);
        if (appTokenReserved == false)
        {
            await TryReleaseSlackAsync(store, auth.TeamId, auth.BotUserId, app.Database, channel.Id!);
            return Results.BadRequest(new ApiErrorResponse(SlackAppTokenAlreadyUsed(appTokenOwner)));
        }

        try
        {
            using var session = store.OpenAsyncSession(app.Database);
            await session.StoreAsync(channel, ct);
            await session.SaveChangesAsync(ct);
        }
        catch
        {
            await TryReleaseSlackAsync(store, auth.TeamId, auth.BotUserId, app.Database, channel.Id!);
            await TryReleaseSlackAppTokenAsync(store, appToken, app.Database, channel.Id!);
            throw;
        }

        var botConfirmed = await ConfirmSlackReservationAsync(
            store, auth.TeamId, auth.BotUserId, app.Database, channel.Id!, reservationCv!, ct);
        var appTokenConfirmed = botConfirmed &&
                                await ConfirmSlackAppTokenAsync(store, appToken, app.Database, channel.Id!, appTokenCv!, ct);
        if (appTokenConfirmed == false)
        {
            try
            {
                using var session = store.OpenAsyncSession(app.Database);
                session.Delete(channel.Id!);
                await session.SaveChangesAsync(ct);
            }
            catch (Exception e)
            {
                if (logger.IsWarnEnabled)
                    logger.Warn($"Slack channel {channelId} was not rolled back after losing its reservation: {e.Message}");
            }

            await TryReleaseSlackAsync(store, auth.TeamId, auth.BotUserId, app.Database, channel.Id!);
            await TryReleaseSlackAppTokenAsync(store, appToken, app.Database, channel.Id!);
            return Results.BadRequest(new ApiErrorResponse(botConfirmed
                ? SlackAppTokenAlreadyUsed(null)
                : SlackBotAlreadyConnected(auth.TeamName, auth.BotUserId, null)));
        }

        channelManager.Wake();

        if (logger.IsInfoEnabled)
            logger.Info($"Provisioned Slack channel slug={app.Slug} channelId={channelId} agentId={config.Identifier} teamId={auth.TeamId} botUserId={auth.BotUserId}");

        return Results.Ok(new ProvisionChannelResponse(channelId));
    }

    private static async Task<IResult> ProvisionDiscordAsync(
        App app,
        ProvisionChannelRequest body,
        IDocumentStore store,
        DiscordSdk discord,
        ChannelManager channelManager,
        QuillLogger<ChannelsLogger> logger,
        CancellationToken ct)
    {
        var config = await AgentLookup.FindAsync(store, app.Database, body.AgentId, ct);
        if (config is null)
            return Results.BadRequest(new ApiErrorResponse($"unknown agentId '{body.AgentId}'"));

        if (body.AllowedOrigins is { Length: > 0 })
            return Results.BadRequest(new ApiErrorResponse("allowedOrigins does not apply to Discord channels"));

        var botToken = body.Discord?.BotToken?.Trim();
        if (string.IsNullOrEmpty(botToken))
            return Results.BadRequest(new ApiErrorResponse("discord.botToken is required for a Discord channel"));

        if (TryValidateDisplayName(body.DisplayName, out var nameError) == false)
            return Results.BadRequest(new ApiErrorResponse(nameError!));

        if (ChannelParameterBindings.TryResolve(config, ChannelType.Discord, body.Discord!.ParameterBindings, out var bindings, out var paramError) == false)
            return Results.BadRequest(new ApiErrorResponse(paramError!, Code: "missing_parameters"));

        var (identity, identityError, _) = await discord.GetBotIdentityAsync(botToken, ct);
        if (identity is null)
            return Results.BadRequest(new ApiErrorResponse(identityError!));

        var channelId = Guid.NewGuid().ToString("N");
        var channel = new Channel
        {
            Id = Channel.IdPrefix + channelId,
            Type = ChannelType.Discord,
            DisplayName = body.DisplayName!,
            AgentId = config.Identifier,
            AllowedOrigins = [],
            Enabled = true,
            CreatedAt = DateTime.UtcNow,
            Discord = new DiscordSettings
            {
                ApplicationId = identity.ApplicationId,
                BotUserId = identity.BotUserId,
                BotUsername = identity.BotUsername,
                BotToken = botToken,
                ConnectedAt = DateTime.UtcNow,
                ParameterBindings = bindings,
            },
        };

        var (reserved, owner, reservationCv) = await TryReserveDiscordBotAsync(
            store, identity.BotUserId, app.Database, channel.Id!, ct);
        if (reserved == false)
            return Results.BadRequest(new ApiErrorResponse(
                DiscordBotAlreadyConnected(identity.BotUsername, owner)));

        try
        {
            using var session = store.OpenAsyncSession(app.Database);
            await session.StoreAsync(channel, ct);
            await session.SaveChangesAsync(ct);
        }
        catch
        {
            await TryReleaseDiscordAsync(store, identity.BotUserId, app.Database, channel.Id!);
            throw;
        }

        if (await ConfirmDiscordReservationAsync(
                store, identity.BotUserId, app.Database, channel.Id!, reservationCv!, ct) == false)
        {
            try
            {
                using var session = store.OpenAsyncSession(app.Database);
                session.Delete(channel.Id!);
                await session.SaveChangesAsync(ct);
            }
            catch (Exception e)
            {
                if (logger.IsWarnEnabled)
                    logger.Warn($"Discord channel {channelId} was not rolled back after losing the bot reservation: {e.Message}");
            }

            await TryReleaseDiscordAsync(store, identity.BotUserId, app.Database, channel.Id!);
            return Results.BadRequest(new ApiErrorResponse(
                DiscordBotAlreadyConnected(identity.BotUsername, null)));
        }

        channelManager.Wake();

        if (logger.IsInfoEnabled)
            logger.Info($"Provisioned Discord channel slug={app.Slug} channelId={channelId} agentId={config.Identifier} applicationId={identity.ApplicationId} botUserId={identity.BotUserId}");

        return Results.Ok(new ProvisionChannelResponse(channelId));
    }

    private static async Task<IResult> ListChannelsAsync(
        string slug,
        IDocumentStore store,
        HttpContext ctx,
        CancellationToken ct)
    {
        var app = await AppLookup.LoadAppAsync(store, slug, ct);
        if (app is null)
            return Results.NotFound(new ApiErrorResponse($"no app with slug '{slug}'"));

        using var session = store.OpenAsyncSession(app.Database);
        var channels = await session.LoadAllStartingWithAsync<Channel>(Channel.IdPrefix, ct);

        var items = channels
            .OrderByDescending(c => c.CreatedAt)
            .Select(c => ChannelSummaryResponse.From(c, WhatsAppCallbackUrl(ctx, app, c)))
            .ToArray();

        return Results.Ok(items);
    }


    private static async Task<IResult> UpdateChannelAsync(
        string slug,
        string channelId,
        UpdateChannelRequest body,
        IDocumentStore store,
        ChannelManager channelManager,
        TelegramBotClientFactory botFactory,
        ISlackClient slackClient,
        DiscordSdk discord,
        WhatsAppApiClient whatsApp,
        QuillLogger<ChannelsLogger> logger,
        HttpContext ctx,
        CancellationToken ct)
    {
        if (body is null)
            return Results.BadRequest(new ApiErrorResponse("request body is required"));

        var app = await AppLookup.LoadAppAsync(store, slug, ct);
        if (app is null)
            return Results.NotFound(new ApiErrorResponse($"no app with slug '{slug}'"));

        using var session = store.OpenAsyncSession(app.Database);
        var channel = await session.LoadAsync<Channel>(Channel.IdPrefix + channelId, ct);
        if (channel is null)
            return Results.NotFound(new ApiErrorResponse($"no channel '{channelId}' in app '{slug}'"));

        if (RejectForeignSettings(channel.Type, body) is { } foreignSettings)
            return foreignSettings;

        return channel.Type switch
        {
            ChannelType.IFrame => await UpdateIFrameChannelAsync(session, channel, body, app.Slug, channelId, logger, ctx, ct),
            ChannelType.Telegram => await UpdateTelegramChannelAsync(session, channel, body, app, channelId, store, channelManager, botFactory, logger, ctx, ct),
            ChannelType.WhatsApp => await UpdateWhatsAppChannelAsync(session, channel, body, app, channelId, store, whatsApp, channelManager, logger, ctx, ct),
            ChannelType.Slack => await UpdateSlackChannelAsync(session, channel, body, app, channelId, store, slackClient, channelManager, logger, ct),
            ChannelType.Discord => await UpdateDiscordChannelAsync(session, channel, body, app, channelId, store, discord, channelManager, logger, ct),
            _ => Results.BadRequest(new ApiErrorResponse($"unsupported channel type '{channel.Type}'")),
        };
    }

    private static async Task<IResult> UpdateIFrameChannelAsync(
        IAsyncDocumentSession session,
        Channel channel,
        UpdateChannelRequest body,
        string slug,
        string channelId,
        QuillLogger<ChannelsLogger> logger,
        HttpContext ctx,
        CancellationToken ct)
    {
        if (body.AllowedOrigins is not null)
        {
            var origins = body.AllowedOrigins;
            if (TryNormalizeOrigins(origins, out var originError) == false)
                return Results.BadRequest(new ApiErrorResponse(originError!));
            channel.AllowedOrigins = origins;
        }

        if (body.DisplayName is not null)
        {
            if (TryValidateDisplayName(body.DisplayName, out var nameError) == false)
                return Results.BadRequest(new ApiErrorResponse(nameError!));
            channel.DisplayName = body.DisplayName;
        }

        if (body.Enabled is not null)
            channel.Enabled = body.Enabled.Value;

        await session.SaveChangesAsync(ct);

        if (logger.IsInfoEnabled)
            logger.Info(
                $"Updated embedded chat channel slug={slug} channelId={channelId} enabled={channel.Enabled}");

        if (logger.AuditEnabled)
            logger.Audit("PUT",
                $"Channel '{channelId}' in App '{slug}' enabled={channel.Enabled} " +
                $"origins=[{string.Join(", ", channel.AllowedOrigins)}]",
                ctx);

        return Results.Ok(ChannelSummaryResponse.From(channel));
    }

    private static async Task<IResult> UpdateTelegramChannelAsync(
        IAsyncDocumentSession session,
        Channel channel,
        UpdateChannelRequest body,
        App app,
        string channelId,
        IDocumentStore store,
        ChannelManager channelManager,
        TelegramBotClientFactory botFactory,
        QuillLogger<ChannelsLogger> logger,
        HttpContext ctx,
        CancellationToken ct)
    {
        if (body.AllowedOrigins is { Length: > 0 })
            return Results.BadRequest(new ApiErrorResponse("allowedOrigins does not apply to Telegram channels"));

        if (body.DisplayName is not null)
        {
            if (TryValidateDisplayName(body.DisplayName, out var nameError) == false)
                return Results.BadRequest(new ApiErrorResponse(nameError!));
            channel.DisplayName = body.DisplayName;
        }

        var tokenRotated = false;
        TelegramUser? rotatedBot = null;
        var previousBotId = 0L;
        string? previousBotToken = null;
        string? previousBotUsername = null;
        if (string.IsNullOrWhiteSpace(body.Telegram?.BotToken) == false)
        {
            var botToken = body.Telegram.BotToken.Trim();
            var (bot, botError) = await botFactory.ValidateBotTokenAsync(botToken, ct);
            if (bot is null)
                return Results.BadRequest(new ApiErrorResponse(botError!));

            if (bot.Id != channel.Telegram?.BotId)
            {
                rotatedBot = bot;
                previousBotId = channel.Telegram?.BotId ?? 0;
                previousBotToken = channel.Telegram?.BotToken;
                previousBotUsername = channel.Telegram?.BotUsername;
            }

            channel.Telegram ??= new TelegramSettings();
            channel.Telegram.BotToken = botToken;
            channel.Telegram.BotId = bot.Id;
            channel.Telegram.BotUsername = bot.Username ?? "";
            tokenRotated = true;
        }

        if (body.Telegram?.Messages is { } messages)
        {
            if (messages.TryNormalize(out var messagesError) == false)
                return Results.BadRequest(new ApiErrorResponse(messagesError!));

            channel.Telegram ??= new TelegramSettings();
            channel.Telegram.Messages = messages.HasAnyOverride ? messages : null;
        }

        if (body.Telegram?.ParameterBindings is { } suppliedBindings)
        {
            var config = await AgentLookup.FindAsync(store, app.Database, channel.AgentId, ct);
            if (config is null)
                return Results.BadRequest(new ApiErrorResponse($"unknown agentId '{channel.AgentId}'"));

            if (ChannelParameterBindings.TryResolve(config, ChannelType.Telegram, suppliedBindings, out var bindings, out var paramError) == false)
                return Results.BadRequest(new ApiErrorResponse(paramError!, Code: "missing_parameters"));

            channel.Telegram ??= new TelegramSettings();
            channel.Telegram.ParameterBindings = bindings;
        }

        if (body.Enabled is not null)
            channel.Enabled = body.Enabled.Value;

        string? rotationCv = null;
        if (rotatedBot is not null)
        {
            var (reserved, owner, cv) = await TryReserveBotAsync(store, rotatedBot.Id, app.Database, channel.Id!, ct);
            if (reserved == false)
                return Results.BadRequest(new ApiErrorResponse(AlreadyConnected(rotatedBot.Username, owner)));
            rotationCv = cv;
        }

        try
        {
            await session.SaveChangesAsync(ct);
        }
        catch
        {
            if (rotatedBot is not null)
                await TryReleaseBotAsync(store, rotatedBot.Id, app.Database, channel.Id!);
            throw;
        }

        if (rotatedBot is not null &&
            await ConfirmTelegramReservationAsync(store, rotatedBot.Id, app.Database, channel.Id!, rotationCv!, ct) == false)
        {
            try
            {
                channel.Telegram!.BotToken = previousBotToken ?? "";
                channel.Telegram.BotId = previousBotId;
                channel.Telegram.BotUsername = previousBotUsername ?? "";
                await session.SaveChangesAsync(ct);
            }
            catch (Exception e)
            {
                if (logger.IsWarnEnabled)
                    logger.Warn($"Telegram channel {channelId} was not rolled back after losing the bot reservation: {e.Message}");
            }

            await TryReleaseBotAsync(store, rotatedBot.Id, app.Database, channel.Id!);
            channelManager.Wake();
            return Results.BadRequest(new ApiErrorResponse(AlreadyConnected(rotatedBot.Username, null)));
        }

        // the old token stays reserved until the rotate is durable
        if (rotatedBot is not null && previousBotId > 0)
            await TryReleaseBotAsync(store, previousBotId, app.Database, channel.Id!);

        if (logger.IsInfoEnabled)
            logger.Info(
                $"Updated Telegram channel slug={app.Slug} channelId={channelId} " +
                $"enabled={channel.Enabled} tokenRotated={tokenRotated}");

        if (logger.AuditEnabled)
            logger.Audit("UPDATE", $"Channel '{channelId}' in App '{app.Slug}'", ctx);

        channelManager.Wake();

        return Results.Ok(ChannelSummaryResponse.From(channel));
    }

    private static async Task<IResult> UpdateWhatsAppChannelAsync(
        IAsyncDocumentSession session,
        Channel channel,
        UpdateChannelRequest body,
        App app,
        string channelId,
        IDocumentStore store,
        WhatsAppApiClient whatsApp,
        ChannelManager channelManager,
        QuillLogger<ChannelsLogger> logger,
        HttpContext ctx,
        CancellationToken ct)
    {
        if (body.AllowedOrigins is { Length: > 0 })
            return Results.BadRequest(new ApiErrorResponse("allowedOrigins does not apply to WhatsApp channels"));

        if (body.DisplayName is not null)
        {
            if (TryValidateDisplayName(body.DisplayName, out var nameError) == false)
                return Results.BadRequest(new ApiErrorResponse(nameError!));
            channel.DisplayName = body.DisplayName;
        }

        var settings = channel.WhatsApp ??= new WhatsAppSettings();

        if (body.WhatsApp?.ParameterBindings is { } suppliedBindings)
        {
            var config = await AgentLookup.FindAsync(store, app.Database, channel.AgentId, ct);
            if (config is null)
                return Results.BadRequest(new ApiErrorResponse($"unknown agentId '{channel.AgentId}'"));

            if (ChannelParameterBindings.TryResolve(config, ChannelType.WhatsApp, suppliedBindings, out var bindings, out var paramError) == false)
                return Results.BadRequest(new ApiErrorResponse(paramError!, Code: "missing_parameters"));

            settings.ParameterBindings = bindings;
        }

        if (body.WhatsApp?.Greeting is { } suppliedGreeting)
        {
            var greeting = suppliedGreeting.Trim();
            if (WhatsAppSettings.ValidateGreeting(greeting) is { } greetingError)
                return Results.BadRequest(new ApiErrorResponse(greetingError));

            settings.Greeting = greeting.Length == 0 ? null : greeting;
        }

        if (body.Enabled is not null)
            channel.Enabled = body.Enabled.Value;

        var tokenRotated = string.IsNullOrWhiteSpace(body.WhatsApp?.AccessToken) == false;
        if (tokenRotated)
            settings.AccessToken = body.WhatsApp!.AccessToken!.Trim();

        var appSecretRotated = string.IsNullOrWhiteSpace(body.WhatsApp?.AppSecret) == false;
        if (appSecretRotated)
            settings.AppSecret = body.WhatsApp!.AppSecret!.Trim();

        if (tokenRotated || appSecretRotated)
        {
            if (WhatsAppConnection.ValidateFormat(settings) is { } formatError)
                return Results.BadRequest(new ApiErrorResponse(formatError));

            if (await WhatsAppConnection.ValidateWithMetaAsync(whatsApp, settings, ct) is { } metaError)
                return Results.BadRequest(new ApiErrorResponse(metaError));

            // the new values can belong to another Meta app, which gets no messages until it is subscribed
            if (await WhatsAppConnection.SubscribeAppAsync(whatsApp, settings, ct) is { } subscribeError)
                return Results.BadRequest(new ApiErrorResponse(subscribeError));
        }

        await session.SaveChangesAsync(ct);

        channelManager.Wake();

        if (logger.IsInfoEnabled)
            logger.Info($"Updated WhatsApp channel slug={app.Slug} channelId={channelId} enabled={channel.Enabled} tokenRotated={tokenRotated} appSecretRotated={appSecretRotated}");

        return Results.Ok(ChannelSummaryResponse.From(channel, WhatsAppCallbackUrl(ctx, app, channel)));
    }

    private static async Task<IResult> UpdateSlackChannelAsync(
        IAsyncDocumentSession session,
        Channel channel,
        UpdateChannelRequest body,
        App app,
        string channelId,
        IDocumentStore store,
        ISlackClient slackClient,
        ChannelManager channelManager,
        QuillLogger<ChannelsLogger> logger,
        CancellationToken ct)
    {
        if (body.AllowedOrigins is { Length: > 0 })
            return Results.BadRequest(new ApiErrorResponse("allowedOrigins does not apply to Slack channels"));

        if (body.Slack?.SigningSecret is not null)
            return Results.BadRequest(new ApiErrorResponse(
                "slack.signingSecret is no longer used; Socket Mode channels take slack.appToken instead"));

        var settings = channel.Slack ??= new SlackSettings();
        var before = (channel.DisplayName, channel.Enabled, settings.BotToken, settings.TeamName, settings.AppToken, settings.ParameterBindings);

        if (body.DisplayName is not null)
        {
            if (TryValidateDisplayName(body.DisplayName, out var nameError) == false)
                return Results.BadRequest(new ApiErrorResponse(nameError!));
            channel.DisplayName = body.DisplayName;
        }

        var tokenRotated = false;
        if (string.IsNullOrWhiteSpace(body.Slack?.BotToken) == false)
        {
            var botToken = body.Slack.BotToken.Trim();
            if (botToken.StartsWith("xoxb-", StringComparison.Ordinal) == false)
                return Results.BadRequest(new ApiErrorResponse(
                    "slack.botToken must be the bot token (xoxb-) from the Slack app's OAuth page"));

            SlackAuthInfo auth;
            try
            {
                auth = await slackClient.AuthTestAsync(botToken, ct);
            }
            catch (Exception e) when (SlackApiErrors.IsApiFailure(e))
            {
                return Results.BadRequest(new ApiErrorResponse(SlackApiErrors.DescribeBotTokenError(e)));
            }

            if (auth.TeamId != settings.TeamId || auth.BotUserId != settings.BotUserId)
                return Results.BadRequest(new ApiErrorResponse(
                    "the token belongs to a different workspace or bot; connect it as a new channel instead"));

            settings.BotToken = botToken;
            settings.TeamName = auth.TeamName;
            tokenRotated = true;
        }

        var appTokenRotated = false;
        var previousAppToken = settings.AppToken;
        string? appTokenCv = null;
        if (string.IsNullOrWhiteSpace(body.Slack?.AppToken) == false)
        {
            var appToken = body.Slack.AppToken.Trim();
            if (appToken.StartsWith("xapp-", StringComparison.Ordinal) == false)
                return Results.BadRequest(new ApiErrorResponse(
                    "slack.appToken must be the app-level token (xapp-) from the Slack app's Basic Information page"));

            if (await ValidateSlackAppTokenAsync(slackClient, appToken, ct) is { } appTokenError)
                return Results.BadRequest(new ApiErrorResponse(appTokenError));

            if (appToken != previousAppToken)
            {
                var (reserved, owner, cv) = await TryReserveSlackAppTokenAsync(store, appToken, app.Database, channel.Id!, ct);
                if (reserved == false)
                    return Results.BadRequest(new ApiErrorResponse(SlackAppTokenAlreadyUsed(owner)));
                appTokenCv = cv;
            }

            settings.AppToken = appToken;
            appTokenRotated = true;
        }

        if (body.Slack?.ParameterBindings is { } suppliedBindings)
        {
            var config = await AgentLookup.FindAsync(store, app.Database, channel.AgentId, ct);
            if (config is null)
                return Results.BadRequest(new ApiErrorResponse($"unknown agentId '{channel.AgentId}'"));

            if (ChannelParameterBindings.TryResolve(config, ChannelType.Slack, suppliedBindings, out var bindings, out var paramError) == false)
                return Results.BadRequest(new ApiErrorResponse(paramError!, Code: "missing_parameters"));

            settings.ParameterBindings = bindings;
        }

        if (body.Enabled is not null)
            channel.Enabled = body.Enabled.Value;

        try
        {
            await session.SaveChangesAsync(ct);
        }
        catch
        {
            if (appTokenCv is not null)
                await TryReleaseSlackAppTokenAsync(store, settings.AppToken, app.Database, channel.Id!);
            throw;
        }

        if (appTokenCv is not null)
        {
            if (await ConfirmSlackAppTokenAsync(store, settings.AppToken, app.Database, channel.Id!, appTokenCv, ct) == false)
            {
                var lost = settings.AppToken;
                (channel.DisplayName, channel.Enabled, settings.BotToken, settings.TeamName, settings.AppToken, settings.ParameterBindings) = before;
                try
                {
                    await session.SaveChangesAsync(CancellationToken.None);
                }
                finally
                {
                    await TryReleaseSlackAppTokenAsync(store, lost, app.Database, channel.Id!);
                }
                channelManager.Wake();
                return Results.BadRequest(new ApiErrorResponse(SlackAppTokenAlreadyUsed(null)));
            }

            if (previousAppToken.Length > 0)
                await TryReleaseSlackAppTokenAsync(store, previousAppToken, app.Database, channel.Id!);
        }

        channelManager.Wake();

        if (logger.IsInfoEnabled)
            logger.Info($"Updated Slack channel slug={app.Slug} channelId={channelId} enabled={channel.Enabled} tokenRotated={tokenRotated} appTokenRotated={appTokenRotated}");

        return Results.Ok(ChannelSummaryResponse.From(channel));
    }

    private static async Task<IResult> UpdateDiscordChannelAsync(
        IAsyncDocumentSession session,
        Channel channel,
        UpdateChannelRequest body,
        App app,
        string channelId,
        IDocumentStore store,
        DiscordSdk discord,
        ChannelManager channelManager,
        QuillLogger<ChannelsLogger> logger,
        CancellationToken ct)
    {
        if (body.AllowedOrigins is { Length: > 0 })
            return Results.BadRequest(new ApiErrorResponse("allowedOrigins does not apply to Discord channels"));

        if (body.DisplayName is not null)
        {
            if (TryValidateDisplayName(body.DisplayName, out var nameError) == false)
                return Results.BadRequest(new ApiErrorResponse(nameError!));
            channel.DisplayName = body.DisplayName;
        }

        var settings = channel.Discord ??= new DiscordSettings();

        var tokenRotated = false;
        if (string.IsNullOrWhiteSpace(body.Discord?.BotToken) == false)
        {
            var botToken = body.Discord.BotToken.Trim();

            var (user, userError, _) = await discord.CheckBotTokenAsync(botToken, ct);
            if (user is null)
                return Results.BadRequest(new ApiErrorResponse(userError!));

            if (user.BotUserId != settings.BotUserId)
                return Results.BadRequest(new ApiErrorResponse(
                    "the token belongs to a different bot; connect it as a new channel instead"));

            settings.BotToken = botToken;
            settings.BotUsername = user.BotUsername;
            tokenRotated = true;
        }

        if (body.Discord?.ParameterBindings is { } suppliedBindings)
        {
            var config = await AgentLookup.FindAsync(store, app.Database, channel.AgentId, ct);
            if (config is null)
                return Results.BadRequest(new ApiErrorResponse($"unknown agentId '{channel.AgentId}'"));

            if (ChannelParameterBindings.TryResolve(config, ChannelType.Discord, suppliedBindings, out var bindings, out var paramError) == false)
                return Results.BadRequest(new ApiErrorResponse(paramError!, Code: "missing_parameters"));

            settings.ParameterBindings = bindings;
        }

        if (body.Enabled is not null)
            channel.Enabled = body.Enabled.Value;

        await session.SaveChangesAsync(ct);

        channelManager.Wake();

        if (logger.IsInfoEnabled)
            logger.Info($"Updated Discord channel slug={app.Slug} channelId={channelId} enabled={channel.Enabled} tokenRotated={tokenRotated}");

        return Results.Ok(ChannelSummaryResponse.From(channel));
    }


    private static async Task<IResult> DeleteChannelAsync(
        string slug,
        string channelId,
        IDocumentStore store,
        ChannelManager channelManager,
        QuillLogger<ChannelsLogger> logger,
        HttpContext ctx,
        CancellationToken ct)
    {
        var app = await AppLookup.LoadAppAsync(store, slug, ct);
        if (app is null)
            return Results.NotFound(new ApiErrorResponse($"no app with slug '{slug}'"));

        using var session = store.OpenAsyncSession(app.Database);
        var channel = await session.LoadAsync<Channel>(Channel.IdPrefix + channelId, ct);
        if (channel is null)
            return Results.NotFound(new ApiErrorResponse($"no channel '{channelId}' in app '{slug}'"));

        return channel.Type switch
        {
                ChannelType.IFrame => await DeleteIFrameChannelAsync(session, channel, app.Slug, channelId, logger, ctx, ct),
            ChannelType.Telegram => await DeleteTelegramChannelAsync(session, channel, app, channelId, store, channelManager, logger, ctx, ct),
            ChannelType.WhatsApp => await DeleteWhatsAppChannelAsync(
                session, channel, app, channelId, store, channelManager, logger, ct),
            ChannelType.Slack => await DeleteSlackChannelAsync(session, channel, app, channelId, store, channelManager, logger, ct),
            ChannelType.Discord => await DeleteDiscordChannelAsync(
                session, channel, app, channelId, store, channelManager, logger, ct),
            _ => Results.BadRequest(new ApiErrorResponse($"unsupported channel type '{channel.Type}'")),
        };
    }

    private static async Task<IResult> DeleteIFrameChannelAsync(
        IAsyncDocumentSession session,
        Channel channel,
        string slug,
        string channelId,
        QuillLogger<ChannelsLogger> logger,
        HttpContext ctx,
        CancellationToken ct)
    {
        var links = await session.LoadAllStartingWithAsync<EmbedLink>(EmbedLink.IdPrefix, ct);
        var revoked = 0;
        foreach (var link in links)
        {
            if (link.Revoked == false &&
                string.Equals(link.ChannelId, channel.ShortId, StringComparison.OrdinalIgnoreCase))
            {
                link.Revoked = true;
                revoked++;
            }
        }

        session.Delete(channel);
        await session.SaveChangesAsync(ct);

        if (logger.IsInfoEnabled)
            logger.Info($"Deleted embedded chat channel slug={slug} channelId={channelId} revokedLinks={revoked}");
        if (logger.AuditEnabled)
            logger.Audit("DELETE", $"Channel '{channelId}' in App '{slug}'", ctx);

        return Results.NoContent();
    }

    private static async Task<IResult> DeleteTelegramChannelAsync(
        IAsyncDocumentSession session,
        Channel channel,
        App app,
        string channelId,
        IDocumentStore store,
        ChannelManager channelManager,
        QuillLogger<ChannelsLogger> logger,
        HttpContext ctx,
        CancellationToken ct)
    {
        session.Delete(channel);
        await session.SaveChangesAsync(ct);

        if (channel.Telegram?.BotId is > 0)
            await TryReleaseBotAsync(store, channel.Telegram.BotId, app.Database, channel.Id!);

        channelManager.Wake();

        if (logger.IsInfoEnabled)
            logger.Info($"Deleted Telegram channel slug={app.Slug} channelId={channelId}");
        if (logger.AuditEnabled)
            logger.Audit("DELETE", $"Channel '{channelId}' in App '{app.Slug}'", ctx);
        return Results.NoContent();
    }

    private static async Task<IResult> DeleteWhatsAppChannelAsync(
        IAsyncDocumentSession session,
        Channel channel,
        App app,
        string channelId,
        IDocumentStore store,
        ChannelManager channelManager,
        QuillLogger<ChannelsLogger> logger,
        CancellationToken ct)
    {
        // the Meta app stays subscribed: another number of the same messaging account can depend on it
        session.Delete(channel);
        await session.SaveChangesAsync(ct);

        if (channel.WhatsApp is { PhoneNumberId.Length: > 0 } settings)
            await TryReleaseWhatsAppAsync(store, settings.PhoneNumberId, app.Database, channel.Id!);

        channelManager.Wake();

        if (logger.IsInfoEnabled)
            logger.Info($"Deleted WhatsApp channel slug={app.Slug} channelId={channelId}");
        return Results.NoContent();
    }

    private static async Task<IResult> DeleteSlackChannelAsync(
        IAsyncDocumentSession session,
        Channel channel,
        App app,
        string channelId,
        IDocumentStore store,
        ChannelManager channelManager,
        QuillLogger<ChannelsLogger> logger,
        CancellationToken ct)
    {
        session.Delete(channel);
        await session.SaveChangesAsync(ct);

        if (channel.Slack is { TeamId.Length: > 0, BotUserId.Length: > 0 } settings)
            await TryReleaseSlackAsync(store, settings.TeamId, settings.BotUserId, app.Database, channel.Id!);

        if (channel.Slack is { AppToken.Length: > 0 } withAppToken)
            await TryReleaseSlackAppTokenAsync(store, withAppToken.AppToken, app.Database, channel.Id!);

        channelManager.Wake();

        if (logger.IsInfoEnabled)
            logger.Info($"Deleted Slack channel slug={app.Slug} channelId={channelId}");
        return Results.NoContent();
    }

    private static async Task<IResult> DeleteDiscordChannelAsync(
        IAsyncDocumentSession session,
        Channel channel,
        App app,
        string channelId,
        IDocumentStore store,
        ChannelManager channelManager,
        QuillLogger<ChannelsLogger> logger,
        CancellationToken ct)
    {
        session.Delete(channel);
        await session.SaveChangesAsync(ct);

        if (channel.Discord is { BotUserId.Length: > 0 } settings)
            await TryReleaseDiscordAsync(store, settings.BotUserId, app.Database, channel.Id!);

        channelManager.Wake();

        if (logger.IsInfoEnabled)
            logger.Info($"Deleted Discord channel slug={app.Slug} channelId={channelId}");
        return Results.NoContent();
    }

    private static string AlreadyConnected(string? botUsername, string? ownerDatabase) =>
        ownerDatabase is null
            ? $"bot @{botUsername} is already connected"
            : $"bot @{botUsername} is already connected in app '{ownerDatabase}'";

    private static Task<ChannelBotReservations.Claim> TryReserveBotAsync(
        IDocumentStore store, long botId, string database, string channelId, CancellationToken ct) =>
        ChannelBotReservations.TryClaimAsync<TelegramBotReservation>(
            store, TelegramBotReservation.IdFor(botId), database, channelId,
            channel => channel?.Telegram?.BotId == botId, storeCompanions: null, ct);

    private static Task<bool> ConfirmTelegramReservationAsync(
        IDocumentStore store, long botId, string database, string channelId, string changeVector,
        CancellationToken ct) =>
        ChannelBotReservations.TryConfirmAsync(
            store, TelegramBotReservation.IdFor(botId),
            new TelegramBotReservation { Database = database, ChannelId = channelId },
            changeVector, ct);

    private static Task TryReleaseBotAsync(
        IDocumentStore store, long botId, string database, string channelId) =>
        ChannelBotReservations.ReleaseAsync<TelegramBotReservation>(
            store, TelegramBotReservation.IdFor(botId), database, channelId, releaseCompanions: null);

    private static string SlackBotAlreadyConnected(string teamName, string botUserId, string? ownerDatabase)
    {
        var bot = string.IsNullOrEmpty(teamName) ? botUserId : $"{botUserId} in workspace '{teamName}'";
        return ownerDatabase is null
            ? $"Slack bot {bot} is already connected"
            : $"Slack bot {bot} is already connected in app '{ownerDatabase}'";
    }

    private static Task<ChannelBotReservations.Claim> TryReserveSlackBotAsync(
        IDocumentStore store, string teamId, string botUserId, string database, string channelId,
        CancellationToken ct) =>
        ChannelBotReservations.TryClaimAsync<SlackBotReservation>(
            store, SlackBotReservation.IdFor(teamId, botUserId), database, channelId,
            channel => channel?.Slack is { } settings && settings.TeamId == teamId && settings.BotUserId == botUserId,
            storeCompanions: null, ct);

    private static Task<bool> ConfirmSlackReservationAsync(
        IDocumentStore store, string teamId, string botUserId, string database, string channelId,
        string changeVector, CancellationToken ct) =>
        ChannelBotReservations.TryConfirmAsync(
            store, SlackBotReservation.IdFor(teamId, botUserId),
            new SlackBotReservation { Database = database, ChannelId = channelId },
            changeVector, ct);

    private static Task TryReleaseSlackAsync(
        IDocumentStore store, string teamId, string botUserId, string database, string channelId) =>
        ChannelBotReservations.ReleaseAsync<SlackBotReservation>(
            store, SlackBotReservation.IdFor(teamId, botUserId), database, channelId, releaseCompanions: null);

    private static string SlackAppTokenAlreadyUsed(string? ownerDatabase) =>
        ownerDatabase is null
            ? "this app-level token is already used by another Slack channel; each channel needs its own Slack app"
            : $"this app-level token is already used by a Slack channel in app '{ownerDatabase}'; each channel needs its own Slack app";

    private static Task<ChannelBotReservations.Claim> TryReserveSlackAppTokenAsync(
        IDocumentStore store, string appToken, string database, string channelId, CancellationToken ct)
    {
        var reservationId = SlackAppTokenReservation.IdFor(appToken);
        return ChannelBotReservations.TryClaimAsync<SlackAppTokenReservation>(
            store, reservationId, database, channelId,
            channel => channel?.Slack is { AppToken.Length: > 0 } settings &&
                       SlackAppTokenReservation.IdFor(settings.AppToken) == reservationId,
            storeCompanions: null, ct);
    }

    private static Task<bool> ConfirmSlackAppTokenAsync(
        IDocumentStore store, string appToken, string database, string channelId, string changeVector,
        CancellationToken ct) =>
        ChannelBotReservations.TryConfirmAsync(
            store, SlackAppTokenReservation.IdFor(appToken),
            new SlackAppTokenReservation { Database = database, ChannelId = channelId },
            changeVector, ct);

    private static Task TryReleaseSlackAppTokenAsync(
        IDocumentStore store, string appToken, string database, string channelId) =>
        ChannelBotReservations.ReleaseAsync<SlackAppTokenReservation>(
            store, SlackAppTokenReservation.IdFor(appToken), database, channelId, releaseCompanions: null);

    private static async Task<string?> ValidateSlackAppTokenAsync(
        ISlackClient slackClient, string appToken, CancellationToken ct)
    {
        try
        {
            await slackClient.OpenSocketAsync(appToken, ct);
            return null;
        }
        catch (Exception e) when (SlackApiErrors.IsApiFailure(e))
        {
            return SlackApiErrors.DescribeAppTokenCheckError(e);
        }
    }

    private static string DiscordBotAlreadyConnected(string botUsername, string? ownerDatabase) =>
        ownerDatabase is null
            ? $"Discord bot {botUsername} is already connected"
            : $"Discord bot {botUsername} is already connected in app '{ownerDatabase}'";

    private static Task<ChannelBotReservations.Claim> TryReserveDiscordBotAsync(
        IDocumentStore store, string botUserId, string database, string channelId, CancellationToken ct) =>
        ChannelBotReservations.TryClaimAsync<DiscordBotReservation>(
            store, DiscordBotReservation.IdFor(botUserId), database, channelId,
            channel => channel?.Discord is { } settings && settings.BotUserId == botUserId,
            storeCompanions: null, ct);

    private static Task<bool> ConfirmDiscordReservationAsync(
        IDocumentStore store, string botUserId, string database, string channelId, string changeVector,
        CancellationToken ct) =>
        ChannelBotReservations.TryConfirmAsync(
            store, DiscordBotReservation.IdFor(botUserId),
            new DiscordBotReservation { Database = database, ChannelId = channelId },
            changeVector, ct);

    private static Task TryReleaseDiscordAsync(
        IDocumentStore store, string botUserId, string database, string channelId) =>
        ChannelBotReservations.ReleaseAsync<DiscordBotReservation>(
            store, DiscordBotReservation.IdFor(botUserId), database, channelId, releaseCompanions: null);

    private static string WhatsAppNumberAlreadyConnected(string displayPhoneNumber, string? ownerDatabase) =>
        ownerDatabase is null
            ? $"WhatsApp number {displayPhoneNumber} is already connected"
            : $"WhatsApp number {displayPhoneNumber} is already connected in app '{ownerDatabase}'";

    private static Task<ChannelBotReservations.Claim> TryReserveWhatsAppNumberAsync(
        IDocumentStore store, string phoneNumberId, string database, string channelId, CancellationToken ct) =>
        ChannelBotReservations.TryClaimAsync<WhatsAppNumberReservation>(
            store, WhatsAppNumberReservation.IdFor(phoneNumberId), database, channelId,
            channel => channel?.WhatsApp is { } settings && settings.PhoneNumberId == phoneNumberId,
            storeCompanions: null, ct);

    private static Task<bool> ConfirmWhatsAppReservationAsync(
        IDocumentStore store, string phoneNumberId, string database, string channelId, string changeVector,
        CancellationToken ct) =>
        ChannelBotReservations.TryConfirmAsync(
            store, WhatsAppNumberReservation.IdFor(phoneNumberId),
            new WhatsAppNumberReservation { Database = database, ChannelId = channelId },
            changeVector, ct);

    private static Task TryReleaseWhatsAppAsync(
        IDocumentStore store, string phoneNumberId, string database, string channelId) =>
        ChannelBotReservations.ReleaseAsync<WhatsAppNumberReservation>(
            store, WhatsAppNumberReservation.IdFor(phoneNumberId), database, channelId, releaseCompanions: null);

    private static string? WhatsAppCallbackUrl(HttpContext ctx, App app, Channel channel)
    {
        if (channel.Type != ChannelType.WhatsApp)
            return null;

        // Meta calls public.*, like the visitors of an embedded chat; swap the leading DNS label regardless of caller host
        var publicHost = ApplianceHost.WithSubdomain(ctx.Request.Host, "public");
        return $"{ctx.Request.Scheme}://{publicHost.ToUriComponent()}{ctx.Request.PathBase}/apps/{app.Slug}/whatsapp/{channel.ShortId}";
    }

    private static bool TryNormalizeOrigins(string[] origins, out string? error)
    {
        error = null;

        if (origins.Length > MaxAllowedOrigins)
        {
            error = $"allowedOrigins exceeds limit of {MaxAllowedOrigins} entries";
            return false;
        }

        for (var i = 0; i < origins.Length; i++)
        {
            var origin = origins[i];
            if (string.IsNullOrWhiteSpace(origin) || origin.Length > MaxOriginLength)
            {
                error = $"allowedOrigins entry is empty or exceeds {MaxOriginLength} chars";
                return false;
            }

            if (origin == "*")
            {
                error = "wildcard '*' is not an allowed origin; list explicit http(s) origins";
                return false;
            }

            if (!Uri.TryCreate(origin, UriKind.Absolute, out var uri) ||
                (uri.Scheme != Uri.UriSchemeHttp && uri.Scheme != Uri.UriSchemeHttps) ||
                (uri.AbsolutePath != "" && uri.AbsolutePath != "/") ||
                string.IsNullOrEmpty(uri.Query) == false ||
                string.IsNullOrEmpty(uri.Fragment) == false ||
                string.IsNullOrEmpty(uri.UserInfo) == false)
            {
                error = $"allowedOrigins entry '{origin}' is not an origin (scheme+host[:port] only)";
                return false;
            }

            origins[i] = $"{uri.Scheme}://{uri.Authority}";
        }

        return true;
    }

    // cap length + forbid control chars: operator-on-operator stored-XSS guard
    private static bool TryValidateDisplayName(string? displayName, out string? error)
    {
        error = null;
        if (string.IsNullOrWhiteSpace(displayName))
        {
            error = "displayName is required";
            return false;
        }

        if (displayName.Length > MaxDisplayNameLength)
        {
            error = $"displayName exceeds {MaxDisplayNameLength} chars";
            return false;
        }

        if (displayName.Any(char.IsControl))
        {
            error = "displayName contains control characters";
            return false;
        }

        return true;
    }

    internal sealed class ChannelsLogger;
}
