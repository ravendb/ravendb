using Raven.Quill.Channels;

namespace Raven.Quill.Contracts;

// no secrets: never projects binding id / bot token / Slack, Discord or WhatsApp credentials
public sealed record ChannelSummaryResponse(
    string ChannelId,
    ChannelType Type,
    string AgentId,
    string DisplayName,
    bool Enabled,
    DateTime CreatedAt,
    string[] AllowedOrigins,
    TelegramSummaryResponse? Telegram = null,
    SlackSummaryResponse? Slack = null,
    DiscordSummaryResponse? Discord = null,
    WhatsAppSummaryResponse? WhatsApp = null,
    string? SetupError = null)
{
    /// <param name="callbackUrl">Only a WhatsApp channel has one: the address that Meta calls.</param>
    internal static ChannelSummaryResponse From(Channel channel, string? callbackUrl = null) => new(
        channel.ShortId,
        channel.Type,
        channel.AgentId,
        channel.DisplayName,
        channel.Enabled,
        channel.CreatedAt,
        channel.AllowedOrigins,
        channel.Telegram is null
            ? null
            : new TelegramSummaryResponse(
                channel.Telegram.BotUsername,
                channel.Telegram.ParameterBindings,
                channel.Telegram.Messages),
        channel.Slack is null
            ? null
            : new SlackSummaryResponse(
                channel.Slack.TeamId,
                channel.Slack.TeamName,
                channel.Slack.BotUserId,
                channel.Slack.ParameterBindings),
        channel.Discord is null
            ? null
            : new DiscordSummaryResponse(
                channel.Discord.ApplicationId,
                channel.Discord.BotUserId,
                channel.Discord.BotUsername,
                channel.Discord.ParameterBindings),
        channel.WhatsApp is null
            ? null
            : new WhatsAppSummaryResponse(
                channel.WhatsApp.PhoneNumberId,
                channel.WhatsApp.MessagingAccountId,
                channel.WhatsApp.DisplayPhoneNumber,
                channel.WhatsApp.VerifiedName,
                channel.WhatsApp.AccessTokenExpiresAt,
                callbackUrl,
                channel.WhatsApp.VerifyToken,
                channel.WhatsApp.Greeting,
                channel.WhatsApp.ParameterBindings),
        channel.Type == ChannelType.Slack ? SlackSettings.SetupErrorOf(channel.Slack) : null);
}

public sealed record TelegramSummaryResponse(
    string BotUsername,
    Dictionary<string, ChannelParameterBinding> ParameterBindings,
    TelegramChannelMessages? Messages);

public sealed record SlackSummaryResponse(
    string TeamId,
    string TeamName,
    string BotUserId,
    Dictionary<string, ChannelParameterBinding> ParameterBindings);

public sealed record DiscordSummaryResponse(
    string ApplicationId,
    string BotUserId,
    string BotUsername,
    Dictionary<string, ChannelParameterBinding> ParameterBindings);

/// <param name="AccessTokenExpiresAt">Null for a token that never expires.</param>
/// <param name="VerifyToken">Not a secret of the user: they copy it to Meta together with the callback URL.</param>
/// <param name="Greeting">Null for the default text.</param>
public sealed record WhatsAppSummaryResponse(
    string PhoneNumberId,
    string MessagingAccountId,
    string DisplayPhoneNumber,
    string VerifiedName,
    DateTime? AccessTokenExpiresAt,
    string? CallbackUrl,
    string VerifyToken,
    string? Greeting,
    Dictionary<string, ChannelParameterBinding> ParameterBindings);
