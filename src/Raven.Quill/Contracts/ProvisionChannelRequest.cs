using Raven.Quill.Channels;

namespace Raven.Quill.Contracts;

public sealed record ProvisionChannelRequest(
    ChannelType? Type,
    string AgentId,
    string[]? AllowedOrigins,
    string? DisplayName = null,
    TelegramProvisionRequest? Telegram = null,
    SlackProvisionRequest? Slack = null,
    DiscordProvisionRequest? Discord = null,
    WhatsAppProvisionRequest? WhatsApp = null);

public sealed record TelegramProvisionRequest(
    string? BotToken,
    Dictionary<string, ChannelParameterBinding>? ParameterBindings = null);

public sealed record SlackProvisionRequest(
    string? BotToken,
    string? AppToken,
    Dictionary<string, ChannelParameterBinding>? ParameterBindings = null);

public sealed record DiscordProvisionRequest(
    string? BotToken,
    Dictionary<string, ChannelParameterBinding>? ParameterBindings = null);

public sealed record WhatsAppProvisionRequest(
    string? AccessToken,
    string? PhoneNumberId,
    string? MessagingAccountId,
    string? AppSecret,
    Dictionary<string, ChannelParameterBinding>? ParameterBindings = null);
