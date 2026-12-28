using Raven.Quill.Channels;

namespace Raven.Quill.Contracts;

public sealed record UpdateChannelRequest(
    string? DisplayName,
    string[]? AllowedOrigins,
    bool? Enabled,
    TelegramUpdateRequest? Telegram = null,
    SlackUpdateRequest? Slack = null,
    DiscordUpdateRequest? Discord = null,
    WhatsAppUpdateRequest? WhatsApp = null);

public sealed record TelegramUpdateRequest(
    string? BotToken = null,
    TelegramChannelMessages? Messages = null,
    Dictionary<string, ChannelParameterBinding>? ParameterBindings = null);

public sealed record SlackUpdateRequest(
    string? BotToken = null,
    string? AppToken = null,
    Dictionary<string, ChannelParameterBinding>? ParameterBindings = null,
    string? SigningSecret = null);

public sealed record DiscordUpdateRequest(
    string? BotToken = null,
    Dictionary<string, ChannelParameterBinding>? ParameterBindings = null);

/// <param name="Greeting">An empty text brings back the default one.</param>
public sealed record WhatsAppUpdateRequest(
    string? AccessToken = null,
    string? AppSecret = null,
    Dictionary<string, ChannelParameterBinding>? ParameterBindings = null,
    string? Greeting = null);
