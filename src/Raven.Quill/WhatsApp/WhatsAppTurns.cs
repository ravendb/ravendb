using Raven.Client.Documents;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Quill.Channels;
using Raven.Quill.Hosting;
using Raven.Quill.Logging;
using Raven.Quill.Metrics;

namespace Raven.Quill.WhatsApp;

/// <param name="Id">Meta's ID for the message.</param>
/// <param name="SenderId">Meta's ID for the customer. Meta sends it also when the phone number is hidden.</param>
/// <param name="PhoneNumber">Null when the customer hides their number.</param>
/// <param name="ArrivedLate">The answer then quotes the message: the customer may have written again since.</param>
internal sealed record WhatsAppMessage(
    string Id, string SenderId, string? PhoneNumber, ChannelMessageKind Kind, string? Text, bool ArrivedLate) : IChannelMessage;

internal sealed class WhatsAppTurns(
    string database,
    Channel channel,
    IDocumentStore store,
    WhatsAppApiClient client,
    ApplianceOptions options,
    QuillLogger<WhatsAppRuntime> logger) : IPlatformTurns<WhatsAppMessage>
{
    internal const string DefaultGreeting = "Hi! Ask me anything and I'll answer.";

    internal const string PhoneNumberHidden =
        "Sorry - your phone number is hidden on WhatsApp, so I can't tell who you are. Please contact us another way.";

    internal const string ReactionNotClear =
        "I can't tell what you mean by that reaction. Please write it in a text message.";

    private readonly WhatsAppSettings _settings = channel.WhatsApp!;

    public Task SendAsync(WhatsAppMessage replyTo, string text, CancellationToken ct) =>
        SendAsync(replyTo, text, quote: replyTo.ArrivedLate, ct);

    internal async Task SendAsync(WhatsAppMessage replyTo, string text, bool quote, CancellationToken ct)
    {
        var quotedMessageId = quote ? replyTo.Id : null;
        try
        {
            await client.SendTextAsync(_settings, replyTo.SenderId, replyTo.PhoneNumber, text, quotedMessageId, ct);
        }
        catch (Exception e) when (WhatsAppApiErrors.IsRateLimited(e))
        {
            await Task.Delay(options.WhatsApp.RateLimitRetryDelay, ct);
            await client.SendTextAsync(_settings, replyTo.SenderId, replyTo.PhoneNumber, text, quotedMessageId, ct);
        }
    }

    public async Task TypingAsync(WhatsAppMessage replyTo, CancellationToken ct)
    {
        try
        {
            await client.ShowTypingAsync(_settings, replyTo.Id, ct);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            if (logger.IsDebugEnabled)
                logger.Debug($"WhatsApp typing indicator failed for phone number ID {_settings.PhoneNumberId}: {e.Message}");
        }
    }

    public ChannelStreamingReply CreateReply(WhatsAppMessage replyTo) => new WhatsAppReply(this, replyTo);

    // Only for a reaction. The agent does not see it: after "Delete order 703?" nobody can be sure what an emoji means.
    public Task HandleCommandAsync(WhatsAppMessage message, CancellationToken ct) =>
        SendAsync(message, ReactionNotClear, quote: false, ct);

    public string? DescribeApiFailure(Exception e) => e is WhatsAppApiException apiError ? apiError.Message : null;

    public async Task<Dictionary<string, string>?> BindAsync(
        AiAgentConfiguration config, WhatsAppMessage message, CancellationToken ct)
    {
        var (parameters, bindError, phoneNumberHidden) = WhatsAppParameterBindings.Bind(
            config, _settings.ParameterBindings, message.SenderId, message.PhoneNumber);

        if (phoneNumberHidden)
        {
            if (logger.IsInfoEnabled)
                logger.Info($"The agent did not run for phone number ID {_settings.PhoneNumberId}: {bindError}");

            await SendAsync(message, PhoneNumberHidden, ct);
            return null;
        }

        if (parameters is null)
            throw new InvalidOperationException(bindError);

        await GreetNewConversationAsync(message, parameters, ct);
        return parameters;
    }

    private async Task GreetNewConversationAsync(
        WhatsAppMessage message, Dictionary<string, string> parameters, CancellationToken ct)
    {
        try
        {
            var conversationId = ChannelConversationId.For(channel.Type, channel.ShortId, message.SenderId, parameters);
            using (var session = store.OpenAsyncSession(database))
            {
                // saved after each answer, and the agent starts a new conversation after the same idle time
                var last = await session.LoadAsync<ConversationPreview>(ConversationPreview.IdFor(conversationId), ct);
                if (last is not null &&
                    (options.ChannelConversationIdleWindow is not { } idleWindow || DateTime.UtcNow - last.LastMessageAt <= idleWindow))
                    return;
            }

            await SendAsync(message, _settings.Greeting ?? DefaultGreeting, quote: false, ct);
        }
        catch (Exception e) when (ct.IsCancellationRequested == false)
        {
            // the customer still gets the answer
            if (logger.IsWarnEnabled)
                logger.Warn($"WhatsApp greeting failed for channel {channel.ShortId}: {e.Message}");
        }
    }
}
