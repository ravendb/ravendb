using Raven.Quill.Channels;
using Raven.Quill.Hosting;

namespace Raven.Quill.WhatsApp;

/// WhatsApp has no way to edit a message that was sent, so the customer gets the reply when it is complete.
internal sealed class WhatsAppReply(WhatsAppTurns turns, WhatsAppMessage replyTo)
    : ChannelStreamingReply(WhatsAppOptions.ApiMessageLimit, editDebounce: TimeSpan.Zero)
{
    // only the first part of a long answer
    private bool _quote = replyTo.ArrivedLate;

    protected override bool CanPreview => false;

    protected override bool HasOpenMessage => false;

    protected override string FormatFinal(string text) => WhatsAppFormatting.FromMarkdown(text);

    protected override IReadOnlyList<string> SplitFinal(string text) =>
        WhatsAppFormatting.Split(text, WhatsAppOptions.ApiMessageLimit);

    protected override async Task SendFinalAsync(string text, CancellationToken token)
    {
        await turns.SendAsync(replyTo, text, _quote, token);
        _quote = false;
    }

    protected override Task ShowPreviewAsync(string text, CancellationToken token) => throw new NotSupportedException();

    protected override Task EditFinalAsync(string text, CancellationToken token) => throw new NotSupportedException();

    protected override void CloseCurrentMessage() => throw new NotSupportedException();

    protected override void LogFlushFailure(Exception error) => throw new NotSupportedException();
}
