using Microsoft.Extensions.Options;
using Raven.Client.Documents;
using Raven.Quill.Channels;
using Raven.Quill.Hosting;
using Raven.Quill.Logging;

namespace Raven.Quill.WhatsApp;

internal sealed class WhatsAppRuntimeFactory(
    IDocumentStore store,
    WhatsAppApiClient client,
    ChannelChatsFactory chats,
    IOptions<ApplianceOptions> options,
    QuillLogger<WhatsAppRuntime> logger) : IChannelRuntimeFactory
{
    public ChannelType Type => ChannelType.WhatsApp;

    public bool CanStart(Channel channel) => channel.WhatsApp is { AccessToken.Length: > 0, AppSecret.Length: > 0 };

    public IChannelRuntime Start(string database, Channel channel, string fingerprint, ChannelConnectionHealth? previous)
    {
        var turns = new WhatsAppTurns(database, channel, store, client, options.Value, logger);
        return new WhatsAppRuntime(database, channel, fingerprint, turns, chats, logger, previous);
    }
}
