using Raven.Quill.Channels;

namespace Raven.Quill.WhatsApp;

internal sealed class WhatsAppNumberReservation : IChannelBotReservation
{
    internal const string IdPrefix = "whatsapp-numbers/";

    internal static string IdFor(string phoneNumberId) => IdPrefix + phoneNumberId;

    public string? Id { get; set; }

    public string Database { get; set; } = "";

    public string ChannelId { get; set; } = "";
}
