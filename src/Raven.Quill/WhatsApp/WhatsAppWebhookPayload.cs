using System.Buffers;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Newtonsoft.Json;
using Raven.Quill.Channels;

namespace Raven.Quill.WhatsApp;

internal sealed record WhatsAppDelivery(DateTime ExpiresAt, WhatsAppMessage Message);

/// <param name="SendErrors">Why Meta did not deliver messages that it had accepted from us.</param>
/// <param name="Ignored">Why we do not answer some of the messages. For the log, so nothing about the customer.</param>
internal sealed record WhatsAppEvents(List<WhatsAppDelivery> Messages, List<string> SendErrors, List<string> Ignored);

internal static class WhatsAppWebhookPayload
{
    private static readonly TimeSpan DeliveryWindow = TimeSpan.FromDays(7);
    // A customer who has waited this long may have written again
    private static readonly TimeSpan LateAfter = TimeSpan.FromMinutes(1);
    // A message is remembered until its own time plus the window, and that has to be a valid date
    private static readonly long MaxTimestamp = (DateTimeOffset.MaxValue - DeliveryWindow).ToUnixTimeSeconds();

    internal static bool TryReadSignature(string? header, out byte[] digest)
    {
        const string Prefix = "sha256=";
        digest = [];
        if (header is null || header.Length != Prefix.Length + 64 || header.StartsWith(Prefix, StringComparison.Ordinal) == false)
            return false;

        digest = new byte[32];
        return Convert.FromHexString(header.AsSpan(Prefix.Length), digest, out _, out _) == OperationStatus.Done;
    }

    internal static bool HasValidSignature(ReadOnlySpan<byte> body, string secret, byte[] digest)
    {
        Span<byte> expected = stackalloc byte[32];
        HMACSHA256.HashData(Encoding.UTF8.GetBytes(secret), body, expected);
        return CryptographicOperations.FixedTimeEquals(digest, expected);
    }

    internal static WhatsAppEvents Read(ReadOnlyMemory<byte> body, WhatsAppSettings settings, DateTimeOffset now)
    {
        var events = new WhatsAppEvents([], [], []);
        using var json = JsonDocument.Parse(body);
        var root = json.RootElement;
        if (String(root, "object") != "whatsapp_business_account")
            return events;

        foreach (var entry in Array(root, "entry"))
        {
            var accountId = String(entry, "id");
            foreach (var change in Array(entry, "changes"))
            {
                if (String(change, "field") != "messages")
                    continue;

                var value = Property(change, "value");
                var phoneNumberId = String(Property(value, "metadata"), "phone_number_id");
                if (accountId != settings.MessagingAccountId || phoneNumberId != settings.PhoneNumberId)
                {
                    // Meta sends us the messages of every number and account that the app is subscribed to
                    foreach (var _ in Array(value, "messages"))
                        events.Ignored.Add($"it was sent to number ID {phoneNumberId} of account {accountId}, not to this channel's number");
                    continue;
                }

                foreach (var item in Array(value, "messages"))
                {
                    if (ReadMessage(item, now, events.Ignored) is { } message)
                        events.Messages.Add(message);
                }

                foreach (var status in Array(value, "statuses"))
                {
                    if (String(status, "status") == "failed")
                        events.SendErrors.Add(ReadSendError(status));
                }
            }
        }

        return events;
    }

    private static string ReadSendError(JsonElement status)
    {
        var error = Array(status, "errors").FirstOrDefault();
        var code = Property(error, "code");
        return WhatsAppApiErrors.NotDelivered(
            code.ValueKind == JsonValueKind.Number && code.TryGetInt32(out var number) ? number : null,
            String(Property(error, "error_data"), "details") ?? String(error, "title"));
    }

    private static WhatsAppDelivery? ReadMessage(JsonElement item, DateTimeOffset now, List<string> ignored)
    {
        var id = String(item, "id");
        var type = String(item, "type");
        // A time in the future is fine: Meta signed it, so it is our clock that is behind
        if (string.IsNullOrEmpty(id) || string.IsNullOrEmpty(type) ||
            long.TryParse(String(item, "timestamp"), NumberStyles.None, CultureInfo.InvariantCulture, out var timestamp) == false ||
            timestamp > MaxTimestamp)
            return Ignore("it has no valid ID, type or time");

        if (timestamp <= (now - DeliveryWindow).ToUnixTimeSeconds())
            return Ignore("it is older than 7 days");

        // We answer only in private chats
        if (String(item, "group_id") is not null)
            return Ignore("it was written in a group");

        var phoneNumber = String(item, "from");
        if (string.IsNullOrEmpty(phoneNumber) || phoneNumber.AsSpan().IndexOfAnyExceptInRange('0', '9') >= 0)
            phoneNumber = null;

        var sender = String(item, "from_user_id");
        if (string.IsNullOrEmpty(sender))
            sender = phoneNumber;
        if (sender is null)
            return Ignore("it does not say who wrote it");

        if (IsNotANewMessage(item, type))
            return Ignore("it changes an earlier message, or is a notice from Meta");

        string? text = null;
        var kind = ChannelMessageKind.Prompt;
        switch (type)
        {
            case "text":
                text = String(Property(item, "text"), "body");
                break;
            case "reaction":
                // Meta leaves the emoji out when the customer takes the reaction back
                if (string.IsNullOrEmpty(String(Property(item, "reaction"), "emoji")))
                    return Ignore("the customer took a reaction back");

                kind = ChannelMessageKind.Command;
                break;
            default:
                kind = ChannelMessageKind.Unsupported;
                break;
        }

        if (kind == ChannelMessageKind.Prompt && string.IsNullOrWhiteSpace(text))
            return Ignore("it has no text");

        var expiresAt = DateTimeOffset.FromUnixTimeSeconds(timestamp).Add(DeliveryWindow).UtcDateTime;
        var arrivedLate = timestamp <= (now - LateAfter).ToUnixTimeSeconds();
        return new WhatsAppDelivery(expiresAt, new WhatsAppMessage(id, sender, phoneNumber, kind, text, arrivedLate));

        WhatsAppDelivery? Ignore(string reason)
        {
            ignored.Add(reason);
            return null;
        }
    }

    // Something the customer did to a message that is already in the chat, or a notice from Meta
    private static bool IsNotANewMessage(JsonElement item, string type)
    {
        if (type != "unsupported")
            return type is "system" or "edit" or "revoke" or "request_welcome";

        return String(Property(item, "unsupported"), "type")
            is "edit" or "reaction" or "pin" or "keep_in_chat" or "poll_update";
    }

    private static JsonElement Property(JsonElement element, string name) =>
        element.ValueKind == JsonValueKind.Object && element.TryGetProperty(name, out var value) ? value : default;

    private static string? String(JsonElement element, string name)
    {
        var value = Property(element, name);
        if (value.ValueKind != JsonValueKind.String)
            return null;

        try
        {
            return value.GetString();
        }
        catch (InvalidOperationException)
        {
            // Half an emoji, as an escape or as raw bytes. Both steps put U+FFFD in its place,
            // like Newtonsoft does for the Slack and Discord messages.
            return JsonConvert.DeserializeObject<string>(Encoding.UTF8.GetString(JsonMarshal.GetRawUtf8Value(value)));
        }
    }

    private static IEnumerable<JsonElement> Array(JsonElement element, string name)
    {
        var value = Property(element, name);
        return value.ValueKind == JsonValueKind.Array ? value.EnumerateArray() : [];
    }
}
