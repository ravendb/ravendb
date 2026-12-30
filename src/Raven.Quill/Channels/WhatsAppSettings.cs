using Raven.Quill.Hosting;

namespace Raven.Quill.Channels;

internal sealed class WhatsAppSettings
{
    public string PhoneNumberId { get; set; } = "";

    /// Meta's API paths and older pages call this the WABA ID.
    public string MessagingAccountId { get; set; } = "";

    public string DisplayPhoneNumber { get; set; } = "";

    public string VerifiedName { get; set; } = "";

    public string AccessToken { get; set; } = "";

    /// Null for a token that never expires.
    public DateTime? AccessTokenExpiresAt { get; set; }

    public string AppSecret { get; set; } = "";

    public string VerifyToken { get; set; } = "";

    public DateTime ConnectedAt { get; set; }

    /// Null for the default text.
    public string? Greeting { get; set; }

    public Dictionary<string, ChannelParameterBinding> ParameterBindings { get; set; } = new();

    /// Returns what is wrong, or null.
    internal static string? ValidateGreeting(string greeting)
    {
        if (greeting.Length > WhatsAppOptions.ApiMessageLimit)
            return $"whatsApp.greeting exceeds {WhatsAppOptions.ApiMessageLimit} characters";

        if (greeting.Any(c => char.IsControl(c) && c is not '\n' and not '\r'))
            return "whatsApp.greeting contains control characters";

        return null;
    }
}
