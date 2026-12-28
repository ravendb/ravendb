namespace Raven.Quill.Hosting;

public sealed class WhatsAppOptions
{
    public string ApiUrl { get; set; } = "https://graph.facebook.com/v27.0";

    public TimeSpan RequestTimeout { get; set; } = TimeSpan.FromSeconds(15);

    internal const int ApiMessageLimit = 4096;

    /// Meta lets a number send one message every 6 seconds to the same customer, after a burst of up to 45.
    public TimeSpan RateLimitRetryDelay { get; set; } = TimeSpan.FromSeconds(6);
}
