using System.Net;

namespace Raven.Quill.WhatsApp;

internal sealed class WhatsAppApiException(
    string message, HttpStatusCode? status = null, int? code = null, Exception? inner = null) : Exception(message, inner)
{
    /// Null when Meta gave no answer that we could read.
    public HttpStatusCode? Status { get; } = status;

    /// Meta's own error code, which says more than the HTTP status.
    public int? Code { get; } = code;
}

internal static class WhatsAppApiErrors
{
    private const int TokenRejected = 190;

    /// Meta did not send the message, and the same call can succeed a little later.
    /// The limits are per Meta app (4), messaging account (80007), phone number (130429) and customer (131056).
    public static bool IsRateLimited(Exception e) =>
        e is WhatsAppApiException { Status: HttpStatusCode.TooManyRequests } or
            WhatsAppApiException { Code: 4 or 80007 or 130429 or 131056 };

    /// Meta answered and said no, so the values it was given are at fault and not the connection.
    public static bool IsRefusal(Exception e) =>
        e is WhatsAppApiException { Status: { } status } && (int)status < 500 && IsRateLimited(e) == false;

    /// For a message that Meta accepted and then could not deliver.
    public static string NotDelivered(int? code, string? reason) =>
        code is null ? "Meta did not deliver the message" : $"Meta did not deliver the message (code {code}): {reason}";

    public static WhatsAppApiException Refused(string what, HttpStatusCode status, int? code, string? reason)
    {
        if (code is null)
            return new WhatsAppApiException((int)status >= 500
                ? $"the WhatsApp API is unavailable (status {(int)status})"
                : $"Meta refused {what} (status {(int)status})", status);

        if (code == TokenRejected)
            return new WhatsAppApiException(
                "Meta rejected the access token (code 190); create a permanent token for a system user in " +
                "Meta's business settings and replace the one saved here", status, code);

        // Meta uses code 100 for every invalid value, so only the text tells this case apart
        if (reason?.Contains("appsecret_proof", StringComparison.Ordinal) == true)
            return new WhatsAppApiException(
                "Meta rejected the app secret (code 100); copy it from the basic settings of the same Meta app " +
                "that the access token belongs to", status, code);

        // some of Meta's texts already start with the code
        var prefix = $"(#{code}) ";
        if (reason?.StartsWith(prefix, StringComparison.Ordinal) == true)
            reason = reason[prefix.Length..];

        return new WhatsAppApiException($"Meta refused {what} (code {code}): {reason}", status, code);
    }
}
