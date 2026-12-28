using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.AspNetCore.WebUtilities;
using Microsoft.Extensions.Options;
using Raven.Quill.Channels;
using Raven.Quill.Hosting;

namespace Raven.Quill.WhatsApp;

/// <param name="ExpiresAt">Null for a token that never expires.</param>
internal sealed record WhatsAppTokenInfo(DateTime? ExpiresAt, string[] Scopes);

internal sealed record WhatsAppPhoneNumber(string DisplayPhoneNumber, string VerifiedName);

internal sealed class WhatsAppApiClient(IHttpClientFactory httpFactory, IOptions<ApplianceOptions> options)
{
    internal const string HttpClientName = "whatsapp";

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    private readonly string _apiUrl = options.Value.WhatsApp.ApiUrl.TrimEnd('/');

    public async Task<WhatsAppTokenInfo> InspectTokenAsync(WhatsAppSettings settings, CancellationToken ct)
    {
        const string what = "the token check";

        // a GET would put the token in the URL, so we use Meta's way to send a read as a POST
        var form = new FormUrlEncodedContent(new Dictionary<string, string>
        {
            ["method"] = "GET",
            ["input_token"] = settings.AccessToken,
        });
        var body = await CallAsync(settings, HttpMethod.Post, "debug_token", form, what, ct);

        var token = Read<TokenResponse>(body, what).Data ?? throw Unrecognized(what);
        if (token.IsValid == false)
            throw WhatsAppApiErrors.Refused(what, HttpStatusCode.OK, token.Error?.Code, token.Error?.Message);

        return new WhatsAppTokenInfo(
            token.ExpiresAt == 0 ? null : DateTimeOffset.FromUnixTimeSeconds(token.ExpiresAt).UtcDateTime,
            token.Scopes ?? []);
    }

    /// Returns null when the messaging account has no such number.
    public async Task<WhatsAppPhoneNumber?> FindPhoneNumberAsync(WhatsAppSettings settings, CancellationToken ct)
    {
        const string what = "the phone number check";

        var firstPage = $"{Uri.EscapeDataString(settings.MessagingAccountId)}/phone_numbers" +
                        "?fields=id,display_phone_number,verified_name&limit=100";
        var path = firstPage;
        while (true)
        {
            var body = await CallAsync(settings, HttpMethod.Get, path, content: null, what, ct);
            var page = Read<PhoneNumbersResponse>(body, what);
            foreach (var number in page.Data ?? throw Unrecognized(what))
            {
                if (number.Id == settings.PhoneNumberId)
                    return new WhatsAppPhoneNumber(number.DisplayPhoneNumber ?? "", number.VerifiedName ?? "");
            }

            if (page.Paging is not { Next: not null, Cursors.After: { } after })
                return null;

            path = QueryHelpers.AddQueryString(firstPage, "after", after);
        }
    }

    /// Without this call Meta sends no messages to the app, even when the callback URL is set.
    public async Task SubscribeAppAsync(WhatsAppSettings settings, CancellationToken ct)
    {
        const string what = "the subscription to the messaging account";

        var path = $"{Uri.EscapeDataString(settings.MessagingAccountId)}/subscribed_apps";
        var body = await CallAsync(settings, HttpMethod.Post, path, content: null, what, ct);
        if (Read<SuccessResponse>(body, what).Success == false)
            throw Unrecognized(what);
    }

    /// <param name="phoneNumber">Null when the customer hides their number. Meta then finds them by the user ID.</param>
    /// <param name="quotedMessageId">WhatsApp shows this earlier message above the text.</param>
    public Task SendTextAsync(
        WhatsAppSettings settings, string userId, string? phoneNumber, string text, string? quotedMessageId, CancellationToken ct)
    {
        var message = new
        {
            messaging_product = "whatsapp",
            recipient_type = "individual",
            to = phoneNumber,
            recipient = phoneNumber is null ? userId : null,
            context = quotedMessageId is null ? null : new { message_id = quotedMessageId },
            type = "text",
            text = new { body = text },
        };

        // we do not read the answer: Meta has the message by then, and an error here would make it look unsent
        return PostFromNumberAsync(settings, message, "the message", ct);
    }

    /// Also marks the message as read, together with the customer's earlier ones: Meta has no call for typing alone.
    /// The customer sees it until we answer, or for 25 seconds.
    public Task ShowTypingAsync(WhatsAppSettings settings, string messageId, CancellationToken ct)
    {
        var typing = new
        {
            messaging_product = "whatsapp",
            status = "read",
            message_id = messageId,
            typing_indicator = new { type = "text" },
        };

        return PostFromNumberAsync(settings, typing, "the typing indicator", ct);
    }

    private Task<string> PostFromNumberAsync<T>(WhatsAppSettings settings, T body, string what, CancellationToken ct) =>
        CallAsync(
            settings, HttpMethod.Post, $"{Uri.EscapeDataString(settings.PhoneNumberId)}/messages",
            JsonContent.Create(body, options: JsonOptions), what, ct);

    private async Task<string> CallAsync(
        WhatsAppSettings settings, HttpMethod method, string path, HttpContent? content, string what, CancellationToken ct)
    {
        var url = QueryHelpers.AddQueryString($"{_apiUrl}/{path}", "appsecret_proof", ProofOf(settings));
        using var request = new HttpRequestMessage(method, url);
        request.Content = content;
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", settings.AccessToken);

        HttpStatusCode status;
        string body;
        try
        {
            using var response = await httpFactory.CreateClient(HttpClientName).SendAsync(request, ct);
            status = response.StatusCode;
            body = await response.Content.ReadAsStringAsync(ct);
        }
        catch (OperationCanceledException e) when (ct.IsCancellationRequested == false)
        {
            throw new WhatsAppApiException($"the WhatsApp API did not respond to {what}", inner: e);
        }
        catch (HttpRequestException e)
        {
            throw new WhatsAppApiException($"could not reach the WhatsApp API: {e.Message}", inner: e);
        }

        if ((int)status is >= 200 and < 300)
            return body;

        var error = Deserialize<ErrorResponse>(body)?.Error;
        throw WhatsAppApiErrors.Refused(what, status, error?.Code, error?.Message);
    }

    /// Meta requires this proof when the business turns on "Require App Secret", and checks it whenever it is sent.
    private static string ProofOf(WhatsAppSettings settings) =>
        Convert.ToHexStringLower(HMACSHA256.HashData(
            Encoding.UTF8.GetBytes(settings.AppSecret), Encoding.UTF8.GetBytes(settings.AccessToken)));

    private static WhatsAppApiException Unrecognized(string what) =>
        new($"Meta's answer to {what} could not be read");

    private static T Read<T>(string body, string what) where T : class =>
        Deserialize<T>(body) ?? throw Unrecognized(what);

    private static T? Deserialize<T>(string body) where T : class
    {
        try
        {
            return JsonSerializer.Deserialize<T>(body, JsonOptions);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private sealed record ErrorResponse(ApiError? Error);

    private sealed record ApiError(int? Code, string? Message);

    private sealed record TokenResponse(TokenData? Data);

    private sealed record TokenData(bool IsValid, long ExpiresAt, string[]? Scopes, ApiError? Error);

    private sealed record PhoneNumbersResponse(PhoneNumberData[]? Data, Paging? Paging);

    private sealed record PhoneNumberData(string? Id, string? DisplayPhoneNumber, string? VerifiedName);

    private sealed record Paging(Cursors? Cursors, string? Next);

    private sealed record Cursors(string? After);

    private sealed record SuccessResponse(bool Success);
}
