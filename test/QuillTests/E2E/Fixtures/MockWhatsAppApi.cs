using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace QuillTests.E2E.Fixtures;

/// The part of Meta's Graph API that Quill calls. Its answers copy what Meta answered to the same calls on v27.0.
public sealed class MockWhatsAppApi : IAsyncDisposable
{
    private readonly WebApplication _app;
    private readonly object _lock = new();

    private readonly Dictionary<string, MetaApp> _apps = new(StringComparer.Ordinal);
    private readonly Dictionary<string, List<PhoneNumber>> _accounts = new(StringComparer.Ordinal);
    private readonly List<string> _requestUrls = [];
    private readonly List<string> _subscribedAccounts = [];
    private readonly List<SentMessage> _sent = [];
    private readonly List<string> _sendTokens = [];
    private readonly List<ReadMessage> _read = [];
    private readonly Queue<(int Code, string Message)> _sendErrors = new();

    public sealed record SentMessage(
        string PhoneNumberId, string? To, string? Recipient, string? Type, string? Text, string? QuotedMessageId = null);

    /// <param name="Typing">Null when only the read mark was asked for.</param>
    public sealed record ReadMessage(string PhoneNumberId, string? MessageId, string? Typing);

    private sealed record MetaApp(string AppSecret, string MessagingAccountId, DateTime? ExpiresAt, string[] Scopes);

    private sealed record PhoneNumber(string Id, string DisplayPhoneNumber, string VerifiedName);

    public string BaseAddress { get; }

    public bool Down { get; set; }

    public TimeSpan? AnswerDelay { get; set; }

    /// Answers every call with HTTP 200 and this body.
    public string? RawAnswer { get; set; }

    /// Refuses to check a token.
    public (int Code, string Message)? TokenCheckError { get; set; }

    /// Refuses to subscribe an app to a messaging account.
    public (int Code, string Message)? SubscribeError { get; set; }

    /// Refuses to mark a message as read and to show typing.
    public (int Code, string Message)? ReadError { get; set; }

    public int PhoneNumbersPageSize { get; set; } = 25;

    private MockWhatsAppApi(WebApplication app, string baseAddress)
    {
        _app = app;
        BaseAddress = baseAddress;
    }

    public IReadOnlyList<SentMessage> SentMessages
    {
        get { lock (_lock) return _sent.ToArray(); }
    }

    /// The access token of every attempt to send a message, refused ones included.
    public IReadOnlyList<string> SendTokens
    {
        get { lock (_lock) return _sendTokens.ToArray(); }
    }

    /// The customers' messages that were marked as read, refused calls not included.
    public IReadOnlyList<ReadMessage> ReadMessages
    {
        get { lock (_lock) return _read.ToArray(); }
    }

    public IReadOnlyList<string> SubscribedAccounts
    {
        get { lock (_lock) return _subscribedAccounts.ToArray(); }
    }

    public IReadOnlyList<string> RequestUrls
    {
        get { lock (_lock) return _requestUrls.ToArray(); }
    }

    public void AddApp(
        string accessToken, string appSecret, string messagingAccountId,
        DateTime? tokenExpiresAt = null, string[]? scopes = null)
    {
        lock (_lock)
        {
            _apps[accessToken] = new MetaApp(appSecret, messagingAccountId, tokenExpiresAt,
                scopes ?? ["whatsapp_business_management", "whatsapp_business_messaging", "public_profile"]);
            _accounts.TryAdd(messagingAccountId, []);
        }
    }

    public void AddPhoneNumber(
        string messagingAccountId, string phoneNumberId,
        string displayPhoneNumber = "+1 555-661-2774", string verifiedName = "Test Number")
    {
        lock (_lock)
            _accounts[messagingAccountId].Add(new PhoneNumber(phoneNumberId, displayPhoneNumber, verifiedName));
    }

    public void RevokeToken(string accessToken)
    {
        lock (_lock)
            _apps.Remove(accessToken);
    }

    /// The next message is refused with this error. Call it again to also refuse the one after.
    public void FailNextSend(int code, string message)
    {
        lock (_lock)
            _sendErrors.Enqueue((code, message));
    }

    public void Reset()
    {
        lock (_lock)
        {
            _apps.Clear();
            _accounts.Clear();
            _requestUrls.Clear();
            _subscribedAccounts.Clear();
            _sent.Clear();
            _sendTokens.Clear();
            _read.Clear();
            _sendErrors.Clear();
        }

        Down = false;
        AnswerDelay = null;
        RawAnswer = null;
        TokenCheckError = null;
        SubscribeError = null;
        ReadError = null;
        PhoneNumbersPageSize = 25;
    }

    public Task WaitUntilAsync(Func<bool> condition, string what, TimeSpan? timeout = null) =>
        MockApiWait.UntilAsync(nameof(MockWhatsAppApi), condition, what, timeout);

    public static async Task<MockWhatsAppApi> StartAsync()
    {
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");

        var app = builder.Build();
        MockWhatsAppApi instance = null!;

        app.Use((ctx, next) => instance.HandleAnyAsync(ctx, next));
        // a handler that takes only an HttpContext has its result thrown away, hence the HttpRequest
        app.MapPost("/debug_token", (HttpRequest request) => instance.HandleDebugTokenAsync(request.HttpContext));
        app.MapGet("/{accountId}/phone_numbers", (HttpContext ctx, string accountId, string? after) =>
            instance.HandlePhoneNumbers(ctx, accountId, after));
        app.MapPost("/{accountId}/subscribed_apps", (HttpContext ctx, string accountId) =>
            instance.HandleSubscribe(ctx, accountId));
        app.MapPost("/{phoneNumberId}/messages", (HttpContext ctx, string phoneNumberId) =>
            instance.HandleSendAsync(ctx, phoneNumberId));

        await app.StartAsync();

        var addresses = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>();
        var url = addresses?.Addresses.FirstOrDefault()
                  ?? throw new InvalidOperationException("MockWhatsAppApi failed to bind a port.");

        instance = new MockWhatsAppApi(app, url.TrimEnd('/'));
        return instance;
    }

    private async Task HandleAnyAsync(HttpContext ctx, RequestDelegate next)
    {
        lock (_lock)
            _requestUrls.Add($"{ctx.Request.Path}{ctx.Request.QueryString}");

        if (AnswerDelay is { } delay)
            await Task.Delay(delay, ctx.RequestAborted);

        if (Down)
        {
            ctx.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            return;
        }

        if (RawAnswer is { } answer)
        {
            await ctx.Response.WriteAsync(answer);
            return;
        }

        await next(ctx);
    }

    private async Task<IResult> HandleDebugTokenAsync(HttpContext ctx)
    {
        if (TryAuthenticate(ctx, out var app, out var refused) == false)
            return refused;

        if (TokenCheckError is { } error)
            return MetaError(error.Code, error.Message);

        var form = await ctx.Request.ReadFormAsync();
        if (form["method"] != "GET" || form["input_token"] != BearerToken(ctx))
            return MetaError(100, "The parameter input_token is required");

        var expiresAt = app.ExpiresAt is { } date ? new DateTimeOffset(date, TimeSpan.Zero).ToUnixTimeSeconds() : 0;
        var scopes = new JsonArray();
        foreach (var scope in app.Scopes)
            scopes.Add(scope);

        return Results.Json(new JsonObject
        {
            ["data"] = new JsonObject
            {
                ["app_id"] = "1069441106165318",
                ["type"] = "SYSTEM_USER",
                ["application"] = "Quill lab",
                ["data_access_expires_at"] = 0,
                ["expires_at"] = expiresAt,
                ["is_valid"] = true,
                ["scopes"] = scopes,
            },
        });
    }

    private IResult HandlePhoneNumbers(HttpContext ctx, string accountId, string? after)
    {
        if (TryAuthenticate(ctx, out var app, out var refused) == false)
            return refused;

        if (accountId != app.MessagingAccountId)
            return UnknownObject(accountId);

        PhoneNumber[] numbers;
        lock (_lock)
            numbers = _accounts[accountId].ToArray();

        var start = after is null ? 0 : int.Parse(after);
        var end = Math.Min(start + PhoneNumbersPageSize, numbers.Length);
        var data = new JsonArray();
        foreach (var number in numbers[start..end])
        {
            data.Add(new JsonObject
            {
                ["id"] = number.Id,
                ["display_phone_number"] = number.DisplayPhoneNumber,
                ["verified_name"] = number.VerifiedName,
            });
        }

        // Meta sends the cursors on the last page too; only "next" says that there is more
        var paging = new JsonObject { ["cursors"] = new JsonObject { ["before"] = $"{start}", ["after"] = $"{end}" } };
        if (end < numbers.Length)
            paging["next"] = $"{BaseAddress}/{accountId}/phone_numbers?after={end}";

        return Results.Json(new JsonObject { ["data"] = data, ["paging"] = paging });
    }

    private IResult HandleSubscribe(HttpContext ctx, string accountId)
    {
        if (TryAuthenticate(ctx, out var app, out var refused) == false)
            return refused;

        if (accountId != app.MessagingAccountId)
            return UnknownObject(accountId);

        if (SubscribeError is { } error)
            return MetaError(error.Code, error.Message);

        lock (_lock)
            _subscribedAccounts.Add(accountId);

        return Results.Json(new JsonObject { ["success"] = true });
    }

    private async Task<IResult> HandleSendAsync(HttpContext ctx, string phoneNumberId)
    {
        if (TryAuthenticate(ctx, out var app, out var refused) == false)
            return refused;

        var body = await JsonNode.ParseAsync(ctx.Request.Body);
        if (body?["status"] is not null)
            return HandleRead(app, phoneNumberId, body);

        var message = new SentMessage(
            phoneNumberId,
            body?["to"]?.GetValue<string>(),
            body?["recipient"]?.GetValue<string>(),
            body?["type"]?.GetValue<string>(),
            body?["text"]?["body"]?.GetValue<string>(),
            body?["context"]?["message_id"]?.GetValue<string>());

        lock (_lock)
        {
            _sendTokens.Add(BearerToken(ctx));

            if (_accounts[app.MessagingAccountId].Exists(number => number.Id == phoneNumberId) == false)
                return UnknownObject(phoneNumberId);

            if (body?["messaging_product"]?.GetValue<string>() != "whatsapp")
                return MetaError(100, "(#100) The parameter messaging_product is required.");

            if (message.To is null && message.Recipient is null)
                return MetaError(100, "The parameter to is required.");

            if (_sendErrors.TryDequeue(out var error))
                return MetaError(error.Code, error.Message);

            _sent.Add(message);
        }

        return Results.Json(new JsonObject
        {
            ["messaging_product"] = "whatsapp",
            ["messages"] = new JsonArray(new JsonObject { ["id"] = $"wamid.{Guid.NewGuid():N}" }),
        });
    }

    private IResult HandleRead(MetaApp app, string phoneNumberId, JsonNode body)
    {
        lock (_lock)
        {
            if (_accounts[app.MessagingAccountId].Exists(number => number.Id == phoneNumberId) == false)
                return UnknownObject(phoneNumberId);

            if (body["messaging_product"]?.GetValue<string>() != "whatsapp" || body["status"]?.GetValue<string>() != "read")
                return MetaError(100, "(#100) Invalid parameter");

            if (ReadError is { } error)
                return MetaError(error.Code, error.Message);

            _read.Add(new ReadMessage(
                phoneNumberId, body["message_id"]?.GetValue<string>(), body["typing_indicator"]?["type"]?.GetValue<string>()));
        }

        return Results.Json(new JsonObject { ["success"] = true });
    }

    private bool TryAuthenticate(HttpContext ctx, out MetaApp app, out IResult refused)
    {
        var accessToken = BearerToken(ctx);
        lock (_lock)
            app = _apps.GetValueOrDefault(accessToken)!;

        if (app is null)
        {
            refused = MetaError(190, "Invalid OAuth access token - Cannot parse access token", StatusCodes.Status401Unauthorized);
            return false;
        }

        var proof = HMACSHA256.HashData(Encoding.UTF8.GetBytes(app.AppSecret), Encoding.UTF8.GetBytes(accessToken));
        if (ctx.Request.Query["appsecret_proof"] != Convert.ToHexStringLower(proof))
        {
            refused = MetaError(100, "Invalid appsecret_proof provided in the API argument");
            return false;
        }

        refused = null!;
        return true;
    }

    private static string BearerToken(HttpContext ctx) =>
        ctx.Request.Headers.Authorization.ToString().Replace("Bearer ", "", StringComparison.Ordinal);

    private static IResult UnknownObject(string id) =>
        MetaError(100, $"Unsupported get request. Object with ID '{id}' does not exist, cannot be loaded due to " +
                       "missing permissions, or does not support this operation.");

    private static IResult MetaError(int code, string message, int status = StatusCodes.Status400BadRequest) =>
        Results.Json(
            new JsonObject
            {
                ["error"] = new JsonObject
                {
                    ["message"] = message,
                    ["type"] = "OAuthException",
                    ["code"] = code,
                    ["fbtrace_id"] = "AjNDhLhVJizixrpFU",
                },
            },
            statusCode: status);

    public async ValueTask DisposeAsync()
    {
        await _app.StopAsync();
        await _app.DisposeAsync();
    }
}
