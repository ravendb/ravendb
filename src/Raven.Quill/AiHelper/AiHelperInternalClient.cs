using System.Net;
using System.Text;
using Raven.Client.Documents;
using Microsoft.Extensions.Logging;
using Raven.Server.ServerWide;
using Sparrow.Json;

using Raven.Quill.Logging;

namespace Raven.Quill.AiHelper;

public sealed class AiHelperInternalClient(
    HttpClient httpClient,
    IDocumentStore store,
    QuillLogger<AiHelperInternalClient> logger) : IAiHelperClient
{
    private const string AssistPath = "/assistant/assist";

    private const string CheckConsentPath = "/assistant/check-consent";

    private const string GiveConsentPath = "/assistant/give-consent";

    public async Task<HttpResponseMessage> SendChatAsync(string message, string? conversationId, CancellationToken ct)
    {
        var request = new ChatbotApiRequest
        {
            Message = message,
            ConversationId = conversationId,
            RavenVersion = ServerVersion.Build,
        };

        using var content = new StringContent(SerializeRequest(request), Encoding.UTF8, "application/json");
        using var httpRequest = new HttpRequestMessage(HttpMethod.Post, AssistPath) { Content = content };
        return await httpClient.SendAsync(httpRequest, HttpCompletionOption.ResponseHeadersRead, ct);
    }

    public async Task<(AiHelperStatus Transport, string Content)> SendAsync(string path, string method, object request, CancellationToken ct)
    {
        try
        {
            using var content = new StringContent(SerializeRequest(request), Encoding.UTF8, "application/json");
            using var response = await httpClient.SendAsync(new HttpRequestMessage(new HttpMethod(method), path) { Content = content }, ct);
            var text = await response.Content.ReadAsStringAsync(ct);

            if (response.IsSuccessStatusCode)
                return (AiHelperStatus.Success, text);

            var status = response.StatusCode switch
            {
                HttpStatusCode.Unauthorized => await ClassifyUnauthorizedAsync(text, ct),
                HttpStatusCode.TooManyRequests => AiHelperStatus.OutOfTokens,
                _ => AiHelperStatus.InternalError,
            };

            if (logger.IsInfoEnabled)
                logger.Info(
                    $"AI Helper {path} failed: upstream {(int)response.StatusCode}, mapped {status}. " +
                    $"Body: {TruncateForLog(text)}");
            return (status, text);
        }
        catch (Exception e) when (e is HttpRequestException ||
                                  (e is OperationCanceledException && ct.IsCancellationRequested == false))
        {
            if (logger.IsWarnEnabled)
                logger.Warn(e, $"AI Helper {path} failed (transport).");
            return (AiHelperStatus.InternalError, string.Empty);
        }
    }

    public Task<AiHelperStatus> CheckConsentAsync(CancellationToken ct) =>
        SendConsentRequestAsync(CheckConsentPath, HttpMethod.Get, ct);

    public Task<AiHelperStatus> GiveConsentAsync(CancellationToken ct) =>
        SendConsentRequestAsync(GiveConsentPath, HttpMethod.Post, ct);

    // Both consent calls answer with a { Status } body — 200 once the service is satisfied, 401 while
    // it still wants consent or rejects the license — so the status is read out of the body either way.
    private async Task<AiHelperStatus> SendConsentRequestAsync(string path, HttpMethod method, CancellationToken ct)
    {
        try
        {
            using var httpRequest = new HttpRequestMessage(method, path);
            if (method == HttpMethod.Post)
                httpRequest.Content = new StringContent("{}", Encoding.UTF8, "application/json");

            using var response = await httpClient.SendAsync(httpRequest, ct);
            var text = await response.Content.ReadAsStringAsync(ct);

            var status = response.IsSuccessStatusCode
                ? ParseStatus((await DeserializeAsync<StatusOnly>(text, ct))?.Status)
                : response.StatusCode == HttpStatusCode.Unauthorized
                    ? await ClassifyUnauthorizedAsync(text, ct)
                    : AiHelperStatus.InternalError;

            if (status != AiHelperStatus.Success)
            {
                if (logger.IsInfoEnabled)
                    logger.Info(
                        $"AI Helper {path}: upstream {(int)response.StatusCode}, mapped {status}. " +
                        $"Body: {TruncateForLog(text)}");
            }

            return status;
        }
        catch (Exception e) when (e is HttpRequestException ||
                                  (e is OperationCanceledException && ct.IsCancellationRequested == false))
        {
            if (logger.IsWarnEnabled)
                logger.Warn(e, $"AI Helper {path} failed (transport).");
            return AiHelperStatus.InternalError;
        }
    }

    private async Task<AiHelperStatus> ClassifyUnauthorizedAsync(string body, CancellationToken ct)
    {
        var wire = await DeserializeAsync<StatusOnly>(body, ct);
        return ParseStatus(wire?.Status) == AiHelperStatus.ConsentRequired
            ? AiHelperStatus.ConsentRequired
            : AiHelperStatus.InvalidCredentials;
    }

    // never log the serialized request: it carries license keys
    private string SerializeRequest(object request)
    {
        using var ctx = JsonOperationContext.ShortTermSingleUse();
        return store.Conventions.Serialization.DefaultConverter.ToBlittable(request, ctx).ToString();
    }

    public async Task<T> DeserializeAsync<T>(string json, CancellationToken ct) where T : class
    {
        try
        {
            using var ctx = JsonOperationContext.ShortTermSingleUse();
            using var stream = new MemoryStream(Encoding.UTF8.GetBytes(json));
            var blittable = await ctx.ReadForMemoryAsync(stream, "ai-helper-response", ct);
            return store.Conventions.Serialization.DefaultConverter.FromBlittable<T>(blittable);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            // Deserialization of a RavenDB response failed
            return null!;
        }
    }

    private static AiHelperStatus ParseStatus(string? status) =>
        Enum.TryParse<AiHelperStatus>(status, ignoreCase: true, out var parsed)
            ? parsed
            : AiHelperStatus.InternalError;

    private const int MaxLoggedBodyLength = 2000;

    private static string TruncateForLog(string body) =>
        body.Length <= MaxLoggedBodyLength ? body : body[..MaxLoggedBodyLength] + "…(truncated)";

    private sealed class StatusOnly
    {
        public string? Status { get; set; }
    }

    private sealed class ChatbotApiRequest
    {
        public string OperationType { get; set; } = "Chatbot";
        public string Message { get; set; } = null!;
        public string? ConversationId { get; set; }
        public int RavenVersion { get; set; }
    }
}
