using System.IO.Compression;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Raven.Quill.AiHelper.Migration;
using Raven.Quill.Contracts;
using Raven.Quill.Endpoints.Helpers;
using Sparrow.Server.Logging;

namespace Raven.Quill.AiHelper.Planning;

public abstract class PlannerServiceBase(
    HttpClient httpClient,
    IAiHelperClient aiClient,
    MigrationTurns turns,
    RavenLogger logger)
{
    private const string DataPrefix = "data: ";

    private const string ServiceUnreachable = "The AI service could not be reached.";

    public sealed record Refusal(string Message, AiHelperStatus? Status = null, bool IsConflict = false, bool IsNotFound = false);

    protected static readonly Refusal UnreadableAnswer = new("the AI service sent an answer that could not be read", AiHelperStatus.InternalError);

    protected static readonly JsonSerializerOptions ApiJson = new()
    {
        PropertyNameCaseInsensitive = true,
        Converters = { new JsonStringEnumConverter() }
    };

    protected MigrationTurns Turns { get; } = turns;

    protected abstract string TooLargeMessage { get; }

    protected abstract Task StorePlanAsync(TurnParameters turn, string planId);

    public Refusal? Stop(MigrationStopRequest request)
    {
        if (string.IsNullOrWhiteSpace(request.Slug))
            return new Refusal("slug is required");

        var hasName = string.IsNullOrWhiteSpace(request.Name) == false;
        var refusal = request.Agent switch
        {
            PlannerAgent.Proposal => hasName ? new Refusal("a proposal turn has no name") : null,
            PlannerAgent.Area => hasName ? null : new Refusal("name is required to stop an area turn"),
            PlannerAgent.Agent => hasName ? null : new Refusal("name is required to stop an agent turn"),
            _ => new Refusal("agent must be Proposal, Area or Agent")
        };
        if (refusal is not null)
            return refusal;

        Turns.Stop(request.Slug, request.Agent, request.Name);
        return null;
    }

    protected async Task<Refusal?> TurnAsync<TFrame>(TurnParameters turn, MigrationStream<TFrame> browserStream, CancellationToken token) where TFrame : class
    {
        using var running = Turns.TryBeginTurn(turn.Slug, turn.Key);
        if (running.Refusal is not null)
            return running.Refusal;

        var consent = await RequireConsentAsync(token);
        if (consent is not null)
            return consent;

        await RelayAsync(turn, browserStream, running);
        return null;
    }

    private async Task RelayAsync<TFrame>(TurnParameters turn, MigrationStream<TFrame> browserStream, MigrationTurns.Turn running) where TFrame : class
    {
        using var silence = CancellationTokenSource.CreateLinkedTokenSource(running.Stopped);
        silence.CancelAfter(httpClient.Timeout);
        HttpResponseMessage response;

        try
        {
            using var content = new StringContent(turn.PlannerRequest, Encoding.UTF8, "application/json");
            using var httpRequest = new HttpRequestMessage(HttpMethod.Post, turn.Path) { Content = content };
            response = await httpClient.SendAsync(httpRequest, HttpCompletionOption.ResponseHeadersRead, silence.Token);
        }
        catch (Exception e) when (IsTransportFailure(e))
        {
            if (running.Stopped.IsCancellationRequested == false && logger.IsWarnEnabled)
                logger.Warn($"Planner {turn.Path} failed (transport).", e);

            await browserStream.WriteAsync(Error<TFrame>(InterruptedMessage(running)));
            return;
        }

        using (response)
        {
            if (response.IsSuccessStatusCode == false)
            {
                var failureBody = await ReadFailureBodyAsync(response, silence.Token);

                if (logger.IsInfoEnabled)
                    logger.Info($"Planner {turn.Path} failed: upstream {(int)response.StatusCode}. Body: {failureBody}");

                await browserStream.WriteAsync(Error<TFrame>(DescribeFailure(response.StatusCode, failureBody)));
                return;
            }

            await using var apiBody = await response.Content.ReadAsStreamAsync(silence.Token);
            using var apiReader = new StreamReader(apiBody, Encoding.UTF8);

            TFrame? frame = null;

            try
            {
                while (await apiReader.ReadLineAsync(silence.Token) is { } line)
                {
                    silence.CancelAfter(httpClient.Timeout);

                    if (line.StartsWith(DataPrefix, StringComparison.Ordinal) == false)
                        continue;

                    if (ReadFrame<TFrame>(turn.Path, line[DataPrefix.Length..]) is not { } parsed)
                        continue;

                    frame = parsed;
                    var planId = frame switch
                    {
                        DoneFrame done => done.PlanId,
                        ErrorFrame error => error.PlanId,
                        _ => null
                    };
                    if (turn.IsOpening && planId is not null)
                        await StorePlanAsync(turn, planId);

                    if (frame is DoneFrame)
                        running.Dispose();

                    await browserStream.WriteAsync(frame);
                }

                if (frame is not (DoneFrame or ErrorFrame))
                {
                    if (logger.IsWarnEnabled)
                        logger.Warn($"Planner {turn.Path} stream ended without a done or error frame (last frame: {frame?.GetType().Name ?? "none"}).");

                    await browserStream.WriteAsync(Error<TFrame>("The AI service stopped answering before the turn finished."));
                }
            }
            catch (Exception e) when (IsTransportFailure(e))
            {
                if (running.Stopped.IsCancellationRequested == false && logger.IsWarnEnabled)
                    logger.Warn($"Planner {turn.Path} stream broke.", e);

                if (frame is not (DoneFrame or ErrorFrame))
                    await browserStream.WriteAsync(Error<TFrame>(InterruptedMessage(running)));
            }
        }
    }

    private static string InterruptedMessage(MigrationTurns.Turn running) =>
        running.Stopped.IsCancellationRequested ? "The turn was stopped." : ServiceUnreachable;

    private static TFrame Error<TFrame>(string message) where TFrame : class =>
        (TFrame)(object)new ErrorFrame { Message = message };

    protected async Task<(T? Answer, Refusal? Refusal)> ReadAsync<T>(string path, string json, CancellationToken token) where T : class
    {
        var (response, refusal) = await PostAsync(path, json, token);
        if (refusal is not null)
            return (null, refusal);

        using (response)
        {
            var body = await response!.Content.ReadAsStringAsync(token);
            if (response.IsSuccessStatusCode == false && response.StatusCode != HttpStatusCode.UnprocessableEntity)
                return (null, new Refusal(DescribeFailure(response.StatusCode, body), (int)response.StatusCode switch
                {
                    401 => AiHelperStatus.ConsentRequired,
                    >= 500 => AiHelperStatus.InternalError,
                    _ => null
                }));

            try
            {
                return JsonSerializer.Deserialize<T>(body, ApiJson) is { } answer ? (answer, null) : (null, UnreadableAnswer);
            }
            catch (JsonException e)
            {
                if (logger.IsWarnEnabled)
                    logger.Warn($"Planner {path} sent an answer that could not be read.", e);

                return (null, UnreadableAnswer);
            }
        }
    }

    private async Task<(HttpResponseMessage? Response, Refusal? Refusal)> PostAsync(string path, string json, CancellationToken token)
    {
        try
        {
            using var content = new StringContent(json, Encoding.UTF8, "application/json");
            return (await httpClient.PostAsync(path, content, token), null);
        }
        catch (Exception e) when (IsTransportFailure(e, token))
        {
            if (logger.IsWarnEnabled)
                logger.Warn($"Planner {path} failed (transport).", e);

            return (null, new Refusal(ServiceUnreachable, AiHelperStatus.InternalError));
        }
    }

    private static bool IsTransportFailure(Exception e, CancellationToken token = default) =>
        e is HttpRequestException or IOException ||
        (e is OperationCanceledException && token.IsCancellationRequested == false);

    private TFrame? ReadFrame<TFrame>(string path, string json) where TFrame : class
    {
        try
        {
            return JsonSerializer.Deserialize<TFrame>(json, NdjsonStream.JsonOpts);
        }
        catch (JsonException e)
        {
            if (logger.IsWarnEnabled)
                logger.Warn($"Planner {path} sent a frame that could not be read; skipping it.", e);

            return null;
        }
    }

    private string DescribeFailure(HttpStatusCode statusCode, string body) => statusCode switch
    {
        HttpStatusCode.Unauthorized => "The AI service refused the request: consent is required or the license was not accepted.",
        HttpStatusCode.TooManyRequests when IsOutOfTokens(body) => "The monthly AI token quota is used up.",
        HttpStatusCode.TooManyRequests => "The AI service is busy. Try again in a moment.",
        HttpStatusCode.NotFound => "No plan found for this app.",
        HttpStatusCode.BadRequest => "The AI service rejected the planning request.",
        HttpStatusCode.RequestEntityTooLarge => TooLargeMessage,
        HttpStatusCode.UnprocessableEntity when IssueMessages(body) is { } messages => messages,
        _ => $"The AI service failed (HTTP {(int)statusCode})."
    };

    private static string? IssueMessages(string body)
    {
        try
        {
            var issues = JsonSerializer.Deserialize<RefusedTurn>(body, ApiJson)?.Issues;
            if (issues is null || issues.Length == 0)
                return null;

            var messages = new string[issues.Length];
            for (var i = 0; i < issues.Length; i++)
                messages[i] = issues[i].Message;

            return string.Join(' ', messages);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static async Task<string> ReadFailureBodyAsync(HttpResponseMessage response, CancellationToken token)
    {
        try
        {
            return await response.Content.ReadAsStringAsync(token);
        }
        catch (Exception e) when (IsTransportFailure(e))
        {
            return string.Empty;
        }
    }

    private static bool IsOutOfTokens(string body)
    {
        try
        {
            using var document = JsonDocument.Parse(body);
            return document.RootElement.ValueKind == JsonValueKind.Object &&
                   document.RootElement.TryGetProperty("Status", out var status) &&
                   status.ValueKind == JsonValueKind.String &&
                   string.Equals(status.GetString(), nameof(AiHelperStatus.OutOfTokens), StringComparison.OrdinalIgnoreCase);
        }
        catch (JsonException)
        {
            return false;
        }
    }

    protected static byte[] Gzip(byte[] json)
    {
        using var buffer = new MemoryStream();
        using (var gzip = new GZipStream(buffer, CompressionLevel.Optimal, leaveOpen: true))
            gzip.Write(json);
        return buffer.ToArray();
    }

    private async Task<Refusal?> RequireConsentAsync(CancellationToken token)
    {
        var status = await aiClient.CheckConsentAsync(token);

        if (status == AiHelperStatus.Success)
            return null;

        return status switch
        {
            AiHelperStatus.ConsentRequired => new Refusal("consent to the RavenDB AI service is required", status),
            AiHelperStatus.InvalidCredentials => new Refusal("the RavenDB AI service did not accept the license", status),
            _ => new Refusal(ServiceUnreachable, status)
        };
    }

    private sealed record RefusedTurn(RefusedTurnIssue[]? Issues);

    private sealed record RefusedTurnIssue(string Message);

    protected class TurnParameters
    {
        public required string Path { get; init; }

        public required string Slug { get; init; }

        public required string Key { get; init; }

        public required string PlannerRequest { get; init; }

        public bool IsOpening { get; init; }
    }
}
