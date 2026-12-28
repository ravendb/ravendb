using System.Reflection;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.RateLimiting;
using System.Text.Json.Serialization;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Diagnostics;
using Microsoft.AspNetCore.HttpOverrides;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using Polly;
using Raven.Quill.Agents;
using Raven.Quill.AiHelper;
using Raven.Quill.AiHelper.Migration;
using Raven.Quill.Auth;
using Raven.Quill.Channels;
using Raven.Quill.Contracts;
using Raven.Quill.Embed;
using Raven.Quill.Endpoints;
using Raven.Quill.Feedback;
using Raven.Quill.Hosting;
using Raven.Quill.Infrastructure;
using Raven.Quill.Licensing;
using Raven.Quill.Discord;
using Raven.Quill.Slack;
using Raven.Quill.Telegram;
using Raven.Quill.WhatsApp;
using Raven.Quill.Logging;
using Sparrow.Logging;
using Sparrow.Server.Logging;
using Raven.Client.Documents;
// top-level statements live in the global namespace, where an unqualified Constants would find
// Polly's internal one instead
using Constants = Raven.Quill.Constants;

var builder = WebApplication.CreateBuilder(args);
var isOpenApiDocumentGeneration = Assembly.GetEntryAssembly()?.GetName().Name == "GetDocument.Insider";

// loopback by default; the container sets the bind via Constants.Configuration.WebListenUrl
var listenUrl = Environment.GetEnvironmentVariable(Constants.Configuration.WebListenUrl) ?? "http://127.0.0.1:5000";
builder.WebHost.UseUrls(listenUrl);

// enums as string names so operators can paste Studio JSON
builder.Services.ConfigureHttpJsonOptions(static options =>
{
    // message role lowercased ("assistant"/"user") for the FE + embed-widget contract; other enums stay PascalCase
    options.SerializerOptions.Converters.Add(
        new JsonStringEnumConverter<Raven.Client.Documents.Operations.AI.Agents.AiMessageRole>(JsonNamingPolicy.CamelCase));
    options.SerializerOptions.Converters.Add(new JsonStringEnumConverter());
});

builder.Services.AddOpenApi(options =>
{
    // Create union types form [Flags] enums
    options.AddSchemaTransformer((schema, context, _) =>
    {
        var type = Nullable.GetUnderlyingType(context.JsonTypeInfo.Type) ?? context.JsonTypeInfo.Type;
        if (type.IsEnum && schema.Enum is not { Count: > 0 })
            schema.Enum = Enum.GetNames(type).Select(JsonNode (name) => JsonValue.Create(name)).ToList();

        return Task.CompletedTask;
    });

    options.AddSchemaTransformer((schema, context, _) =>
    {
        if (schema.Properties is null || schema.Properties.Count == 0)
            return Task.CompletedTask;

        var getterOnlyProperties = context.JsonTypeInfo.Type
            .GetProperties(BindingFlags.Instance | BindingFlags.Public)
            .Where(static property => property.GetMethod is { IsPublic: true } && property.SetMethod is not { IsPublic: true })
            .Select(GetJsonPropertyName);

        foreach (var propertyName in getterOnlyProperties)
        {
            schema.Properties.Remove(propertyName);
            schema.Required?.Remove(propertyName);
        }

        return Task.CompletedTask;
    });

    options.AddSchemaTransformer((schema, context, _) =>
    {
        var type = context.JsonTypeInfo.Type;
        var polymorphicBase = type.BaseType;
        while (polymorphicBase is not null && polymorphicBase.GetCustomAttribute<JsonPolymorphicAttribute>() is null)
            polymorphicBase = polymorphicBase.BaseType;

        var derivedType = polymorphicBase?
            .GetCustomAttributes<JsonDerivedTypeAttribute>()
            .FirstOrDefault(attribute => attribute.DerivedType == type);

        if (derivedType?.TypeDiscriminator is null)
            return Task.CompletedTask;

        var propertyName = polymorphicBase!.GetCustomAttribute<JsonPolymorphicAttribute>()?.TypeDiscriminatorPropertyName ?? "$type";

        schema.Required ??= new HashSet<string>();
        schema.Required.Add(propertyName);

        return Task.CompletedTask;
    });
});

// Nothing bridges ILogger to NLog - everything Quill logs goes through QuillLogger - so the framework's
// own Microsoft.* and System.* output has nowhere to go. Clearing the providers is what stops the default
// console one writing it out separately, in its own format, alongside what NLog renders.
builder.Logging.ClearProviders();

builder.Services.AddSingleton(typeof(QuillLogger<>), typeof(QuillLogger<>));
builder.Services.AddOptions<ApplianceOptions>()
    .Configure(options =>
    {
        EnvironmentVariables.Read(Constants.Configuration.RavenUrl, v => options.RavenUrl = v);
        EnvironmentVariables.Read(Constants.Configuration.WebListenUrl, v => options.WebListenUrl = v);
        EnvironmentVariables.Read(Constants.Configuration.ConfigDatabase, v => options.ConfigDatabase = v);
        EnvironmentVariables.Read(Constants.Configuration.SetupPackagePath, v => options.SetupPackagePath = v);
        EnvironmentVariables.Read(Constants.Configuration.RavenDbS6Service, v => options.RavenDbS6Service = v);
        EnvironmentVariables.Read(Constants.Configuration.LicenseKey, v => options.LicenseKey = v);
        EnvironmentVariables.Read(Constants.Configuration.ApiKey, v => options.ApiKey = v);
        EnvironmentVariables.Read(Constants.Configuration.RavenDbInternalPort, v =>
        {
            if (int.TryParse(v, out var p)) options.RavenInternalPort = p;
        });
        EnvironmentVariables.Read(Constants.Configuration.AiAssistTimeoutSeconds, v =>
        {
            if (int.TryParse(v, out var s) && s > 0) options.AiAssistTimeout = TimeSpan.FromSeconds(s);
        });
        ParseEnv(Constants.Configuration.ReadinessInitialDelaySeconds, ParsePositiveSeconds,
            t => options.ReadinessInitialDelay = t);
        ParseEnv(Constants.Configuration.ReadinessAttemptTimeoutSeconds, ParsePositiveSeconds,
            t => options.ReadinessAttemptTimeout = t);
        ParseEnv(Constants.Configuration.ReadinessOverallTimeoutSeconds, ParsePositiveSeconds,
            t => options.ReadinessOverallTimeout = t);

        EnvironmentVariables.Read(Constants.Configuration.LogsConfigPath, v => options.Logs.ConfigPath = v.Trim());
        ParseEnv(Constants.Configuration.LogsPath, ParseAbsolutePath, p => options.Logs.Path = p);
        ParseEnv(Constants.Configuration.SecurityAuditLogPath, ParseAbsolutePath,
            p => options.Logs.AuditPath = p);
        ParseEnv(Constants.Configuration.LogsMinLevel, ParseLogLevel, l => options.Logs.MinLevel = l);
    })
    .ValidateDataAnnotations()
    .Validate(o => o.ChannelConversationIdleWindow is not { } idleWindow ||
                   (idleWindow > TimeSpan.Zero && idleWindow.TotalSeconds <= int.MaxValue),
        "ChannelConversationIdleWindow must be positive and at most int.MaxValue seconds; " +
        "leave it unset to keep channel conversations forever")
    .Validate(o => o.ApiKeyCacheDuration >= TimeSpan.Zero, "ApiKeyCacheDuration must not be negative")
    .ValidateOnStart();

builder.Services.AddSingleton<IDocumentStore>(sp =>
    RavenStoreFactory.Create(sp.GetRequiredService<IOptions<ApplianceOptions>>().Value));

builder.Services.AddSingleton<IServerReady, ServerReadyFlag>();
builder.Services.AddSingleton<IQuillExpiry>(_ => new QuillExpiry(DateTime.UtcNow));
// Resolved only by an expired build's gate, so a live start never reads the file.
builder.Services.AddSingleton(sp => ExpiryNotice.Load(sp.GetRequiredService<IWebHostEnvironment>()));
builder.Services.AddSingleton<IBootstrapState, BootstrapStateFlag>();
builder.Services.AddSingleton<IAgentRouter, AgentRouter>();
builder.Services.AddSingleton<WebhookActionExecutor>();
builder.Services.AddSingleton<IApiKeyStore, ApiKeyStore>();
builder.Services.AddSingleton<IDnsResolver, SystemDnsResolver>();

// Read once at startup: the widget manifest only changes when the image is rebuilt, and a missing one is
// worth logging loudly the moment the process starts rather than on the first visitor's request.
builder.Services.AddSingleton(sp => WidgetAssets.Load(
    sp.GetRequiredService<IWebHostEnvironment>(),
    sp.GetRequiredService<QuillLogger<WidgetAssets>>()));
builder.Services.AddTransient<IFeedbackSender, FeedbackSender>();
builder.Services.AddTransient<ILicenseStatsProvider, LicenseStatsProvider>();
builder.Services.AddChannels()
    .AddSlackChannel()
    .AddDiscordChannel()
    .AddTelegramChannel()
    .AddWhatsAppChannel();
if (!isOpenApiDocumentGeneration)
{
    builder.Services.AddHostedService<RavenReadinessService>();
    builder.Services.AddHostedService<ApplianceActivationService>();
    builder.Services.AddHostedService(sp => sp.GetRequiredService<ChannelManager>());
}

builder.Services.ConfigureHttpClientDefaults(httpBuilder =>
{
    httpBuilder.ConfigurePrimaryHttpMessageHandler(() => new HttpClientHandler
    {
        AllowAutoRedirect = false
    });
});

builder.Services.AddHttpClient(WebhookActionExecutor.ClientName,
    static http => http.Timeout = TimeSpan.FromSeconds(30));

builder.Services.AddHttpClient<IAiHelperClient, AiHelperInternalClient>(ConfigureRavenServerClient)
    .ConfigurePrimaryHttpMessageHandler(CreateRavenServerHandler);

builder.Services.AddSingleton<MigrationTurns>();

builder.Services.AddHttpClient<MigrationService>(ConfigureRavenServerClient)
    .ConfigurePrimaryHttpMessageHandler(CreateRavenServerHandler);

builder.Services.AddSingleton<ILicenseClient, LicenseHttpClient>();

builder.Services.ConfigureHttpJsonOptions(opts =>
{
    opts.SerializerOptions.Converters.Add(new System.Text.Json.Serialization.JsonStringEnumConverter());
});

builder.Services.AddResiliencePipeline(RavenReadinessService.PipelineName, (pipelineBuilder, ctx) =>
{
    var opts = ctx.ServiceProvider.GetRequiredService<IOptions<ApplianceOptions>>().Value;
    RavenReadinessService.ConfigureProbePipeline(pipelineBuilder, opts);
});

builder.Services.AddHealthChecks()
    .AddCheck<RavenHealthCheck>("ravendb", failureStatus: HealthStatus.Unhealthy);

builder.Services.AddRateLimiter(options =>
{
    options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
    // coarse per-IP backstop; the link's invocation cap + TTL is the primary control
    options.AddPolicy(EmbedEndpoints.ChatRateLimitPolicy, httpContext =>
        RateLimitPartition.GetFixedWindowLimiter(
            partitionKey: httpContext.Connection.RemoteIpAddress?.ToString() ?? httpContext.Connection.Id,
            _ => new FixedWindowRateLimiterOptions
            {
                PermitLimit = 60,
                Window = TimeSpan.FromMinutes(1),
                QueueLimit = 0,
            }));
    options.AddPolicy(AuthEndpoints.LoginRateLimitPolicy, httpContext =>
    {
        var appliance = httpContext.RequestServices.GetRequiredService<IOptions<ApplianceOptions>>().Value;
        return RateLimitPartition.GetFixedWindowLimiter(
            partitionKey: httpContext.Connection.RemoteIpAddress?.ToString() ?? httpContext.Connection.Id,
            _ => new FixedWindowRateLimiterOptions
            {
                PermitLimit = appliance.LoginAttemptLimit,
                Window = appliance.LoginAttemptWindow,
                QueueLimit = 0,
            });
    });
    // Meta can deliver many accounts through the same source IP. An answered message brings at least four calls (the
    // message, and "sent", "delivered" and "read" for our answer), so this is at most 1,500 answered messages a minute.
    // It only stops a flood: the signature of each call decides who gets in.
    options.AddPolicy(WhatsAppWebhookEndpoints.RateLimitPolicy, httpContext =>
        RateLimitPartition.GetFixedWindowLimiter(
            httpContext.Connection.RemoteIpAddress?.ToString() ?? httpContext.Connection.Id,
            _ => new FixedWindowRateLimiterOptions
            {
                PermitLimit = 6000,
                Window = TimeSpan.FromMinutes(1),
                QueueLimit = 0,
            }));
});

builder.Services.Configure<RouteHandlerOptions>(static options => options.ThrowOnBadRequest = true);

builder.Services
    .AddAuthentication(options =>
    {
        options.DefaultScheme = ApiKeyAuthenticationHandler.SchemeName;
        options.DefaultSignInScheme = CookieAuthenticationDefaults.AuthenticationScheme;
    })
    .AddScheme<AuthenticationSchemeOptions, ApiKeyAuthenticationHandler>(ApiKeyAuthenticationHandler.SchemeName, null)
    .AddCookie(CookieAuthenticationDefaults.AuthenticationScheme, options =>
    {
        options.Cookie.Name = "quill.session";
        options.Cookie.HttpOnly = true;
        options.Cookie.SecurePolicy = CookieSecurePolicy.SameAsRequest;
        options.Cookie.SameSite = SameSiteMode.Strict;
        options.SlidingExpiration = true;
        options.ExpireTimeSpan = TimeSpan.FromHours(8);
        options.Events.OnRedirectToLogin = ctx =>
        {
            ctx.Response.StatusCode = StatusCodes.Status401Unauthorized;
            return Task.CompletedTask;
        };
        options.Events.OnRedirectToAccessDenied = ctx =>
        {
            var logger = ctx.HttpContext.RequestServices.GetRequiredService<QuillLogger<AuthEndpoints.AuthLogger>>();
            if (logger.AuditEnabled)
                logger.Audit("AUTH",
                    $"denied {ctx.Request.Method} {Uri.EscapeDataString(ctx.Request.Path)}", ctx.HttpContext);
            ctx.Response.StatusCode = StatusCodes.Status403Forbidden;
            return Task.CompletedTask;
        };
    });

builder.Services.AddAuthorization(options =>
{
    options.DefaultPolicy = new AuthorizationPolicyBuilder(
            ApiKeyAuthenticationHandler.SchemeName, CookieAuthenticationDefaults.AuthenticationScheme)
        .RequireAuthenticatedUser()
        .Build();
});

// trust only the nginx loopback proxy so forwarded scheme/host/IP are honored
builder.Services.Configure<ForwardedHeadersOptions>(options =>
{
    options.ForwardedHeaders =
        ForwardedHeaders.XForwardedFor | ForwardedHeaders.XForwardedProto | ForwardedHeaders.XForwardedHost;
    options.KnownProxies.Clear();
    options.KnownIPNetworks.Clear();
    options.KnownProxies.Add(System.Net.IPAddress.Loopback);
    options.KnownProxies.Add(System.Net.IPAddress.IPv6Loopback);
});

var app = builder.Build();

RavenLogManager.Instance.ConfigureLogging(app.Services.GetRequiredService<IOptions<ApplianceOptions>>().Value.Logs);

if (app.Environment.IsDevelopment())
    app.MapOpenApi();

app.UseExceptionHandler(static errorApp => errorApp.Run(static async ctx =>
{
    var error = ctx.Features.Get<IExceptionHandlerFeature>()?.Error;
    if (error is BadHttpRequestException bad)
    {
        ctx.Response.StatusCode = bad.StatusCode;
        var message = bad.InnerException is JsonException ? "request body is not valid JSON" : bad.Message;
        await ctx.Response.WriteAsJsonAsync(new ApiErrorResponse(message));
        return;
    }

    var logger = ctx.RequestServices.GetRequiredService<QuillLogger<Program.UnhandledRequestError>>();
    if (error is not null && logger.IsErrorEnabled)
    {
        var route = (ctx.Features.Get<IExceptionHandlerFeature>()?.Endpoint as RouteEndpoint)?.RoutePattern.RawText;
        logger.Error(error, $"Unhandled error for {ctx.Request.Method} {route ?? "unmatched route"}");
    }

    ctx.Response.StatusCode = StatusCodes.Status500InternalServerError;
    await ctx.Response.WriteAsJsonAsync(new ApiErrorResponse("Unexpected server error. See server logs for details."));
}));

app.UseForwardedHeaders();

app.UseExpiryGate();

app.UseWebSockets();

app.UseReadinessGate();
app.UseRateLimiter();
app.UseAuthentication();
app.UseAuthorization();

StaticAssetEndpoints.Map(app);
HealthEndpoints.Map(app);
BootstrapEndpoints.Map(app);
AuthEndpoints.Map(app);
AppsEndpoints.Map(app);
ChannelsEndpoints.Map(app);
SlackEndpoints.Map(app);
DiscordEndpoints.Map(app);
WidgetThemeEndpoints.Map(app);
EmbedLinksEndpoints.Map(app);
AiConnectionStringsEndpoints.Map(app);
AiModelsEndpoints.Map(app);
AgentsEndpoints.Map(app);
StatsEndpoints.Map(app);
SettingsEndpoints.Map(app);
DnsEndpoints.Map(app);
WizardEndpoints.Map(app);
ChatEndpoints.Map(app);
AssistantEndpoints.Map(app);
// map before MapSpaFallback or /apps/{slug}/embed/* is swallowed as index.html
EmbedEndpoints.Map(app);
WhatsAppWebhookEndpoints.Map(app);
WhatsAppEndpoints.Map(app);
StaticAssetEndpoints.MapSpaFallback(app);

app.Run();

return;


// For a value that has to be parsed before it can be assigned. The parser is handed the variable
// name so a rejection can quote it, which is why the call site names it only once: two copies drift,
// and the message then blames the wrong variable.
static void ParseEnv<T>(string name, Func<string, string, T> parse, Action<T> assign)
{
    var v = Environment.GetEnvironmentVariable(name);
    if (!string.IsNullOrEmpty(v)) assign(parse(name, v));
}

// Absolute only: a relative directory resolves inside the container image, where the next recreate
// destroys whatever was written there.
static string ParseAbsolutePath(string name, string value)
{
    var path = value.Trim();
    if (Path.IsPathRooted(path) == false)
        throw new InvalidOperationException(
            $"{name} must be an absolute path, got '{path}'. A relative directory resolves inside the " +
            "container image and is lost on the next recreate.");
    return path;
}

static Sparrow.Logging.LogLevel ParseLogLevel(string name, string value)
{
    if (Enum.TryParse<Sparrow.Logging.LogLevel>(value.Trim(), ignoreCase: true, out var level) == false)
        throw new InvalidOperationException(
            $"{name} must be one of {string.Join(", ", Enum.GetNames<Sparrow.Logging.LogLevel>())}, " +
            $"got '{value.Trim()}'");
    return level;
}

static TimeSpan ParsePositiveSeconds(string name, string value)
{
    if (int.TryParse(value, out var seconds) == false || seconds <= 0)
        throw new InvalidOperationException($"{name} must be a positive number of seconds, got '{value}'");
    return TimeSpan.FromSeconds(seconds);
}

static void ConfigureRavenServerClient(IServiceProvider sp, HttpClient http)
{
    var opts = sp.GetRequiredService<IOptions<ApplianceOptions>>().Value;
    var store = sp.GetRequiredService<IDocumentStore>();
    http.BaseAddress = new Uri(string.IsNullOrEmpty(opts.AiApiUrl) ? store.Urls[0] : opts.AiApiUrl);
    http.Timeout = opts.AiAssistTimeout;
}

static HttpMessageHandler CreateRavenServerHandler(IServiceProvider sp)
{
    var store = sp.GetRequiredService<IDocumentStore>();
    var handler = new HttpClientHandler
    {
        AllowAutoRedirect = false
    };
    if (store.Certificate is not null)
        handler.ClientCertificates.Add(store.Certificate);
    return handler;
}

static string GetJsonPropertyName(System.Reflection.PropertyInfo property)
{
    var attribute = property.GetCustomAttribute<JsonPropertyNameAttribute>();
    if (attribute is not null)
        return attribute.Name;

    return JsonNamingPolicy.CamelCase.ConvertName(property.Name);
}

public partial class Program
{
    internal sealed class UnhandledRequestError;

    // RavenLogManager is process-wide, so this runs once per process the way Raven.Server and the test
    // base do it - as a top-level statement it would re-run on every WebApplicationFactory host boot.
    static Program()
    {
        RavenLogManager.Set(RavenNLogLogManager.Instance);
    }
}
