using Microsoft.Extensions.Options;
using Raven.Quill.Channels;
using Raven.Quill.Hosting;

namespace Raven.Quill.WhatsApp;

internal static class WhatsAppChannelRegistration
{
    public static IServiceCollection AddWhatsAppChannel(this IServiceCollection services)
    {
        services.AddOptions<ApplianceOptions>()
            .Configure(o => EnvironmentVariables.Read(Constants.Configuration.WhatsAppApiUrl, v => o.WhatsApp.ApiUrl = v))
            .Validate(o => Uri.TryCreate(o.WhatsApp.ApiUrl, UriKind.Absolute, out var u) &&
                           (u.Scheme == Uri.UriSchemeHttp || u.Scheme == Uri.UriSchemeHttps),
                "WhatsApp ApiUrl must be an absolute http(s) URL")
            .Validate(o => o.WhatsApp.RequestTimeout > TimeSpan.Zero, "WhatsApp RequestTimeout must be positive")
            .Validate(o => o.WhatsApp.RateLimitRetryDelay > TimeSpan.Zero, "WhatsApp RateLimitRetryDelay must be positive");

        services.AddHttpClient(WhatsAppApiClient.HttpClientName, static (sp, http) =>
        {
            http.Timeout = sp.GetRequiredService<IOptions<ApplianceOptions>>().Value.WhatsApp.RequestTimeout;
        });

        services.AddSingleton<WhatsAppApiClient>();

        return services.AddSingleton<IChannelRuntimeFactory, WhatsAppRuntimeFactory>();
    }
}
