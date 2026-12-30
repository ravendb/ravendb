using FastTests;
using Microsoft.Extensions.DependencyInjection;
using Raven.Quill.Channels;
using Raven.Quill.WhatsApp;
using Tests.Infrastructure;
using Xunit;

namespace QuillTests.E2E;

public class WhatsAppManualE2ETests(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    private const string AccessTokenVariable = "QUILL_WHATSAPP_E2E_ACCESS_TOKEN";
    private const string AppSecretVariable = "QUILL_WHATSAPP_E2E_APP_SECRET";
    private const string MessagingAccountVariable = "QUILL_WHATSAPP_E2E_MESSAGING_ACCOUNT_ID";
    private const string PhoneNumberVariable = "QUILL_WHATSAPP_E2E_PHONE_NUMBER_ID";

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Real_meta_accepts_the_token_and_the_app_secret_and_finds_the_number()
    {
        var settings = new WhatsAppSettings
        {
            AccessToken = Environment.GetEnvironmentVariable(AccessTokenVariable) ?? "",
            AppSecret = Environment.GetEnvironmentVariable(AppSecretVariable) ?? "",
            MessagingAccountId = Environment.GetEnvironmentVariable(MessagingAccountVariable) ?? "",
            PhoneNumberId = Environment.GetEnvironmentVariable(PhoneNumberVariable) ?? "",
        };
        if (settings.AccessToken == "" || settings.AppSecret == "" ||
            settings.MessagingAccountId == "" || settings.PhoneNumberId == "")
            Assert.Skip($"Set {AccessTokenVariable}, {AppSecretVariable}, {MessagingAccountVariable} and " +
                        $"{PhoneNumberVariable} to run the live WhatsApp E2E.");

        await using var services = new ServiceCollection().AddWhatsAppChannel().BuildServiceProvider();
        var client = services.GetRequiredService<WhatsAppApiClient>();

        Assert.Null(WhatsAppConnection.ValidateFormat(settings));
        Assert.Null(await WhatsAppConnection.ValidateWithMetaAsync(client, settings, CancellationToken.None));
        Assert.NotEmpty(settings.DisplayPhoneNumber);

        var messagingAccountId = settings.MessagingAccountId;
        settings.MessagingAccountId = settings.PhoneNumberId;
        Assert.StartsWith(
            $"Meta found no messaging account {settings.PhoneNumberId} for this token",
            await WhatsAppConnection.ValidateWithMetaAsync(client, settings, CancellationToken.None));

        settings.MessagingAccountId = messagingAccountId;
        settings.PhoneNumberId = messagingAccountId;
        Assert.StartsWith(
            $"messaging account {messagingAccountId} has no phone number with the ID {messagingAccountId}",
            await WhatsAppConnection.ValidateWithMetaAsync(client, settings, CancellationToken.None));

        settings.AppSecret = "not-the-app-secret";
        Assert.StartsWith(
            "Meta rejected the app secret",
            await WhatsAppConnection.ValidateWithMetaAsync(client, settings, CancellationToken.None));
    }
}
