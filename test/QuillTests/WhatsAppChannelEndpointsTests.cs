using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using QuillTests.E2E.Fixtures;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Documents.Session;
using Raven.Quill.Channels;
using Raven.Quill.Contracts;
using Raven.Quill.WhatsApp;
using Tests.Infrastructure;
using Xunit;

namespace QuillTests;

[Collection(QuillWhatsAppCollection.Name)]
public class WhatsAppChannelEndpointsTests(ITestOutputHelper output, QuillWhatsAppFixture fixture)
    : QuillWhatsAppTestBase(output, fixture)
{
    [RavenFact(RavenTestCategory.Quill)]
    public async Task Provision_connects_the_number_and_returns_what_the_user_copies_to_meta()
    {
        await using var app = await NewAppAsync();
        var agentId = await SeedAgentAsync(app);
        var values = NewNumber("+48 123 456 789", "Northwind Support");

        var created = await app.ProvisionChannelAsync(RequestFor(agentId, values));

        var summary = await GetChannelAsync(app, created.ChannelId);
        Assert.Equal(ChannelType.WhatsApp, summary.Type);
        Assert.Equal("Support number", summary.DisplayName);
        Assert.Equal(agentId, summary.AgentId);
        Assert.True(summary.Enabled);

        var whatsApp = summary.WhatsApp!;
        Assert.Equal(values.PhoneNumberId, whatsApp.PhoneNumberId);
        Assert.Equal(values.MessagingAccountId, whatsApp.MessagingAccountId);
        Assert.Equal("+48 123 456 789", whatsApp.DisplayPhoneNumber);
        Assert.Equal("Northwind Support", whatsApp.VerifiedName);
        Assert.Null(whatsApp.AccessTokenExpiresAt);
        Assert.EndsWith($"/apps/{app.Slug}/whatsapp/{created.ChannelId}", whatsApp.CallbackUrl);
        Assert.Matches("^[a-f0-9]{32}$", whatsApp.VerifyToken);

        Assert.Equal([values.MessagingAccountId!], Meta.SubscribedAccounts);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task The_callback_url_uses_the_public_subdomain()
    {
        await using var app = await NewAppAsync();
        var created = await app.ProvisionChannelAsync(RequestFor(await SeedAgentAsync(app), NewNumber()));

        var request = new HttpRequestMessage(HttpMethod.Get, QuillRoutes.Channels(app.Slug));
        request.Headers.Host = "dashboard.northwind.example";
        var response = await (await Host.Client.SendAsync(request)).EnsureSuccessAsync();

        using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        var channel = Assert.Single(json.RootElement.EnumerateArray());
        Assert.Equal("WhatsApp", channel.GetProperty("type").GetString());
        Assert.Equal(
            $"http://public.northwind.example/apps/{app.Slug}/whatsapp/{created.ChannelId}",
            channel.GetProperty("whatsApp").GetProperty("callbackUrl").GetString());
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Channel_responses_never_leak_the_access_token_or_the_app_secret()
    {
        await using var app = await NewAppAsync();
        var values = NewNumber();
        var created = await app.ProvisionChannelAsync(RequestFor(await SeedAgentAsync(app), values));

        var list = await (await Host.Client.GetAsync(QuillRoutes.Channels(app.Slug))).EnsureSuccessAsync();
        var listed = await list.Content.ReadAsStringAsync();
        Assert.Contains(values.PhoneNumberId!, listed);
        AssertNoSecrets(listed, values);

        var updated = await app.UpdateChannelAsync(created.ChannelId, new UpdateChannelRequest("Renamed", null, null));
        AssertNoSecrets(JsonSerializer.Serialize(updated), values);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Provision_requires_the_four_values()
    {
        await using var app = await NewAppAsync();
        var agentId = await SeedAgentAsync(app);
        var values = NewNumber();

        await AssertRejectedAsync("whatsApp.accessToken is required", values with { AccessToken = null });
        await AssertRejectedAsync("whatsApp.accessToken has a space", values with { AccessToken = "EAA broken in two" });
        await AssertRejectedAsync("whatsApp.accessToken has a space", values with { AccessToken = "EAA\nInjected: header" });
        await AssertRejectedAsync("whatsApp.appSecret is required", values with { AppSecret = "   " });
        await AssertRejectedAsync("whatsApp.phoneNumberId is required", values with { PhoneNumberId = null });
        await AssertRejectedAsync("not the number itself", values with { PhoneNumberId = "+48 123 456 789" });
        await AssertRejectedAsync("whatsApp.messagingAccountId is required", values with { MessagingAccountId = "../me" });

        Assert.Empty(Meta.RequestUrls);
        Assert.Empty(await app.GetChannelsAsync());

        async Task AssertRejectedAsync(string expected, WhatsAppProvisionRequest request) =>
            Assert.Contains(expected, (await FailAsync(app, RequestFor(agentId, request))).Body);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Provision_accepts_values_that_were_copied_with_spaces_around_them()
    {
        await using var app = await NewAppAsync();
        var values = NewNumber();

        var created = await app.ProvisionChannelAsync(RequestFor(await SeedAgentAsync(app), values with
        {
            AccessToken = $" {values.AccessToken}\n",
            AppSecret = $"\t{values.AppSecret} ",
            PhoneNumberId = $" {values.PhoneNumberId} ",
            MessagingAccountId = $"{values.MessagingAccountId}\r\n",
        }));

        Assert.Equal(values.PhoneNumberId, (await GetChannelAsync(app, created.ChannelId)).WhatsApp!.PhoneNumberId);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Provision_rejects_an_unknown_agent_id()
    {
        await using var app = await NewAppAsync();

        var rejected = await FailAsync(app, RequestFor("nope", NewNumber()));

        Assert.Contains("unknown agentId", rejected.Body);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Provision_rejects_secrets_that_meta_rejects_and_never_echoes_them()
    {
        await using var app = await NewAppAsync();
        var agentId = await SeedAgentAsync(app);
        var values = NewNumber();

        var badToken = values with { AccessToken = NewAccessToken() };
        var token = await FailAsync(app, RequestFor(agentId, badToken));
        Assert.Contains("Meta rejected the access token", token.Body);
        AssertNoSecrets(token.Body, badToken);

        var badSecret = values with { AppSecret = NewAppSecret() };
        var secret = await FailAsync(app, RequestFor(agentId, badSecret));
        Assert.Contains("Meta rejected the app secret", secret.Body);
        AssertNoSecrets(secret.Body, badSecret);

        await AssertNothingConnectedAsync(app, values);
    }

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData("whatsapp_business_messaging")]
    [InlineData("whatsapp_business_management")]
    public async Task Provision_rejects_a_token_that_has_only_one_of_the_two_permissions(string onlyPermission)
    {
        await using var app = await NewAppAsync();
        var values = NewNumber(scopes: [onlyPermission, "public_profile"]);

        var rejected = await FailAsync(app, RequestFor(await SeedAgentAsync(app), values));

        Assert.Contains("needs the permissions whatsapp_business_messaging and whatsapp_business_management", rejected.Body);
        await AssertNothingConnectedAsync(app, values);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Provision_rejects_the_temporary_token_and_accepts_one_of_60_days()
    {
        await using var app = await NewAppAsync();
        var agentId = await SeedAgentAsync(app);

        var temporary = NewNumber(tokenExpiresAt: DateTime.UtcNow.AddMinutes(67));
        var rejected = await FailAsync(app, RequestFor(agentId, temporary));
        Assert.Contains("the access token stops working at", rejected.Body);
        await AssertNothingConnectedAsync(app, temporary);

        var expiresAt = DateTime.UtcNow.Date.AddDays(60);
        var created = await app.ProvisionChannelAsync(RequestFor(agentId, NewNumber(tokenExpiresAt: expiresAt)));
        Assert.Equal(expiresAt, (await GetChannelAsync(app, created.ChannelId)).WhatsApp!.AccessTokenExpiresAt);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Provision_says_which_of_the_two_ids_is_wrong()
    {
        await using var app = await NewAppAsync();
        var agentId = await SeedAgentAsync(app);
        var values = NewNumber();

        var otherNumber = NewMetaId();
        var number = await FailAsync(app, RequestFor(agentId, values with { PhoneNumberId = otherNumber }));
        Assert.Contains($"messaging account {values.MessagingAccountId} has no phone number with the ID {otherNumber}", number.Body);

        var otherAccount = NewMetaId();
        var account = await FailAsync(app, RequestFor(agentId, values with { MessagingAccountId = otherAccount }));
        Assert.Contains($"Meta found no messaging account {otherAccount} for this token", account.Body);

        await AssertNothingConnectedAsync(app, values);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Provision_fails_when_meta_is_unavailable()
    {
        await using var app = await NewAppAsync();
        var values = NewNumber();
        Meta.Down = true;

        var rejected = await FailAsync(app, RequestFor(await SeedAgentAsync(app), values));

        Assert.Contains("the WhatsApp API is unavailable", rejected.Body);
        await AssertNothingConnectedAsync(app, values);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Provision_saves_nothing_when_meta_refuses_to_subscribe_the_app()
    {
        await using var app = await NewAppAsync();
        var agentId = await SeedAgentAsync(app);
        var values = NewNumber();
        Meta.SubscribeError = (200, "(#200) You do not have permission to access this account");

        var rejected = await FailAsync(app, RequestFor(agentId, values));

        Assert.Contains("Meta refused the subscription to the messaging account (code 200)", rejected.Body);
        await AssertNothingConnectedAsync(app, values);

        Meta.SubscribeError = null;
        Assert.NotEmpty((await app.ProvisionChannelAsync(RequestFor(agentId, values))).ChannelId);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Provision_requires_a_binding_for_every_parameter_and_supported_sources_only()
    {
        await using var app = await NewAppAsync();
        var agentId = await SeedAgentAsync(app, new AiAgentParameter("customerPhone", "the customer's phone"));
        var values = NewNumber();

        var missing = await FailAsync(app, RequestFor(agentId, values));
        Assert.Contains("missing parameter binding", missing.Body);

        var unsupported = await FailAsync(app, RequestFor(
            agentId, values with { ParameterBindings = Bind("customerPhone", ChannelParameterSource.Email) }));
        Assert.Contains("WhatsApp channels cannot bind Email", unsupported.Body);

        var created = await app.ProvisionChannelAsync(RequestFor(
            agentId, values with { ParameterBindings = Bind("customerPhone", ChannelParameterSource.PhoneNumber) }));
        var binding = (await GetChannelAsync(app, created.ChannelId)).WhatsApp!.ParameterBindings["customerPhone"];
        Assert.Equal(ChannelParameterSource.PhoneNumber, binding.Source);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Provision_rejects_foreign_settings_and_allowed_origins()
    {
        await using var app = await NewAppAsync();
        var agentId = await SeedAgentAsync(app);
        var values = NewNumber();

        var discord = await FailAsync(app, RequestFor(agentId, values) with { Discord = new("a-discord-token") });
        Assert.Contains("discord settings apply to Discord channels only", discord.Body);

        var origins = await FailAsync(app, RequestFor(agentId, values) with { AllowedOrigins = ["https://acme.example"] });
        Assert.Contains("allowedOrigins does not apply to WhatsApp channels", origins.Body);

        var crossType = await FailAsync(app, RequestFor(agentId, values) with { Type = ChannelType.Discord });
        Assert.Contains("whatsapp settings apply to WhatsApp channels only", crossType.Body);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_number_is_connected_once_and_the_refused_request_changes_nothing_at_meta()
    {
        await using var first = await NewAppAsync();
        await using var second = await NewAppAsync();
        var values = NewNumber("+48 123 456 789");
        await first.ProvisionChannelAsync(RequestFor(await SeedAgentAsync(first), values));

        // the same number through another Meta app
        var other = values with { AccessToken = NewAccessToken(), AppSecret = NewAppSecret() };
        Meta.AddApp(other.AccessToken!, other.AppSecret!, other.MessagingAccountId!);
        var rejected = await FailAsync(second, RequestFor(await SeedAgentAsync(second), other));

        using var error = JsonDocument.Parse(rejected.Body);
        Assert.Equal(
            $"WhatsApp number +48 123 456 789 is already connected in app '{first.Slug}'",
            error.RootElement.GetProperty("error").GetString());
        Assert.Empty(await second.GetChannelsAsync());
        Assert.Single(Meta.SubscribedAccounts);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Provision_reclaims_an_orphaned_number_reservation()
    {
        await using var app = await NewAppAsync();
        var agentId = await SeedAgentAsync(app);
        var values = NewNumber();
        var created = await app.ProvisionChannelAsync(RequestFor(agentId, values));

        using (var session = app.Store.OpenAsyncSession(app.Slug))
        {
            session.Delete(Channel.IdPrefix + created.ChannelId);
            await session.SaveChangesAsync();
        }

        Assert.NotEmpty((await app.ProvisionChannelAsync(RequestFor(agentId, values))).ChannelId);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Provision_leaves_no_channel_when_another_request_takes_the_number_meanwhile()
    {
        await using var app = await NewAppAsync();
        var agentId = await SeedAgentAsync(app);
        var values = NewNumber();
        var reservationId = WhatsAppNumberReservation.IdFor(values.PhoneNumberId!);
        var serverStore = Host.Services.GetRequiredService<IDocumentStore>();
        var fired = 0;

        void Interfere(object? sender, AfterSaveChangesEventArgs e)
        {
            if (e.Entity is not Channel { WhatsApp: { } whatsApp } || whatsApp.PhoneNumberId != values.PhoneNumberId ||
                Interlocked.Exchange(ref fired, 1) != 0)
                return;

            using var configSession = serverStore.OpenSession();
            configSession.Load<WhatsAppNumberReservation>(reservationId).ChannelId = Channel.IdPrefix + "intruder";
            configSession.SaveChanges();
        }

        serverStore.OnAfterSaveChanges += Interfere;
        try
        {
            var rejected = await FailAsync(app, RequestFor(agentId, values));
            Assert.Contains("is already connected", rejected.Body);
            Assert.Equal(1, fired);
        }
        finally
        {
            serverStore.OnAfterSaveChanges -= Interfere;
        }

        Assert.Empty(await app.GetChannelsAsync());
        using var session = Host.Config.OpenAsyncSession();
        var reservation = await session.LoadAsync<WhatsAppNumberReservation>(reservationId);
        Assert.Equal(Channel.IdPrefix + "intruder", reservation.ChannelId);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Update_replaces_the_token_and_the_secret_and_keeps_what_was_copied_to_meta()
    {
        await using var app = await NewAppAsync();
        var values = NewNumber();
        var created = await app.ProvisionChannelAsync(RequestFor(await SeedAgentAsync(app), values));
        var before = await GetChannelAsync(app, created.ChannelId);

        // a token of another Meta app comes with that app's secret, and that app has to be subscribed too
        var expiresAt = DateTime.UtcNow.Date.AddDays(60);
        var newToken = NewAccessToken();
        var newSecret = NewAppSecret();
        Meta.AddApp(newToken, newSecret, values.MessagingAccountId!, expiresAt);

        var updated = await app.UpdateChannelAsync(created.ChannelId, new UpdateChannelRequest(
            null, null, null, WhatsApp: new(AccessToken: $" {newToken} ", AppSecret: newSecret)));

        Assert.Equal(expiresAt, updated.WhatsApp!.AccessTokenExpiresAt);
        Assert.Equal(before.WhatsApp!.CallbackUrl, updated.WhatsApp.CallbackUrl);
        Assert.Equal(before.WhatsApp.VerifyToken, updated.WhatsApp.VerifyToken);
        Assert.Equal(2, Meta.SubscribedAccounts.Count);

        var stored = await LoadSettingsAsync(app, created.ChannelId);
        Assert.Equal(newToken, stored.AccessToken);
        Assert.Equal(newSecret, stored.AppSecret);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Update_saves_nothing_when_the_new_values_do_not_fit_the_number()
    {
        await using var app = await NewAppAsync();
        var values = NewNumber();
        var created = await app.ProvisionChannelAsync(RequestFor(await SeedAgentAsync(app), values));

        var ofAnotherBusiness = NewNumber();
        await AssertRejectedAsync("Meta rejected the access token", new(AccessToken: NewAccessToken()));
        await AssertRejectedAsync("Meta rejected the app secret", new(AppSecret: NewAppSecret()));
        await AssertRejectedAsync("Meta found no messaging account",
            new(AccessToken: ofAnotherBusiness.AccessToken, AppSecret: ofAnotherBusiness.AppSecret));

        Assert.Single(Meta.SubscribedAccounts);

        async Task AssertRejectedAsync(string expected, WhatsAppUpdateRequest request)
        {
            var rejected = await Assert.ThrowsAsync<QuillHttpException>(() => app.UpdateChannelAsync(
                created.ChannelId, new UpdateChannelRequest("Renamed", null, Enabled: false, WhatsApp: request)));
            Assert.Equal(HttpStatusCode.BadRequest, rejected.StatusCode);
            Assert.Contains(expected, rejected.Body);

            var stored = await LoadSettingsAsync(app, created.ChannelId);
            Assert.Equal(values.AccessToken, stored.AccessToken);
            Assert.Equal(values.AppSecret, stored.AppSecret);
            var summary = await GetChannelAsync(app, created.ChannelId);
            Assert.Equal("Support number", summary.DisplayName);
            Assert.True(summary.Enabled);
        }
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Update_replaces_bindings_display_name_and_enabled_without_asking_meta()
    {
        await using var app = await NewAppAsync();
        var agentId = await SeedAgentAsync(app, new AiAgentParameter("customerId", "the customer"));
        var created = await app.ProvisionChannelAsync(RequestFor(
            agentId, NewNumber() with { ParameterBindings = Bind("customerId", ChannelParameterSource.UserId) }));

        // a channel can be renamed or turned off also while Meta is down
        Meta.Down = true;
        var updated = await app.UpdateChannelAsync(created.ChannelId, new UpdateChannelRequest(
            "Support desk", null, Enabled: false,
            WhatsApp: new(ParameterBindings: Bind("customerId", ChannelParameterSource.Constant, "customers/7"))));

        Assert.Equal("Support desk", updated.DisplayName);
        Assert.False(updated.Enabled);
        var binding = updated.WhatsApp!.ParameterBindings["customerId"];
        Assert.Equal(ChannelParameterSource.Constant, binding.Source);
        Assert.Equal("customers/7", binding.Value);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Update_changes_the_greeting_and_an_empty_one_brings_back_the_default()
    {
        await using var app = await NewAppAsync();
        var created = await app.ProvisionChannelAsync(RequestFor(await SeedAgentAsync(app), NewNumber()));
        Assert.Null((await GetChannelAsync(app, created.ChannelId)).WhatsApp!.Greeting);

        Assert.Equal("שלום!\nאיך אפשר לעזור?", await UpdateAsync(new(Greeting: " שלום!\nאיך אפשר לעזור? ")));
        Assert.Equal("שלום!\nאיך אפשר לעזור?", await UpdateAsync(new()));

        await AssertRejectedAsync("whatsApp.greeting exceeds 4096 characters", new string('a', 4097));
        await AssertRejectedAsync("whatsApp.greeting contains control characters", "Hi\u0007");
        Assert.Equal("שלום!\nאיך אפשר לעזור?", (await GetChannelAsync(app, created.ChannelId)).WhatsApp!.Greeting);

        Assert.Equal(4096, (await UpdateAsync(new(Greeting: new string('a', 4096))))!.Length);
        Assert.Null(await UpdateAsync(new(Greeting: "  ")));

        async Task<string?> UpdateAsync(WhatsAppUpdateRequest request) =>
            (await app.UpdateChannelAsync(created.ChannelId, new UpdateChannelRequest(null, null, null, WhatsApp: request))).WhatsApp!.Greeting;

        async Task AssertRejectedAsync(string expected, string greeting)
        {
            var rejected = await Assert.ThrowsAsync<QuillHttpException>(() => UpdateAsync(new(Greeting: greeting)));
            Assert.Equal(HttpStatusCode.BadRequest, rejected.StatusCode);
            Assert.Contains(expected, rejected.Body);
        }
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task The_status_says_whether_meta_accepts_the_token()
    {
        await using var app = await NewAppAsync();
        var values = NewNumber();
        await app.ProvisionChannelAsync(RequestFor(await SeedAgentAsync(app), values));

        var accepted = await HealthAsync();
        Assert.True(accepted.TokenValid);
        Assert.Null(accepted.TokenError);

        // no answer about the token itself, so we do not know
        Meta.Down = true;
        var down = await HealthAsync();
        Assert.Null(down.TokenValid);
        Assert.Contains("the WhatsApp API is unavailable", down.TokenError);
        Meta.Down = false;

        Meta.TokenCheckError = (4, "(#4) Application request limit reached");
        var limited = await HealthAsync();
        Assert.Null(limited.TokenValid);
        Assert.Contains("Application request limit reached", limited.TokenError);
        Meta.TokenCheckError = null;

        Meta.RevokeToken(values.AccessToken!);
        var revoked = await HealthAsync();
        Assert.False(revoked.TokenValid);
        Assert.Contains("Meta rejected the access token", revoked.TokenError);
        AssertNoSecrets(revoked.TokenError!, values);

        async Task<WhatsAppChannelHealthResponse> HealthAsync() =>
            Assert.Single((await Host.Client.GetFromJsonAsync<WhatsAppChannelHealthResponse[]>($"/api/apps/{app.Slug}/whatsapp/health"))!);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Update_rejects_whatsapp_settings_on_other_channels()
    {
        await using var app = await NewAppAsync();
        var iframe = await app.ProvisionChannelAsync(
            new ProvisionChannelRequest(ChannelType.IFrame, await SeedAgentAsync(app), [], "Storefront widget"));

        var rejected = await Assert.ThrowsAsync<QuillHttpException>(() => app.UpdateChannelAsync(
            iframe.ChannelId, new UpdateChannelRequest(null, null, null, WhatsApp: new(AccessToken: "rotated"))));

        Assert.Equal(HttpStatusCode.BadRequest, rejected.StatusCode);
        Assert.Contains("whatsapp settings apply to WhatsApp channels only", rejected.Body);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Delete_frees_the_number()
    {
        await using var app = await NewAppAsync();
        var agentId = await SeedAgentAsync(app);
        var values = NewNumber();
        var created = await app.ProvisionChannelAsync(RequestFor(agentId, values));

        // the channel can be deleted also while Meta is down
        Meta.Down = true;
        await app.DeleteChannelAsync(created.ChannelId);
        await AssertNothingConnectedAsync(app, values);

        Meta.Down = false;
        Assert.NotEmpty((await app.ProvisionChannelAsync(RequestFor(agentId, values))).ChannelId);
    }

    private WhatsAppProvisionRequest NewNumber(
        string displayPhoneNumber = "+1 555-661-2774", string verifiedName = "Test Number",
        DateTime? tokenExpiresAt = null, string[]? scopes = null)
    {
        var values = new WhatsAppProvisionRequest(NewAccessToken(), NewMetaId(), NewMetaId(), NewAppSecret());
        Meta.AddApp(values.AccessToken!, values.AppSecret!, values.MessagingAccountId!, tokenExpiresAt, scopes);
        Meta.AddPhoneNumber(values.MessagingAccountId!, values.PhoneNumberId!, displayPhoneNumber, verifiedName);
        return values;
    }

    private static ProvisionChannelRequest RequestFor(string agentId, WhatsAppProvisionRequest values) =>
        new(ChannelType.WhatsApp, agentId, null, DisplayName: "Support number", WhatsApp: values);

    private static Dictionary<string, ChannelParameterBinding> Bind(
        string parameter, ChannelParameterSource source, string? value = null) =>
        new() { [parameter] = new() { Source = source, Value = value } };

    private static async Task<QuillHttpException> FailAsync(QuillApp app, ProvisionChannelRequest request)
    {
        var rejected = await Assert.ThrowsAsync<QuillHttpException>(() => app.ProvisionChannelAsync(request));
        Assert.Equal(HttpStatusCode.BadRequest, rejected.StatusCode);
        return rejected;
    }

    private static async Task<ChannelSummaryResponse> GetChannelAsync(QuillApp app, string channelId) =>
        Assert.Single(await app.GetChannelsAsync(), c => c.ChannelId == channelId);

    private static async Task<WhatsAppSettings> LoadSettingsAsync(QuillApp app, string channelId)
    {
        using var session = app.Store.OpenAsyncSession(app.Slug);
        return (await session.LoadAsync<Channel>(Channel.IdPrefix + channelId)).WhatsApp!;
    }

    private static void AssertNoSecrets(string text, WhatsAppProvisionRequest values)
    {
        Assert.DoesNotContain(values.AccessToken!, text);
        Assert.DoesNotContain(values.AppSecret!, text);
    }

    private async Task AssertNothingConnectedAsync(QuillApp app, WhatsAppProvisionRequest values)
    {
        Assert.Empty(await app.GetChannelsAsync());
        using var session = Host.Config.OpenAsyncSession();
        Assert.Null(await session.LoadAsync<WhatsAppNumberReservation>(
            WhatsAppNumberReservation.IdFor(values.PhoneNumberId!)));
    }

    private static async Task<string> SeedAgentAsync(QuillApp app, params AiAgentParameter[] parameters)
    {
        var agentId = "whatsapp-agent-" + Guid.NewGuid().ToString("N")[..8];
        await app.ProvisionAgentAsync(new AiAgentConfiguration
        {
            Identifier = agentId,
            Name = "WhatsApp Demo Agent",
            SystemPrompt = "You are a placeholder demo agent.",
            ConnectionStringName = app.Host.ConnectionStringName,
            Parameters = parameters.ToList(),
        });
        return agentId;
    }
}
