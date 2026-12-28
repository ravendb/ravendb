using FastTests;
using Microsoft.Extensions.DependencyInjection;
using QuillTests.E2E.Fixtures;
using Raven.Quill.Channels;
using Raven.Quill.Hosting;
using Raven.Quill.WhatsApp;
using Tests.Infrastructure;
using Xunit;

namespace QuillTests;

public class WhatsAppApiClientTests(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    private const string CustomerUserId = "US.13491208655302741918";
    private const string CustomerPhone = "48123456789";

    public enum MetaCall
    {
        InspectToken,
        FindPhoneNumber,
        SubscribeApp,
        SendText,
        ShowTyping,
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_permanent_token_is_reported_with_its_permissions_and_no_end_date()
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);

        var token = await ClientOf(services).InspectTokenAsync(settings, CancellationToken.None);

        Assert.Null(token.ExpiresAt);
        Assert.Equal(["whatsapp_business_management", "whatsapp_business_messaging", "public_profile"], token.Scopes);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_token_with_an_end_date_is_reported_with_that_date_in_utc()
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var expiresAt = new DateTime(2027, 2, 25, 9, 30, 0, DateTimeKind.Utc);
        var settings = NewConnectedNumber(meta, tokenExpiresAt: expiresAt);

        var token = await ClientOf(services).InspectTokenAsync(settings, CancellationToken.None);

        Assert.Equal(expiresAt, token.ExpiresAt);
        Assert.Equal(DateTimeKind.Utc, token.ExpiresAt!.Value.Kind);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_number_is_found_even_when_it_is_not_on_the_first_page_of_the_account()
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        meta.PhoneNumbersPageSize = 2;
        var settings = NewConnectedNumber(meta, numbersBefore: 4);

        var number = await ClientOf(services).FindPhoneNumberAsync(settings, CancellationToken.None);

        Assert.Equal(new WhatsAppPhoneNumber("+48 123 456 789", "Northwind Support"), number);
        Assert.Equal(3, meta.RequestUrls.Count);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_number_of_another_account_is_not_found()
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);
        settings.PhoneNumberId = "999999999999999";

        Assert.Null(await ClientOf(services).FindPhoneNumberAsync(settings, CancellationToken.None));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Subscribing_names_the_messaging_account()
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);

        await ClientOf(services).SubscribeAppAsync(settings, CancellationToken.None);

        Assert.Equal([settings.MessagingAccountId], meta.SubscribedAccounts);
    }

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData("{\"success\":false}")]
    [InlineData("{}")]
    public async Task A_subscription_that_Meta_does_not_confirm_is_an_error(string answer)
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);
        meta.RawAnswer = answer;

        await Assert.ThrowsAsync<WhatsAppApiException>(
            () => ClientOf(services).SubscribeAppAsync(settings, CancellationToken.None));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_reply_goes_to_the_phone_number_and_its_text_arrives_unchanged()
    {
        const string text = "שלום דנה, \"ההזמנה\" בדרך 📦\nhttps://example.com/?a=1&b=2";
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);

        await ClientOf(services).SendTextAsync(
            settings, CustomerUserId, CustomerPhone, text, quotedMessageId: null, CancellationToken.None);

        Assert.Equal(
            [new MockWhatsAppApi.SentMessage(settings.PhoneNumberId, CustomerPhone, Recipient: null, "text", text)],
            meta.SentMessages);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_reply_to_a_customer_who_hides_their_number_goes_to_their_user_id()
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);

        await ClientOf(services).SendTextAsync(
            settings, CustomerUserId, phoneNumber: null, "Hello", quotedMessageId: null, CancellationToken.None);

        Assert.Equal(
            [new MockWhatsAppApi.SentMessage(settings.PhoneNumberId, To: null, CustomerUserId, "text", "Hello")],
            meta.SentMessages);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_reply_can_quote_an_earlier_message()
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);

        await ClientOf(services).SendTextAsync(
            settings, CustomerUserId, CustomerPhone, "Hello", "wamid.question", CancellationToken.None);

        Assert.Equal("wamid.question", Assert.Single(meta.SentMessages).QuotedMessageId);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Typing_is_shown_on_the_message_that_we_are_going_to_answer()
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);

        await ClientOf(services).ShowTypingAsync(settings, "wamid.question", CancellationToken.None);

        Assert.Equal(
            [new MockWhatsAppApi.ReadMessage(settings.PhoneNumberId, "wamid.question", "text")], meta.ReadMessages);
        Assert.Empty(meta.SentMessages);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_message_that_Meta_accepted_counts_as_sent_whatever_the_answer_says()
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);
        meta.RawAnswer = "<html>not what we expected</html>";

        await ClientOf(services).SendTextAsync(
            settings, CustomerUserId, CustomerPhone, "Hello", quotedMessageId: null, CancellationToken.None);
    }

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData(MetaCall.InspectToken)]
    [InlineData(MetaCall.FindPhoneNumber)]
    [InlineData(MetaCall.SubscribeApp)]
    [InlineData(MetaCall.SendText)]
    [InlineData(MetaCall.ShowTyping)]
    public async Task No_call_puts_the_token_or_the_app_secret_in_its_address(MetaCall call)
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);

        await RunAsync(call, services, settings, CancellationToken.None);

        var url = Assert.Single(meta.RequestUrls);
        Assert.DoesNotContain(settings.AccessToken, url);
        Assert.DoesNotContain(settings.AppSecret, url);
    }

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData(MetaCall.InspectToken)]
    [InlineData(MetaCall.FindPhoneNumber)]
    [InlineData(MetaCall.SubscribeApp)]
    [InlineData(MetaCall.SendText)]
    [InlineData(MetaCall.ShowTyping)]
    public async Task A_wrong_app_secret_is_named_as_the_problem_by_every_call(MetaCall call)
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);
        settings.AppSecret = "the-secret-of-another-app";

        var error = await FailAsync(call, services, settings);

        Assert.StartsWith("Meta rejected the app secret (code 100)", error.Message);
        Assert.True(WhatsAppApiErrors.IsRefusal(error));
    }

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData(MetaCall.InspectToken)]
    [InlineData(MetaCall.FindPhoneNumber)]
    [InlineData(MetaCall.SubscribeApp)]
    [InlineData(MetaCall.SendText)]
    [InlineData(MetaCall.ShowTyping)]
    public async Task A_token_that_no_longer_works_is_named_as_the_problem_by_every_call(MetaCall call)
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);
        settings.AccessToken = "revoked-token";

        var error = await FailAsync(call, services, settings);

        Assert.StartsWith("Meta rejected the access token (code 190)", error.Message);
        Assert.DoesNotContain("revoked-token", error.Message);
        Assert.Equal(190, error.Code);
        Assert.True(WhatsAppApiErrors.IsRefusal(error));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_token_that_Meta_reports_as_not_valid_is_refused()
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);
        meta.RawAnswer = """
            {"data":{"error":{"code":190,"message":"Invalid OAuth access token - Cannot parse access token"},"is_valid":false,"scopes":[]}}
            """;

        var error = await FailAsync(MetaCall.InspectToken, services, settings);

        Assert.StartsWith("Meta rejected the access token (code 190)", error.Message);
        Assert.True(WhatsAppApiErrors.IsRefusal(error));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Another_refusal_carries_the_code_once_and_the_words_of_Meta()
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);
        meta.FailNextSend(131030, "(#131030) Recipient phone number not in allowed list");

        var error = await FailAsync(MetaCall.SendText, services, settings);

        Assert.Equal("Meta refused the message (code 131030): Recipient phone number not in allowed list", error.Message);
        Assert.Equal(131030, error.Code);
        Assert.Empty(meta.SentMessages);
    }

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData(4, true)]
    [InlineData(80007, true)]
    [InlineData(130429, true)]
    [InlineData(131056, true)]
    [InlineData(131047, false)]
    [InlineData(131026, false)]
    [InlineData(131000, false)]
    public async Task Only_a_rate_limit_counts_as_worth_another_try(int code, bool worthAnotherTry)
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);
        meta.FailNextSend(code, "some reason");

        var error = await FailAsync(MetaCall.SendText, services, settings);

        Assert.Equal(worthAnotherTry, WhatsAppApiErrors.IsRateLimited(error));
        Assert.Equal(worthAnotherTry == false, WhatsAppApiErrors.IsRefusal(error));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task An_outage_at_Meta_is_not_blamed_on_the_values()
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);
        meta.Down = true;

        var error = await FailAsync(MetaCall.InspectToken, services, settings);

        Assert.Equal("the WhatsApp API is unavailable (status 503)", error.Message);
        Assert.False(WhatsAppApiErrors.IsRefusal(error));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task An_unreachable_Meta_is_not_blamed_on_the_values()
    {
        var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);
        await meta.DisposeAsync();

        var error = await FailAsync(MetaCall.InspectToken, services, settings);

        Assert.StartsWith("could not reach the WhatsApp API: ", error.Message);
        Assert.False(WhatsAppApiErrors.IsRefusal(error));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_slow_Meta_is_an_api_error_and_not_a_cancellation()
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta, requestTimeout: TimeSpan.FromMilliseconds(200));
        var settings = NewConnectedNumber(meta);
        meta.AnswerDelay = TimeSpan.FromMinutes(1);

        var error = await FailAsync(MetaCall.InspectToken, services, settings);

        Assert.Equal("the WhatsApp API did not respond to the token check", error.Message);
        Assert.False(WhatsAppApiErrors.IsRefusal(error));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_cancelled_caller_gets_a_cancellation_and_not_an_api_error()
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);
        meta.AnswerDelay = TimeSpan.FromMinutes(1);
        using var cancellation = new CancellationTokenSource();

        var call = RunAsync(MetaCall.SendText, services, settings, cancellation.Token);
        await meta.WaitUntilAsync(() => meta.RequestUrls.Count == 1, "the call to arrive");
        await cancellation.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => call);
    }

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData(MetaCall.InspectToken)]
    [InlineData(MetaCall.FindPhoneNumber)]
    [InlineData(MetaCall.SubscribeApp)]
    public async Task An_answer_that_cannot_be_read_is_an_api_error(MetaCall call)
    {
        await using var meta = await MockWhatsAppApi.StartAsync();
        await using var services = NewServices(meta);
        var settings = NewConnectedNumber(meta);
        meta.RawAnswer = "<html>a login page</html>";

        var error = await FailAsync(call, services, settings);

        Assert.EndsWith("could not be read", error.Message);
        Assert.False(WhatsAppApiErrors.IsRefusal(error));
    }

    private static ServiceProvider NewServices(MockWhatsAppApi meta, TimeSpan? requestTimeout = null)
    {
        var services = new ServiceCollection();
        services.AddWhatsAppChannel();
        services.Configure<ApplianceOptions>(o =>
        {
            o.WhatsApp.ApiUrl = meta.BaseAddress;
            o.WhatsApp.RequestTimeout = requestTimeout ?? o.WhatsApp.RequestTimeout;
        });
        return services.BuildServiceProvider();
    }

    private static WhatsAppApiClient ClientOf(ServiceProvider services) => services.GetRequiredService<WhatsAppApiClient>();

    private static WhatsAppSettings NewConnectedNumber(
        MockWhatsAppApi meta, DateTime? tokenExpiresAt = null, int numbersBefore = 0)
    {
        var settings = new WhatsAppSettings
        {
            AccessToken = "EAAmock" + Guid.NewGuid().ToString("N"),
            AppSecret = Guid.NewGuid().ToString("N"),
            MessagingAccountId = "2187921015421281",
            PhoneNumberId = "1505041389361171",
        };

        meta.AddApp(settings.AccessToken, settings.AppSecret, settings.MessagingAccountId, tokenExpiresAt);
        for (var i = 0; i < numbersBefore; i++)
            meta.AddPhoneNumber(settings.MessagingAccountId, $"10000000000000{i}");
        meta.AddPhoneNumber(settings.MessagingAccountId, settings.PhoneNumberId, "+48 123 456 789", "Northwind Support");

        return settings;
    }

    private static Task<WhatsAppApiException> FailAsync(MetaCall call, ServiceProvider services, WhatsAppSettings settings) =>
        Assert.ThrowsAsync<WhatsAppApiException>(() => RunAsync(call, services, settings, CancellationToken.None));

    private static Task RunAsync(
        MetaCall call, ServiceProvider services, WhatsAppSettings settings, CancellationToken ct)
    {
        var client = ClientOf(services);
        return call switch
        {
            MetaCall.InspectToken => client.InspectTokenAsync(settings, ct),
            MetaCall.FindPhoneNumber => client.FindPhoneNumberAsync(settings, ct),
            MetaCall.SubscribeApp => client.SubscribeAppAsync(settings, ct),
            MetaCall.SendText => client.SendTextAsync(
                settings, CustomerUserId, CustomerPhone, "Hello", quotedMessageId: "wamid.question", ct),
            MetaCall.ShowTyping => client.ShowTypingAsync(settings, "wamid.question", ct),
            _ => throw new ArgumentOutOfRangeException(nameof(call), call, null),
        };
    }
}
