using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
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
public class WhatsAppWebhookTests(ITestOutputHelper output, QuillWhatsAppFixture fixture)
    : QuillWhatsAppTestBase(output, fixture)
{
    [RavenFact(RavenTestCategory.Quill)]
    public async Task Verification_echoes_the_challenge_and_does_not_make_the_channel_live()
    {
        await using var app = await NewAppAsync();
        var channel = await ConnectAsync(app);

        using var verified = await Host.Client.GetAsync(channel.Path +
            $"?hub.mode=subscribe&hub.verify_token={channel.VerifyToken}&hub.challenge=123456");
        Assert.Equal(HttpStatusCode.OK, verified.StatusCode);
        Assert.Equal("text/plain", verified.Content.Headers.ContentType?.MediaType);
        Assert.Equal("123456", await verified.Content.ReadAsStringAsync());
        Assert.False((await HealthAsync(app)).Live);

        using var rejected = await Host.Client.GetAsync(channel.Path +
            "?hub.mode=subscribe&hub.verify_token=wrong&hub.challenge=123456");
        Assert.Equal(HttpStatusCode.Forbidden, rejected.StatusCode);
        Assert.Empty(await rejected.Content.ReadAsStringAsync());

        using var notTheCheck = await Host.Client.GetAsync(channel.Path);
        Assert.Equal(HttpStatusCode.BadRequest, notTheCheck.StatusCode);

        using var missing = await Host.Client.GetAsync($"/apps/{app.Slug}/whatsapp/{Guid.NewGuid():N}?hub.mode=subscribe");
        Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Only_the_exact_signed_body_is_accepted_and_signature_failures_are_visible()
    {
        await using var app = await NewAppAsync();
        var channel = await ConnectAsync(app);
        var body = Webhook(channel, [Message("message-1", text: "שלום")]);

        using var unsigned = await SendAsync(channel, body, null);
        using var changed = await SendAsync(channel, body + "\n", Sign(channel, body));
        using var malformed = await SendAsync(channel, body, "sha256=invalid");
        Assert.Equal(HttpStatusCode.Forbidden, unsigned.StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, changed.StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, malformed.StatusCode);
        using var notJson = await SendSignedAsync(channel, "{");
        Assert.Equal(HttpStatusCode.BadRequest, notJson.StatusCode);
        var rejected = await HealthAsync(app);
        Assert.False(rejected.Live);
        Assert.Null(rejected.LastInboundAt);
        Assert.NotNull(rejected.LastSignatureFailureAt);
        Assert.Empty(Router.Requests);

        using var accepted = await SendSignedAsync(channel, body);
        Assert.Equal(HttpStatusCode.OK, accepted.StatusCode);
        await Meta.WaitUntilAsync(() => Answers.Count == 1, "the agent reply");
        var reply = Assert.Single(Answers);
        Assert.Equal("Hello from the fake agent.", reply.Text);
        var health = await HealthAsync(app);
        Assert.True(health.Live);
        Assert.NotNull(health.LastInboundAt);
        Assert.NotNull(health.LastSignatureFailureAt);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_batch_keeps_the_matching_messages_and_replies_to_a_hidden_number()
    {
        await using var app = await NewAppAsync();
        var channel = await ConnectAsync(app);
        var body = Payload(
            Entry(channel, [Message("wrong-account", sender: "US.1")], account: "other"),
            Entry(channel, [Message("wrong-number", sender: "US.2")], number: "other"),
            Entry(channel, [Message("status", sender: "US.3")], field: "other"),
            Entry(channel, [
                Message("stale", sender: "US.4", at: DateTimeOffset.UtcNow.AddDays(-8)),
                Message("impossible time", sender: "US.8", at: DateTimeOffset.MaxValue),
                Message("hidden", sender: "US.5", phone: null),
                Message("hidden", sender: "US.5", phone: null),
                Message("audio", sender: "US.6", type: "audio")
            ]),
            Entry(channel, [Message("another-entry", sender: "US.7")]));

        using var accepted = await SendSignedAsync(channel, body);
        Assert.Equal(HttpStatusCode.OK, accepted.StatusCode);

        // the receipts are saved before Meta gets its 200, so a message that has none was dropped and is not just late
        using (var session = app.Store.OpenAsyncSession(app.Slug))
        {
            var receipts = await session.Advanced.LoadStartingWithAsync<WhatsAppReceipt>($"whatsapp-receipts/{channel.Id}/");
            string[] kept = ["hidden", "audio", "another-entry"];
            Assert.Equal(
                kept.Select(id => WhatsAppReceipt.IdFor(channel.Id, id)).Order(),
                receipts.Select(receipt => session.Advanced.GetDocumentId(receipt)).Order());
        }

        await Meta.WaitUntilAsync(() => Answers.Count >= 3, "the replies for the three matching messages");
        Assert.Equal(2, Router.Requests.Count);
        Assert.Equal(3, Answers.Count);
        var hidden = Assert.Single(Answers, message => message.Recipient == "US.5");
        Assert.Null(hidden.To);
        Assert.Contains(Answers, message => message.Text?.Contains("text", StringComparison.OrdinalIgnoreCase) == true);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Delivery_status_is_acknowledged_and_a_text_does_not_wait_for_the_agent()
    {
        await using var app = await NewAppAsync();
        var channel = await ConnectAsync(app);
        using var delivered = await SendSignedAsync(channel, Payload(Status(channel, "delivered")));
        using var otherNumber = await SendSignedAsync(channel, Payload(Status(channel, "failed", number: "other")));
        Assert.Equal(HttpStatusCode.OK, delivered.StatusCode);
        Assert.Equal(HttpStatusCode.OK, otherNumber.StatusCode);
        var health = await HealthAsync(app);
        Assert.False(health.Live);
        Assert.Null(health.LastSendError);

        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Router.BeforeRun = _ => resume.Task;
        try
        {
            var body = Webhook(channel, [Message("phone-only", sender: null)]);
            using var accepted = await SendSignedAsync(channel, body).WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(HttpStatusCode.OK, accepted.StatusCode);
            Assert.Empty(Answers);
        }
        finally
        {
            resume.TrySetResult();
        }

        await Meta.WaitUntilAsync(() => Answers.Count == 1, "the phone-number reply");
        Assert.Equal("15551234567", Assert.Single(Answers).To);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Concurrent_redelivery_and_a_runtime_restart_keep_one_receipt_and_one_reply()
    {
        await using var app = await NewAppAsync();
        var channel = await ConnectAsync(app);
        const string MessageId = "wamid.private-message-id";
        var body = Webhook(channel, [Message(MessageId)]);
        var oldRuntime = RuntimeOf(app, channel);

        var responses = await Task.WhenAll(SendSignedAsync(channel, body), SendSignedAsync(channel, body));
        foreach (var response in responses)
        {
            using (response)
                Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        }

        await Meta.WaitUntilAsync(() => Answers.Count == 1, "the first reply");
        using (var session = app.Store.OpenAsyncSession(app.Slug))
        {
            var receiptId = WhatsAppReceipt.IdFor(channel.Id, MessageId);
            Assert.DoesNotContain(MessageId, receiptId);
            var receipt = await session.LoadAsync<WhatsAppReceipt>(receiptId);
            Assert.NotNull(receipt);
            Assert.NotNull(session.Advanced.GetMetadataFor(receipt)[Raven.Client.Constants.Documents.Metadata.Expires]);
        }

        await app.UpdateChannelAsync(channel.Id, new UpdateChannelRequest(null, null, Enabled: false));
        await Meta.WaitUntilAsync(() => RuntimeOf(app, channel) is null, "the old runtime to stop");
        using var disabled = await SendSignedAsync(channel, Webhook(channel, [Message("while-disabled")]));
        Assert.Equal(HttpStatusCode.OK, disabled.StatusCode);

        await app.UpdateChannelAsync(channel.Id, new UpdateChannelRequest(null, null, Enabled: true));
        await Meta.WaitUntilAsync(() => RuntimeOf(app, channel) is { } current && current != oldRuntime, "the new runtime");
        using var replay = await SendSignedAsync(channel, body);
        Assert.Equal(HttpStatusCode.OK, replay.StatusCode);
        Assert.Null((await HealthAsync(app)).LastInboundAt);
        Assert.Single(Router.Requests);
        Assert.Single(Answers);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_channel_that_got_a_message_stays_live_after_a_settings_change()
    {
        await using var app = await NewAppAsync();
        var channel = await ConnectAsync(app);
        using var question = await SendSignedAsync(channel, Webhook(channel, [Message("question")]));
        await Meta.WaitUntilAsync(() => Answers.Count == 1, "the answer");
        Assert.True((await HealthAsync(app)).Live);

        var oldRuntime = RuntimeOf(app, channel);
        await app.UpdateChannelAsync(channel.Id, new UpdateChannelRequest(null, null, null, WhatsApp: new(Greeting: "Welcome")));
        await Meta.WaitUntilAsync(() => RuntimeOf(app, channel) is { } current && current != oldRuntime, "the new runtime");

        Assert.True((await HealthAsync(app)).Live);

        await app.UpdateChannelAsync(channel.Id, new UpdateChannelRequest(null, null, Enabled: false));
        await Meta.WaitUntilAsync(() => RuntimeOf(app, channel) is null, "the runtime to stop");
        Assert.False((await HealthAsync(app)).Live);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Unavailable_runtime_requests_redelivery_and_large_payloads_are_rejected()
    {
        await using var host = await NewHostAsync();
        await using var app = await NewAppAsync(host);
        var channel = await ConnectAsync(app);
        var large = new string(' ', 3 * 1024 * 1024 + 1);
        using var oversized = await SendAsync(channel, large, Sign(channel, large), host.Client);
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, oversized.StatusCode);

        await host.Services.GetRequiredService<ChannelManager>().StopAsync(CancellationToken.None);
        var body = Webhook(channel, [Message("retry-later")]);
        using var response = await SendAsync(channel, body, Sign(channel, body), host.Client);
        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        using var session = app.Store.OpenAsyncSession(app.Slug);
        Assert.Null(await session.LoadAsync<WhatsAppReceipt>(WhatsAppReceipt.IdFor(channel.Id, "retry-later")));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_delivery_that_loses_the_race_for_a_receipt_is_sent_again_and_answered_once()
    {
        await using var app = await NewAppAsync();
        var channel = await ConnectAsync(app);
        var takenId = WhatsAppReceipt.IdFor(channel.Id, "taken");
        var store = Host.Services.GetRequiredService<IDocumentStore>();
        var fired = 0;

        // another copy of the delivery saves its receipt after we looked for it and before we save ours
        void Interfere(object? sender, BeforeStoreEventArgs e)
        {
            if (e.DocumentId != takenId || Interlocked.Exchange(ref fired, 1) != 0)
                return;

            using var other = store.OpenSession(app.Slug);
            other.Store(new WhatsAppReceipt(), takenId);
            other.SaveChanges();
        }

        var body = Webhook(channel, [Message("taken", text: "Taken"), Message("free", text: "Free")]);
        store.OnBeforeStore += Interfere;
        try
        {
            using var lost = await SendSignedAsync(channel, body);
            Assert.Equal(HttpStatusCode.ServiceUnavailable, lost.StatusCode);
            Assert.Equal(1, fired);
        }
        finally
        {
            store.OnBeforeStore -= Interfere;
        }

        using var again = await SendSignedAsync(channel, body);
        Assert.Equal(HttpStatusCode.OK, again.StatusCode);
        await Meta.WaitUntilAsync(() => Answers.Count > 0, "the answer");
        Assert.Equal("Free", Assert.Single(Router.Requests).Prompt);
        Assert.Single(Answers);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_customer_who_reacts_is_asked_to_write_it_and_only_the_text_reaches_the_agent()
    {
        await using var app = await NewAppAsync();
        var channel = await ConnectAsync(app);
        using var question = await SendSignedAsync(channel, Webhook(channel, [Message("question")]));
        await Meta.WaitUntilAsync(() => Answers.Count == 1, "the first answer");

        using var reaction = await SendSignedAsync(channel, Webhook(channel, [Reaction("😂")]));
        await Meta.WaitUntilAsync(() => Answers.Count == 2, "the answer to the reaction");
        Assert.Equal(
            "I can't tell what you mean by that reaction. Please write it in a text message.", Answers[1].Text);
        Assert.Single(Router.Requests);

        using var text = await SendSignedAsync(channel, Webhook(channel, [Message("text", text: "No, keep it")]));
        await Meta.WaitUntilAsync(() => Answers.Count == 3, "the answer to the text");
        Assert.Equal("No, keep it", Router.Requests[1].Prompt);
        Assert.Equal(Router.Requests[0].ConversationId, Router.Requests[1].ConversationId);
        // typing is shown only when the agent runs
        Assert.Equal(["question", "text"], Meta.ReadMessages.Select(message => message.MessageId));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task What_a_customer_does_to_an_older_message_is_not_answered()
    {
        await using var app = await NewAppAsync();
        var channel = await ConnectAsync(app);

        // one customer's messages are handled in order, so a wrong answer would be sent before the last one
        using var response = await SendSignedAsync(channel, Webhook(channel, [
            Reaction(emoji: null),
            Change("edit"),
            Change("revoke"),
            Change("unsupported", "edit"),
            Change("unsupported", "reaction"),
            Change("unsupported", "pin"),
            Change("unsupported", "keep_in_chat"),
            Change("unsupported", "poll_update"),
            // the customer only opened the chat
            Change("request_welcome"),
            Message("question"),
        ]));
        await Meta.WaitUntilAsync(() => Router.Requests.Count > 0 && Answers.Count > 0, "the answer");

        Assert.Equal("Hello", Assert.Single(Router.Requests).Prompt);
        Assert.Equal("Hello from the fake agent.", Assert.Single(Answers).Text);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task An_answer_that_meta_accepted_and_did_not_deliver_shows_in_the_status_until_the_next_answer()
    {
        await using var app = await NewAppAsync();
        var channel = await ConnectAsync(app);

        using var failed = await SendSignedAsync(channel, Payload(Status(channel, "failed")));
        Assert.Equal(HttpStatusCode.OK, failed.StatusCode);
        var health = await HealthAsync(app);
        Assert.Equal(
            "Meta did not deliver the message (code 131047): More than 24 hours have passed since the last message.",
            health.LastSendError);
        Assert.NotNull(health.LastSendErrorAt);
        Assert.False(health.Live);

        using var question = await SendSignedAsync(channel, Webhook(channel, [Message("question")]));
        await Meta.WaitUntilAsync(
            () => RuntimeOf(app, channel)!.Health.Snapshot().LastSendError is null, "the next answer to clear the error");
        Assert.Equal("Hello from the fake agent.", Assert.Single(Answers).Text);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Half_an_emoji_does_not_stop_its_own_message_or_the_others_in_the_delivery()
    {
        await using var app = await NewAppAsync();
        var channel = await ConnectAsync(app);
        var body = Webhook(channel, [Message("broken", text: "BROKEN"), Message("other", sender: "US.7", text: "Hello")])
            .Replace("BROKEN", @"\ud83d one \ude00 two \ud83d\ud83d\ude00 three \ud83d");

        using var response = await SendSignedAsync(channel, body);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        await Meta.WaitUntilAsync(() => Answers.Count == 2, "an answer to each customer");

        var prompts = Router.Requests.Select(request => request.Prompt).ToList();
        Assert.Contains("\ufffd one \ufffd two \ufffd😀 three \ufffd", prompts);
        Assert.Contains("Hello", prompts);
    }

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData("EDA0BD")] // half an emoji
    [InlineData("F09F98")] // an emoji without its last byte
    public void A_broken_character_written_as_raw_bytes_does_not_stop_the_delivery(string brokenBytes)
    {
        var (settings, channel) = UnconnectedChannel();
        var json = Webhook(channel, [Message("broken", text: "one BROKEN two"), Message("other", sender: "US.7")]).Split("BROKEN");
        byte[] body = [.. Encoding.UTF8.GetBytes(json[0]), .. Convert.FromHexString(brokenBytes), .. Encoding.UTF8.GetBytes(json[1])];

        var events = WhatsAppWebhookPayload.Read(body, settings, DateTimeOffset.UtcNow);

        Assert.Equal(2, events.Messages.Count);
        Assert.Matches("^one \ufffd+ two$", events.Messages[0].Message.Text);
        Assert.Equal("Hello", events.Messages[1].Message.Text);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public void A_message_is_late_a_minute_after_it_was_sent()
    {
        var (settings, channel) = UnconnectedChannel();
        var now = DateTimeOffset.UtcNow;
        var body = Webhook(channel, [
            Message("our clock is behind", at: now.AddHours(1)),
            Message("in time", at: now.AddSeconds(-59)),
            Message("sent again", at: now.AddSeconds(-60)),
            Message("days ago", at: now.AddDays(-6)),
        ]);

        var events = WhatsAppWebhookPayload.Read(Encoding.UTF8.GetBytes(body), settings, now);

        Assert.Equal([false, false, true, true], events.Messages.Select(delivery => delivery.Message.ArrivedLate));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_message_is_answered_once_also_when_our_clock_is_behind()
    {
        await using var app = await NewAppAsync();
        var channel = await ConnectAsync(app);
        var body = Webhook(channel, [Message("question", at: DateTimeOffset.UtcNow.AddHours(1))]);

        using var first = await SendSignedAsync(channel, body);
        using var repeated = await SendSignedAsync(channel, body);
        using var next = await SendSignedAsync(channel, Webhook(channel, [Message("next", text: "Next")]));
        Assert.Equal(HttpStatusCode.OK, first.StatusCode);
        Assert.Equal(HttpStatusCode.OK, repeated.StatusCode);

        // "Next" may join the first question, or get an answer of its own
        await Meta.WaitUntilAsync(
            () => Answers.Count > 0 && string.Join('\n', Router.Requests.Select(request => request.Prompt)).EndsWith("Next"),
            "the answers");
        Assert.Equal("Hello\nNext", string.Join('\n', Router.Requests.Select(request => request.Prompt)));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_message_in_a_group_is_not_answered()
    {
        await using var app = await NewAppAsync();
        var channel = await ConnectAsync(app);

        // one customer's messages are handled in order, so a wrong answer would be sent before the last one
        using var response = await SendSignedAsync(channel, Webhook(channel, [GroupMessage(), Message("private")]));
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        await Meta.WaitUntilAsync(() => Router.Requests.Count > 0 && Answers.Count > 0, "the answer");

        Assert.Equal("Hello", Assert.Single(Router.Requests).Prompt);
        Assert.Single(Answers);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public void Every_ignored_message_has_a_reason_for_the_log()
    {
        var (settings, channel) = UnconnectedChannel();
        var body = Payload(
            Entry(channel, [Message("other-number")], number: "7"),
            Status(channel, "delivered", number: "7"),
            Entry(channel, [Message("other-account")], account: "8", number: "9"),
            Entry(channel, [
                Message(id: ""),
                Message("old", at: DateTimeOffset.UtcNow.AddDays(-8)),
                GroupMessage(),
                Message("nobody", sender: null, phone: null),
                Change("edit"),
                Reaction(emoji: null),
                Message("empty", text: " "),
                Message("question"),
            ]));

        var events = WhatsAppWebhookPayload.Read(Encoding.UTF8.GetBytes(body), settings, DateTimeOffset.UtcNow);

        Assert.Equal("question", Assert.Single(events.Messages).Message.Id);
        Assert.Equal([
            $"it was sent to number ID 7 of account {settings.MessagingAccountId}, not to this channel's number",
            "it was sent to number ID 9 of account 8, not to this channel's number",
            "it has no valid ID, type or time",
            "it is older than 7 days",
            "it was written in a group",
            "it does not say who wrote it",
            "it changes an earlier message, or is a notice from Meta",
            "the customer took a reaction back",
            "it has no text",
        ], events.Ignored);
    }

    private static (WhatsAppSettings Settings, ConnectedChannel Channel) UnconnectedChannel()
    {
        var settings = new WhatsAppSettings { MessagingAccountId = NewMetaId(), PhoneNumberId = NewMetaId() };
        return (settings, new ConnectedChannel("", "", "",
            new WhatsAppProvisionRequest(null, settings.PhoneNumberId, settings.MessagingAccountId, null)));
    }

    private async Task<ConnectedChannel> ConnectAsync(QuillApp app)
    {
        var agentId = "whatsapp-webhook-" + Guid.NewGuid().ToString("N")[..8];
        await app.ProvisionAgentAsync(new AiAgentConfiguration
        {
            Identifier = agentId,
            Name = "WhatsApp Webhook Agent",
            SystemPrompt = "Answer WhatsApp messages.",
            ConnectionStringName = app.Host.ConnectionStringName,
        });

        var values = new WhatsAppProvisionRequest(NewAccessToken(), NewMetaId(), NewMetaId(), NewAppSecret());
        Meta.AddApp(values.AccessToken!, values.AppSecret!, values.MessagingAccountId!);
        Meta.AddPhoneNumber(values.MessagingAccountId!, values.PhoneNumberId!);
        var created = await app.ProvisionChannelAsync(new ProvisionChannelRequest(
            ChannelType.WhatsApp, agentId, null, DisplayName: "Support number", WhatsApp: values));

        var summary = Assert.Single(await app.GetChannelsAsync()).WhatsApp!;
        var channel = new ConnectedChannel(created.ChannelId, new Uri(summary.CallbackUrl!).PathAndQuery, summary.VerifyToken!, values);
        await Meta.WaitUntilAsync(() => RuntimeOf(app, channel) is not null, "the WhatsApp runtime");
        return channel;
    }

    private Task<HttpResponseMessage> SendSignedAsync(ConnectedChannel channel, string body) =>
        SendAsync(channel, body, Sign(channel, body));

    private async Task<HttpResponseMessage> SendAsync(ConnectedChannel channel, string body, string? signature, HttpClient? client = null)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, channel.Path)
        {
            Content = new StringContent(body, Encoding.UTF8, "application/json"),
        };
        if (signature is not null)
            request.Headers.Add("X-Hub-Signature-256", signature);
        return await (client ?? Host.Client).SendAsync(request);
    }

    private static string Sign(ConnectedChannel channel, string body) =>
        "sha256=" + Convert.ToHexStringLower(HMACSHA256.HashData(Encoding.UTF8.GetBytes(channel.Values.AppSecret!), Encoding.UTF8.GetBytes(body)));

    private static string Webhook(ConnectedChannel channel, object[] messages) => Payload(Entry(channel, messages));

    private static string Payload(params object[] entries) =>
        JsonSerializer.Serialize(new { @object = "whatsapp_business_account", entry = entries });

    private static object Entry(ConnectedChannel channel, object[] messages, string? account = null, string? number = null,
        string field = "messages") => new
    {
        id = account ?? channel.Values.MessagingAccountId,
        changes = new[] { new { field, value = new { metadata = new { phone_number_id = number ?? channel.Values.PhoneNumberId }, messages } } },
    };

    private static object Message(string id, string? sender = "US.123", string? phone = "15551234567",
        string type = "text", string text = "Hello", DateTimeOffset? at = null) => new
    {
        id,
        from = phone,
        from_user_id = sender,
        timestamp = (at ?? DateTimeOffset.UtcNow).ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture),
        type,
        text = new { body = text },
    };

    // Meta adds the errors only to a failed message
    private static object Status(ConnectedChannel channel, string status, string? number = null)
    {
        object result = status != "failed"
            ? new { id = "wamid.answer", status, timestamp = Now() }
            : new
            {
                id = "wamid.answer",
                status,
                timestamp = Now(),
                errors = new[]
                {
                    new
                    {
                        code = 131047,
                        title = "Re-engagement message",
                        error_data = new { details = "More than 24 hours have passed since the last message." },
                    },
                },
            };
        var value = new
        {
            metadata = new { phone_number_id = number ?? channel.Values.PhoneNumberId },
            statuses = new[] { result },
        };
        return new { id = channel.Values.MessagingAccountId, changes = new[] { new { field = "messages", value } } };
    }

    // Meta leaves the emoji out when the customer takes the reaction back
    private static object Reaction(string? emoji) => new
    {
        id = "reaction",
        from = "15551234567",
        from_user_id = "US.123",
        timestamp = Now(),
        type = "reaction",
        reaction = emoji is null ? (object)new { message_id = "wamid.answer" } : new { message_id = "wamid.answer", emoji },
    };

    private static object GroupMessage() => new
    {
        id = "in-group",
        from = "15551234567",
        from_user_id = "US.123",
        group_id = "HBgLMTY1MDM4Nzk0MzkVAgASGBQzQTRBNjU5OUFFRTAzODEwMTQ0RgA",
        timestamp = Now(),
        type = "text",
        text = new { body = "Hello everyone" },
    };

    private static object Change(string type, string? unsupportedType = null) => new
    {
        id = $"{type}-{unsupportedType}",
        from = "15551234567",
        from_user_id = "US.123",
        timestamp = Now(),
        type,
        unsupported = new { type = unsupportedType },
    };

    private static string Now() => DateTimeOffset.UtcNow.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture);

    private async Task<WhatsAppChannelHealthResponse> HealthAsync(QuillApp app) =>
        Assert.Single((await Host.Client.GetFromJsonAsync<WhatsAppChannelHealthResponse[]>($"/api/apps/{app.Slug}/whatsapp/health"))!);

    private static WhatsAppRuntime? RuntimeOf(QuillApp app, ConnectedChannel channel) =>
        (WhatsAppRuntime?)app.Host.Services.GetRequiredService<ChannelManager>().RuntimeFor(app.Slug, channel.Id);

    private sealed record ConnectedChannel(string Id, string Path, string VerifyToken, WhatsAppProvisionRequest Values);
}
