using System.Text.RegularExpressions;
using Microsoft.Extensions.DependencyInjection;
using QuillTests.E2E.Fixtures;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Quill.Agents;
using Raven.Quill.Channels;
using Raven.Quill.Contracts;
using Raven.Quill.Hosting;
using Raven.Quill.WhatsApp;
using Tests.Infrastructure;
using Xunit;

namespace QuillTests;

[Collection(QuillWhatsAppCollection.Name)]
public class WhatsAppReplyTests(ITestOutputHelper output, QuillWhatsAppFixture fixture)
    : QuillWhatsAppTestBase(output, fixture)
{
    private const string Customer = "PL.13491208655302741918";
    private const string CustomerPhone = "48123456789";

    // Meta's own texts for these errors
    private const string TooManyMessages = "(#131056) (Business Account, Consumer Account) pair rate limit hit";
    private const string TooLateToReply = "(#131047) Re-engagement message";

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_message_runs_the_agent_and_the_customer_gets_the_answer_in_one_message()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app, ChannelParameterSource.UserId);

        await ReceiveAsync(app, channel, Text("What are your hours?"));
        await WaitForSendsAsync(1);

        var request = Assert.Single(Router.Requests);
        Assert.Equal("What are your hours?", request.Prompt);
        Assert.Equal(Channel.IdPrefix + channel.ChannelId, request.ChannelId);
        Assert.Matches(
            $"^chats/whatsapp/{channel.ChannelId}/{Regex.Escape(Customer)}/[0-9a-f]{{16}}$", request.ConversationId);
        Assert.Equal(Customer, request.Parameters["customer"].GetString());
        Assert.NotNull(request.IdleWindow);

        Assert.Equal(
            new MockWhatsAppApi.SentMessage(
                channel.Values.PhoneNumberId!, CustomerPhone, Recipient: null, "text", "Hello from the fake agent."),
            Assert.Single(Answers));

        var health = HealthOf(app, channel);
        Assert.NotNull(health.LastInboundAt);
        Assert.Null(health.LastSendError);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_customer_who_hides_their_number_is_answered_by_metas_id_in_the_same_conversation()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app, ChannelParameterSource.UserId);

        await ReceiveAsync(app, channel, Text("First"));
        await WaitForSendsAsync(1);
        await ReceiveAsync(app, channel, Text("Second", phoneNumber: null));
        await WaitForSendsAsync(2);

        Assert.Equal(CustomerPhone, Answers[0].To);
        Assert.Null(Answers[1].To);
        Assert.Equal(Customer, Answers[1].Recipient);
        Assert.Equal(Router.Requests[0].ConversationId, Router.Requests[1].ConversationId);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task The_agent_gets_the_phone_number_in_international_format_and_the_conversation_id_does_not_show_it()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app, ChannelParameterSource.PhoneNumber);

        await ReceiveAsync(app, channel, Text("Where is my order?"));
        await WaitForSendsAsync(1);

        var request = Assert.Single(Router.Requests);
        Assert.Equal("+" + CustomerPhone, request.Parameters["customer"].GetString());
        Assert.DoesNotContain(CustomerPhone, request.ConversationId);
    }

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_agent_does_not_run_when_it_needs_a_phone_number_that_the_customer_hides(bool arrivedLate)
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app, ChannelParameterSource.PhoneNumber);

        var message = Text("Where is my order?", phoneNumber: null, arrivedLate);
        await ReceiveAsync(app, channel, message);
        await WaitForSendsAsync(1);

        var sent = Assert.Single(Meta.SentMessages);
        Assert.Equal(Customer, sent.Recipient);
        Assert.Equal(WhatsAppTurns.PhoneNumberHidden, sent.Text);
        Assert.Equal(arrivedLate ? message.Id : null, sent.QuotedMessageId);
        Assert.Empty(Router.Requests);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_message_that_is_not_text_gets_the_fixed_reply()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);

        await ReceiveAsync(app, channel,
            NotText(ChannelMessageKind.Unsupported));
        await WaitForSendsAsync(1);

        Assert.Equal(ChannelReplies.UnsupportedKind, Assert.Single(Meta.SentMessages).Text);
        Assert.Empty(Router.Requests);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Each_new_conversation_starts_with_the_greeting()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);
        var answeredAt = DateTime.UtcNow;
        Router.BeforeRun = request => AgentRouter.RecordTurnAsync(
            app.Store, request, request.AgentId, request.ConversationId, "reply", tokens: 0, answeredAt, CancellationToken.None);

        await ReceiveAsync(app, channel, Text("First"));
        await WaitForSendsAsync(1);

        // the second message continues the conversation, and is the last one for more than a day
        answeredAt = DateTime.UtcNow.AddHours(-25);
        await ReceiveAsync(app, channel, Text("Second"));
        await WaitForSendsAsync(2);

        await ReceiveAsync(app, channel, Text("The next day"));
        await WaitForSendsAsync(3);

        const string Answer = "Hello from the fake agent.";
        Assert.Equal(
            [WhatsAppTurns.DefaultGreeting, Answer, Answer, WhatsAppTurns.DefaultGreeting, Answer],
            Meta.SentMessages.Select(message => message.Text));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_business_can_write_its_own_greeting()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);
        await Meta.WaitUntilAsync(() => RuntimeOf(app, channel) is not null, "the channel's runtime");
        var before = RuntimeOf(app, channel);
        const string Greeting = "שלום! איך אפשר לעזור?";
        await app.UpdateChannelAsync(channel.ChannelId, new UpdateChannelRequest(null, null, null, WhatsApp: new(Greeting: Greeting)));
        await Meta.WaitUntilAsync(() => RuntimeOf(app, channel) is { } now && now != before, "the runtime with the new greeting");

        await ReceiveAsync(app, channel, Text("Hello"));
        await Meta.WaitUntilAsync(() => Meta.SentMessages.Count >= 2, "the greeting and the answer");

        Assert.Equal([Greeting, "Hello from the fake agent."], Meta.SentMessages.Select(message => message.Text));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task The_customer_is_answered_also_when_meta_refuses_the_greeting()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);
        Meta.FailNextSend(100, "(#100) Invalid parameter");

        await ReceiveAsync(app, channel, Text("Hello"));
        await WaitForSendsAsync(1);

        Assert.Equal("Hello from the fake agent.", Assert.Single(Meta.SentMessages).Text);
        Assert.Null(HealthOf(app, channel).LastSendError);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task The_customer_sees_typing_before_the_agent_starts()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);
        IReadOnlyList<MockWhatsAppApi.ReadMessage> readBeforeTheAgent = [];
        Router.BeforeRun = _ =>
        {
            readBeforeTheAgent = Meta.ReadMessages;
            return Task.CompletedTask;
        };
        var question = Text("What are your hours?");

        await ReceiveAsync(app, channel, question);
        await WaitForSendsAsync(1);

        Assert.Equal(
            [new MockWhatsAppApi.ReadMessage(channel.Values.PhoneNumberId!, question.Id, "text")], readBeforeTheAgent);
        Assert.Equal(readBeforeTheAgent, Meta.ReadMessages);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task The_customer_is_answered_also_when_meta_refuses_to_show_typing()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);
        Meta.ReadError = (100, "(#100) Invalid parameter");

        await ReceiveAsync(app, channel, Text("What are your hours?"));
        await WaitForSendsAsync(1);

        Assert.Equal("Hello from the fake agent.", Assert.Single(Answers).Text);
        Assert.Empty(Meta.ReadMessages);
        Assert.Null(HealthOf(app, channel).LastSendError);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_long_answer_is_sent_in_order_in_several_messages_with_nothing_lost()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);
        Router.Chunks = [new string('a', 3000), new string('b', 3000), new string('c', 3000)];

        await ReceiveAsync(app, channel, Text("Tell me everything"));
        await WaitForSendsAsync(3);

        Assert.All(Answers, m => Assert.True(m.Text!.Length <= WhatsAppOptions.ApiMessageLimit));
        Assert.Equal(string.Concat(Router.Chunks), string.Concat(Answers.Select(m => m.Text)));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task The_answer_to_a_late_message_quotes_it_in_its_first_part()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);
        Router.Chunks = [new string('a', 3000), new string('b', 3000), new string('c', 3000)];
        // the first part is sent twice, and the second try has to quote too
        FailAfterTheGreeting((131056, TooManyMessages));

        var late = Text("Tell me everything", arrivedLate: true);
        await ReceiveAsync(app, channel, late);
        await WaitForSendsAsync(3);

        // the greeting, and the three parts of the answer
        Assert.Equal([null, late.Id, null, null], Meta.SentMessages.Select(message => message.QuotedMessageId));
    }

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_fixed_reply_to_a_late_message_quotes_it_unless_it_is_a_reaction(bool isReaction)
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);

        var late = NotText(isReaction ? ChannelMessageKind.Command : ChannelMessageKind.Unsupported, arrivedLate: true);
        await ReceiveAsync(app, channel, late);
        await WaitForSendsAsync(1);

        Assert.Equal(isReaction ? null : late.Id, Assert.Single(Meta.SentMessages).QuotedMessageId);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task The_agents_markdown_is_sent_in_whatsapps_formatting()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);
        Router.Chunks = ["# Hou", "rs\n*", "*Mon", "day*", "*: 9 to 5"];

        await ReceiveAsync(app, channel, Text("What are your hours?"));
        await WaitForSendsAsync(1);

        Assert.Equal("*Hours*\n*Monday*: 9 to 5", Assert.Single(Answers).Text);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task Code_that_is_longer_than_a_message_is_code_in_each_message()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);
        var lines = string.Concat(Enumerable.Repeat("    a = x**2 + y**2\n", 400));
        Router.Chunks = ["Here it is:\n```python\n", lines, "```\nThat is **all**."];

        await ReceiveAsync(app, channel, Text("Show me the code"));
        await WaitForSendsAsync(3);

        var sent = Answers.Select(m => m.Text!).ToList();
        Assert.All(sent, text => Assert.True(text.Length <= WhatsAppOptions.ApiMessageLimit));
        Assert.Equal("Here it is:", sent[0]);
        Assert.StartsWith("```\n    a = x**2", sent[1]);
        Assert.EndsWith("y**2\n```", sent[1]);
        Assert.StartsWith("```\n    a = x**2", sent[2]);
        Assert.EndsWith("y**2\n```\nThat is *all*.", sent[^1]);
        Assert.Equal(400, string.Concat(sent).Split("    a = x**2 + y**2\n").Length - 1);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task An_answer_that_meta_holds_back_for_a_moment_is_sent_again()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);
        FailAfterTheGreeting((131056, TooManyMessages));

        await ReceiveAsync(app, channel, Text("Hello"));
        await WaitForSendsAsync(1);

        Assert.Equal("Hello from the fake agent.", Assert.Single(Answers).Text);
        Assert.Equal(3, Meta.SendTokens.Count);
        Assert.Null(HealthOf(app, channel).LastSendError);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_fixed_text_that_meta_holds_back_for_a_moment_is_sent_again()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);
        Meta.FailNextSend(131056, TooManyMessages);

        await ReceiveAsync(app, channel,
            NotText(ChannelMessageKind.Unsupported));
        await WaitForSendsAsync(1);

        Assert.Equal(ChannelReplies.UnsupportedKind, Assert.Single(Meta.SentMessages).Text);
        Assert.Equal(2, Meta.SendTokens.Count);
        Assert.Null(HealthOf(app, channel).LastSendError);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task An_answer_is_sent_again_only_once()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);
        FailAfterTheGreeting((131056, TooManyMessages), (131056, TooManyMessages));

        await ReceiveAsync(app, channel, Text("Hello"));
        await WaitForSendErrorAsync(app, channel, "code 131056");

        Assert.Equal(ChannelReplies.Default.Error, Assert.Single(Answers).Text);
        Assert.Equal(4, Meta.SendTokens.Count);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task An_answer_that_meta_refuses_is_not_sent_again_and_the_status_says_why()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);
        Router.Chunks = [new string('a', 3000), new string('b', 3000), new string('c', 3000)];
        FailAfterTheGreeting((131047, TooLateToReply), (131047, TooLateToReply));

        await ReceiveAsync(app, channel, Text("Tell me everything"));
        await WaitForSendErrorAsync(app, channel, "Meta refused the message (code 131047): Re-engagement message");

        // the greeting, the first part of the answer and the error text, each tried once
        Assert.Equal(3, Meta.SendTokens.Count);
        Assert.Empty(Answers);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_failed_agent_run_gets_the_error_reply()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);
        Router.Failure = new TaskCanceledException("the agent call timed out");

        await ReceiveAsync(app, channel, Text("A slow question"));
        await WaitForSendsAsync(1);

        Assert.Equal(ChannelReplies.Default.Error, Assert.Single(Answers).Text);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_replaced_token_is_used_from_the_next_answer_on()
    {
        await using var app = await NewAppAsync();
        var channel = await NewChannelAsync(app);
        await ReceiveAsync(app, channel, Text("First"));
        await WaitForSendsAsync(1);

        var before = RuntimeOf(app, channel);
        var newToken = NewAccessToken();
        Meta.AddApp(newToken, channel.Values.AppSecret!, channel.Values.MessagingAccountId!);
        await app.UpdateChannelAsync(channel.ChannelId, new UpdateChannelRequest(
            null, null, null, WhatsApp: new(AccessToken: newToken)));
        await Meta.WaitUntilAsync(() => RuntimeOf(app, channel) is { } now && now != before, "the runtime with the new token");

        await ReceiveAsync(app, channel, Text("Second"));
        await WaitForSendsAsync(2);

        // a greeting and an answer with each token
        var oldToken = channel.Values.AccessToken!;
        Assert.Equal([oldToken, oldToken, newToken, newToken], Meta.SendTokens);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_disabled_or_deleted_channel_has_no_runtime()
    {
        await using var app = await NewAppAsync();
        var disabled = await NewChannelAsync(app);
        var deleted = await NewChannelAsync(app);
        await Meta.WaitUntilAsync(
            () => RuntimeOf(app, disabled) is not null && RuntimeOf(app, deleted) is not null, "both runtimes");

        await app.UpdateChannelAsync(disabled.ChannelId, new UpdateChannelRequest(null, null, Enabled: false));
        await app.DeleteChannelAsync(deleted.ChannelId);

        await Meta.WaitUntilAsync(
            () => RuntimeOf(app, disabled) is null && RuntimeOf(app, deleted) is null, "both runtimes to stop");
    }

    private sealed record ConnectedChannel(string ChannelId, WhatsAppProvisionRequest Values);

    private async Task<ConnectedChannel> NewChannelAsync(QuillApp app, ChannelParameterSource? customerParameter = null)
    {
        var agentId = "whatsapp-agent-" + Guid.NewGuid().ToString("N")[..8];
        await app.ProvisionAgentAsync(new AiAgentConfiguration
        {
            Identifier = agentId,
            Name = "WhatsApp Demo Agent",
            SystemPrompt = "You are a placeholder demo agent.",
            ConnectionStringName = app.Host.ConnectionStringName,
            Parameters = customerParameter is null ? [] : [new AiAgentParameter("customer", "who is writing")],
        });

        var bindings = customerParameter is null
            ? null
            : new Dictionary<string, ChannelParameterBinding> { ["customer"] = new() { Source = customerParameter.Value } };
        var values = new WhatsAppProvisionRequest(
            NewAccessToken(), NewMetaId(), NewMetaId(), NewAppSecret(), bindings);
        Meta.AddApp(values.AccessToken!, values.AppSecret!, values.MessagingAccountId!);
        Meta.AddPhoneNumber(values.MessagingAccountId!, values.PhoneNumberId!);

        var created = await app.ProvisionChannelAsync(new ProvisionChannelRequest(
            ChannelType.WhatsApp, agentId, null, DisplayName: "Support number", WhatsApp: values));
        return new ConnectedChannel(created.ChannelId, values);
    }

    private static WhatsAppMessage Text(string text, string? phoneNumber = CustomerPhone, bool arrivedLate = false) =>
        new(NewMessageId(), Customer, phoneNumber, ChannelMessageKind.Prompt, text, arrivedLate);

    private static WhatsAppMessage NotText(ChannelMessageKind kind, bool arrivedLate = false) =>
        new(NewMessageId(), Customer, CustomerPhone, kind, Text: null, arrivedLate);

    private static string NewMessageId() => $"wamid.{Guid.NewGuid():N}";

    private async Task ReceiveAsync(QuillApp app, ConnectedChannel channel, WhatsAppMessage message)
    {
        await Meta.WaitUntilAsync(() => RuntimeOf(app, channel) is not null, "the channel's runtime");
        RuntimeOf(app, channel)!.Receive(message);
    }

    private void FailAfterTheGreeting(params (int Code, string Message)[] errors) =>
        Router.BeforeRun = _ =>
        {
            foreach (var (code, message) in errors)
                Meta.FailNextSend(code, message);
            return Task.CompletedTask;
        };

    private Task WaitForSendsAsync(int count) =>
        Meta.WaitUntilAsync(() => Answers.Count >= count, $"{count} sent message(s) after the greeting");

    private Task WaitForSendErrorAsync(QuillApp app, ConnectedChannel channel, string expected) =>
        Meta.WaitUntilAsync(
            () => HealthOf(app, channel).LastSendError?.Contains(expected) == true, $"the send error '{expected}'");

    private static WhatsAppRuntime? RuntimeOf(QuillApp app, ConnectedChannel channel) =>
        (WhatsAppRuntime?)app.Host.Services.GetRequiredService<ChannelManager>().RuntimeFor(app.Slug, channel.ChannelId);

    private static ChannelConnectionSnapshot HealthOf(QuillApp app, ConnectedChannel channel) =>
        RuntimeOf(app, channel)!.Health.Snapshot();
}
