using FastTests;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Quill.Channels;
using Tests.Infrastructure;
using Xunit;

namespace QuillTests;

public class WhatsAppParameterBindingsTests(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    private const string SenderUserId = "US.13491208655302741918";

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData(ChannelParameterSource.UserId)]
    [InlineData(ChannelParameterSource.PhoneNumber)]
    public void An_agent_parameter_can_be_bound_to_what_WhatsApp_knows_about_the_customer(ChannelParameterSource source)
    {
        var resolved = TryResolve(new AiAgentParameter("customer"), source, out var bindings, out var error);

        Assert.True(resolved, error);
        Assert.Equal(source, bindings["customer"].Source);
    }

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData(ChannelParameterSource.Username)]
    [InlineData(ChannelParameterSource.Email)]
    public void A_source_WhatsApp_does_not_have_is_refused_with_the_ones_it_has(ChannelParameterSource source)
    {
        var resolved = TryResolve(new AiAgentParameter("customer"), source, out _, out var error);

        Assert.False(resolved);
        Assert.Equal(
            $"parameter binding for 'customer': WhatsApp channels cannot bind {source}; use Constant, UserId or PhoneNumber",
            error);
    }

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData(ChannelParameterSource.UserId)]
    [InlineData(ChannelParameterSource.PhoneNumber)]
    public void A_number_parameter_cannot_hold_a_user_id_or_a_phone_number(ChannelParameterSource source)
    {
        var parameter = new AiAgentParameter("customer") { Type = AiAgentParameterValueType.Number };

        Assert.False(TryResolve(parameter, source, out _, out var error));
        Assert.Contains($"a {source} binding cannot satisfy a Number parameter", error);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public void Each_source_passes_its_own_value_to_the_agent()
    {
        var result = Bind("48123456789", new Dictionary<string, ChannelParameterBinding>
        {
            ["shop"] = new() { Source = ChannelParameterSource.Constant, Value = "north" },
            ["user"] = new() { Source = ChannelParameterSource.UserId },
            ["phone"] = new() { Source = ChannelParameterSource.PhoneNumber },
        });

        Assert.Null(result.Error);
        Assert.Equal(
            new Dictionary<string, string> { ["shop"] = "north", ["user"] = SenderUserId, ["phone"] = "+48123456789" },
            result.Parameters);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public void A_phone_number_that_already_has_a_plus_sign_does_not_get_a_second_one()
    {
        var result = Bind("+48123456789", new Dictionary<string, ChannelParameterBinding>
        {
            ["phone"] = new() { Source = ChannelParameterSource.PhoneNumber },
        });

        Assert.Equal("+48123456789", result.Parameters!["phone"]);
    }

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData(null)]
    [InlineData("")]
    public void A_hidden_phone_number_never_reaches_the_agent_as_an_empty_value(string? hiddenNumber)
    {
        var result = Bind(hiddenNumber, new Dictionary<string, ChannelParameterBinding>
        {
            ["phone"] = new() { Source = ChannelParameterSource.PhoneNumber },
        });

        Assert.Null(result.Parameters);
        Assert.True(result.PhoneNumberHidden);
        Assert.Equal($"parameter 'phone': WhatsApp user {SenderUserId} hides their phone number", result.Error);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public void A_hidden_phone_number_does_not_matter_when_no_parameter_asks_for_it()
    {
        var result = Bind(senderPhoneNumber: null, new Dictionary<string, ChannelParameterBinding>
        {
            ["user"] = new() { Source = ChannelParameterSource.UserId },
        });

        Assert.Null(result.Error);
        Assert.Equal(SenderUserId, result.Parameters!["user"]);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public void A_parameter_added_to_the_agent_later_is_reported_by_name()
    {
        var config = new AiAgentConfiguration
        {
            Identifier = "support",
            Parameters = [new AiAgentParameter("user"), new AiAgentParameter("region")],
        };
        var bindings = new Dictionary<string, ChannelParameterBinding>
        {
            ["user"] = new() { Source = ChannelParameterSource.UserId },
        };

        var result = WhatsAppParameterBindings.Bind(config, bindings, SenderUserId, senderPhoneNumber: null);

        Assert.Null(result.Parameters);
        Assert.False(result.PhoneNumberHidden);
        Assert.Equal("agent 'support' has unbound parameter(s): region", result.Error);
    }

    private static bool TryResolve(
        AiAgentParameter parameter, ChannelParameterSource source,
        out Dictionary<string, ChannelParameterBinding> bindings, out string? error)
    {
        var config = new AiAgentConfiguration { Identifier = "support", Parameters = [parameter] };
        var supplied = new Dictionary<string, ChannelParameterBinding> { [parameter.Name] = new() { Source = source } };

        return ChannelParameterBindings.TryResolve(config, ChannelType.WhatsApp, supplied, out bindings, out error);
    }

    private static WhatsAppParameterBindings.BindResult Bind(
        string? senderPhoneNumber, Dictionary<string, ChannelParameterBinding> bindings)
    {
        var config = new AiAgentConfiguration { Identifier = "support", Parameters = [] };
        foreach (var name in bindings.Keys)
            config.Parameters.Add(new AiAgentParameter(name));

        return WhatsAppParameterBindings.Bind(config, bindings, SenderUserId, senderPhoneNumber);
    }
}
