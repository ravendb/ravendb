using FastTests;
using Raven.Quill.Channels;
using Tests.Infrastructure;
using Xunit;

namespace QuillTests;

public class ChannelRuntimeFingerprintTests(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    [RavenFact(RavenTestCategory.Quill)]
    public void A_new_WhatsApp_access_token_changes_the_fingerprint_so_the_channel_restarts_with_it()
    {
        var before = ChannelRuntimeFingerprint.Of(NewChannel(accessToken: "first"));

        Assert.Equal(before, ChannelRuntimeFingerprint.Of(NewChannel(accessToken: "first")));
        Assert.NotEqual(before, ChannelRuntimeFingerprint.Of(NewChannel(accessToken: "second")));
    }

    private static Channel NewChannel(string accessToken) => new()
    {
        Type = ChannelType.WhatsApp,
        AgentId = "support",
        WhatsApp = new WhatsAppSettings { PhoneNumberId = "100000000000001", AccessToken = accessToken },
    };
}
