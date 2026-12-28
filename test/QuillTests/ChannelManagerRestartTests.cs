using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using QuillTests.E2E.Fixtures;
using Raven.Quill.Channels;
using Tests.Infrastructure;
using Xunit;

namespace QuillTests;

public class ChannelManagerRestartTests(ITestOutputHelper output) : QuillTestBase(output)
{
    private const string ConnectionError = "the platform refused the bot; fix it in the bot's settings";

    [RavenFact(RavenTestCategory.Quill)]
    public async Task A_restarting_channel_keeps_its_health_while_another_channel_in_the_same_pass_is_still_stopping()
    {
        var factory = new FakeRuntimeFactory();
        await using var host = await NewHostAsync(
            configure: opts =>
            {
                opts.ChannelApplyChangesInterval = TimeSpan.FromMilliseconds(100);
                // far longer than the test holds a stop, so the held stop never times out
                opts.ChannelRuntimeStopTimeout = TimeSpan.FromSeconds(30);
            },
            configureServices: services =>
            {
                services.RemoveAll<IChannelRuntimeFactory>();
                services.AddSingleton<IChannelRuntimeFactory>(factory);
            });
        await using var app = await NewAppAsync(host);
        var manager = host.Services.GetRequiredService<ChannelManager>();

        var restartingId = await NewChannelAsync(app);
        var slowId = await NewChannelAsync(app);

        var restarting = await WaitForRuntimeAsync(manager, app, restartingId, previous: null);
        var slow = await WaitForRuntimeAsync(manager, app, slowId, previous: null);

        restarting.Health.MarkDisconnected(ConnectionError);
        slow.HoldStop();

        // One write, compared against the single 'now' of a pass, so both restarts fall due in the same pass.
        factory.RestartFirstRuntimesAt(DateTime.UtcNow + TimeSpan.FromMilliseconds(300));

        try
        {
            await Task.WhenAll(restarting.StopCalled, slow.StopCalled).WaitAsync(TimeSpan.FromSeconds(15));

            // The pass now waits for the held stop before it starts either successor.
            var watchUntil = DateTime.UtcNow + TimeSpan.FromSeconds(1);
            while (DateTime.UtcNow < watchUntil)
            {
                Assert.Equal(ConnectionError, manager.HealthFor(app.Slug, restartingId)?.Snapshot().LastConnectionError);
                await Task.Delay(50);
            }
        }
        finally
        {
            slow.ReleaseStop();
        }

        var successor = await WaitForRuntimeAsync(manager, app, restartingId, previous: restarting);
        Assert.Equal(ConnectionError, successor.Health.Snapshot().LastConnectionError);
    }

    private static async Task<string> NewChannelAsync(QuillApp app)
    {
        var channelId = Guid.NewGuid().ToString("N");

        using var session = app.Store.OpenAsyncSession();
        await session.StoreAsync(new Channel
        {
            Id = Channel.IdPrefix + channelId,
            Type = ChannelType.WhatsApp,
            DisplayName = "Fake channel",
            Enabled = true,
            CreatedAt = DateTime.UtcNow,
        });
        await session.SaveChangesAsync();

        return channelId;
    }

    private static async Task<FakeRuntime> WaitForRuntimeAsync(
        ChannelManager manager, QuillApp app, string channelId, FakeRuntime? previous)
    {
        await MockApiWait.UntilAsync(nameof(ChannelManager),
            () => manager.RuntimeFor(app.Slug, channelId) is FakeRuntime runtime && runtime != previous,
            $"a new runtime for channel {channelId}", timeout: null);

        return (FakeRuntime)manager.RuntimeFor(app.Slug, channelId)!;
    }

    private sealed class FakeRuntimeFactory : IChannelRuntimeFactory
    {
        private long _restartAtTicks = DateTime.MaxValue.Ticks;

        public ChannelType Type => ChannelType.WhatsApp;

        public bool CanStart(Channel channel) => true;

        public IChannelRuntime Start(string database, Channel channel, string fingerprint, ChannelConnectionHealth? previous) =>
            new FakeRuntime(this, fingerprint, previous);

        public void RestartFirstRuntimesAt(DateTime at) => Interlocked.Exchange(ref _restartAtTicks, at.Ticks);

        public bool IsRestartDue(DateTime now) => now.Ticks >= Interlocked.Read(ref _restartAtTicks);
    }

    private sealed class FakeRuntime(FakeRuntimeFactory factory, string fingerprint, ChannelConnectionHealth? previous)
        : IChannelRuntime
    {
        private readonly bool _firstStart = previous is null;
        private readonly TaskCompletionSource _stopCalled = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private volatile bool _holdStop;

        public string ChannelFingerprint => fingerprint;

        // Like the real runtimes: a successor starts from the health of the runtime it replaces.
        public ChannelConnectionHealth Health { get; } =
            previous is null ? new ChannelConnectionHealth() : ChannelConnectionHealth.Continuing(previous);

        public Task StopCalled => _stopCalled.Task;

        // Only a first runtime falls due, so each channel restarts once.
        public bool IsRestartDue(DateTime now) => _firstStart && factory.IsRestartDue(now);

        public void HoldStop() => _holdStop = true;

        public void ReleaseStop() => _stopped.TrySetResult();

        public Task StopAsync()
        {
            _stopCalled.TrySetResult();
            if (_holdStop == false)
                _stopped.TrySetResult();
            return _stopped.Task;
        }
    }
}
