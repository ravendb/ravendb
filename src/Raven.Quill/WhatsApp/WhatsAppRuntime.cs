using Raven.Client.Documents;
using Raven.Quill.Channels;
using Raven.Quill.Logging;

namespace Raven.Quill.WhatsApp;

/// Holds no connection, unlike the other channels: Meta calls Quill for each message.
internal sealed class WhatsAppRuntime : IChannelRuntime
{
    private readonly ChannelChats<WhatsAppMessage> _chats;
    private readonly Lazy<Task> _stop;
    // One delivery at a time: a second copy of a message finds the receipt of the first one, and the quick messages
    // of a customer are not queued in the middle of each other. It does not save a queued message when we stop.
    private readonly SemaphoreSlim _deliveryGate = new(1);
    private readonly string _database;
    private readonly string _channelId;
    private readonly QuillLogger<WhatsAppRuntime> _logger;
    private volatile bool _stopping;
    private long _lastSignatureFailureTicks;

    public WhatsAppRuntime(
        string database, Channel channel, string channelFingerprint, WhatsAppTurns turns, ChannelChatsFactory chats,
        QuillLogger<WhatsAppRuntime> logger, ChannelConnectionHealth? previous)
    {
        _database = database;
        _channelId = channel.ShortId;
        _logger = logger;
        ChannelFingerprint = channelFingerprint;
        Health = previous is null ? new ChannelConnectionHealth() : ChannelConnectionHealth.Continuing(previous);
        _chats = chats.Create(database, channel, turns, Health, logger.RavenLogger);
        _stop = new Lazy<Task>(StopCoreAsync);
    }

    public string ChannelFingerprint { get; }

    public ChannelConnectionHealth Health { get; }

    public bool IsStopping => _stopping;

    internal DateTime? LastSignatureFailureAt
    {
        get
        {
            var ticks = Interlocked.Read(ref _lastSignatureFailureTicks);
            return ticks == 0 ? null : new DateTime(ticks, DateTimeKind.Utc);
        }
    }

    internal void MarkSignatureFailure() => Interlocked.Exchange(ref _lastSignatureFailureTicks, DateTime.UtcNow.Ticks);

    /// Meta accepts a message first, and tells us later that it could not deliver it.
    internal void MarkSendErrors(List<string> errors)
    {
        foreach (var error in errors)
        {
            Health.MarkSendFailed(error);
            if (_logger.IsWarnEnabled)
                _logger.Warn($"WhatsApp send failed for channel {_channelId}: {error}");
        }
    }

    internal static WhatsAppRuntime? Current(ChannelManager manager, string database, Channel channel) =>
        channel.Enabled && manager.RuntimeFor(database, channel.ShortId) is WhatsAppRuntime { IsStopping: false } runtime &&
        runtime.ChannelFingerprint == ChannelRuntimeFingerprint.Of(channel) ? runtime : null;

    public Task StopAsync()
    {
        _stopping = true;
        return _stop.Value;
    }

    private async Task StopCoreAsync()
    {
        await _deliveryGate.WaitAsync();
        _deliveryGate.Release();
        await _chats.StopAsync();
    }

    internal async Task<bool> ReceiveAsync(IDocumentStore store, IReadOnlyList<WhatsAppDelivery> messages, CancellationToken ct)
    {
        await _deliveryGate.WaitAsync(ct);
        try
        {
            if (IsStopping)
                return false;

            var accepted = await WhatsAppReceipt.TryRecordAsync(store, _database, _channelId, messages, ct);
            if (accepted is null)
                return false;

            foreach (var delivery in accepted)
                Receive(delivery.Message);

            return true;
        }
        finally
        {
            _deliveryGate.Release();
        }
    }

    /// Returns at once. The agent answers in the background, one message at a time for each customer.
    public void Receive(WhatsAppMessage message)
    {
        Health.MarkReceived();
        if (Health.IsConnected == false)
            Health.MarkConnected();
        _chats.Enqueue(message);
    }
}
