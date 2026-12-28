using System.Security.Cryptography;
using System.Text;
using Raven.Client.Documents;
using Raven.Client.Exceptions;

namespace Raven.Quill.WhatsApp;

internal sealed class WhatsAppReceipt
{
    internal static string IdFor(string channelId, string messageId) =>
        PrefixFor(channelId) + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(messageId)));

    private static string PrefixFor(string channelId) => $"whatsapp-receipts/{channelId}/";

    /// True when the channel got a message in the last 7 days.
    internal static async Task<bool> ExistsAsync(IDocumentStore store, string database, string channelId, CancellationToken ct)
    {
        using var session = store.OpenAsyncSession(database);
        var receipts = await session.Advanced.LoadStartingWithAsync<WhatsAppReceipt>(PrefixFor(channelId), pageSize: 1, token: ct);
        return receipts.Any();
    }

    internal static async Task<List<WhatsAppDelivery>?> TryRecordAsync(
        IDocumentStore store, string database, string channelId, IReadOnlyList<WhatsAppDelivery> messages, CancellationToken ct)
    {
        var pending = new Dictionary<string, WhatsAppDelivery>();
        var now = DateTime.UtcNow;
        foreach (var delivery in messages)
        {
            if (delivery.ExpiresAt > now)
                pending.TryAdd(IdFor(channelId, delivery.Message.Id), delivery);
        }

        if (pending.Count == 0)
            return [];

        using var session = store.OpenAsyncSession(database);
        var existing = await session.LoadAsync<WhatsAppReceipt>(pending.Keys, ct);
        var accepted = new List<WhatsAppDelivery>();
        foreach (var (id, message) in pending)
        {
            if (existing[id] is not null)
                continue;

            var receipt = new WhatsAppReceipt();
            // An empty change vector makes this a create-only write, including across runtimes.
            await session.StoreAsync(receipt, string.Empty, id, ct);
            session.Advanced.GetMetadataFor(receipt)[Client.Constants.Documents.Metadata.Expires] = message.ExpiresAt;
            accepted.Add(message);
        }

        ct.ThrowIfCancellationRequested();
        try
        {
            // Once recording starts, complete delivery to the queue even if the caller disconnects.
            await session.SaveChangesAsync();
            return accepted;
        }
        catch (ConcurrencyException)
        {
            // The batch is atomic. Retry the delivery so it can read the winning receipts.
            return null;
        }
    }
}
