using System.IO;
using System.Linq;
using System.Net.WebSockets;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Session;
using Raven.Server.Documents;
using Raven.Server.Documents.Changes;
using Tests.Infrastructure;
using Xunit.Abstractions;

namespace SlowTests.Issues;

public class RavenDB_28287 : RavenTestBase
{
    public RavenDB_28287(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.Indexes | RavenTestCategory.ChangesApi)]
    public async Task IndexBatch_ClosedChangesClientStillRegistered_IndexKeepsIndexing()
    {
        using IDocumentStore store = GetDocumentStore();
        ItemsByName index = new ItemsByName();
        await index.ExecuteAsync(store);
        await StoreItemAsync(store, "first");
        await Indexes.WaitForIndexingAsync(store);

        DocumentDatabase database = await Databases.GetDocumentDatabaseInstanceFor(store);
        ChangesClientConnection connection = await RegisterClosedChangesClientAsync(database);
        try
        {
            await StoreItemAsync(store, "second");
            await Indexes.WaitForIndexingAsync(store);

            await StoreItemAsync(store, "third");
            await Indexes.WaitForIndexingAsync(store);
        }
        finally
        {
            database.Changes.Disconnect(connection.Id);
        }
    }

    private static async Task<ChangesClientConnection> RegisterClosedChangesClientAsync(DocumentDatabase database)
    {
        WebSocket webSocket = WebSocket.CreateFromStream(new MemoryStream(), new WebSocketCreationOptions { IsServer = true });
        ChangesClientConnection connection = new ChangesClientConnection(webSocket, database, throttleConnection: false, fromStudio: true);
        await connection.HandleCommandAsync("watch-indexes", null, null, CancellationToken.None);

        database.Changes.Connect(connection);
        connection.Dispose();

        return connection;
    }

    private static async Task StoreItemAsync(IDocumentStore store, string name)
    {
        using IAsyncDocumentSession session = store.OpenAsyncSession();
        await session.StoreAsync(new Item { Name = name });
        await session.SaveChangesAsync();
    }

    private class Item
    {
        public string Name { get; set; }
    }

    private class ItemsByName : AbstractIndexCreationTask<Item>
    {
        public ItemsByName()
        {
            Map = items => items.Select(i => new { i.Name });
        }
    }
}
