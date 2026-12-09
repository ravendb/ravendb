using System;
using System.Threading;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Session;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_28401 : RavenTestBase
{
    public RavenDB_28401(ITestOutputHelper output) : base(output)
    {
    }

    [RavenTheory(RavenTestCategory.ClientApi)]
    [RavenData(DatabaseMode = RavenDatabaseMode.All)]
    public void ServerGeneratedIdsAreVersion7AndSortByCreationTime(Options options)
    {
        using (DocumentStore store = GetDocumentStore(options))
        {
            long before = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            string first = StoreWithEmptyId(store);
            long after = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

            Guid firstGuid = Guid.Parse(first);
            Assert.Equal(7, firstGuid.Version);
            Assert.InRange(GetUnixTimeMilliseconds(firstGuid), before, after);

            // wait for the next millisecond, so the second id gets a later timestamp
            while (DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() <= after)
                Thread.Sleep(1);

            string second = StoreWithEmptyId(store);

            Assert.Equal(7, Guid.Parse(second).Version);
            Assert.True(string.CompareOrdinal(first, second) < 0, $"Expected '{first}' to sort before '{second}'");
        }
    }

    [RavenTheory(RavenTestCategory.Patching)]
    [RavenData(DatabaseMode = RavenDatabaseMode.All)]
    public void PatchPutWithoutIdGeneratesVersion7Id(Options options)
    {
        using (DocumentStore store = GetDocumentStore(options))
        {
            using (IDocumentSession session = store.OpenSession())
            {
                session.Store(new Item { Name = "Original" }, "items/1");
                session.SaveChanges();
            }

            store.Operations.Send(new PatchOperation("items/1", null, new PatchRequest
            {
                Script = "this.CreatedId = put(null, { Name: 'Created', '@metadata': { '@collection': 'Items' } });"
            }));

            using (IDocumentSession session = store.OpenSession())
            {
                Item original = session.Load<Item>("items/1");
                Assert.NotNull(original.CreatedId);

                // a sharded database anchors the generated id to the patched document: '{guid}$items/1'
                string guidPart = original.CreatedId.Split('$')[0];
                Assert.Equal(7, Guid.Parse(guidPart).Version);

                Item created = session.Load<Item>(original.CreatedId);
                Assert.NotNull(created);
                Assert.Equal("Created", created.Name);
            }
        }
    }

    private static string StoreWithEmptyId(IDocumentStore store)
    {
        using (IDocumentSession session = store.OpenSession())
        {
            Item item = new Item { Name = "Generated" };
            session.Store(item, string.Empty);
            session.SaveChanges();
            return item.Id;
        }
    }

    private static long GetUnixTimeMilliseconds(Guid guid)
    {
        // the first 48 bits of a version 7 Guid hold the Unix timestamp in milliseconds
        return Convert.ToInt64(guid.ToString("N").Substring(0, 12), 16);
    }

    private class Item
    {
        public string Id { get; set; }

        public string Name { get; set; }

        public string CreatedId { get; set; }
    }
}
