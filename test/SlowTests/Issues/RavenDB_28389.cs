using System.Collections.Generic;
using System.Linq;
using FastTests;
using Raven.Client;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Indexes;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Issues;

public class RavenDB_28389 : RavenTestBase
{
    public RavenDB_28389(ITestOutputHelper output) : base(output)
    {
    }

    private class Item
    {
        public string Id { get; set; }
        public string Company { get; set; }
    }

    private class Items_ByCompany : AbstractIndexCreationTask<Item>
    {
        public Items_ByCompany()
        {
            Map = items => from item in items select new { item.Company };
        }
    }

    [RavenTheory(RavenTestCategory.Indexes | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void EntriesCountEqualsTheIndexEntriesAfterWritesThatLeaveNothingToIndex(Options options)
    {
        using var store = GetDocumentStore(options);
        var index = new Items_ByCompany();
        index.Execute(store);

        using (var session = store.OpenSession())
        {
            for (int i = 0; i < 20; i++)
                session.Store(new Item { Company = $"companies/{i % 3}" }, $"items/{i}");
            session.SaveChanges();
        }
        Indexes.WaitForIndexing(store);

        for (int i = 0; i < 5; i++)
            store.Operations.Send(new PatchOperation($"items/{i}", null, new PatchRequest { Script = "delete this.Company;" }));

        using (var commands = store.Commands())
            commands.Put("items/new", null, new { Name = "no company" }, new Dictionary<string, object> { [Constants.Documents.Metadata.Collection] = "Items" });
        Indexes.WaitForIndexing(store);

        using (var session = store.OpenSession())
            Assert.Equal(15, session.Query<Item, Items_ByCompany>().Count());

        Assert.Equal(15, store.Maintenance.Send(new GetIndexStatisticsOperation(index.IndexName)).EntriesCount);
    }
}
