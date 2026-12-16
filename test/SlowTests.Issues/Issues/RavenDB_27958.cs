using System.IO;
using System.Linq;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.Exceptions;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_27958(ITestOutputHelper output) : RavenTestBase(output)
{
    [RavenFact(RavenTestCategory.Indexes | RavenTestCategory.Corax)]
    public void CoraxIndexCreatedBeforeV62MustBeReset()
    {
        var backupPath = NewDataPath(forceCreateDir: true);
        using (var file = File.Create(Path.Combine(backupPath, "backup.ravendb-snapshot")))
        using (var stream = typeof(RavenDB_27958).Assembly.GetManifestResourceStream("SlowTests.Data.RavenDB_21889.RavenDB_21889_BackwardCompatibility.ravendb-snapshot"))
        {
            stream!.CopyTo(file);
        }

        using var store = GetDocumentStore();
        var databaseName = GetDatabaseName();
        using var _ = Backup.RestoreDatabase(store, new RestoreBackupConfiguration { BackupLocation = backupPath, DatabaseName = databaseName });

        using var session = store.OpenSession(databaseName);
        var e = Assert.Throws<RavenException>(() => session.Query<Item, Index>().Search(x => x.FtsField, "puppy").ToList());
        Assert.Contains("Please reset the index", e.Message);

        store.Maintenance.ForDatabase(databaseName).Send(new ResetIndexOperation(new Index().IndexName));
        Indexes.WaitForIndexing(store, databaseName);

        Assert.Equal(1, session.Query<Item, Index>().Search(x => x.FtsField, "puppy").Count());
    }

    private class Item
    {
        public string FtsField { get; set; }
        public string Id { get; set; }
    }

    private class Index : AbstractIndexCreationTask<Item>
    {
        public Index()
        {
            Map = items => items.Select(x => new { FtsField = x.FtsField });

            Index(x => x.FtsField, FieldIndexing.Search);
        }
    }
}
