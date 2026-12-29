using System.IO;
using System.Linq;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.Exceptions;
using Raven.Server.Config;
using Raven.Server.Storage.Schema;
using Raven.Server.Utils;
using Tests.Infrastructure;
using Voron;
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

    [RavenFact(RavenTestCategory.Indexes | RavenTestCategory.Corax)]
    public async Task CoraxIndexThatHasOnlyTheEnvironmentCreationTransactionIsRecreatedOnOpen()
    {
        using var store = GetDocumentStore(new Options
        {
            RunInMemory = false,
            ModifyDatabaseRecord = record =>
            {
                record.Settings[RavenConfiguration.GetKey(x => x.Indexing.StaticIndexingEngineType)] = "Corax";
                record.Settings[RavenConfiguration.GetKey(x => x.Indexing.AutoIndexingEngineType)] = "Corax";
                record.Settings[RavenConfiguration.GetKey(x => x.Indexing.DisableSharedJournals)] = "true";
            }
        });

        var indexName = new Index().IndexName;
        await new Index().ExecuteAsync(store);

        using (var session = store.OpenSession())
        {
            session.Store(new Item { Name = "puppy" });
            session.SaveChanges();
        }

        await Indexes.WaitForIndexingAsync(store);

        var database = await Databases.GetDocumentDatabaseInstanceFor(store);
        var indexPath = database.IndexStore.GetIndex(indexName)._indexStorage.Environment().Options.BasePath.FullPath;

        Assert.True(Server.ServerStore.DatabasesLandlord.UnloadDirectly(store.Database));

        // what a crash between the creation of the index environment and the commit of IndexStorage.CreateSchema leaves on disk
        Directory.Delete(indexPath, recursive: true);
        using (var options = StorageEnvironmentOptions.ForPathForTests(indexPath))
        {
            options.SchemaVersion = SchemaUpgrader.CurrentVersion.GetIndexVersionAndStorageType(SearchEngineType.Corax).Version;
            using (new StorageEnvironment(options))
            {
            }
        }

        // before the change the index is recreated here, now the database fails to load
        await Databases.GetDocumentDatabaseInstanceFor(store);
        await Indexes.WaitForIndexingAsync(store);

        using (var session = store.OpenSession())
        {
            Assert.Equal(1, session.Query<Item, Index>().Count(x => x.Name == "puppy"));
        }
    }

    private class Item
    {
        public string Name { get; set; }
        public string FtsField { get; set; }
        public string Id { get; set; }
    }

    private class Index : AbstractIndexCreationTask<Item>
    {
        public Index()
        {
            Map = items => items.Select(x => new { FtsField = x.FtsField, Name = x.Name });

            Index(x => x.FtsField, FieldIndexing.Search);
        }
    }
}
