using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Threading.Tasks;
using FastTests;
using FastTests.Utils;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Server.Documents;
using Raven.Server.ServerWide.Context;
using Raven.Server.Storage.Schema.Updates.Documents;
using Tests.Infrastructure;
using Voron;
using Voron.Data;
using Voron.Data.BTrees;
using Voron.Data.Tables;
using Voron.Impl;
using Xunit;

namespace SlowTests.Issues
{
    public class RavenDB_28142 : RavenTestBase
    {
        public RavenDB_28142(ITestOutputHelper output) : base(output)
        {
        }

        // A global index tree that the startup code creates with CreateTree(name) has its first page outside the global page allocator.
        [RavenFact(RavenTestCategory.Voron)]
        public async Task AllGlobalIndexTreesOfANewDatabaseAreInTheGlobalPageAllocator()
        {
            using (var store = GetDocumentStore(new Options { RunInMemory = false }))
            {
                await RevisionsHelper.SetupRevisionsAsync(store);
                using (var session = store.OpenAsyncSession())
                {
                    for (var i = 0; i < 10; i++)
                    {
                        var id = $"users/{i}";
                        await session.StoreAsync(new { Name = "John" }, id);
                        session.CountersFor(id).Increment("Likes");
                        session.TimeSeriesFor(id, "Heartrate").Append(DateTime.UtcNow, 60);
                        session.Advanced.Attachments.Store(id, "file.bin", new MemoryStream(new byte[] { 1, 2, 3 }));
                    }
                    await session.SaveChangesAsync();
                }

                using (var session = store.OpenAsyncSession())
                {
                    session.Delete("users/0");
                    session.CountersFor("users/1").Delete("Likes");
                    session.TimeSeriesFor("users/1", "Heartrate").Delete();
                    await session.SaveChangesAsync();
                }

                var database = await GetDatabase(store.Database);
                using (var tx = database.DocumentsStorage.Environment.ReadTransaction())
                {
                    var names = GetGlobalIndexTreeNames(tx);
                    foreach (var name in From72003.LegacyGlobalIndexTrees.Except(["CounterKeys"]))
                        Assert.Contains(name, names);

                    var allocator = new NewPageAllocator(tx.LowLevelTransaction, tx.LowLevelTransaction.RootObjects);
                    foreach (var name in names)
                        AssertLeftEdgeInAllocator(tx.ReadTree(name, isIndexTree: true, newPageAllocator: allocator), allocator);
                }
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public async Task SchemaUpgradeMovesTheLeftEdgeOfLegacyGlobalIndexTreesIntoTheAllocator()
        {
            var dataPath = NewDataPath(forceCreateDir: true);
            using (var stream = typeof(RavenDB_28142).Assembly.GetManifestResourceStream("SlowTests.Data.RavenDB_15294.northwind-4.2.103.zip"))
            using (var zip = new ZipArchive(stream, ZipArchiveMode.Read))
            {
                zip.ExtractToDirectory(dataPath);
            }

            using (var store = GetDocumentStore(new Options { RunInMemory = false, CreateDatabase = false }))
            {
                var databaseName = GetDatabaseName();
                store.BeforeDispose += (_, _) => store.Maintenance.Server.Send(new DeleteDatabasesOperation(databaseName, hardDelete: true));
                store.Maintenance.Server.Send(new CreateDatabaseOperation(new DatabaseRecord(databaseName)
                {
                    Settings = { ["DataDir"] = dataPath, ["RunInMemory"] = "false" }
                }));

                var database = await GetDatabase(databaseName);
                using (var tx = database.DocumentsStorage.Environment.ReadTransaction())
                {
                    var allocator = new NewPageAllocator(tx.LowLevelTransaction, tx.LowLevelTransaction.RootObjects);
                    var docs = 0;
                    foreach (var name in From72003.LegacyGlobalIndexTrees)
                    {
                        var tree = tx.ReadTree(name, isIndexTree: true, newPageAllocator: allocator);
                        if (tree == null)
                            continue;

                        AssertLeftEdgeInAllocator(tree, allocator);
                        if (name == "Docs")
                            docs = (int)tree.State.Header.NumberOfEntries;
                    }

                    Assert.True(docs > 1000, $"only {docs} documents");
                }

                // deleting every document in key order drains the first leaf of the Docs tree first, and frees its page to the allocator
                using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
                using (var tx = context.OpenWriteTransaction())
                {
                    var ids = database.DocumentsStorage.GetDocumentsFrom(context, etag: 0, start: 0, take: long.MaxValue, DocumentFields.Id)
                        .Select(document => document.Id.ToString())
                        .OrderBy(id => id.ToLowerInvariant(), StringComparer.Ordinal)
                        .ToList();
                    foreach (var id in ids)
                        database.DocumentsStorage.Delete(context, id, expectedChangeVector: null);

                    Assert.Equal(0, database.DocumentsStorage.GetNumberOfDocuments(context));
                    tx.Commit();
                }
            }
        }

        /// <summary>The trees of the global indexes of all the tables in the storage, as their stored schemas define them.</summary>
        private static unsafe HashSet<string> GetGlobalIndexTreeNames(Transaction tx)
        {
            var names = new HashSet<string>();
            using (var it = tx.LowLevelTransaction.RootObjects.Iterate(prefetch: false))
            {
                if (it.Seek(Slices.BeforeAllKeys) == false)
                    return names;

                do
                {
                    if (tx.GetRootObjectType(it.CurrentKey) != RootObjectType.Table)
                        continue;

                    var tableTree = tx.ReadTree(it.CurrentKey.ToString(), RootObjectType.Table);
                    var schema = TableSchema.ReadFrom(tx.Allocator, tableTree.DirectRead(TableSchema.SchemasSlice), tableTree.GetDataSize(TableSchema.SchemasSlice));
                    if (schema.Key is { IsGlobal: true })
                        names.Add(schema.Key.Name.ToString());
                    foreach (var index in schema.Indexes.Values)
                    {
                        if (index.IsGlobal)
                            names.Add(index.Name.ToString());
                    }
                    foreach (var index in schema.DynamicKeyIndexes.Values)
                    {
                        if (index.IsGlobal)
                            names.Add(index.Name.ToString());
                    }
                } while (it.MoveNext());
            }

            return names;
        }

        private static void AssertLeftEdgeInAllocator(Tree tree, NewPageAllocator allocator)
        {
            Assert.True(FastTests.Voron.Bugs.RavenDB_28142.IsLeftEdgeInAllocator(tree, allocator), $"a page on the left edge of {tree.Name} is outside the allocator");
        }
    }
}
