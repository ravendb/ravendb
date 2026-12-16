using System;
using System.Diagnostics;
using System.IO;
using System.Linq;
using FastTests;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.Documents.Smuggler;
using Raven.Server.Config;
using Raven.Server.Config.Categories;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_22534 : RavenTestBase
{
    public RavenDB_22534(ITestOutputHelper output) : base(output)
    {
    }

    private class Index : AbstractIndexCreationTask<Dto>
    {
        public Index(IndexingConfiguration.CoraxComplexFieldIndexingBehavior? complexFieldIndexingBehavior = null)
        {
            Map = dtos => dtos.Select(x => new { x.DtoInner });

            if (complexFieldIndexingBehavior != null)
            {
                Configuration[RavenConfiguration.GetKey(x => x.Indexing.CoraxStaticIndexComplexFieldIndexingBehavior)] =
                    complexFieldIndexingBehavior.ToString();
            }
        }
    }

    private class Dto
    {
        public string Id { get; set; }
        public DtoInner DtoInner { get; set; }
    }

    private class DtoInner
    {
        public string Name { get; set; }
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Indexes | RavenTestCategory.Corax)]
    [RavenData(IndexingConfiguration.CoraxComplexFieldIndexingBehavior.Skip, SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData(IndexingConfiguration.CoraxComplexFieldIndexingBehavior.Throw, SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void StaticCoraxIndexMustRespectComplexFieldIndexingBehavior(Options options, IndexingConfiguration.CoraxComplexFieldIndexingBehavior complexFieldIndexingBehavior)
    {
        using var store = GetDocumentStore(options);
        {
            using var s = store.OpenSession();
            s.Store(new Dto() { DtoInner = new DtoInner() { Name = "inner" } });
            s.SaveChanges();
        }
        var index = new Index(complexFieldIndexingBehavior);

        index.Execute(store);
        Indexes.WaitForIndexing(store, allowErrors: true);

        if (complexFieldIndexingBehavior == IndexingConfiguration.CoraxComplexFieldIndexingBehavior.Skip)
        {
            var errors = Indexes.WaitForIndexingErrors(store, errorsShouldExists: false);
            Assert.Null(errors);
        }
        else
        {
            var errors = Indexes.WaitForIndexingErrors(store, errorsShouldExists: true);
            Assert.Equal(1, errors[0].Errors.Length);
        }
    }

    [RavenTheory(RavenTestCategory.Indexes)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
    public void SampleDataIndexesShouldNotIndexComplexFields(Options options)
    {
        using var store = GetDocumentStore(options);
        store.Maintenance.Send(new CreateSampleDataOperation(DatabaseItemType.Documents | DatabaseItemType.Indexes | DatabaseItemType.CounterGroups));

        Indexes.WaitForIndexing(store);

        WaitForUserToContinueTheTest(store);

        var indexErrors = store.Maintenance.Send(new GetIndexErrorsOperation());

        foreach (var errors in indexErrors)
        {
            Assert.Empty(errors.Errors);
        }
    }
}
