using System;
using System.Linq;
using System.Threading.Tasks;
using FastTests;
using FastTests.Utils;
using Raven.Client;
using Raven.Server.ServerWide.Context;
using Sparrow.Json.Parsing;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.Revisions
{
    public class GetRevisionsByDateTests : RavenTestBase
    {
        public GetRevisionsByDateTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Revisions)]
        public async Task RevisionsSharingALastModified_AreOrderedByEtag()
        {
            using var store = GetDocumentStore();
            await RevisionsHelper.SetupRevisionsAsync(store);
            var database = await Databases.GetDocumentDatabaseInstanceFor(store);

            // one transaction writing a document several times is what gives them a shared
            // LastModified - the reading is taken once per transaction
            long ticks = DateTime.UtcNow.Ticks;

            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            using (var tx = context.OpenWriteTransaction())
            {
                foreach (var name in new[] { "first", "second", "third" })
                {
                    using var data = context.ReadObject(new DynamicJsonValue
                    {
                        ["Name"] = name,
                        [Constants.Documents.Metadata.Key] = new DynamicJsonValue
                        {
                            [Constants.Documents.Metadata.Collection] = "Companies"
                        }
                    }, "company");

                    database.DocumentsStorage.Put(context, "companies/1", null, data, lastModifiedTicks: ticks);
                }

                tx.Commit();
            }

            using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
            using (context.OpenReadTransaction())
            {
                var revisions = database.DocumentsStorage.RevisionsStorage.GetRevisions(context, "companies/1", 0, 10);
                Assert.Equal(3, revisions.Count);
                Assert.True(revisions.Revisions.All(r => r.LastModified.Ticks == ticks),
                    "the three revisions are expected to share a LastModified, otherwise there is no tie to order");

                var names = database.DocumentsStorage.RevisionsStorage
                    .GetRevisionsByDate(context, "companies/1", take: 2, before: new DateTime(ticks, DateTimeKind.Utc).AddTicks(1))
                    .Select(r =>
                    {
                        using (r)
                        {
                            r.Data.TryGet("Name", out string name);
                            return name;
                        }
                    })
                    .ToArray();

                Assert.Equal(new[] { "third", "second" }, names);

                using var before = database.DocumentsStorage.RevisionsStorage
                    .GetRevisionBefore(context, "companies/1", new DateTime(ticks, DateTimeKind.Utc));
                before.Data.TryGet("Name", out string picked);
                Assert.Equal("third", picked);
            }
        }
    }
}
