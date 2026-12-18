using System;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using FastTests;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using Raven.Client;
using Raven.Client.Documents.Session;
using Raven.Client.Exceptions;
using Raven.Server.Documents;
using Raven.Server.ServerWide.Context;
using Raven.Tests.Core.Utils.Entities;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.Revisions
{
    public class ForceCreateRevisionTests : RavenTestBase
    {
        public ForceCreateRevisionTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Revisions)]
        public async Task BatchAndDirectCallsProduceTheSameRevision()
        {
            using (var store = GetDocumentStore())
            {
                var database = await Databases.GetDocumentDatabaseInstanceFor(store);

                using (var session = store.OpenSession())
                {
                    session.Store(new Company { Name = "HR", Phone = 555 }, "companies/batch");
                    session.Store(new Company { Name = "HR", Phone = 555 }, "companies/direct");
                    session.SaveChanges();
                }

                using (var session = store.OpenSession())
                {
                    session.Advanced.Revisions.ForceRevisionCreationFor("companies/batch");
                    session.SaveChanges();
                }

                bool revisionCreated;
                using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
                using (var tx = context.OpenWriteTransaction())
                {
                    database.DocumentsStorage.RevisionsStorage.ForceCreateRevision(context, "companies/direct", out revisionCreated);
                    tx.Commit();
                }

                Assert.True(revisionCreated);

                using (var session = store.OpenSession())
                {
                    var batchRevisions = session.Advanced.Revisions.GetFor<Company>("companies/batch");
                    var directRevisions = session.Advanced.Revisions.GetFor<Company>("companies/direct");

                    Assert.Equal(1, batchRevisions.Count);
                    Assert.Equal(1, directRevisions.Count);

                    var batchRevision = Describe(batchRevisions[0],
                        session.Advanced.Revisions.GetMetadataFor("companies/batch")[0], "companies/batch");
                    var directRevision = Describe(directRevisions[0],
                        session.Advanced.Revisions.GetMetadataFor("companies/direct")[0], "companies/direct");

                    Assert.Equal(batchRevision, directRevision);
                    Assert.Contains("HR", batchRevision);

                    var batchDocument = session.Load<Company>("companies/batch");
                    var directDocument = session.Load<Company>("companies/direct");

                    Assert.Equal(Describe(batchDocument, session.Advanced.GetMetadataFor(batchDocument), "companies/batch"),
                        Describe(directDocument, session.Advanced.GetMetadataFor(directDocument), "companies/direct"));
                }
            }
        }

        /// <summary>
        /// The whole document, with the id, the change vector and the date taken out - what is left
        /// must not depend on which of the two paths created the revision.
        /// </summary>
        private static string Describe(object entity, IMetadataDictionary metadata, string documentId)
        {
            var description = new StringBuilder();

            foreach (var key in metadata.Keys.OrderBy(k => k, StringComparer.Ordinal))
            {
                if (key == Constants.Documents.Metadata.Id ||
                    key == Constants.Documents.Metadata.ChangeVector ||
                    key == Constants.Documents.Metadata.LastModified)
                    continue;

                description.AppendLine($"{key}: {metadata[key]}");
            }

            description.AppendLine(JObject.FromObject(entity).ToString(Formatting.Indented));
            return description.ToString().Replace(documentId, "<document>");
        }

        [RavenFact(RavenTestCategory.Revisions)]
        public void ForcingARevisionForADocumentDeletedMeanwhileIsRefused()
        {
            using (var store = GetDocumentStore())
            {
                using (var session = store.OpenSession())
                {
                    session.Store(new Company { Name = "HR" }, "companies/1");
                    session.SaveChanges();
                }

                using (var session = store.OpenSession())
                {
                    session.Advanced.Revisions.ForceRevisionCreationFor("companies/1");

                    using (var concurrent = store.OpenSession())
                    {
                        concurrent.Delete("companies/1");
                        concurrent.SaveChanges();
                    }

                    var error = Assert.Throws<RavenException>(() => session.SaveChanges());
                    Assert.Contains("Failed to create revision for document companies/1", error.Message);
                }
            }
        }

        [RavenFact(RavenTestCategory.Revisions)]
        public void ForcingThroughTheBatchRedatesTheDocumentAndItsRevisionTogether()
        {
            using (var store = GetDocumentStore())
            {
                string storedAt;
                using (var session = store.OpenSession())
                {
                    var company = new Company { Name = "HR" };
                    session.Store(company, "companies/1");
                    session.SaveChanges();
                    storedAt = session.Advanced.GetMetadataFor(company)[Constants.Documents.Metadata.LastModified].ToString();
                }

                using (var session = store.OpenSession())
                {
                    session.Advanced.Revisions.ForceRevisionCreationFor("companies/1");
                    session.SaveChanges();
                }

                using (var session = store.OpenSession())
                {
                    var documentLastModified = session.Advanced.GetMetadataFor(session.Load<Company>("companies/1"))
                        [Constants.Documents.Metadata.LastModified].ToString();
                    var revisionLastModified = session.Advanced.Revisions.GetMetadataFor("companies/1")[0]
                        [Constants.Documents.Metadata.LastModified].ToString();

                    Assert.Equal(documentLastModified, revisionLastModified);
                    Assert.True(string.CompareOrdinal(documentLastModified, storedAt) > 0,
                        $"Expected the document to be re-dated, it still carries '{storedAt}'");
                }
            }
        }

        [RavenFact(RavenTestCategory.Revisions)]
        public async Task ForcingDirectlyKeepsTheDocumentsDate()
        {
            using (var store = GetDocumentStore())
            {
                var database = await Databases.GetDocumentDatabaseInstanceFor(store);

                string storedAt;
                using (var session = store.OpenAsyncSession())
                {
                    var company = new Company { Name = "HR" };
                    await session.StoreAsync(company, "companies/1");
                    await session.SaveChangesAsync();
                    storedAt = session.Advanced.GetMetadataFor(company)[Constants.Documents.Metadata.LastModified].ToString();
                }

                using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
                using (var tx = context.OpenWriteTransaction())
                {
                    database.DocumentsStorage.RevisionsStorage.ForceCreateRevision(context, "companies/1", out _);
                    tx.Commit();
                }

                using (var session = store.OpenAsyncSession())
                {
                    var documentLastModified = session.Advanced.GetMetadataFor(await session.LoadAsync<Company>("companies/1"))
                        [Constants.Documents.Metadata.LastModified].ToString();
                    var revisionLastModified = (await session.Advanced.Revisions.GetMetadataForAsync("companies/1"))[0]
                        [Constants.Documents.Metadata.LastModified].ToString();

                    Assert.Equal(storedAt, documentLastModified);
                    Assert.Equal(storedAt, revisionLastModified);
                }
            }
        }
    }
}
