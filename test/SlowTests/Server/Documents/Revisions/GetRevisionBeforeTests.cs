using System;
using System.Globalization;
using System.Threading.Tasks;
using FastTests;
using FastTests.Utils;
using Raven.Client;
using Raven.Tests.Core.Utils.Entities;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.Revisions
{
    public class GetRevisionBeforeTests : RavenTestBase
    {
        public GetRevisionBeforeTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Revisions)]
        public async Task AskingForTheExactDateOfARevisionReturnsThatRevision()
        {
            using (var store = GetDocumentStore())
            {
                await RevisionsHelper.SetupRevisionsAsync(store);

                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new Company { Name = "HR" }, "companies/1");
                    await session.SaveChangesAsync();
                }

                using (var session = store.OpenAsyncSession())
                {
                    var company = await session.LoadAsync<Company>("companies/1");
                    company.Name = "HR V2";
                    await session.SaveChangesAsync();
                }

                using (var session = store.OpenAsyncSession())
                {
                    var revisions = await session.Advanced.Revisions.GetMetadataForAsync("companies/1");
                    Assert.Equal(2, revisions.Count);

                    // Newest first, so the second entry is the revision holding "HR"
                    var exactDate = DateTime.ParseExact(revisions[1][Constants.Documents.Metadata.LastModified].ToString(),
                        "o", CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);

                    var revision = await session.Advanced.Revisions.GetAsync<Company>("companies/1", exactDate);

                    Assert.NotNull(revision);
                    Assert.Equal("HR", revision.Name);
                }
            }
        }
    }
}
