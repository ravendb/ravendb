using System;
using System.Linq;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.Documents.Session;
using Raven.Server.Config;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues
{
    public class RavenDB_27832 : RavenTestBase
    {
        public RavenDB_27832(ITestOutputHelper output) : base(output)
        {
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
        public async Task SupersededAutoIndexIsKeptUntilNewIndexCatchesUp_QueryCasingDiffers(Options options)
        {
            options.RunInMemory = false;
            options.ModifyDatabaseRecord += r => r.Settings[RavenConfiguration.GetKey(x => x.Indexing.TimeBeforeDeletionOfSupersededAutoIndex)] = "0";

            using var store = GetDocumentStore(options);

            using (var s = store.OpenAsyncSession())
            {
                await s.StoreAsync(new User { Name = "a", Age = 1 }, "users/1");
                await s.SaveChangesAsync();
            }

            using (var s = store.OpenAsyncSession())
            {
                var r = await s.Advanced.AsyncRawQuery<User>("from Users where Name = 'a'").WaitForNonStaleResults().ToListAsync();
                Assert.Single(r);
            }

            // keeps the new index behind
            await store.Maintenance.SendAsync(new StopIndexingOperation());

            using (var s = store.OpenAsyncSession())
            {
                // supersedes Auto/Users/ByName
                await s.Advanced.AsyncRawQuery<User>("from users where Name = 'a' and Age = 1").NoTracking().ToListAsync();
            }

            await Task.Delay(TimeSpan.FromSeconds(3));

            var names = await store.Maintenance.SendAsync(new GetIndexNamesOperation(0, 10));
            Assert.Equal(["Auto/Users/ByName", "Auto/users/ByAgeAndName"], names.Order(StringComparer.Ordinal));

            using (var s = store.OpenAsyncSession())
            {
                var r = await s.Advanced.AsyncRawQuery<User>("from users where Name = 'a'").Statistics(out QueryStatistics stats).ToListAsync();
                Assert.Equal("Auto/Users/ByName", stats.IndexName);
                Assert.False(stats.IsStale);
                Assert.Equal("a", Assert.Single(r).Name);
            }
        }

        private class User
        {
            public string Name;
            public int Age;
        }
    }
}
