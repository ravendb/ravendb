using System.Linq;
using FastTests;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues
{
    public class RavenDB_28144 : RavenTestBase
    {
        public RavenDB_28144(ITestOutputHelper output) : base(output)
        {
        }

        [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Lucene)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.Lucene, DatabaseMode = RavenDatabaseMode.All)]
        public void CanQueryChainOfThousandOrs(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenSession())
                {
                    session.Store(new Item { Name = "a" }, "items/1");
                    session.Store(new Item { Name = "b" }, "items/2");
                    session.Store(new Item { Name = "c" }, "items/3");
                    session.SaveChanges();
                }

                using (var session = store.OpenSession())
                {
                    var query = session.Advanced.DocumentQuery<Item>().WaitForNonStaleResults().WhereEquals(x => x.Name, "a");
                    for (var i = 0; i < 999; i++)
                        query = query.OrElse().WhereEquals(x => x.Name, "a");
                    query = query.OrElse().WhereEquals(x => x.Name, "b");

                    var ids = query.ToList().Select(x => x.Id).OrderBy(x => x).ToArray();

                    Assert.Equal(new[] { "items/1", "items/2" }, ids);
                }
            }
        }

        private class Item
        {
            public string Id { get; set; }

            public string Name { get; set; }
        }
    }
}
