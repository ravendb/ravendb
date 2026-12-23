using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Exceptions;
using Raven.Server.Documents;
using Raven.Server.Documents.Queries;
using Raven.Server.ServerWide;
using Raven.Server.Documents.Indexes;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues
{
    public class RavenDB_28043_Corax : RavenTestBase
    {
        public RavenDB_28043_Corax(ITestOutputHelper output) : base(output)
        {
        }

        [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
        public async Task TooDeepWhereClauseIsAlwaysReportedAsQueryTooComplex(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenSession())
                {
                    session.Store(new Item { Name = "a" });
                    session.SaveChanges();

                    session.Query<Item>().Customize(x => x.WaitForNonStaleResults()).Where(x => x.Name == "a").ToList();
                }

                var database = await GetDatabase(store.Database);

                var rql = new StringBuilder("from Items where Name = 'a'");
                for (var i = 0; i < 1000; i++)
                    rql.Append(" or Name = 'a'");
                var query = new IndexQueryServerSide(rql.ToString());

                // which guard runs out of stack first depends on where the recursion starts, so the start is moved in small steps
                var errors = new List<Exception>();
                for (var padding = 0; padding < 4096; padding += 128)
                    errors.Add(QueryOnSmallStack(database, query, padding));

                Assert.All(errors, e =>
                {
                    Assert.IsType<InvalidQueryException>(e);
                    Assert.Contains("Query is too complex", e.Message);
                });
            }
        }

        private static Exception QueryOnSmallStack(DocumentDatabase database, IndexQueryServerSide query, int padding)
        {
            Exception error = null;
            var thread = new Thread(() => error = Record.Exception(() => QueryWithPadding(database, query, padding)), maxStackSize: 512 * 1024);
            thread.Start();
            thread.Join();
            return error;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void QueryWithPadding(DocumentDatabase database, IndexQueryServerSide query, int padding)
        {
            Span<byte> used = stackalloc byte[padding + 1];
            used[padding] = 1;

            using (var context = QueryOperationContext.Allocate(database))
                database.QueryRunner.ExecuteQuery(query, context, existingResultEtag: null, OperationCancelToken.None).GetAwaiter().GetResult();

            Assert.Equal(1, used[padding]);
        }

        private class Item
        {
            public string Name { get; set; }
        }
    }
}
