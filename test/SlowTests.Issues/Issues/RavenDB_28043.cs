using FastTests;
using Raven.Client.Exceptions;
using Raven.Server.Documents.Queries;
using Raven.Server.Documents.Queries.AST;
using Raven.Server.Documents.Queries.Parser;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues
{
    public class RavenDB_28043 : NoDisposalNeeded
    {
        public RavenDB_28043(ITestOutputHelper output) : base(output)
        {
        }

        [RavenTheory(RavenTestCategory.Querying)]
        [InlineData(false)]
        [InlineData(true)]
        public void NormalizerReportsWhereClauseTooDeepForTheStackAsQueryTooComplex(bool pairsOnly)
        {
            var parser = new QueryParser();
            parser.Init("from Users where Name = 'grisha'");
            var leaf = parser.Parse(QueryType.Select).Where;

            QueryExpression where = leaf;
            for (var i = 0; i < 200_000; i++)
                where = new BinaryExpression(leaf, where, OperatorType.Or);

            var e = Assert.Throws<InvalidQueryException>(() => WhereClauseNormalizer.Normalize(where, pairsOnly: pairsOnly));
            Assert.Contains("Query is too complex", e.Message);
        }
    }
}
