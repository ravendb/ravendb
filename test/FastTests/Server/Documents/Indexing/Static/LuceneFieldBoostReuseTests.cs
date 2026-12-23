using System.Collections.Generic;
using System.Linq;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Indexes;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Server.Documents.Indexing.Static
{
    // Lucene reuses field instances in the next documents, the boost of a value must not be kept by the next documents
    public class LuceneFieldBoostReuseTests : RavenTestBase
    {
        public LuceneFieldBoostReuseTests(ITestOutputHelper output) : base(output)
        {
        }

        private class User
        {
            public string Id { get; set; }
            public string Name { get; set; }
            public bool Vip { get; set; }
        }

        [RavenTheory(RavenTestCategory.Indexes | RavenTestCategory.Lucene)]
        [InlineData("from u in docs.Users select new { Tag = u.Vip ? u.Name.Boost(10) : u.Name }")]
        [InlineData("from u in docs.Users select new { _ = u.Vip ? CreateField(\"Tag\", u.Name).Boost(10) : CreateField(\"Tag\", u.Name) }")]
        [InlineData("from u in docs.Users select new { Tag = u.Vip ? new object[] { u.Name.Boost(2), u.Name.Boost(5) } : new object[] { u.Name, u.Name } }")]
        [InlineData("map('Users', u => ({ Tag: u.Vip ? boost(u.Name, 10) : u.Name }))")]
        public void BoostOfAValueIsNotKeptByTheNextDocuments(string map)
        {
            using var store = GetDocumentStore(Options.ForSearchEngine(RavenSearchEngineMode.Lucene));

            using (var session = store.OpenSession())
            {
                // indexed in one batch, the boosted document is followed by documents with the same value
                session.Store(new User { Id = "users/1", Name = "x", Vip = false });
                session.Store(new User { Id = "users/2", Name = "x", Vip = true });
                session.Store(new User { Id = "users/3", Name = "x", Vip = false });
                session.Store(new User { Id = "users/4", Name = "x", Vip = false });
                session.SaveChanges();
            }

            store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition { Name = "Users/Tags", Maps = new HashSet<string> { map } }));
            Indexes.WaitForIndexing(store);

            var scores = GetScores(store);

            // users/1 isn't compared: Lucene stores the norms of a field once a document of the segment needs them (the boosted one),
            // the documents indexed before it get the default norm, which differs from the computed one when the field has more than one value
            Assert.Equal(4, scores.Count);
            Assert.Equal(scores["users/3"], scores["users/4"]);
            Assert.True(scores["users/2"] > 5 * scores["users/3"], $"the boost (10) applies to the boosted document only: {string.Join(", ", scores)}");
        }

        private static Dictionary<string, double> GetScores(IDocumentStore store)
        {
            using (var session = store.OpenSession())
            {
                var users = session.Advanced.RawQuery<User>("from index 'Users/Tags' where search(Tag, 'x') order by score()").ToList();
                return users.ToDictionary(x => x.Id, x => session.Advanced.GetMetadataFor(x).GetDouble(Raven.Client.Constants.Documents.Metadata.IndexScore));
            }
        }
    }
}
