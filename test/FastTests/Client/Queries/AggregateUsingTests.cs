using System.Collections.Generic;
using System.Linq;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Queries.Facets;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace FastTests.Client.Queries
{
    public class AggregateUsingTests : RavenTestBase
    {
        public AggregateUsingTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.ClientApi | RavenTestCategory.Querying | RavenTestCategory.Facets)]
        public void AggregateUsingCanBeFollowedByAndAggregateBy()
        {
            using (var store = GetDocumentStore())
            {
                new Products_ByCategoryAndSupplier().Execute(store);

                using (var session = store.OpenSession())
                {
                    session.Store(new FacetSetup { Id = "facets/products", Facets = new List<Facet> { new Facet { FieldName = "Category" } } });
                    session.Store(new Product { Category = "drinks", Supplier = "a" });
                    session.Store(new Product { Category = "drinks", Supplier = "b" });
                    session.Store(new Product { Category = "food", Supplier = "a" });
                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                using (var session = store.OpenSession())
                {
                    var results = session.Query<Product, Products_ByCategoryAndSupplier>()
                        .AggregateUsing("facets/products")
                        .AndAggregateBy(x => x.ByField(p => p.Supplier))
                        .Execute();

                    Assert.Equal(2, results["Category"].Values.Single(v => v.Range == "drinks").Count);
                    Assert.Equal(2, results["Supplier"].Values.Single(v => v.Range == "a").Count);
                }
            }
        }

        private class Product
        {
            public string Id { get; set; }

            public string Category { get; set; }

            public string Supplier { get; set; }
        }

        private class Products_ByCategoryAndSupplier : AbstractIndexCreationTask<Product>
        {
            public Products_ByCategoryAndSupplier()
            {
                Map = products => from p in products
                                  select new { p.Category, p.Supplier };
            }
        }
    }
}
