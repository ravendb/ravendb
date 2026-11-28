using FastTests;
using Raven.Client.Documents;
using Raven.Client.Exceptions;
using Raven.Tests.Core.Utils.Entities;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues
{
    public class RavenDB_28165 : RavenTestBase
    {
        public RavenDB_28165(ITestOutputHelper output) : base(output)
        {
        }

        // hasRevisions: the document already has the HasRevisions flag, so the server does not put it again before the revision
        [RavenTheory(RavenTestCategory.Revisions)]
        [RavenData(false, DatabaseMode = RavenDatabaseMode.All)]
        [RavenData(true, DatabaseMode = RavenDatabaseMode.All)]
        public void ForceRevisionCreationFor_MustNotHideAConcurrentChange(Options options, bool hasRevisions)
        {
            using var store = GetDocumentStore(options);
            StoreUser(store, hasRevisions);

            using (var session = store.OpenSession())
            {
                session.Advanced.UseOptimisticConcurrency = true;
                var user = session.Load<User>("users/1");

                // another writer changes the document after this session loaded it
                using (var other = store.OpenSession())
                {
                    other.Load<User>("users/1").Name = "Concurrent";
                    other.SaveChanges();
                }

                session.Advanced.Revisions.ForceRevisionCreationFor(user);
                session.SaveChanges();

                // the session still holds the "Original" data, so this write must fail
                user.Name = "Stale";
                Assert.Throws<ConcurrencyException>(() => session.SaveChanges());
            }

            using (var session = store.OpenSession())
                Assert.Equal("Concurrent", session.Load<User>("users/1").Name);
        }

        [RavenTheory(RavenTestCategory.Revisions)]
        [RavenData(false, DatabaseMode = RavenDatabaseMode.All)]
        [RavenData(true, DatabaseMode = RavenDatabaseMode.All)]
        public void ForceRevisionCreationFor_KeepsTheSessionAbleToWrite(Options options, bool hasRevisions)
        {
            using var store = GetDocumentStore(options);
            StoreUser(store, hasRevisions);

            using (var session = store.OpenSession())
            {
                session.Advanced.UseOptimisticConcurrency = true;
                var user = session.Load<User>("users/1");

                session.Advanced.Revisions.ForceRevisionCreationFor(user);
                session.SaveChanges();

                user.Name = "Updated";
                session.SaveChanges();
            }

            using (var session = store.OpenSession())
                Assert.Equal("Updated", session.Load<User>("users/1").Name);
        }

        private static void StoreUser(IDocumentStore store, bool hasRevisions)
        {
            using (var session = store.OpenSession())
            {
                session.Store(new User { Name = "Original" }, "users/1");
                session.SaveChanges();
            }

            if (hasRevisions == false)
                return;

            using (var session = store.OpenSession())
            {
                session.Advanced.Revisions.ForceRevisionCreationFor("users/1");
                session.SaveChanges();
            }

            // a revision is not created again for the same content
            using (var session = store.OpenSession())
            {
                session.Load<User>("users/1").LastName = "Changed";
                session.SaveChanges();
            }
        }
    }
}
