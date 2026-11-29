using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Security.Cryptography.X509Certificates;
using System.Threading.Tasks;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Conventions;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Client.Documents.Operations.Revisions;
using Raven.Client.Documents.Replication;
using Raven.Client.Documents.Smuggler;
using Raven.Client.Http;
using Raven.Client.ServerWide.Commands;
using Raven.Client.ServerWide.Commands.Cluster;
using Sparrow.Json;
using Sparrow.Server.Utils;
using Raven.Client.Documents.Operations.ETL;
using Raven.Client.Documents.Operations.Replication;
using Raven.Client.Documents.Session;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Client.ServerWide.Sharding;
using Raven.Server;
using Raven.Server.Config;
using Raven.Server.Documents;
using Raven.Server.Documents.Revisions;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Raven.Tests.Core.Utils.Entities;
using Tests.Infrastructure;
using Voron;
using Voron.Data.Tables;
using Xunit;
using static InterversionTests.Revisions.RevisionsInterversionHelpers;
using static Raven.Server.Documents.Schemas.Attachments;
using static Raven.Server.Documents.Schemas.Revisions;
using static Raven.Server.Documents.Schemas.Tombstones;

namespace InterversionTests.Revisions
{
    // RavenDB-27675: the revisions key cleanup lists every conflict revision in the conflict revisions tree and keeps the tree in step.
    public partial class RavenDB_27675
    {
        // A database created on 7.2.6 holds only hashed revision rows, and its record has HashedRevisionPk: this build runs the revisions
        // key cleanup to list its conflict revisions, which leaves every revision as it was, and its revision tombstones are purged
        // on the first tombstone cleaner run.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task CreatedOn726_HashOnlyFromTheFirstLoad_CleanupKeepsEveryRevision()
        {
            var ids = new[] { "users/1", "users/2" };
            var db = GetDatabaseName();
            var node = await GetServerAsync(Released72Version, customSettings: PersistentSettings);
            var before = new Dictionary<string, List<string>>();
            using (var store = await CreatePersistentStoreAsync(node.Url, db))
            {
                await ConfigureUsersRevisionsAsync(store, minToKeep: 100);
                foreach (var id in ids)
                {
                    await WriteVersionsAsync(store, id, clusterWide: false, from: 0, count: 3);
                    before[id] = await RevisionCvsAsync(store, id);
                }
                await store.Maintenance.SendAsync(new DeleteRevisionsOperation(ids[1]));
            }

            await UpgradeServerAsync("current", node);
            using (var store = CreateStore(node.Url, db))
            {
                var database = await DatabaseAtAsync(node.Url, db);
                Assert.True(database.DocumentsStorage.RevisionsStorage.HashedRevisionPk, "the database is hash-only from its first load");
                await WaitForRevisionsKeyCleanupAsync(node.Url, db);

                Assert.Equal(before[ids[0]], await RevisionCvsAsync(store, ids[0]));
                Assert.Empty(await RevisionCvsAsync(store, ids[1]));

                var tombstones = CountRevisionTombstones(database);
                Assert.True(tombstones > 0, $"precondition: the revision deletes on 7.2.6 left revision tombstones, found {tombstones}");
                await database.TombstoneCleaner.ExecuteCleanup();
                tombstones = CountRevisionTombstones(database);
                Assert.True(tombstones == 0, $"the tombstone cleaner purged the revision tombstones, {tombstones} left");
            }
        }

        // 7.2.6 has no conflict revisions tree, so a database created on it holds conflict revisions that nothing lists. Upgraded in
        // place, the revisions key cleanup walks every revision and lists them, and leaves the revisions as they were.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task UpgradedFrom726_ConflictRevisionsListedByTheCleanup()
        {
            const string id = "users/1";
            var db = GetDatabaseName();
            var node = await GetServerAsync(Released72Version, customSettings: PersistentSettings);
            List<string> before;
            using (var store = await CreatePersistentStoreAsync(node.Url, db))
            {
                await ConfigureUsersRevisionsAsync(store, minToKeep: 100);
                await WriteVersionsAsync(store, id, clusterWide: false, from: 0, count: 3);
                await CauseConflictOnHubAsync(new[] { node.Url }, db, id);
                await WriteVersionsAsync(store, id, clusterWide: false, from: 3, count: 2);
                before = await RevisionCvsAsync(store, id);
            }

            await UpgradeServerAsync("current", node);
            using (var store = CreateStore(node.Url, db))
            {
                await WaitForRevisionsKeyCleanupAsync(node.Url, db);
                Assert.Equal(before, await RevisionCvsAsync(store, id));

                var (rows, listed) = ConflictRevisionsOf(node.Url, db, id);
                var expected = rows.Where(r => r.IsConflictRevision).Select(r => r.Etag).OrderBy(e => e).ToList();
                Assert.True(expected.Count > 0, $"precondition: '{id}' has revisions flagged Conflicted or Resolved; rows: {string.Join(" | ", rows)}");

                var actual = (listed ?? new List<long>()).OrderBy(e => e).ToList();
                Assert.True(expected.SequenceEqual(actual),
                    $"'{id}' lists the conflict revisions '{string.Join(", ", actual)}', but its rows flagged Conflicted or Resolved are '{string.Join(", ", expected)}'; rows: {string.Join(" | ", rows)}");
            }
        }

        // The cleanup lists each conflict revision as it walks it, and a document can span many of its batches, so a conflict revision
        // it has already listed can be deleted between its batches. The deleted revision must not stay listed. Flow: on 7.2.6 a document
        // gets conflict revisions and then many more revisions. Upgraded in place, the cleanup runs in small batches and is held once it
        // has passed a conflict revision of that document; that revision is deleted by its change vector, and the cleanup runs to its end.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task ConflictRevisionDeletedBetweenBatches_NotListed()
        {
            const string id = "users/1";
            var db = GetDatabaseName();
            var maxTime = CleanupBatch.MaxTime;
            try
            {
                var node = await GetServerAsync(Released72Version, customSettings: PersistentSettings);
                using (var store = await CreatePersistentStoreAsync(node.Url, db))
                {
                    await ConfigureUsersRevisionsAsync(store, minToKeep: 10_000);
                    await WriteVersionsAsync(store, id, clusterWide: false, from: 0, count: 1);
                    await CauseConflictOnHubAsync(new[] { node.Url }, db, id);
                    await WriteVersionsAsync(store, id, clusterWide: false, from: 1, count: 1000);
                }

                CleanupBatch.MaxTime = TimeSpan.FromMilliseconds(1); // a few rows per batch: the document spans many batches
                await UpgradeServerAsync("current", node);
                var database = await DatabaseAtAsync(node.Url, db);

                var (rows, _) = ConflictRevisionsOf(node.Url, db, id); // a 7.2.6 storage: the walk rewrites no row, so the etags stay
                var deleted = rows.Where(r => r.IsConflictRevision).OrderBy(r => r.Etag).First();

                var inside = await WaitForCleanupInsideDocumentPastAsync(database, id, deleted.Etag);
                CleanupBatch.MaxTime = TimeSpan.Zero; // the cleanup stays inside the document until released
                Assert.True(inside, $"precondition: the cleanup stopped inside '{id}' after passing its conflict revision {deleted}");

                var (_, listed) = ConflictRevisionsOf(node.Url, db, id);
                Assert.True(listed != null && listed.Contains(deleted.Etag), $"precondition: the walk listed the conflict revision {deleted}; listed: {(listed == null ? "nothing" : string.Join(", ", listed))}");

                using (var store = CreateStore(node.Url, db))
                    await store.Maintenance.SendAsync(new DeleteRevisionsOperation(id, new List<string> { deleted.ChangeVector }));

                (rows, _) = ConflictRevisionsOf(node.Url, db, id);
                Assert.True(rows.All(r => r.Etag != deleted.Etag), $"precondition: the revision {deleted} is deleted; rows: {string.Join(" | ", rows)}");
                Assert.True(await WaitForCleanupInsideDocumentPastAsync(database, id, deleted.Etag, timeoutMs: 0),
                    $"precondition: the cleanup is still inside '{id}' when its conflict revision is deleted");

                CleanupBatch.MaxTime = maxTime;
                await WaitForRevisionsKeyCleanupAsync(node.Url, db);

                var (after, listedAfter) = ConflictRevisionsOf(node.Url, db, id);
                var expected = after.Where(r => r.IsConflictRevision).Select(r => r.Etag).OrderBy(e => e).ToList();
                var actual = (listedAfter ?? new List<long>()).OrderBy(e => e).ToList();
                Assert.True(expected.SequenceEqual(actual),
                    $"'{id}' lists the conflict revisions '{string.Join(", ", actual)}', but its rows flagged Conflicted or Resolved are '{string.Join(", ", expected)}'; deleted: {deleted}");
            }
            finally
            {
                CleanupBatch.MaxTime = maxTime;
            }
        }
    }
}
