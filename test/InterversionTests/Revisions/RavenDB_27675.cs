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
    // RavenDB-27675: real-flow reproduction of twin revision rows (a legacy raw-PK row and a hashed row for the same
    // revision) on databases upgraded in place from 6.2, using only client operations against real servers.
    // Not run in parallel: CleanupBatch.MaxTime is static, so a held or shortened cleanup reaches every database in the process.
    [Collection(nameof(RavenDB_27675))]
    public partial class RavenDB_27675 : MixedClusterTestBase
    {
        public RavenDB_27675(ITestOutputHelper output) : base(output)
        {
        }

        // ---- one server, created on 6.2 and upgraded in place ----

        // The cleanup decides from revision tombstones, so the tombstone cleaner must purge none until it is done, and all of them
        // after. Flow: on 6.2 a document's revisions are deleted; upgraded in place with the cleanup held, another document's are
        // deleted; the tombstone cleaner runs while held, then again after the cleanup. Control: a database created by this build
        // purges them on the same run.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task UpgradedFrom62_TombstoneCleanerKeepsRevisionTombstonesUntilTheCleanupIsDone()
        {
            var db = GetDatabaseName();
            var node = await GetServerAsync(Server62Version, customSettings: PersistentSettings);
            using (var store = await CreatePersistentStoreAsync(node.Url, db))
            {
                await ConfigureUsersRevisionsAsync(store, minToKeep: 100);
                await WriteVersionsAsync(store, "users/on-62", clusterWide: false, from: 0, count: 3);
                await store.Maintenance.SendAsync(new DeleteRevisionsOperation("users/on-62"));
            }

            using (var hold = HoldRevisionsKeyCleanup()) // no batch makes progress until released
            {
                await UpgradeServerAsync("current", node);
                using (var store = CreateStore(node.Url, db))
                {
                    await WriteVersionsAsync(store, "users/on-current", clusterWide: false, from: 0, count: 3);
                    await store.Maintenance.SendAsync(new DeleteRevisionsOperation("users/on-current"));

                    // ---- the tombstone cleaner runs while the cleanup is held ----
                    var database = await DatabaseAtAsync(node.Url, db);
                    var under62KeysHeld = CountRevisionTombstones(node.Url, db, new[] { "users/on-62" }, legacyOnly: true);
                    var held = CountRevisionTombstones(database);
                    Assert.True(database.DocumentsStorage.RevisionsStorage.HashedRevisionPk == false && under62KeysHeld == 3 && held >= 6,
                        $"precondition: while the cleanup is held the database is not hash-only and keeps the revision tombstones, {under62KeysHeld} under 6.2 keys, {held} in all");
                    await database.TombstoneCleaner.ExecuteCleanup();
                    var afterHeldRun = CountRevisionTombstones(database);
                    Assert.True(afterHeldRun == held, $"the tombstone cleaner purged revision tombstones before the cleanup was done, {held} before, {afterHeldRun} after");

                    // ---- release: once the cleanup is done the tombstone cleaner purges them ----
                    hold.Release();
                    await WaitForRevisionsKeyCleanupAsync(node.Url, db);
                    var under62Keys = CountRevisionTombstones(node.Url, db, new[] { "users/on-62" }, legacyOnly: true);
                    Assert.True(under62Keys == 0, $"walk 2 moved the 6.2 revision tombstones to their hashed keys, {under62Keys} left");
                    var before = CountRevisionTombstones(database);
                    Assert.True(before == held, $"precondition: the cleanup kept every revision tombstone, {held} while held, {before} after");
                    await database.TombstoneCleaner.ExecuteCleanup();
                    var after = CountRevisionTombstones(database);
                    Assert.True(after == 0, $"once the storage has HashedRevisionPk the tombstone cleaner purges the revision tombstones, before {before}, after {after}");
                }
            }

            using (var store = GetDocumentStore())
            {
                await ConfigureUsersRevisionsAsync(store, minToKeep: 100);
                await WriteVersionsAsync(store, "users/on-current", clusterWide: false, from: 0, count: 3);
                await store.Maintenance.SendAsync(new DeleteRevisionsOperation("users/on-current"));

                // the upgraded server is node A too, so look the database up on the store's own server
                var database = await Server.ServerStore.DatabasesLandlord.TryGetOrCreateResourceStore(store.Database);
                Assert.True(database.DocumentsStorage.RevisionsStorage.HashedRevisionPk, "control: a database created by this build is hash-only from its first load");
                var before = CountRevisionTombstones(database);
                await database.TombstoneCleaner.ExecuteCleanup();
                var after = CountRevisionTombstones(database);
                Assert.True(before > 0 && after == 0, $"control: a database created by this build purges its revision tombstones, before {before}, after {after}");
            }
        }

        // Deleting the revisions of a document that also has an attachment tombstone must delete them all, 6.2 rows included.
        // Flow: cluster-wide revisions on 6.2; upgraded in place with the cleanup held; an attachment added and deleted; all
        // revisions deleted while held; then the cleanup runs.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Attachments | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task UpgradedFrom62_DocumentHasAttachmentTombstone_DeleteRevisions_DeletesThem()
        {
            const string id = "users/cluster-tx";
            var db = GetDatabaseName();
            var node = await GetServerAsync(Server62Version, customSettings: PersistentSettings);
            using (var store = await CreatePersistentStoreAsync(node.Url, db))
            {
                await ConfigureUsersRevisionsAsync(store, minToKeep: 100);
                await WriteVersionsAsync(store, id, clusterWide: true, from: 0, count: 3);
            }

            using (var hold = HoldRevisionsKeyCleanup()) // no batch makes progress until released
            {
                await UpgradeServerAsync("current", node);
                using (var store = CreateStore(node.Url, db))
                {
                    await AddAttachmentAsync(store, id);
                    using (var s = store.OpenAsyncSession())
                    {
                        s.Advanced.Attachments.Delete(id, "a.txt");
                        await s.SaveChangesAsync();
                    }

                    var database = await DatabaseAtAsync(node.Url, db);
                    var rowsUnder62Keys = RevisionRowsUnder62Keys(node.Url, db, id).Count;
                    var attachmentTombstones = CountAttachmentTombstones(database);
                    Assert.True(rowsUnder62Keys == 3 && attachmentTombstones > 0,
                        $"precondition: while the cleanup is held the document has its 3 revisions from 6.2 under 6.2 keys and an attachment tombstone, has {rowsUnder62Keys} and {attachmentTombstones}");

                    await store.Maintenance.SendAsync(new DeleteRevisionsOperation(id));

                    var left = await RevisionCvsAsync(store, id);
                    Assert.True(left.Count == 0, $"while the cleanup is held, {left.Count} revisions left after deleting all: '{string.Join("', '", left)}'");
                    AssertRowsMatchCount(node.Url, db, new[] { id });

                    hold.Release();
                    await WaitForRevisionsKeyCleanupAsync(node.Url, db);
                    left = await RevisionCvsAsync(store, id);
                    Assert.True(left.Count == 0, $"after the cleanup, {left.Count} revisions are back: '{string.Join("', '", left)}'");
                    AssertRowsMatchCount(node.Url, db, new[] { id });
                }
            }
        }

        // An upgraded database runs the revisions key cleanup to its end and stops (LastRawEtag is the last etag written on 6.2, and
        // each walk clears its state), and compacting it then keeps every revision, revision attachment and tombstone, and keeps the
        // storage hashed. Flow: on 6.2, regular and cluster-wide revisions, revisions with an attachment, and a document whose
        // revisions (with the attachment) are deleted; upgraded in place; the cleanup runs to its end; the database is compacted.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Attachments | RavenTestCategory.Voron | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task UpgradedFrom62_CompactedAfterTheCleanup_RevisionsAttachmentsAndTombstonesStay()
        {
            const string withAttachment = "users/with-attachment";
            const string deleted = "users/deleted";
            var ids = new[] { "users/regular", "users/cluster-tx", withAttachment };
            var db = GetDatabaseName();
            var node = await GetServerAsync(Server62Version, customSettings: PersistentSettings);
            long lastEtagOn62;
            using (var store = await CreatePersistentStoreAsync(node.Url, db))
            {
                await ConfigureUsersRevisionsAsync(store, minToKeep: 100);
                await WriteVersionsAsync(store, ids[0], clusterWide: false, from: 0, count: 3);
                await WriteVersionsAsync(store, ids[1], clusterWide: true, from: 0, count: 3);
                foreach (var id in new[] { withAttachment, deleted })
                {
                    await WriteVersionsAsync(store, id, clusterWide: false, from: 0, count: 1);
                    await AddAttachmentAsync(store, id);
                    await WriteVersionsAsync(store, id, clusterWide: false, from: 1, count: 2);
                }
                await store.Maintenance.SendAsync(new DeleteRevisionsOperation(deleted));
                lastEtagOn62 = (await store.Maintenance.SendAsync(new GetStatisticsOperation())).LastDatabaseEtag ?? 0;
                Assert.True(lastEtagOn62 > 0, "precondition: the 6.2 statistics give the database's last etag");
            }

            await UpgradeServerAsync("current", node);
            using (var store = CreateStore(node.Url, db))
            {
                await WaitForRevisionsKeyCleanupAsync(node.Url, db);
                var database = await DatabaseAtAsync(node.Url, db);
                Assert.Equal(lastEtagOn62, ReadKeyCleanerState(database, out _, out _).LastRawEtag);
                Assert.False(KeyCleanerWalkStateLeft(database), "each walk clears its part of the state when it ends");

                var listed = new Dictionary<string, List<string>>();
                foreach (var id in ids)
                    listed[id] = await RevisionCvsAsync(store, id);
                var withAttachmentCvs = new List<string>();
                foreach (var cv in listed[withAttachment])
                {
                    if (await HasRevisionAttachmentAsync(store, withAttachment, cv))
                        withAttachmentCvs.Add(cv);
                }

                var revisionTombstones = CountRevisionTombstones(database);
                var attachmentTombstones = CountAttachmentTombstones(database);
                var before = await store.Maintenance.SendAsync(new GetStatisticsOperation());
                Assert.True(withAttachmentCvs.Count >= 2 && revisionTombstones > 0 && attachmentTombstones > 0,
                    $"precondition: revisions with the attachment {withAttachmentCvs.Count}, revision tombstones {revisionTombstones}, attachment tombstones {attachmentTombstones}");

                var operation = await store.Maintenance.Server.SendAsync(new CompactDatabaseOperation(new CompactSettings { DatabaseName = db, Documents = true }));
                await operation.WaitForCompletionAsync(TimeSpan.FromMinutes(2));

                database = await DatabaseAtAsync(node.Url, db);
                ReadKeyCleanerState(database, out var allRowsHashed, out _);
                var after = await store.Maintenance.SendAsync(new GetStatisticsOperation());
                var failures = new List<string>();
                if (allRowsHashed == false || database.DocumentsStorage.RevisionsStorage.HashedRevisionPk == false)
                    failures.Add($"the compacted storage lost HashedRevisionPk: stored {allRowsHashed}, loaded {database.DocumentsStorage.RevisionsStorage.HashedRevisionPk}");
                foreach (var id in ids)
                {
                    var now = await RevisionCvsAsync(store, id);
                    if (now.Count != listed[id].Count || now.Except(listed[id]).Any())
                        failures.Add($"'{id}': listed before '{string.Join("', '", listed[id])}', after '{string.Join("', '", now)}'");
                    foreach (var cv in listed[id])
                    {
                        using var s = store.OpenAsyncSession();
                        if (await s.Advanced.Revisions.GetAsync<User>(cv) == null)
                            failures.Add($"'{id}': revision '{cv}' not found by its change vector");
                    }
                }
                foreach (var cv in withAttachmentCvs)
                {
                    if (await HasRevisionAttachmentAsync(store, withAttachment, cv) == false)
                        failures.Add($"revision '{cv}' no longer exposes its attachment");
                }
                if (CountRevisionTombstones(database) != revisionTombstones)
                    failures.Add($"revision tombstones before {revisionTombstones}, after {CountRevisionTombstones(database)}");
                if (CountAttachmentTombstones(database) != attachmentTombstones)
                    failures.Add($"attachment tombstones before {attachmentTombstones}, after {CountAttachmentTombstones(database)}");
                if (after.CountOfRevisionDocuments != before.CountOfRevisionDocuments || after.CountOfAttachments != before.CountOfAttachments)
                    failures.Add($"revisions {before.CountOfRevisionDocuments} -> {after.CountOfRevisionDocuments}, attachments {before.CountOfAttachments} -> {after.CountOfAttachments}");

                Assert.True(failures.Count == 0, string.Join("; ", failures));
                AssertRowsMatchCount(node.Url, db, ids);
            }
        }

        // A document's revision attachments that take many batches to move: each batch continues after the last row the one before
        // moved (kept in the stored key), and every revision keeps its attachments. Flow: on 6.2 a document gets 10 attachments and
        // 30 more versions and keeps its newest 10 (100 revision attachment rows, 200 attachment tombstones); upgraded in place with
        // a batch time limit of 1 ms.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Attachments | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task UpgradedFrom62_AttachmentMoveSpansBatches_EveryRevisionKeepsItsAttachment()
        {
            const string id = "users/with-attachment";
            var db = GetDatabaseName();
            var node = await GetServerAsync(Server62Version, customSettings: PersistentSettings);
            var withAttachment = new List<string>();
            using (var store = await CreatePersistentStoreAsync(node.Url, db))
            {
                await ConfigureUsersRevisionsAsync(store, minToKeep: 100);
                await WriteVersionsAsync(store, id, clusterWide: false, from: 0, count: 1);
                using (var s = store.OpenAsyncSession())
                {
                    s.Advanced.Attachments.Store(id, "a.txt", new MemoryStream(new byte[] { 1, 2, 3 }), "text/plain");
                    for (var i = 1; i < 10; i++)
                        s.Advanced.Attachments.Store(id, $"b{i}.txt", new MemoryStream(new byte[] { (byte)i }), "text/plain");
                    await s.SaveChangesAsync();
                }
                await WriteVersionsAsync(store, id, clusterWide: false, from: 1, count: 30);
                await PruneUsersRevisionsAsync(store, minToKeep: 10);

                foreach (var cv in await RevisionCvsAsync(store, id))
                {
                    if (await HasRevisionAttachmentAsync(store, id, cv))
                        withAttachment.Add(cv);
                }
                Assert.True(withAttachment.Count == 10, $"precondition: the 10 kept revisions expose the attachment on 6.2, {withAttachment.Count} do");
            }

            var maxTime = CleanupBatch.MaxTime;
            CleanupBatch.MaxTime = TimeSpan.FromMilliseconds(1);
            try
            {
                await UpgradeServerAsync("current", node);
                var stoppedOnASegment = await WatchForAttachmentResumeAsync(node.Url, db);
                await WaitForRevisionsKeyCleanupAsync(node.Url, db);

                using (var store = CreateStore(node.Url, db))
                {
                    var failures = new List<string>();
                    if (stoppedOnASegment == false)
                        failures.Add("precondition: no batch stopped inside the document's revision attachments");
                    foreach (var cv in withAttachment)
                    {
                        if (await HasRevisionAttachmentAsync(store, id, cv) == false)
                            failures.Add($"revision '{cv}' no longer exposes its attachment");
                    }
                    foreach (var row in RevisionAttachmentRowsUnder62Keys(node.Url, db, new[] { id }))
                        failures.Add($"left under a 6.2 key: {row}");

                    var database = await DatabaseAtAsync(node.Url, db);
                    if (KeyCleanerWalkStateLeft(database))
                        failures.Add("the cleanup left its walk state behind");

                    Assert.True(failures.Count == 0, string.Join("; ", failures));
                }
            }
            finally
            {
                CleanupBatch.MaxTime = maxTime;
            }
        }

        // A document's revision attachments that are already hashed: nothing moves, but passing them counts against the batch's time
        // limit, so a batch stops among them and the next one continues after the last row passed. Flow: a database created on 6.2 moves
        // to 7.2.6, where a document with an attachment gets 20,000 more versions (20,001 hashed revision attachment rows); upgraded in
        // place with a batch time limit of 1 ms.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Attachments | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task UpgradedFrom62Via726_HashedAttachmentScanSpansBatches_EveryRevisionKeepsItsAttachment()
        {
            const string id = "users/with-attachment";
            var db = GetDatabaseName();
            var node = await GetServerAsync(Server62Version, customSettings: PersistentSettings);
            using (var store = await CreatePersistentStoreAsync(node.Url, db))
            {
                await ConfigureUsersRevisionsAsync(store, minToKeep: 1_000_000);
                await WriteVersionsAsync(store, "users/on-62", clusterWide: false, from: 0, count: 3);
            }

            await UpgradeServerAsync(Released72Version, node);
            List<string> newest;
            using (var store = CreateStore(node.Url, db))
            {
                await AddAttachmentAsync(store, id, createAs: "first");
                using (var bulk = store.BulkInsert())
                {
                    for (var i = 0; i < 20_000; i++)
                        await bulk.StoreAsync(new User { Name = "v" + i }, id);
                }

                newest = await RevisionCvsAsync(store, id);
                foreach (var cv in newest)
                    Assert.True(await HasRevisionAttachmentAsync(store, id, cv), $"precondition: revision '{cv}' exposes the attachment on 7.2.6");
            }

            var maxTime = CleanupBatch.MaxTime;
            CleanupBatch.MaxTime = TimeSpan.FromMilliseconds(1);
            try
            {
                await UpgradeServerAsync("current", node);
                var stoppedOnASegment = await WatchForAttachmentResumeAsync(node.Url, db);
                await WaitForRevisionsKeyCleanupAsync(node.Url, db);

                using (var store = CreateStore(node.Url, db))
                {
                    var failures = new List<string>();
                    if (stoppedOnASegment == false)
                        failures.Add("no batch stopped among the document's hashed revision attachments: one batch passed all of them");
                    foreach (var cv in newest)
                    {
                        if (await HasRevisionAttachmentAsync(store, id, cv) == false)
                            failures.Add($"revision '{cv}' no longer exposes its attachment");
                    }

                    var database = await DatabaseAtAsync(node.Url, db);
                    if (KeyCleanerWalkStateLeft(database))
                        failures.Add("the cleanup left its walk state behind");

                    Assert.True(failures.Count == 0, string.Join("; ", failures));
                }
            }
            finally
            {
                CleanupBatch.MaxTime = maxTime;
            }
        }

        // 4.2.116+, 5.1.10+, 5.2.2+, 5.3 and 5.4 up to 5.4.109 delete a document's revisions count key after a limited delete of
        // its revisions (MinimumRevisionsToKeep = 0 with MaximumRevisionsToDeleteUponDocumentUpdate), so the revisions left have no
        // count entry. The cleanup picks documents from the revisions table, so it still moves those rows to hashed keys, and
        // saves then succeed. The count is not rebuilt, so it stays low and the saves prune nothing yet (3 saves with Users
        // keeping 2 leave 5 revisions).
        // Flow: on 5.4.109 a document gets 5 revisions; Users then keep 0 and delete at most 2 per update; one more update; Users
        // keep 2; the database is upgraded in place; after the cleanup the document is saved 3 times.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task UpgradedFrom54_RevisionsLeftWithoutCount_MovedToHashedKeys_SaveSucceeds()
        {
            const string id = "users/limited-delete";
            const string lastVersionThatDropsTheCount = "5.4.109";
            var db = GetDatabaseName();
            var node = await GetServerAsync(lastVersionThatDropsTheCount, customSettings: PersistentSettings);
            List<string> leftOn54;
            using (var store = await CreatePersistentStoreAsync(node.Url, db))
            {
                await ConfigureUsersRevisionsAsync(store, minToKeep: 100);
                await WriteVersionsAsync(store, id, clusterWide: false, from: 0, count: 5);
                await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration
                {
                    Default = new RevisionsCollectionConfiguration { MinimumRevisionsToKeep = 100 },
                    Collections = new Dictionary<string, RevisionsCollectionConfiguration>
                    {
                        ["Users"] = new RevisionsCollectionConfiguration { MinimumRevisionsToKeep = 0, MaximumRevisionsToDeleteUponDocumentUpdate = 2 }
                    }
                }));
                await WriteVersionsAsync(store, id, clusterWide: false, from: 5, count: 1);

                leftOn54 = await RevisionCvsAsync(store, id);
                Assert.True(leftOn54.Count == 3, $"precondition: {lastVersionThatDropsTheCount} deleted 2 of the 5 revisions, it lists {leftOn54.Count}");

                await ConfigureUsersRevisionsAsync(store, minToKeep: 2);
            }

            await UpgradeServerAsync("current", node);
            using (var store = CreateStore(node.Url, db))
            {
                await WaitForRevisionsKeyCleanupAsync(node.Url, db);

                var failures = new List<string>();
                foreach (var cv in RevisionRowsUnder62Keys(node.Url, db, id))
                    failures.Add($"revision '{cv}' is still under its old key");
                foreach (var cv in leftOn54)
                {
                    using var s = store.OpenAsyncSession();
                    if (await s.Advanced.Revisions.GetAsync<User>(cv) == null)
                        failures.Add($"revision '{cv}' is listed but not found by its change vector");
                }
                Assert.True(failures.Count == 0, string.Join("; ", failures));

                // ---- saves ----
                await WriteVersionsAsync(store, id, clusterWide: false, from: 6, count: 3);

                foreach (var cv in await RevisionCvsAsync(store, id))
                {
                    using var s = store.OpenAsyncSession();
                    if (await s.Advanced.Revisions.GetAsync<User>(cv) == null)
                        failures.Add($"after the saves, revision '{cv}' is listed but not found by its change vector");
                }
                Assert.True(failures.Count == 0, string.Join("; ", failures));
            }
        }

        // Until the cleanup has moved them, revisions, revision attachments and revision tombstones are read under their 6.2 keys.
        // While the cleanup is held (no batch makes progress): every kept revision is listed, found by its change vector, and has
        // the attachment exactly when it had it on 6.2; importing the export taken on 6.2 before the prune brings back no pruned
        // revision (its revision tombstone is a 6.2 row) and adds no twin of a kept one. Once released, the same holds and no 6.2
        // row is left. Flow: on 6.2.9 users/held-0..4 get 3 versions each, users/held-0 first with an attachment that is then
        // deleted; the revisions are exported; Users keep 2, enforced; the database is upgraded in place with the cleanup held;
        // Users keep 100 (so an import prunes nothing); the export is imported, held and again after the cleanup.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Attachments | RavenTestCategory.Smuggler | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task UpgradedFrom62_CleanupHeld_62RowsReadInPlace_ImportBringsNoPrunedRevisionBack()
        {
            const string withAttachment = "users/held-0";
            var ids = new List<string>();
            for (var i = 0; i < 5; i++)
                ids.Add($"users/held-{i}");
            var db = GetDatabaseName();
            var file = Path.Combine(NewDataPath(forceCreateDir: true), "export-62.ravendbdump");
            var node = await GetServerAsync(Server62Version, customSettings: PersistentSettings);

            var kept = new Dictionary<string, List<string>>();
            List<string> hadAttachment;
            long revisionsOn62 = 0;
            using (var store = await CreatePersistentStoreAsync(node.Url, db))
            {
                await ConfigureUsersRevisionsAsync(store, minToKeep: 100);
                await AddAttachmentAsync(store, withAttachment, createAs: "with-attachment");
                foreach (var id in ids)
                    await WriteVersionsAsync(store, id, clusterWide: false, from: 0, count: 3);
                using (var s = store.OpenAsyncSession())
                {
                    s.Advanced.Attachments.Delete(withAttachment, "a.txt");
                    await s.SaveChangesAsync();
                }

                foreach (var id in ids)
                    revisionsOn62 += (await RevisionCvsAsync(store, id)).Count;
                await ExportRevisionsAsync(node.Url, db, file);
                await PruneUsersRevisionsAsync(store, minToKeep: 2);

                foreach (var id in ids)
                    kept[id] = await RevisionCvsAsync(store, id);
                hadAttachment = await RevisionsWithAttachmentAsync(store, withAttachment);
                Assert.True(hadAttachment.Count == 1, $"precondition: one kept revision of '{withAttachment}' has its attachment on 6.2, found {hadAttachment.Count}");
            }

            using (var hold = HoldRevisionsKeyCleanup()) // no batch makes progress until released
            {
                await UpgradeServerAsync("current", node);

                using (var store = CreateStore(node.Url, db))
                {
                    var database = await DatabaseAtAsync(node.Url, db);
                    var rowsUnder62Keys = 0;
                    foreach (var id in ids)
                        rowsUnder62Keys += RevisionRowsUnder62Keys(node.Url, db, id).Count;
                    var tombstonesUnder62Keys = CountRevisionTombstones(node.Url, db, ids, legacyOnly: true);
                    Assert.True(database.DocumentsStorage.RevisionsStorage.HashedRevisionPk == false && rowsUnder62Keys == 2 * ids.Count && tombstonesUnder62Keys > 0,
                        $"precondition: while the cleanup is held the revisions and revision tombstones are 6.2 rows ({rowsUnder62Keys} revision rows, {tombstonesUnder62Keys} revision tombstones)");

                    var failures = new List<string>();
                    await CollectRevisionsReadableAsync(store, kept, withAttachment, hadAttachment, "while the cleanup is held", failures);
                    Assert.True(failures.Count == 0, string.Join("; ", failures));

                    // ---- import the 6.2 export while the cleanup is held ----
                    await ConfigureUsersRevisionsAsync(store, minToKeep: 100);
                    var imported = await ImportRevisionsAsync(node.Url, db, file);
                    Assert.True(imported == revisionsOn62, $"precondition: the import read every revision exported on 6.2, {revisionsOn62} exported, {imported} read");

                    var tombstonesAfterImport = CountRevisionTombstones(node.Url, db, ids, legacyOnly: true);
                    Assert.True(tombstonesAfterImport == tombstonesUnder62Keys,
                        $"precondition: the revision tombstones were still 6.2 rows during the import, {tombstonesUnder62Keys} before, {tombstonesAfterImport} after");
                    await CollectRevisionsReadableAsync(store, kept, withAttachment, hadAttachment, "after importing the 6.2 export while the cleanup is held", failures);
                    foreach (var twin in TwinRevisionRows(node.Url, db, ids))
                        failures.Add($"while the cleanup is held, twin: {twin}");
                    Assert.True(failures.Count == 0, string.Join("; ", failures));
                    AssertRowsMatchCount(node.Url, db, ids);

                    // ---- release ----
                    hold.Release();
                    await WaitForRevisionsKeyCleanupAsync(node.Url, db);
                    foreach (var id in ids)
                    {
                        foreach (var cv in RevisionRowsUnder62Keys(node.Url, db, id))
                            failures.Add($"revision '{cv}' of '{id}' is still under its 6.2 key");
                    }
                    foreach (var row in RevisionAttachmentRowsUnder62Keys(node.Url, db, ids))
                        failures.Add($"revision attachment row still under its 6.2 key: {row}");
                    var tombstonesLeft = CountRevisionTombstones(node.Url, db, ids, legacyOnly: true);
                    if (tombstonesLeft != 0)
                        failures.Add($"{tombstonesLeft} revision tombstones are still 6.2 rows after the cleanup");
                    await CollectRevisionsReadableAsync(store, kept, withAttachment, hadAttachment, "after the cleanup", failures);
                    Assert.True(failures.Count == 0, string.Join("; ", failures));

                    imported = await ImportRevisionsAsync(node.Url, db, file);
                    Assert.True(imported == revisionsOn62, $"precondition: the second import read every revision exported on 6.2, {revisionsOn62} exported, {imported} read");
                    await CollectRevisionsReadableAsync(store, kept, withAttachment, hadAttachment, "after importing the 6.2 export again after the cleanup", failures);
                    foreach (var twin in TwinRevisionRows(node.Url, db, ids))
                        failures.Add($"after the cleanup, twin: {twin}");
                    Assert.True(failures.Count == 0, string.Join("; ", failures));
                    AssertRowsMatchCount(node.Url, db, ids);
                }
            }
        }

        // ---- servers created on 6.2 and upgraded in place, replicating throughout ----

        // A new node's revision tombstones carry the other form; the old nodes, which do not prune replicated updates themselves,
        // must still delete their 6.2 rows. Flow: a 2-node 6.2 cluster is upgraded in place with the cleanup held and gains a node
        // (hash-only from its first load); the Users limit is lowered and the documents are updated on the new node; node A
        // deletes its 6.2 rows while held; then the cleanup runs. users/regular is the control.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task ClusterUpgradedFrom62_NewNodePrunes_OldNodesDeleteTheir62Revisions()
        {
            var db = GetDatabaseName();
            var docs = new[] { ("users/regular", false), ("users/cluster-tx", true) };
            var ids = new[] { "users/regular", "users/cluster-tx" };

            var cluster = await CreateCluster(new[] { Server62Version, Server62Version }, customSettings: PersistentSettings);
            var (nodeA, nodeB) = (cluster[0], cluster[1]);

            // ---- on 6.2: 5 versions of each document, revisions kept ----
            using (var storeA = CreateStore(nodeA.Url, db))
            {
                await storeA.Maintenance.Server.SendAsync(new CreateDatabaseOperation(PersistentRecord(db), replicationFactor: 2));
                await ConfigureUsersRevisionsAsync(storeA, minToKeep: 100);
                foreach (var (id, clusterWide) in docs)
                    await WriteVersionsAsync(storeA, id, clusterWide, from: 0, count: 5);
            }
            using (var storeB = CreateStore(nodeB.Url, db))
            {
                foreach (var id in ids)
                    await WaitForDocumentNameAsync(storeB, id, "v4");
            }

            using (var hold = HoldRevisionsKeyCleanup()) // no batch makes progress until released
            {
                // ---- in-place upgrade; a new node joins and gets the database ----
                await UpgradeServerAsync("current", nodeA);
                await UpgradeServerAsync("current", nodeB);

                var nodeC = GetNewServer(new ServerCreationOptions { RunInMemory = false });
                await AddClusterNodeAsync(new[] { nodeA.Url, nodeB.Url }, nodeC.WebUrl);

                var oldRevisions = new Dictionary<string, List<string>>();
                using (var storeA = CreateStore(nodeA.Url, db))
                using (var storeC = CreateStore(nodeC.WebUrl, db))
                {
                    await storeA.Maintenance.Server.SendAsync(new AddDatabaseNodeOperation(db));
                    foreach (var id in ids)
                    {
                        await WaitForDocumentNameAsync(storeC, id, "v4", timeoutMs: 60_000);
                        oldRevisions[id] = await RevisionCvsAsync(storeA, id);
                    }
                    await WaitForRevisionCountAsync(nodeC.WebUrl, db, ids, expected: 5);

                    var rowsUnder62Keys = 0;
                    foreach (var id in ids)
                        rowsUnder62Keys += RevisionRowsUnder62Keys(nodeA.Url, db, id).Count;
                    Assert.True(rowsUnder62Keys == 10, $"precondition: while the cleanup is held node A keeps its 10 revisions under 6.2 keys, has {rowsUnder62Keys}");

                    // ---- the new node prunes: lower limit, then regular updates on node C ----
                    await ConfigureUsersRevisionsAsync(storeC, minToKeep: 2);
                    foreach (var id in ids)
                        await WriteVersionsAsync(storeC, id, clusterWide: false, from: 5, count: 2);
                    foreach (var id in ids)
                        await WaitForDocumentNameAsync(storeA, id, "v6", timeoutMs: 60_000);
                    await WaitForRevisionCountAsync(nodeC.WebUrl, db, ids, expected: 2);
                    await WriteMarkerAndWaitAsync(storeC, storeA, "after-prune"); // written after the revision tombstones, so it reaches node A after them
                }

                var left = RevisionsWithIdentityOf(nodeA.Url, db, oldRevisions);
                Assert.True(left.Count == 0, $"while the cleanup is held, revisions pruned on the new node are still on node A: {string.Join("; ", left)}");
                AssertRowsMatchCount(nodeA.Url, db, ids);

                hold.Release();
                await WaitForRevisionsKeyCleanupAsync(nodeA.Url, db);
                left = RevisionsWithIdentityOf(nodeA.Url, db, oldRevisions);
                Assert.True(left.Count == 0, $"after the cleanup, revisions pruned on the new node are back on node A: {string.Join("; ", left)}");
                AssertRowsMatchCount(nodeA.Url, db, ids);
            }
        }

        // ---- a 6.2 hub cluster and sink; while the sink is down the hub task moves to a new hub node, which sends everything again ----

        // A 6.2 sink matches by exact text, so a re-send in another form adds a second row for each kept revision and brings
        // pruned ones back. Flow: a 6.2 hub cluster and sink; the sink prunes; while it is down the hub is upgraded, gains a node
        // and the task moves to it; the sink comes back still on 6.2. users/regular is the control.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task PullReplication_HubUpgradedFirst_Sink62_ResendAddsNoTwinsAndNothingComesBack()
        {
            var docs = new[] { ("users/regular", false), ("users/cluster-tx", true) };
            var chain = await SetupHubClusterAndSinkOn62Async();
            var kept = new Dictionary<string, List<string>>();
            using (var hubStore = CreateStore(chain.HubA.Url, chain.HubDb))
            using (var sinkStore = CreateStore(chain.Sink.Url, chain.SinkDb))
            {
                foreach (var (id, clusterWide) in docs)
                    await WriteVersionsAsync(hubStore, id, clusterWide, from: 0, count: 5);
                foreach (var (id, _) in docs)
                    await WaitForDocumentNameAsync(sinkStore, id, "v4");

                await PruneUsersRevisionsAsync(sinkStore, minToKeep: 2);
                foreach (var (id, _) in docs)
                {
                    kept[id] = await RevisionCvsAsync(sinkStore, id);
                }
            }

            await MoveHubTaskToNewNodeWhileSinkIsDownAsync(chain, sinkVersion: Server62Version);

            using (var sinkStore = CreateStore(chain.Sink.Url, chain.SinkDb))
            {
                var failures = new List<string>();
                foreach (var (id, _) in docs)
                {
                    var now = await RevisionCvsAsync(sinkStore, id);
                    if (now.Count != kept[id].Count)
                        failures.Add($"'{id}': the 6.2 sink kept {kept[id].Count} revisions, has {now.Count} after the re-send");
                }
                Assert.True(failures.Count == 0, string.Join("; ", failures));
            }
        }

        // The production failure caused by a hub on this build: its re-send to a 7.2.6 sink must add no rows, and the sink must
        // still delete old revisions. Flow: a 6.2 hub cluster and sink; while the sink is down it moves to 7.2.6 and the hub to
        // current with a new node that takes the task; the sink then writes with a lower cap. users/regular is the control.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task PullReplication_HubOnCurrent_SinkOn726_ResendAddsNoRows_OldRevisionsStillDeleted()
        {
            var docs = new[] { ("users/regular", false), ("users/cluster-tx", true) };
            var chain = await SetupHubClusterAndSinkOn62Async();
            var before = new Dictionary<string, List<string>>();
            using (var hubStore = CreateStore(chain.HubA.Url, chain.HubDb))
            using (var sinkStore = CreateStore(chain.Sink.Url, chain.SinkDb))
            {
                foreach (var (id, clusterWide) in docs)
                    await WriteVersionsAsync(hubStore, id, clusterWide, from: 0, count: 5);
                foreach (var (id, _) in docs)
                    await WaitForDocumentNameAsync(sinkStore, id, "v4");
                foreach (var (id, _) in docs)
                {
                    before[id] = await RevisionCvsAsync(sinkStore, id);
                }
            }

            await MoveHubTaskToNewNodeWhileSinkIsDownAsync(chain, sinkVersion: Released72Version);

            using (var sinkStore = CreateStore(chain.Sink.Url, chain.SinkDb))
            {
                var failures = new List<string>();
                foreach (var (id, _) in docs)
                {
                    var now = await RevisionCvsAsync(sinkStore, id);
                    if (now.Count != before[id].Count)
                        failures.Add($"'{id}': the 7.2.6 sink had {before[id].Count} revisions, has {now.Count} after the re-send");
                }

                // ---- the 7.2.6 sink deletes old revisions ----
                await ConfigureUsersRevisionsAsync(sinkStore, minToKeep: 2);
                foreach (var (id, _) in docs)
                {
                    try
                    {
                        await WriteVersionsAsync(sinkStore, id, clusterWide: false, from: 100, count: 1);
                    }
                    catch (Exception e)
                    {
                        failures.Add($"'{id}': a write on the 7.2.6 sink failed while deleting old revisions: {e.Message.Split('\n')[0]}");
                        continue;
                    }
                    var kept = await RevisionCvsAsync(sinkStore, id);
                    if (kept.Count != 2)
                        failures.Add($"'{id}': the 7.2.6 sink keeps {kept.Count} revisions after deleting old ones, expected 2: '{string.Join("', '", kept)}'");
                }
                Assert.True(failures.Count == 0, string.Join("; ", failures));
            }
        }

        // ---- a 6.2 sink fed by a hub on this build ----

        // A 6.2 sink matches revisions by exact text, so a hub that sends a revision in one form and its tombstone in another
        // leaves the revision there. Flow: a hub born on current pulls to a 6.2 sink, then deletes its revisions. users/regular
        // is the control.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task PullReplication_Sink62_HubDeletesRevisions_SinkDeletesThem()
        {
            var hubDb = GetDatabaseName() + "-hub";
            var sinkDb = GetDatabaseName() + "-sink";
            var docs = new[] { ("users/regular", false), ("users/cluster-tx", true) };

            var hubUrl = GetNewServer(new ServerCreationOptions { RunInMemory = false }).WebUrl;
            var sinkNode = await GetServerAsync(Server62Version, customSettings: PersistentSettings);

            using (var hubStore = await CreatePersistentStoreAsync(hubUrl, hubDb))
            using (var sinkStore = await CreatePersistentStoreAsync(sinkNode.Url, sinkDb))
            {
                await ConfigureUsersRevisionsAsync(hubStore, minToKeep: 100);
                await ConfigureUsersRevisionsAsync(sinkStore, minToKeep: 100);
                await SetupHubToSinkAsync(hubStore, sinkStore);

                foreach (var (id, clusterWide) in docs)
                    await WriteVersionsAsync(hubStore, id, clusterWide, from: 0, count: 5);
                foreach (var (id, _) in docs)
                    await WaitForDocumentNameAsync(sinkStore, id, "v4");


                // the hub deletes 3 of 5 revisions per document; its revision tombstones replicate to the sink
                await PruneUsersRevisionsAsync(hubStore, minToKeep: 2);
                foreach (var (id, _) in docs)
                {
                    var keptOnHub = (await RevisionCvsAsync(hubStore, id)).Count;
                    Assert.True(keptOnHub == 2, $"precondition: the hub pruned '{id}' to 2 revisions, it lists {keptOnHub}");
                }

                await WriteMarkerAndWaitAsync(hubStore, sinkStore, "after-delete");

                var mismatches = new List<string>();
                foreach (var (id, _) in docs)
                {
                    var onHub = await RevisionCvsAsync(hubStore, id);
                    var onSink = await RevisionCvsAsync(sinkStore, id);
                    if (onSink.Count != onHub.Count)
                        mismatches.Add($"'{id}': hub has {onHub.Count} revisions, sink has {onSink.Count}");
                }

                Assert.True(mismatches.Count == 0, $"revisions deleted on the hub are still on the 6.2 sink: {string.Join("; ", mismatches)}");
            }
        }

        // Importing an older export over a document whose change vector has a TRXN entry appends ",TRXN:…" by hand (no space,
        // not sorted); the 6.2 sink must still delete that revision when the hub does. Flow: a hub on current pulls to a 6.2 sink;
        // the hub imports an older export, then deletes the revision. clusterTxInHistory=false is the baseline (nothing appended).
        [RavenMultiplatformTheory(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        [InlineData(true)]
        [InlineData(false)]
        public async Task PullReplication_Sink62_ImportedOlderVersion_SinkDeletesItsRevision(bool clusterTxInHistory)
        {
            var hubDb = GetDatabaseName() + "-hub";
            var sinkDb = GetDatabaseName() + "-sink";
            const string id = "users/imported";

            var hubServer = GetNewServer(new ServerCreationOptions { RunInMemory = false });
            var sinkNode = await GetServerAsync(Server62Version, customSettings: PersistentSettings);

            using (var hubStore = await CreatePersistentStoreAsync(hubServer.WebUrl, hubDb))
            using (var sinkStore = await CreatePersistentStoreAsync(sinkNode.Url, sinkDb))
            {
                await ConfigureUsersRevisionsAsync(hubStore, minToKeep: 100);
                await ConfigureUsersRevisionsAsync(sinkStore, minToKeep: 100);
                await SetupHubToSinkAsync(hubStore, sinkStore);

                await WriteVersionsAsync(hubStore, id, clusterWide: clusterTxInHistory, from: 0, count: 2);
                await WriteVersionsAsync(hubStore, id, clusterWide: false, from: 2, count: 1);

                await ImportOlderExportAsync(hubServer.WebUrl, hubDb, hubStore, id, nextVersion: 3);

                var underTest = (await RevisionCvsAsync(hubStore, id)).First();
                var importForm = underTest.Contains(",TRXN:", StringComparison.Ordinal);
                Assert.True(importForm == clusterTxInHistory, $"precondition: the imported revision '{underTest}' is in the import form (\",TRXN:\" appended) exactly when the history has a cluster-wide transaction");

                await WriteVersionsAsync(hubStore, id, clusterWide: false, from: 10, count: 1); // newer, so the imported version can be pruned
                await WaitForDocumentNameAsync(sinkStore, id, "v10", timeoutMs: 60_000);
                var onSinkBefore = RevisionsOfSameIdentity(await RevisionCvsAsync(sinkStore, id), underTest);
                Assert.True(onSinkBefore.Count == 1, $"precondition: the 6.2 sink holds '{underTest}' once before the hub deletes it, holds '{string.Join("', '", onSinkBefore)}'");

                // the hub keeps only the newest revision; its revision tombstones replicate
                await PruneUsersRevisionsAsync(hubStore, minToKeep: 1);
                await WriteMarkerAndWaitAsync(hubStore, sinkStore, "after-delete");

                var onHub = await RevisionCvsAsync(hubStore, id);
                var onSink = await RevisionCvsAsync(sinkStore, id);

                Assert.DoesNotContain(underTest, onHub);
                var stillOnSink = RevisionsOfSameIdentity(onSink, underTest);
                Assert.True(stillOnSink.Count == 0, $"the hub deleted '{underTest}', the 6.2 sink still has it as '{string.Join("', '", stillOnSink)}'");
            }
        }

        // ---- two-way pull on 6.2: the sink's own writes come back from the hub ----

        // In two-way pull on 6.2, a cluster-wide revision written on the sink comes back from the hub rebuilt ("RAFT:x-g,
        // TRXN:y-t") and the sink stores it as a second row (revisions are always sent back). After the sink's upgrade and its
        // cleanup every revision, those the upgraded sink writes while the echo continues included, must be listed once; then the
        // 6.2 hub's revision tombstones must delete each pruned revision on the sink, with one tombstone per revision. Flow: see
        // SetupTwoWayEchoTwinsOnCurrentSinkAsync; the upgraded sink keeps writing; then the hub keeps only its newest revision.
        // users/regular is the control.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task TwoWayPull62_EchoTwins_SinkOnCurrent_EachRevisionListedOnce_HubPrunes_SinkDeletesThem()
        {
            var echo = await SetupTwoWayEchoTwinsOnCurrentSinkAsync();
            using (var hubStore = CreateStore(echo.HubUrl, echo.HubDb, echo.Certificate))
            using (var sinkStore = CreateStore(echo.SinkUrl, echo.SinkDb, echo.Certificate))
            {
                // ---- the sink keeps writing; the echo continues ----
                foreach (var id in echo.Ids)
                    await WriteVersionsAsync(sinkStore, id, clusterWide: id == "users/cluster-tx", from: 3, count: 2);
                foreach (var id in echo.Ids)
                    await WaitForDocumentNameAsync(hubStore, id, "v4", timeoutMs: 60_000);
                await WriteMarkerAndWaitAsync(hubStore, sinkStore, "echo-barrier-on-current");
                await WaitForRevisionsKeyCleanupAsync(echo.SinkUrl, echo.SinkDb);

                var failures = new List<string>();
                foreach (var id in echo.Ids)
                {
                    var listed = await RevisionCvsAsync(sinkStore, id);
                    if (listed.Count != 5)
                        failures.Add($"'{id}': 5 versions written on the sink, it lists {listed.Count} revisions");
                }
                Assert.True(failures.Count == 0, string.Join("; ", failures));
                AssertRowsMatchCount(echo.SinkUrl, echo.SinkDb, echo.Ids);

                // ---- the hub keeps only its newest revision ----
                var hubBefore = new Dictionary<string, List<string>>();
                foreach (var id in echo.Ids)
                    hubBefore[id] = await RevisionCvsAsync(hubStore, id);
                // counted for these documents only: the prune also deletes old revisions of the marker document (a User)
                var tombstonesBefore = CountRevisionTombstones(echo.SinkUrl, echo.SinkDb, echo.Ids);

                await PruneUsersRevisionsAsync(hubStore, minToKeep: 1);
                await WriteMarkerAndWaitAsync(hubStore, sinkStore, "after-prune");

                // the sink's background cleanup deletes the 6.2 copies the hub's SINK-tagged tombstones missed
                var pruned = await AssertPrunedRevisionsGoneAsync(hubStore, sinkStore, echo.Ids, hubBefore, waitForCleanup: TimeSpan.FromMinutes(2));
                var tombstonesAdded = CountRevisionTombstones(echo.SinkUrl, echo.SinkDb, echo.Ids) - tombstonesBefore;
                Assert.True(tombstonesAdded == pruned, $"the sink added {tombstonesAdded} tombstones for {pruned} pruned revisions, expected one per revision");
                AssertRowsMatchCount(echo.SinkUrl, echo.SinkDb, echo.Ids);
            }
        }

        // As TwoWayPull62_EchoTwins_SinkOnCurrent_EachRevisionListedOnce_HubPrunes_SinkDeletesThem, by import: the 6.2 hub's
        // revision tombstones (stored with SINK-tagged change vectors) are exported and imported into the upgraded sink, and must
        // delete each pruned revision there.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Smuggler | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task TwoWayPull62_EchoTwins_SinkOnCurrent_ImportsHubTombstones_DeletesThem()
        {
            var echo = await SetupTwoWayEchoTwinsOnCurrentSinkAsync();
            using (var hubStore = CreateStore(echo.HubUrl, echo.HubDb, echo.Certificate))
            using (var sinkStore = CreateStore(echo.SinkUrl, echo.SinkDb, echo.Certificate))
            {
                await RemoveSinkPullTaskAsync(sinkStore);

                var hubBefore = new Dictionary<string, List<string>>();
                foreach (var id in echo.Ids)
                    hubBefore[id] = await RevisionCvsAsync(hubStore, id);
                await PruneUsersRevisionsAsync(hubStore, minToKeep: 1);

                await ExportImportAsync(echo.HubUrl, echo.HubDb, sinkStore, DatabaseItemType.Tombstones, echo.Certificate);

                await AssertPrunedRevisionsGoneAsync(hubStore, sinkStore, echo.Ids, hubBefore);
                AssertRowsMatchCount(echo.SinkUrl, echo.SinkDb, echo.Ids);
            }
        }

        // ---- the affected sink: 6.2 rows plus the twins a 7.2.6 hub's re-send left (see SetupAffectedSinkAsync) ----

        // The re-send left a second row for revisions still alive. After the cleanup each revision is listed once, under the change
        // vector it had on 6.2 (the one its 6.2 peers hold), and as many as on the hub; the hub's revision tombstones then delete
        // each revision it prunes from the merged rows; and deleting all revisions of a document (it threw on 7.2.6) leaves none
        // and the count at 0.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task AffectedSink_EachRevisionListedOnce_HubPrunesAndDeleteAllDeleteThem()
        {
            var affected = await SetupAffectedSinkAsync();
            using (var hubStoreC = CreateStore(affected.HubC.Url, affected.HubDb))
            using (var sinkStore = CreateStore(affected.Sink.Url, affected.SinkDb))
            {
                // ---- each revision is listed once, under its 6.2 change vector, as many as on the hub ----
                var failures = await WaitForEachRevisionListedOnceAsync(sinkStore, affected.ListedOn62, timeoutMs: 120_000);
                var hubBefore = new Dictionary<string, List<string>>();
                foreach (var id in affected.Ids)
                {
                    hubBefore[id] = await RevisionCvsAsync(hubStoreC, id);
                    var onSink = await RevisionCvsAsync(sinkStore, id);
                    if (onSink.Count != hubBefore[id].Count)
                        failures.Add($"'{id}': hub lists {hubBefore[id].Count} revisions, the sink lists {onSink.Count}");
                }
                Assert.True(failures.Count == 0, string.Join("; ", failures));

                // ---- the hub keeps only its newest revision; its revision tombstones delete every copy of the others ----
                await WaitForRevisionsKeyCleanupAsync(affected.HubC.Url, affected.HubDb); // Enforce is refused while the cleanup runs
                await PruneUsersRevisionsAsync(hubStoreC, minToKeep: 1);
                await WriteMarkerAndWaitAsync(hubStoreC, sinkStore, "after-prune");
                await AssertPrunedRevisionsGoneAsync(hubStoreC, sinkStore, affected.Ids, hubBefore);
                AssertRowsMatchCount(affected.Sink.Url, affected.SinkDb, affected.Ids);

                // ---- deleting all revisions of each document deletes every row once ----
                foreach (var id in affected.Ids)
                    await sinkStore.Maintenance.SendAsync(new DeleteRevisionsOperation(id));
                foreach (var id in affected.Ids)
                    Assert.Empty(await RevisionCvsAsync(sinkStore, id));
                AssertRowsMatchCount(affected.Sink.Url, affected.SinkDb, affected.Ids);
            }
        }

        // A twin of an imported revision (",TRXN:…" appended by hand) on a sink that kept only its newest 3 revisions, none of
        // them cluster-wide: on 7.2.6 the document lists a revision twice; after the cleanup it must be listed once, nothing
        // pruned on 6.2 may come back, the count must be right and the document prunable. deleted: the hub also deleted the document.
        [RavenMultiplatformTheory(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        [InlineData(false)]
        [InlineData(true)]
        public async Task AffectedSink_ImportedRevisionTwin_NoClusterWideRevisionLeft_ListedOnceAndPrunable(bool deleted)
        {
            var affected = await SetupAffectedSinkAsync(importedWithoutClusterWideRevision: true, deleteImported: deleted, onSink726: AssertImportedListedTwiceAsync);
            using (var hubStoreC = CreateStore(affected.HubC.Url, affected.HubDb))
            using (var sinkStore = CreateStore(affected.Sink.Url, affected.SinkDb))
            {
                var failures = new List<string>();
                var onHub = await RevisionCvsAsync(hubStoreC, ImportedId);
                var onSink = await RevisionCvsAsync(sinkStore, ImportedId);

                foreach (var cv in affected.ImportedOnSinkOn62)
                {
                    var copies = RevisionsOfSameIdentity(onSink, cv);
                    if (copies.Count != 1)
                        failures.Add($"revision '{cv}' is listed {copies.Count} times on the sink: '{string.Join("', '", copies)}'");
                }
                var cameBack = onSink.Where(cv => RevisionsOfSameIdentity(affected.ImportedOnSinkOn62, cv).Count == 0).ToList();
                if (cameBack.Count > 0)
                    failures.Add($"revisions the sink pruned on 6.2 came back: '{string.Join("', '", cameBack)}'");
                CollectRowsVsCount(affected.Sink.Url, affected.SinkDb, ImportedId, "before pruning", failures);

                try
                {
                    await PruneUsersRevisionsAsync(sinkStore, minToKeep: 1);
                }
                catch (Exception e)
                {
                    failures.Add($"pruning on the sink failed: {e.Message.Split('\n')[0]}");
                }
                CollectRowsVsCount(affected.Sink.Url, affected.SinkDb, ImportedId, "after pruning", failures);

                Assert.True(failures.Count == 0, string.Join("; ", failures));
            }
        }

        // Known limitation (red): on 7.2.6 a conflict rewrote a revision held as a 6.2 row and a twin into one row but kept the
        // count, one too high; the cleanup does not recount, so it stays wrong on current.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows,
            Skip = "Known limitation: a 7.2.6 conflict merged a 6.2 row and its twin into one row but kept the count one too high; the cleanup does not recount. " +
                   "Not fixed: a recount means another pass over every revision, too costly for a case that needs a 7.2.6 conflict over a 6.2 row with a twin")]
        public async Task AffectedSink_ConflictOn726_CountRightOnCurrent()
        {
            const string id = ImportedId;
            var affected = await SetupAffectedSinkAsync(withImportedAttachment: true, importIsLastWrite: true, onSink726: async x =>
            {
                using var sinkStore = CreateStore(x.Sink.Url, x.SinkDb);
                var newest = await DocumentChangeVectorAsync(sinkStore, id);
                var copies = RevisionsOfSameIdentity(await RevisionCvsAsync(sinkStore, id), newest);
                Assert.True(copies.Count == 2 && copies.Contains(newest),
                    $"precondition: the 7.2.6 sink holds its document's revision '{newest}' as a 6.2 row and a twin; holds '{string.Join("', '", copies)}'");

                await CauseConflictOnSinkAsync(x.Sink.Url, x.SinkDb, id, "other");
                await AssertResolvedAConflictAsync(sinkStore, id);
            });

            using (var sinkStore = CreateStore(affected.Sink.Url, affected.SinkDb))
                AssertRowsMatchCount(affected.Sink.Url, affected.SinkDb, new[] { id });
        }

        // When the sink's cleanup merges a 6.2 row and its twin, the merged row keeps the 6.2 row's etag and the twin is deleted
        // without a tombstone. A database the sink replicates to, which never got the twin, must still get the twin's flags.
        // Flow: on 6.2.9 a 2-node hub cluster pulls to the sink, which replicates on to a database of its own server (D). The hub
        // writes the document by cluster-wide transactions, then regular writes and an import, so its newest revision is in the
        // import form (",TRXN:…" appended, not the form a 7.2.6 hub rebuilds). The sink -> D task is disabled; the hub and the sink
        // move to 7.2.6 and the hub resolves a conflict, so it sends that revision again, rebuilt and flagged Conflicted. The sink
        // (and D) are upgraded to current, the cleanup merges the sink's two rows, and the task is enabled again.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task AffectedSink_ReplicatesOnward_DownstreamGetsTheMergedFlags()
        {
            const string id = MixedId;
            var chain = await SetupHubClusterAndSinkOn62Async();
            var downstreamDb = chain.SinkDb + "-downstream";
            long toDownstream;
            string merged;

            // ---- on 6.2: the sink replicates on to D; both hold the document's revisions ----
            using (var hubStore = CreateStore(chain.HubA.Url, chain.HubDb))
            using (var sinkStore = CreateStore(chain.Sink.Url, chain.SinkDb))
            using (var downstreamStore = await CreatePersistentStoreAsync(chain.Sink.Url, downstreamDb))
            {
                await ConfigureUsersRevisionsAsync(downstreamStore, minToKeep: 100);
                toDownstream = await ReplicateToAsync(sinkStore, downstreamDb, chain.Sink.Url);

                await WriteVersionsAsync(hubStore, id, clusterWide: true, from: 0, count: 2);
                await WriteVersionsAsync(hubStore, id, clusterWide: false, from: 2, count: 1);
                await ImportOlderExportAsync(chain.HubA.Url, chain.HubDb, hubStore, id, nextVersion: 3);
                await WriteMarkerAndWaitAsync(hubStore, sinkStore, "before-upgrade");
                await WriteMarkerAndWaitAsync(sinkStore, downstreamStore, "before-upgrade-downstream");

                merged = await DocumentChangeVectorAsync(hubStore, id);
                Assert.True(merged != SortedChangeVector(merged), $"precondition: the newest revision '{merged}' is not in the form a 7.2.6 hub rebuilds");
                Assert.True(RevisionsOfSameIdentity(await RevisionCvsAsync(downstreamStore, id), merged).Count == 1, $"precondition: D holds '{merged}'");

                await sinkStore.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(toDownstream, OngoingTaskType.Replication, disable: true));
            }

            // ---- the hub and the sink move to 7.2.6; the hub resolves a conflict and sends its newest revision again ----
            await UpgradeServerAsync(Released72Version, chain.HubA);
            await UpgradeServerAsync(Released72Version, chain.HubB);
            await UpgradeServerAsync(Released72Version, chain.Sink);
            await CauseConflictOnHubAsync(new[] { chain.HubA.Url, chain.HubB.Url }, chain.HubDb, id);

            using (var hubStore = CreateStore(chain.HubB.Url, chain.HubDb))
            using (var sinkStore = CreateStore(chain.Sink.Url, chain.SinkDb))
            using (var downstreamStore = CreateStore(chain.Sink.Url, downstreamDb))
            {
                await WriteMarkerAndWaitAsync(hubStore, sinkStore, "after-conflict");

                var onSink = await RevisionFlagsAsync(sinkStore, id);
                var onDownstream = await RevisionFlagsAsync(downstreamStore, id);

                var copies = RevisionsOfSameIdentity(onSink.Keys, merged);
                Assert.True(copies.Count == 2 && copies.Any(cv => onSink[cv].Contains("Conflicted")),
                    $"precondition: the 7.2.6 sink holds '{merged}' as a 6.2 row and a twin flagged Conflicted; it holds '{string.Join("', '", copies)}'");
                Assert.False(onDownstream[RevisionsOfSameIdentity(onDownstream.Keys, merged)[0]].Contains("Conflicted"), $"precondition: D's '{merged}' is not flagged Conflicted yet");
            }

            // ---- the sink (and D) move to current; the cleanup merges the two rows; the task to D is enabled again ----
            await UpgradeServerAsync("current", chain.Sink);
            await WaitForRevisionsKeyCleanupAsync(chain.Sink.Url, chain.SinkDb);
            using (var sinkStore = CreateStore(chain.Sink.Url, chain.SinkDb))
            using (var downstreamStore = CreateStore(chain.Sink.Url, downstreamDb))
            {
                var onSink = await RevisionFlagsAsync(sinkStore, id);
                var copies = RevisionsOfSameIdentity(onSink.Keys, merged);
                Assert.True(copies.Count == 1 && onSink[copies[0]].Contains("Conflicted"),
                    $"precondition: the cleanup merged '{merged}' into one row flagged Conflicted; the sink holds '{string.Join("', '", copies)}'");

                await sinkStore.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(toDownstream, OngoingTaskType.Replication, disable: false));
                await WriteMarkerAndWaitAsync(sinkStore, downstreamStore, "after-merge");

                var onDownstream = await RevisionFlagsAsync(downstreamStore, id);
                var onD = RevisionsOfSameIdentity(onDownstream.Keys, merged);
                Assert.True(onD.Count > 0 && onD.All(cv => onDownstream[cv].Contains("Conflicted")),
                    $"D's '{string.Join("', '", onD)}' is not flagged Conflicted after the sink's merge: {string.Join(" | ", onD.Select(cv => onDownstream[cv]))}");
            }
        }

        // The sink comes back already on current while the hub, on 7.2.6, sends every revision again rebuilt. Revisions the sink
        // deleted on 6.2 must stay deleted: those it pruned, and those of a document deleted in a cluster-wide transaction whose
        // revisions it deleted (the delete revision included). The others must not get a second row.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task AffectedSinkOnCurrent_726HubResends_RevisionsDeletedOn62StayDeleted()
        {
            var affected = await SetupAffectedSinkAsync(sinkReceivesOnCurrent: true, sinkPrunesOn62: true, sinkPurgesDeletedDocOn62: true);
            Assert.True(affected.Twins.Count == 0, $"the current sink stored twins of its 6.2 rows: {string.Join("; ", affected.Twins)}");
            var back = RevisionsWithIdentityOf(affected.Sink.Url, affected.SinkDb, affected.PrunedOn62);
            Assert.True(back.Count == 0, $"revisions pruned on 6.2 came back on the sink: {string.Join("; ", back)}");
            AssertRowsMatchCount(affected.Sink.Url, affected.SinkDb, affected.Ids);

            using (var sinkStore = CreateStore(affected.Sink.Url, affected.SinkDb))
            {
                var onSink = await RevisionCvsAsync(sinkStore, DeletedId);
                var purgedBack = affected.PurgedOn62.SelectMany(cv => RevisionsOfSameIdentity(onSink, cv)).Distinct().ToList();
                Assert.True(purgedBack.Count == 0, $"revisions of '{DeletedId}' deleted on the 6.2 sink came back: '{string.Join("', '", purgedBack)}'");
                AssertRowsMatchCount(affected.Sink.Url, affected.SinkDb, affected.Ids);
            }
        }

        // Known limitation (red): a force-created revision the sink deleted on 6.2 comes back when the 7.2.6 hub sends it again,
        // and the cleanup keeps it: its stored flags cannot tell it from one force-created on purpose after the delete. Flow: the
        // sink comes back on current and the 7.2.6 hub sends everything again; on 6.2 the document is written by cluster-wide
        // transactions with revisions on (force-creating a revision for a cluster-wide document that has none throws on 6.2.9 and
        // 7.2.x), then with them off; its revision is force-created and the sink deletes it.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows,
            Skip = "Known limitation: a force-created revision deleted on the 6.2 sink comes back when the 7.2.6 hub resends it; its flags cannot tell it from one force-created on purpose")]
        public async Task AffectedSinkOnCurrent_726HubResendsForceCreatedRevisionDeletedOn62_StaysDeleted()
        {
            const string id = "users/force-created";
            var chain = await SetupHubClusterAndSinkOn62Async();
            var (hubDb, sinkDb, sink) = (chain.HubDb, chain.SinkDb, chain.Sink);
            string deletedOnSink;
            // ---- on 6.2 ----
            using (var hubStore = CreateStore(chain.HubA.Url, hubDb))
            using (var sinkStore = CreateStore(sink.Url, sinkDb))
            {
                await WriteVersionsAsync(hubStore, id, clusterWide: true, from: 0, count: 1);
                await hubStore.Maintenance.SendAsync(new ConfigureRevisionsOperation(new RevisionsConfiguration
                {
                    Collections = new Dictionary<string, RevisionsCollectionConfiguration> { ["Users"] = new() { Disabled = true } }
                }));
                await WriteVersionsAsync(hubStore, id, clusterWide: true, from: 1, count: 1);
                using (var s = hubStore.OpenAsyncSession())
                {
                    s.Advanced.Revisions.ForceRevisionCreationFor(id);
                    await s.SaveChangesAsync();
                }
                await WriteMarkerAndWaitAsync(hubStore, sinkStore, "force-created");

                var onSink = await RevisionFlagsAsync(sinkStore, id);
                var forceCreated = onSink.Where(r => r.Value.Contains("ForceCreated")).Select(r => r.Key).ToList();
                Assert.True(forceCreated.Count == 1, $"precondition: the 6.2 sink holds one force-created revision of '{id}'");
                deletedOnSink = forceCreated[0];

                await sinkStore.Maintenance.SendAsync(new DeleteRevisionsOperation(id, removeForceCreatedRevisions: true));
                Assert.True((await RevisionCvsAsync(sinkStore, id)).Count == 0, "precondition: the 6.2 sink deleted the revision");
            }

            await MoveHubTaskToNewNodeWhileSinkIsDownAsync(chain, hubVersion: Released72Version);

            using (var sinkStore = CreateStore(sink.Url, sinkDb))
            {
                // the sink's cleanup deletes the revision that came back
                var back = await WaitForNoneListedAsync(sinkStore, new Dictionary<string, List<string>> { [id] = new() { deletedOnSink } }, timeoutMs: 120_000);
                Assert.True(back.Count == 0, $"the force-created revision deleted on the 6.2 sink came back and stayed: {string.Join("; ", back)}");
            }
        }

        // ---- a 6.2 sink fed by a 7.2.6 hub ----

        // A 7.2.5/7.2.6 hub sends revisions of a retired (unused) database as "SINK:…" but their attachments under "A:…", so
        // the 6.2 sink's purge leaves orphan attachments next to revision tombstones; after the sink's upgrade the cleanup must
        // remove them (the document's attachment and the kept revision's = 2). This build's hub sends both under one change
        // vector, so the hub here is 7.2.6.
        // Known limitation (red, sinkPurgesTheTombstonesOn62): when the sink's tombstone cleaner purged those revision tombstones
        // on 6.2 before its upgrade, the orphans stay; without a tombstone an orphan cannot be told from an attachment whose
        // revision is still on its way.
        [RavenMultiplatformTheory(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Attachments | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        [InlineData(false)]
        [InlineData(true, Skip = "Known limitation: orphan revision attachments whose revision tombstones were purged on 6.2 cannot be told from attachments whose revision is still on its way")]
        public async Task Hub726UnusedDatabaseId_Sink62Purges_SinkUpgraded_NoOrphanRevisionAttachments(bool sinkPurgesTheTombstonesOn62)
        {
            var srcDb = GetDatabaseName() + "-src";
            var hubDb = GetDatabaseName() + "-hub";
            var sinkDb = GetDatabaseName() + "-sink";
            const string id = "users/with-attachment";

            var sinkSettings = new Dictionary<string, string>(PersistentSettings);
            if (sinkPurgesTheTombstonesOn62)
                sinkSettings[RavenConfiguration.GetKey(x => x.Tombstones.CleanupInterval)] = "1";

            var hub = await GetServerAsync(Released72Version, customSettings: PersistentSettings);
            var sinkNode = await GetServerAsync(Server62Version, customSettings: sinkSettings);

            using (var srcStore = await CreatePersistentStoreAsync(hub.Url, srcDb))
            using (var hubStore = await CreatePersistentStoreAsync(hub.Url, hubDb))
            using (var sinkStore = await CreatePersistentStoreAsync(sinkNode.Url, sinkDb))
            {
                foreach (var store in new IDocumentStore[] { srcStore, hubStore, sinkStore })
                    await ConfigureUsersRevisionsAsync(store, minToKeep: 100);

                await ReplicateToAsync(srcStore, hubDb, hub.Url);
                await AddAttachmentAsync(srcStore, id, createAs: "att");
                await WriteVersionsAsync(srcStore, id, clusterWide: false, from: 1, count: 2);
                await WaitForDocumentNameAsync(hubStore, id, "v2", timeoutMs: 60_000);
                await RetireSourceDatabaseAsync(srcStore, hubStore);

                await SetupHubToSinkAsync(hubStore, sinkStore);
                await WaitForDocumentNameAsync(sinkStore, id, "v2", timeoutMs: 60_000);
                await WaitForDocumentNameAsync(sinkStore, "sync/hub-local", "x", timeoutMs: 60_000);

                await PruneUsersRevisionsAsync(sinkStore, minToKeep: 1);
                var on62 = await sinkStore.Maintenance.SendAsync(new GetStatisticsOperation());
                Assert.True(on62.CountOfAttachments > 2, $"precondition: the 6.2 purge left orphan revision attachments, CountOfAttachments={on62.CountOfAttachments}");

                if (sinkPurgesTheTombstonesOn62)
                {
                    await RemoveSinkPullTaskAsync(sinkStore);
                    var waitForPurge = Stopwatch.StartNew();
                    while ((await sinkStore.Maintenance.SendAsync(new GetStatisticsOperation())).CountOfTombstones > 0 && waitForPurge.Elapsed < TimeSpan.FromMinutes(3))
                        await Task.Delay(TimeSpan.FromSeconds(5));
                }
            }

            await UpgradeServerAsync("current", sinkNode);
            using (var sinkStore = CreateStore(sinkNode.Url, sinkDb))
            {
                var sw = Stopwatch.StartNew();
                long attachments;
                do
                {
                    attachments = (await sinkStore.Maintenance.SendAsync(new GetStatisticsOperation())).CountOfAttachments;
                    if (attachments == 2)
                        break;
                    await Task.Delay(1000);
                } while (sw.Elapsed < TimeSpan.FromMinutes(2));
                Assert.True(attachments == 2, $"on current, expected 2 attachment rows (document + kept revision), got {attachments}");
            }
        }

        // Known limitation (red): a 6.2 sink fed by a 7.2.6 hub stores the hub's revision tombstones without deleting its
        // revisions (other form); once its tombstone cleaner purges them on 6.2, nothing on the sink records the delete. Flow: a
        // 7.2.6 hub pulls to a 6.2 sink and keeps 2 of 5 revisions; the sink's pull task is removed, its tombstone cleaner (every
        // minute) runs, and the sink is upgraded.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows,
            Skip = "Known limitation: once the 6.2 sink's tombstone cleaner purged the 7.2.6 hub's revision tombstones, nothing on the sink records those deletes")]
        public async Task Hub726DeletesRevisions_Sink62PurgesTheTombstones_SinkDeletesThemAfterItsUpgrade()
        {
            const string id = "users/cluster-tx";
            var hubDb = GetDatabaseName() + "-hub";
            var sinkDb = GetDatabaseName() + "-sink";
            var hub = await GetServerAsync(Released72Version, customSettings: PersistentSettings);
            var sink = await GetServerAsync(Server62Version, customSettings: new Dictionary<string, string>(PersistentSettings)
            {
                [RavenConfiguration.GetKey(x => x.Tombstones.CleanupInterval)] = "1"
            });

            List<string> deletedOnHub;
            using (var hubStore = await CreatePersistentStoreAsync(hub.Url, hubDb))
            using (var sinkStore = await CreatePersistentStoreAsync(sink.Url, sinkDb))
            {
                await ConfigureUsersRevisionsAsync(hubStore, minToKeep: 100);
                await ConfigureUsersRevisionsAsync(sinkStore, minToKeep: 100);
                await SetupHubToSinkAsync(hubStore, sinkStore);
                await WriteVersionsAsync(hubStore, id, clusterWide: true, from: 0, count: 5);
                await WaitForDocumentNameAsync(sinkStore, id, "v4", timeoutMs: 60_000);

                var hubBefore = await RevisionCvsAsync(hubStore, id);
                await PruneUsersRevisionsAsync(hubStore, minToKeep: 2);
                await WriteMarkerAndWaitAsync(hubStore, sinkStore, "after-delete");

                var onHub = await RevisionCvsAsync(hubStore, id);
                var onSink = await RevisionCvsAsync(sinkStore, id);
                deletedOnHub = hubBefore.Where(cv => RevisionsOfSameIdentity(onHub, cv).Count == 0).ToList();
                Assert.True(deletedOnHub.Count == 3 && deletedOnHub.All(cv => RevisionsOfSameIdentity(onSink, cv).Count == 1),
                    "precondition: the hub deleted 3 revisions and the 6.2 sink still has each of them");

                await RemoveSinkPullTaskAsync(sinkStore);
                var sw = Stopwatch.StartNew();
                long tombstones;
                while ((tombstones = (await sinkStore.Maintenance.SendAsync(new GetStatisticsOperation())).CountOfTombstones) > 0 &&
                       sw.Elapsed < TimeSpan.FromMinutes(3))
                    await Task.Delay(TimeSpan.FromSeconds(5));
            }

            await UpgradeServerAsync("current", sink);
            using (var sinkStore = CreateStore(sink.Url, sinkDb))
            {
                // the sink's cleanup would delete them
                var left = await WaitForNoneListedAsync(sinkStore, new Dictionary<string, List<string>> { [id] = deletedOnHub }, timeoutMs: 120_000);
                Assert.True(left.Count == 0, $"revisions the hub deleted are still on the sink: {string.Join("; ", left)}");
            }
        }

        // A 6.2 sink fed by a 7.2.6 hub stores cluster-wide revisions in the rebuilt form; the hub on current deletes them in its
        // stored form, which the sink does not match while it runs 6.2 (known limitation, asserted as a precondition below). Its
        // revisions key cleanup applies those deletes once it is upgraded: it matches the hub's revision tombstones by hashed key.
        // After that the hub's deletes reach it directly. Flow: see SetupSink62FedBy726HubOnCurrentAsync; the hub keeps 2
        // revisions while the sink runs 6.2; the sink is upgraded in place; the hub keeps 1.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task Sink62FedBy726Hub_HubOnCurrentDeletes_SinkDeletesThemAfterItsUpgrade()
        {
            const string id = "users/cluster-tx";
            var chain = await SetupSink62FedBy726HubOnCurrentAsync(id);

            // ---- the hub keeps 2 revisions; the sink, still on 6.2, misses the deletes ----
            List<string> prunedWhileOn62;
            using (var hubStore = CreateStore(chain.HubA.Url, chain.HubDb))
            using (var sinkStore = CreateStore(chain.Sink.Url, chain.SinkDb))
            {
                var hubBefore = await RevisionCvsAsync(hubStore, id);
                await WaitForRevisionsKeyCleanupAsync(chain.HubA.Url, chain.HubDb); // Enforce is refused while the cleanup runs
                await PruneUsersRevisionsAsync(hubStore, minToKeep: 2);
                await WriteMarkerAndWaitAsync(hubStore, sinkStore, "after-prune-on-6.2");

                var onHub = await RevisionCvsAsync(hubStore, id);
                var onSink = await RevisionCvsAsync(sinkStore, id);
                prunedWhileOn62 = hubBefore.Where(cv => RevisionsOfSameIdentity(onHub, cv).Count == 0).ToList();
                Assert.True(prunedWhileOn62.Count > 0, $"precondition: the hub pruned revisions of '{id}'");
                // a single-entry change vector ("RAFT:1-…") has one form, so the 6.2 sink deletes it; it misses the rebuilt ones
                Assert.True(prunedWhileOn62.Any(cv => RevisionsOfSameIdentity(onSink, cv).Count > 0),
                    $"precondition: the 6.2 sink missed some of the hub's deletes; the hub pruned '{string.Join("', '", prunedWhileOn62)}', the sink lists '{string.Join("', '", onSink)}'");
            }

            // ---- the sink is upgraded in place to current; its revisions key cleanup applies the deletes it missed ----
            await UpgradeServerAsync("current", chain.Sink);
            await WaitForRevisionsKeyCleanupAsync(chain.Sink.Url, chain.SinkDb);
            using (var hubStore = CreateStore(chain.HubA.Url, chain.HubDb))
            using (var sinkStore = CreateStore(chain.Sink.Url, chain.SinkDb))
            {
                var left = await WaitForNoneListedAsync(sinkStore, new Dictionary<string, List<string>> { [id] = prunedWhileOn62 }, timeoutMs: 120_000);
                Assert.True(left.Count == 0, $"revisions the hub deleted while the sink ran 6.2 are still on the upgraded sink: {string.Join("; ", left)}");

                // ---- the hub keeps 1 revision; the upgraded sink deletes it directly ----
                await WriteMarkerAndWaitAsync(hubStore, sinkStore, "sink-upgraded");
                var failures = await HubPrunesAndSinkMissesAsync(hubStore, sinkStore, id, minToKeep: 1, "current sink");
                Assert.True(failures.Count == 0, string.Join("; ", failures));
            }
        }

        // ---- a sink born on this build, fed by a 6.2 hub that moves to 7.2.6 ----

        // A 7.2.6 hub that resolves a conflict sends its newest revision again, flagged Conflicted and rebuilt (sorted, ", "); a
        // sink born on current must hold it once, flagged, with the right count. Flow: on 6.2 the document gets cluster-wide,
        // regular and imported (",TRXN:…") versions and is pulled; the hub is upgraded to 7.2.6 and resolves a conflict. A 6.2
        // peer of the sink gets a second copy (the row is rewritten under the change vector received); upgrading the peer repairs
        // it.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task SinkBornOnCurrent_726HubResendsARevisionFlaggedConflicted_SinkHoldsItOnceFlagged()
        {
            var hubDb = GetDatabaseName() + "-hub";
            var sinkDb = GetDatabaseName() + "-sink";
            const string id = MixedId;

            var hubNode = await GetServerAsync(Server62Version, customSettings: PersistentSettings);
            var sinkServer = GetNewServer(new ServerCreationOptions { RunInMemory = false });

            string underTest;
            using (var hubStore = await CreatePersistentStoreAsync(hubNode.Url, hubDb))
            using (var sinkStore = await CreatePersistentStoreAsync(sinkServer.WebUrl, sinkDb))
            {
                foreach (var store in new IDocumentStore[] { hubStore, sinkStore })
                    await ConfigureUsersRevisionsAsync(store, minToKeep: 100);
                await SetupHubToSinkAsync(hubStore, sinkStore);

                // a hand-built form: importing an older export over a document with a TRXN entry appends ",TRXN:…"
                await WriteVersionsAsync(hubStore, id, clusterWide: true, from: 0, count: 2);
                await WriteVersionsAsync(hubStore, id, clusterWide: false, from: 2, count: 1);
                await ImportOlderExportAsync(hubNode.Url, hubDb, hubStore, id, nextVersion: 3);
                await WaitForDocumentNameAsync(sinkStore, id, "v2", timeoutMs: 60_000);
                await WriteMarkerAndWaitAsync(hubStore, sinkStore, "before-upgrade");

                underTest = await DocumentChangeVectorAsync(hubStore, id);
                var onSink = await RevisionCvsAsync(sinkStore, id);
                Assert.True(underTest != SortedChangeVector(underTest), $"precondition: the newest revision '{underTest}' is not in the form a 7.2.6 hub rebuilds");
                Assert.True(RevisionsOfSameIdentity(onSink, underTest).SequenceEqual(new[] { underTest }), $"precondition: the sink holds '{underTest}' once, as the hub wrote it");
            }

            // ---- the hub is upgraded in place to 7.2.6 and resolves a conflict on the document ----
            await UpgradeServerAsync(Released72Version, hubNode);
            await CauseConflictOnHubAsync(new[] { hubNode.Url }, hubDb, id);

            using (var hubStore = CreateStore(hubNode.Url, hubDb))
            using (var sinkStore = CreateStore(sinkServer.WebUrl, sinkDb))
            {
                await WriteMarkerAndWaitAsync(hubStore, sinkStore, "after-conflict");

                var flags = await RevisionFlagsAsync(sinkStore, id);

                var copies = RevisionsOfSameIdentity(flags.Keys, underTest);
                Assert.True(copies.Count == 1, $"the sink holds '{underTest}' {copies.Count} times: '{string.Join("', '", copies)}'");
                Assert.True(flags[copies[0]].Contains("Conflicted"), $"the sink's '{copies[0]}' is not flagged Conflicted: {flags[copies[0]]}");
                AssertRowsMatchCount(sinkServer.WebUrl, sinkDb, new[] { id });
            }
        }

        // On a 6.2 database upgraded in place: Enforce Configuration fails while the cleanup runs and removes nothing; after the cleanup it works
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task EnforceConfiguration_FailsWhileCleanupRuns_WorksAfterIt()
        {
            const string id = "users/1";
            var db = GetDatabaseName();
            var node = await GetServerAsync(Server62Version, customSettings: PersistentSettings);
            using (var store = await CreatePersistentStoreAsync(node.Url, db))
            {
                await ConfigureUsersRevisionsAsync(store, minToKeep: 100);
                await WriteVersionsAsync(store, id, clusterWide: false, from: 0, count: 5);
            }

            using (var hold = HoldRevisionsKeyCleanup())
            {
                await UpgradeServerAsync("current", node);
                using (var store = CreateStore(node.Url, db))
                {
                    var database = await DatabaseAtAsync(node.Url, db);
                    Assert.False(database.DocumentsStorage.RevisionsStorage.HashedRevisionPk, "precondition: the cleanup has not finished");
                    await ConfigureUsersRevisionsAsync(store, minToKeep: 2);

                    Exception error = null;
                    var enforce = await store.Operations.SendAsync(new EnforceRevisionsConfigurationOperation());
                    try
                    {
                        await enforce.WaitForCompletionAsync(TimeSpan.FromMinutes(2));
                    }
                    catch (Exception e)
                    {
                        error = e;
                    }

                    Assert.True(error != null && error.Message.Contains("cleanup"), $"Enforce must fail while the cleanup runs; error: {error?.Message}");
                    Assert.Equal(5, (await RevisionCvsAsync(store, id)).Count);

                    hold.Release();
                    await WaitForRevisionsKeyCleanupAsync(node.Url, db);

                    var again = await store.Operations.SendAsync(new EnforceRevisionsConfigurationOperation());
                    await again.WaitForCompletionAsync(TimeSpan.FromMinutes(2));
                    Assert.Equal(2, (await RevisionCvsAsync(store, id)).Count);
                }
            }
        }

        // On 6.2.9: force-create a revision, delete it, force-create it again (same change vector); after the upgrade and the cleanup it is still there.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task ForceCreatedAgainOn62AfterDelete_StaysAfterCleanup()
        {
            var db = GetDatabaseName();
            var node = await GetServerAsync(Server62Version, customSettings: PersistentSettings);
            string cv;
            using (var store = await CreatePersistentStoreAsync(node.Url, db))
            {
                cv = await ForceCreateDeleteAndForceCreateAgainAsync(store, "on 6.2");
            }

            await UpgradeServerAsync("current", node);
            await AssertForceCreatedAgainStaysAsync(node.Url, db, cv);
        }

        // Hub C deletes the force-created revision by change vector and force-creates it again; the sink receives both
        // while its cleanup is held; after the cleanup the sink still has it.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task HubDeletesForceCreatedRevisionAndForceCreatesAgain_SinkKeepsItAfterCleanup()
        {
            var chain = await SetupForceCreatedTwinsOnSink726Async();
            string cv;
            using (var hold = HoldRevisionsKeyCleanup())
            {
                await UpgradeServerAsync("current", chain.Sink);
                var database = await DatabaseAtAsync(chain.Sink.Url, chain.SinkDb);
                ReadKeyCleanerState(database, out bool cleanupDone, out _);
                Assert.False(cleanupDone, "precondition: the cleanup has not finished");

                using (var hubStoreC = CreateStore(chain.HubC, chain.HubDb))
                using (var sinkStore = CreateStore(chain.Sink.Url, chain.SinkDb))
                {
                    var onHub = await RevisionFlagsAsync(hubStoreC, ForceCreatedId);
                    cv = null;
                    foreach (var kv in onHub)
                    {
                        if (kv.Value.Contains("ForceCreated"))
                            cv = kv.Key;
                    }
                    Assert.NotNull(cv);
                    await hubStoreC.Maintenance.SendAsync(new DeleteRevisionsOperation(ForceCreatedId, new List<string> { cv }, removeForceCreatedRevisions: true));
                    await ForceCreateAsync(hubStoreC, ForceCreatedId);
                    await WriteMarkerAndWaitAsync(hubStoreC, sinkStore, "after-hub-force-create-again", timeoutMs: 120_000);
                }
                hold.Release();
            }

            await AssertForceCreatedAgainStaysAsync(chain.Sink.Url, chain.SinkDb, cv, ForceCreatedId);
        }

        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task DeleteTwinByChangeVectorBeforeCleanup_IsRefused_AfterCleanup_DeletesTheRevision()
        {
            var chain = await SetupForceCreatedTwinsOnSink726Async();
            using (var hold = HoldRevisionsKeyCleanup())
            {
                await UpgradeServerAsync("current", chain.Sink);
                var under62Keys = RevisionRowsUnder62Keys(chain.Sink.Url, chain.SinkDb, ForceCreatedId);

                using (var sinkStore = CreateStore(chain.Sink.Url, chain.SinkDb))
                {
                    var forceCreated = new List<string>();
                    foreach (var kv in await RevisionFlagsAsync(sinkStore, ForceCreatedId))
                    {
                        if (kv.Value.Contains("ForceCreated"))
                            forceCreated.Add(kv.Key);
                    }

                    string cvOf62Row = null;
                    foreach (var listed in forceCreated)
                    {
                        if (under62Keys.Contains(listed))
                            cvOf62Row = listed;
                    }
                    Assert.True(forceCreated.Count == 2 && cvOf62Row != null,
                        $"precondition: the force-created revision is a 6.2 row and a hashed twin; force-created '{string.Join("', '", forceCreated)}', under 6.2 keys '{string.Join("', '", under62Keys)}'");

                    Exception refused = null;
                    try
                    {
                        await sinkStore.Maintenance.SendAsync(new DeleteRevisionsOperation(ForceCreatedId, new List<string> { cvOf62Row }, removeForceCreatedRevisions: true));
                    }
                    catch (Exception e)
                    {
                        refused = e;
                    }
                    Assert.True(refused != null && refused.Message.Contains("revisions key cleanup"),
                        $"a delete by '{cvOf62Row}' before the cleanup has passed '{ForceCreatedId}' is refused; got: {refused?.Message ?? "no error"}");

                    var left = RevisionsOfSameIdentity((await RevisionFlagsAsync(sinkStore, ForceCreatedId)).Keys, cvOf62Row);
                    Assert.True(left.Count == 2, $"the refused delete left both rows, lists '{string.Join("', '", left)}'");

                    hold.Release();
                    await WaitForRevisionsKeyCleanupAsync(chain.Sink.Url, chain.SinkDb);

                    await sinkStore.Maintenance.SendAsync(new DeleteRevisionsOperation(ForceCreatedId, new List<string> { cvOf62Row }, removeForceCreatedRevisions: true));
                    left = RevisionsOfSameIdentity((await RevisionFlagsAsync(sinkStore, ForceCreatedId)).Keys, cvOf62Row);
                    var found = await RevisionFoundAsync(sinkStore, cvOf62Row);
                    Assert.True(left.Count == 0 && found == false,
                        $"after the cleanup, a delete by '{cvOf62Row}' deletes the revision; lists '{string.Join("', '", left)}', found by it: {found}");
                }
            }
        }

        // A 6.2 sink receives revisions with attachments from a 6.2 hub one item per batch and is upgraded in the middle of it;
        // the cleanup runs while the rest arrives. No revision may lose its attachment.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Replication | RavenTestCategory.Attachments | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task SinkUpgradedWhileRevisionAttachmentsArrive_EveryRevisionKeepsItsAttachment()
        {
            const string id = "users/with-attachment";
            const int versions = 300;
            var hubDb = GetDatabaseName() + "-hub";
            var sinkDb = GetDatabaseName() + "-sink";
            var hubSettings = new Dictionary<string, string>(PersistentSettings) { ["Replication.MaxItemsCount"] = "1" };
            var hub = await GetServerAsync(Server62Version, customSettings: hubSettings);
            var sinkNode = await GetServerAsync(Server62Version, customSettings: PersistentSettings);

            long revisionsOnSinkAtUpgrade;
            DatabaseStatistics onHub;
            var withoutAttachmentOnHub = new List<string>();
            using (var hubStore = await CreatePersistentStoreAsync(hub.Url, hubDb))
            using (var sinkStore = await CreatePersistentStoreAsync(sinkNode.Url, sinkDb))
            {
                await ConfigureUsersRevisionsAsync(hubStore, minToKeep: 1000);
                await ConfigureUsersRevisionsAsync(sinkStore, minToKeep: 1000);
                await AddAttachmentAsync(hubStore, id, createAs: "att");
                await WriteVersionsAsync(hubStore, id, clusterWide: false, from: 1, count: versions);
                onHub = await hubStore.Maintenance.SendAsync(new GetStatisticsOperation());
                foreach (var cv in await AllRevisionCvsAsync(hubStore, id))
                {
                    if (await HasRevisionAttachmentAsync(hubStore, id, cv) == false)
                        withoutAttachmentOnHub.Add(cv);
                }

                await SetupHubToSinkAsync(hubStore, sinkStore);
                var sw = Stopwatch.StartNew();
                while ((revisionsOnSinkAtUpgrade = (await sinkStore.Maintenance.SendAsync(new GetStatisticsOperation())).CountOfRevisionDocuments) < 5 && sw.Elapsed < TimeSpan.FromMinutes(1))
                    await Task.Delay(10);
            }

            await UpgradeServerAsync("current", sinkNode);
            using (var sinkStore = CreateStore(sinkNode.Url, sinkDb))
            {
                await WaitForDocumentNameAsync(sinkStore, id, "v" + versions, timeoutMs: 180_000);
                await WaitForRevisionsKeyCleanupAsync(sinkNode.Url, sinkDb);
                var onSink = await sinkStore.Maintenance.SendAsync(new GetStatisticsOperation());
                var listed = await AllRevisionCvsAsync(sinkStore, id);
                var failures = new List<string>();
                foreach (var cv in listed)
                {
                    if (await HasRevisionAttachmentAsync(sinkStore, id, cv) == false && withoutAttachmentOnHub.Contains(cv) == false)
                        failures.Add(cv);
                }
                Assert.True(revisionsOnSinkAtUpgrade < onHub.CountOfRevisionDocuments, $"precondition: the sink went down before it had every revision ({revisionsOnSinkAtUpgrade})");
                Assert.True(failures.Count == 0 && listed.Count == onHub.CountOfRevisionDocuments && onSink.CountOfAttachments == onHub.CountOfAttachments,
                    $"{failures.Count} revision(s) lost their attachment: '{string.Join("', '", failures)}'; sink attachments={onSink.CountOfAttachments}, hub attachments={onHub.CountOfAttachments}");
            }
        }
    }

    [CollectionDefinition(nameof(RavenDB_27675), DisableParallelization = true)]
    public class RavenDB_27675Collection
    {
    }
}
