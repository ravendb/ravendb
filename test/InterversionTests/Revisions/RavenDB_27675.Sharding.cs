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
    // RavenDB-27675: sharded databases created on 6.2 and upgraded in place, while each shard's cleanup is held and after it.
    public partial class RavenDB_27675
    {
        // A sharded database created on 6.2 keeps its revisions under 6.2 keys on every shard. While each shard's cleanup is held
        // (no batch makes progress), every revision is still listed, found by its change vector, and has the attachment exactly
        // when it had it on 6.2, through the orchestrator; once released, each shard's cleanup moves its rows to hashed keys, and a save that prunes revisions
        // succeeds on every shard. Flow: on 6.2.9 a 3-shard database; 10 documents with 3 revisions each, one of them with an
        // attachment; Users then keep 2; the database is upgraded in place.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Sharding | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task ShardedUpgradedFrom62_RevisionsReadableWhileTheCleanupIsHeld_EachShardMovesThem()
        {
            const string withAttachment = "users/shard-0";
            var ids = new List<string>();
            for (var i = 0; i < 10; i++)
                ids.Add($"users/shard-{i}");
            var db = GetDatabaseName();
            var node = await GetServerAsync(Server62Version, customSettings: PersistentSettings);

            var on62 = new Dictionary<string, List<string>>();
            List<string> hadAttachment;
            using (var store = CreateStore(node.Url, db))
            {
                var record = PersistentRecord(db);
                record.Sharding = new ShardingConfiguration
                {
                    Shards = new Dictionary<int, DatabaseTopology> { [0] = new DatabaseTopology(), [1] = new DatabaseTopology(), [2] = new DatabaseTopology() }
                };
                await store.Maintenance.Server.SendAsync(new CreateDatabaseOperation(record));
                await ConfigureUsersRevisionsAsync(store, minToKeep: 100);

                await AddAttachmentAsync(store, withAttachment, createAs: "with-attachment");
                foreach (var id in ids)
                    await WriteVersionsAsync(store, id, clusterWide: false, from: 0, count: 3);
                foreach (var id in ids)
                    on62[id] = await RevisionCvsAsync(store, id);
                hadAttachment = await RevisionsWithAttachmentAsync(store, withAttachment);
                Assert.True(hadAttachment.Count > 0, $"precondition: revisions of '{withAttachment}' have its attachment on 6.2");

                await ConfigureUsersRevisionsAsync(store, minToKeep: 2);
            }

            using (var hold = HoldRevisionsKeyCleanup()) // no batch makes progress until released
            {
                await UpgradeServerAsync("current", node);

                using (var store = CreateStore(node.Url, db))
                {
                    var failures = new List<string>();
                    var shardsWith62Rows = 0;
                    for (var shard = 0; shard < 3; shard++)
                    {
                        var shardDb = ShardHelper.ToShardName(db, shard);
                        var shardDatabase = await DatabaseAtAsync(node.Url, shardDb);
                        if (shardDatabase.DocumentsStorage.RevisionsStorage.HashedRevisionPk)
                            failures.Add($"'{shardDb}' is hash-only while its cleanup is held");
                        var rowsUnder62Keys = 0;
                        foreach (var id in ids)
                            rowsUnder62Keys += RevisionRowsUnder62Keys(node.Url, shardDb, id).Count;
                        if (rowsUnder62Keys > 0)
                            shardsWith62Rows++;
                    }
                    Assert.True(failures.Count == 0 && shardsWith62Rows > 1,
                        $"precondition: the shards hold 6.2 rows while the cleanup is held ({shardsWith62Rows} shards with 6.2 rows); {string.Join("; ", failures)}");

                    await CollectRevisionsReadableAsync(store, on62, withAttachment, hadAttachment, "while the cleanup is held", failures);
                    Assert.True(failures.Count == 0, string.Join("; ", failures));

                    hold.Release();
                    for (var shard = 0; shard < 3; shard++)
                    {
                        var shardDb = ShardHelper.ToShardName(db, shard);
                        await WaitForRevisionsKeyCleanupAsync(node.Url, shardDb);
                        foreach (var id in ids)
                        {
                            foreach (var cv in RevisionRowsUnder62Keys(node.Url, shardDb, id))
                                failures.Add($"'{shardDb}': revision '{cv}' of '{id}' is still under its old key");
                        }
                        AssertRowsMatchCount(node.Url, shardDb, ids);
                    }

                    await CollectRevisionsReadableAsync(store, on62, withAttachment, hadAttachment, "after the cleanup", failures);
                    Assert.True(failures.Count == 0, string.Join("; ", failures));

                    // ---- a save that prunes revisions, on every shard ----
                    foreach (var id in ids)
                        await WriteVersionsAsync(store, id, clusterWide: false, from: 3, count: 1);
                    foreach (var id in ids)
                    {
                        var left = await RevisionCvsAsync(store, id);
                        if (left.Count != 2)
                            failures.Add($"Users keep 2, '{id}' lists {left.Count} revisions after a save");
                    }
                    Assert.True(failures.Count == 0, string.Join("; ", failures));
                }
            }
        }

        // A conflict marks the document's newest revision Conflicted by writing it again; on a 6.2 row (no full change vector of its
        // own) the rewritten row takes the incoming change vector. While the shard's cleanup is held, a replicated write conflicts
        // with a document whose revisions are all 6.2 rows: its newest revision must be flagged Conflicted, listed once, found by
        // its 6.2 change vector and moved off its 6.2 key, with a right count; once released, the cleanup keeps it so and lists
        // every Conflicted or Resolved row in the conflict revisions tree. Flow: on 6.2.9 a 3-shard database, users/conflict
        // written 3 times; the database is upgraded in place; a database on the same server writes users/conflict and replicates
        // it in, resolved to latest.
        [RavenMultiplatformFact(RavenTestCategory.Revisions | RavenTestCategory.Sharding | RavenTestCategory.Replication | RavenTestCategory.Interversion, RavenPlatform.Windows)]
        public async Task ShardedUpgradedFrom62_ConflictWhileTheCleanupIsHeld_62RevisionFlaggedConflictedOnce()
        {
            const string id = "users/conflict";
            var db = GetDatabaseName();
            var node = await GetServerAsync(Server62Version, customSettings: PersistentSettings);

            List<string> on62;
            using (var store = CreateStore(node.Url, db))
            {
                var record = PersistentRecord(db);
                record.Sharding = new ShardingConfiguration
                {
                    Shards = new Dictionary<int, DatabaseTopology> { [0] = new DatabaseTopology(), [1] = new DatabaseTopology(), [2] = new DatabaseTopology() }
                };
                await store.Maintenance.Server.SendAsync(new CreateDatabaseOperation(record));
                await ConfigureUsersRevisionsAsync(store, minToKeep: 100);
                await WriteVersionsAsync(store, id, clusterWide: false, from: 0, count: 3);
                on62 = await RevisionCvsAsync(store, id);
                Assert.True(on62.Count == 3, $"precondition: '{id}' has 3 revisions on 6.2, it lists {on62.Count}");
            }
            var newest = on62[0];

            using (var hold = HoldRevisionsKeyCleanup()) // no batch makes progress until released
            {
                await UpgradeServerAsync("current", node);

                string shardDb = null;
                for (var shard = 0; shard < 3; shard++)
                {
                    var name = ShardHelper.ToShardName(db, shard);
                    if (RevisionRowsUnder62Keys(node.Url, name, id).Count > 0)
                        shardDb = name;
                }
                Assert.True(shardDb != null, $"precondition: a shard holds the 6.2 rows of '{id}' while the cleanup is held");
                Assert.False((await DatabaseAtAsync(node.Url, shardDb)).DocumentsStorage.RevisionsStorage.HashedRevisionPk,
                    $"precondition: '{shardDb}' is not hash-only while its cleanup is held");
                var under62Keys = RevisionRowsUnder62Keys(node.Url, shardDb, id);
                Assert.True(under62Keys.Count == 3, $"precondition: the 3 revisions of '{id}' are 6.2 rows, {under62Keys.Count} are");

                await CauseConflictOnSinkAsync(node.Url, db, id, "other");

                using (var store = CreateStore(node.Url, db))
                {
                    var failures = new List<string>();
                    await CollectConflicted62RevisionAsync(store, id, newest, "while the cleanup is held", failures);
                    var left = RevisionRowsUnder62Keys(node.Url, shardDb, id);
                    if (left.Count != 2)
                        failures.Add($"while the cleanup is held: the Conflicted revision is rewritten under its hashed key, the other 2 stay 6.2 rows; 6.2 rows: '{string.Join("', '", left)}'");
                    Assert.True(failures.Count == 0, string.Join("; ", failures));
                    AssertRowsMatchCount(node.Url, shardDb, new[] { id });

                    hold.Release();
                    await WaitForRevisionsKeyCleanupAsync(node.Url, shardDb);

                    await CollectConflicted62RevisionAsync(store, id, newest, "after the cleanup", failures);
                    foreach (var cv in RevisionRowsUnder62Keys(node.Url, shardDb, id))
                        failures.Add($"after the cleanup: revision '{cv}' is still under its old key");
                    Assert.True(failures.Count == 0, string.Join("; ", failures));
                    AssertRowsMatchCount(node.Url, shardDb, new[] { id });

                    var (rows, listed) = ConflictRevisionsOf(node.Url, shardDb, id);
                    var expected = new List<long>();
                    foreach (var row in rows)
                    {
                        if (row.IsConflictRevision)
                            expected.Add(row.Etag);
                    }
                    expected.Sort();
                    var actual = listed ?? new List<long>();
                    actual.Sort();
                    Assert.True(expected.SequenceEqual(actual),
                        $"'{id}' lists the conflict revisions '{string.Join(", ", actual)}', but its rows flagged Conflicted or Resolved are '{string.Join(", ", expected)}'; rows: {string.Join(" | ", rows)}");
                }
            }
        }
    }
}
