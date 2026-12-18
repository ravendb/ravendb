using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Client.ServerWide.Sharding;
using Raven.Client.Util;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Raven.Server.ServerWide.Commands.Sharding;
using Raven.Server.Utils;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Sharding.Cluster
{
    public class RavenDB_28095 : RavenTestBase
    {
        private const int LastBucket = ShardHelper.NumberOfBuckets - 1;

        public RavenDB_28095(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public async Task MigrationStuckOnBucketRangesLeftByAnOlderVersionCompletesAfterUpgrade()
        {
            // The database record as an older version left it: the last bucket moved
            // between shards several times, which left zero-width entries, and its next migration (#1 -> #2) got stuck at Moved
            // because applying DestinationMigrationConfirmCommand threw 'Overlap detected'.
            var options = CreateShardedOptions(record =>
            {
                record.Sharding.BucketRanges = new List<ShardBucketRange>
                {
                    new() { BucketRangeStart = 0, ShardNumber = 0 },
                    new() { BucketRangeStart = 524288, ShardNumber = 1 },
                    new() { BucketRangeStart = 1015808, ShardNumber = 2 },
                    new() { BucketRangeStart = LastBucket, ShardNumber = 0 },
                    new() { BucketRangeStart = LastBucket, ShardNumber = 1 }
                };
                record.Sharding.BucketMigrations = new Dictionary<int, ShardBucketMigration>
                {
                    [LastBucket] = new()
                    {
                        Bucket = LastBucket,
                        SourceShard = 1,
                        DestinationShard = 2,
                        MigrationIndex = 1,
                        Status = MigrationStatus.Moved
                    }
                };
            });

            using (var store = GetDocumentStore(options))
            {
                // once the upgraded server loads the database, the destination confirms again and the migration completes on its own
                await Sharding.Resharding.WaitForMigrationComplete(store, LastBucket, timeout: TimeSpan.FromSeconds(60));

                var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
                Assert.Equal("0->0, 524288->1, 1015808->2", Format(record.Sharding.BucketRanges));
                Assert.Empty(record.Sharding.BucketMigrations);

                // resharding is no longer blocked
                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "Mikael" }, "users/1");
                    await session.SaveChangesAsync();
                }

                await Sharding.Resharding.MoveShardForId(store, "users/1");
            }
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public async Task MigrationStuckOnBucketRangesLeftByAnOlderVersionCompletesAfterUpgradeEvenWhenItsFailedConfirmIsInTheRaftHistory()
        {
            // On a cluster hit by this bug the confirm already failed under its raft id, and the leader answers that raft id
            // from its Raft history (the last Cluster.LogHistoryMaxEntries commands) without applying it again
            // the raft id carries no database name, so this test needs a migration index no other test in this server uses
            const long migrationIndex = 28095;
            var databaseName = GetDatabaseName();

            // put a confirm under the pre-RavenDB-28095 raft id into the history before the database exists, as an earlier failed confirm would be.
            // The node tag is part of the raft id, so the node must have left the passive state first
            await Server.ServerStore.EnsureNotPassiveAsync();
            var legacyRaftId = ShardingStore.GenerateDestinationMigrationConfirmRaftId(LastBucket, migrationIndex, Server.ServerStore.NodeTag, useNormalizedBucketRanges: false);
            try
            {
                await Server.ServerStore.SendToLeaderAsync(
                    new DestinationMigrationConfirmCommand(LastBucket, migrationIndex, Server.ServerStore.NodeTag, databaseName, legacyRaftId, useNormalizedBucketRanges: false));
            }
            catch (Exception)
            {
                // fails: the database does not exist yet
            }

            using (Server.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
            using (context.OpenReadTransaction())
                Assert.True(Server.ServerStore.Engine.LogHistory.HasHistoryLog(context, legacyRaftId, out _, out _, out _));

            var options = CreateShardedOptions(record =>
            {
                record.Sharding.BucketRanges = new List<ShardBucketRange>
                {
                    new() { BucketRangeStart = 0, ShardNumber = 0 },
                    new() { BucketRangeStart = 524288, ShardNumber = 1 },
                    new() { BucketRangeStart = 1015808, ShardNumber = 2 },
                    new() { BucketRangeStart = LastBucket, ShardNumber = 0 },
                    new() { BucketRangeStart = LastBucket, ShardNumber = 1 }
                };
                record.Sharding.BucketMigrations = new Dictionary<int, ShardBucketMigration>
                {
                    [LastBucket] = new()
                    {
                        Bucket = LastBucket,
                        SourceShard = 1,
                        DestinationShard = 2,
                        MigrationIndex = migrationIndex,
                        Status = MigrationStatus.Moved
                    }
                };
            });
            options.ModifyDatabaseName = _ => databaseName;

            using (var store = GetDocumentStore(options))
            {
                await Sharding.Resharding.WaitForMigrationComplete(store, LastBucket, timeout: TimeSpan.FromSeconds(60));

                var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
                Assert.Equal("0->0, 524288->1, 1015808->2", Format(record.Sharding.BucketRanges));
                Assert.Empty(record.Sharding.BucketMigrations);
            }
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public async Task MovingTheLastBucketThroughThreeShardsCompletesEveryMigration()
        {
            // the default ranges of a 3-shard database end with shard 2, so the last bucket moves 2 -> 0 -> 1 -> 2;
            // before RavenDB-28095 the 3rd migration got stuck at Moved
            using (var store = GetDocumentStore(CreateShardedOptions()))
            {
                foreach (var toShard in new[] { 0, 1, 2 })
                {
                    await Server.ServerStore.Sharding.StartBucketMigration(store.Database, LastBucket, toShard, prefix: null, raftId: RaftIdGenerator.NewId());
                    await Sharding.Resharding.WaitForMigrationComplete(store, LastBucket, timeout: TimeSpan.FromSeconds(60));

                    var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
                    Assert.Equal(toShard, ShardHelper.GetShardNumberFor(record.Sharding, LastBucket));
                    AssertNoZeroWidthOrUnsortedEntries(record.Sharding.BucketRanges);
                }
            }
        }

        private Options CreateShardedOptions(Action<DatabaseRecord> modify = null)
        {
            return new Options
            {
                DatabaseMode = RavenDatabaseMode.Sharded,
                ModifyDatabaseRecord = record =>
                {
                    record.Sharding = new ShardingConfiguration
                    {
                        Shards = new Dictionary<int, DatabaseTopology>
                        {
                            [0] = new() { Members = new List<string> { "A" } },
                            [1] = new() { Members = new List<string> { "A" } },
                            [2] = new() { Members = new List<string> { "A" } }
                        }
                    };

                    modify?.Invoke(record);
                }
            };
        }

        private static void AssertNoZeroWidthOrUnsortedEntries(List<ShardBucketRange> ranges)
        {
            for (var i = 1; i < ranges.Count; i++)
                Assert.True(ranges[i].BucketRangeStart > ranges[i - 1].BucketRangeStart, $"Range {i} does not start after range {i - 1}: [{Format(ranges)}]");
        }

        private static string Format(List<ShardBucketRange> ranges) => string.Join(", ", ranges.Select(r => $"{r.BucketRangeStart}->{r.ShardNumber}"));

        private class User
        {
            public string Name { get; set; }
        }
    }
}
