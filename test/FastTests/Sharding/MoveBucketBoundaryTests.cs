using System;
using System.Collections.Generic;
using System.Linq;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Sharding;
using Raven.Client.Util;
using Raven.Server.Rachis;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Commands;
using Raven.Server.ServerWide.Commands.Sharding;
using Raven.Server.ServerWide.Sharding;
using Raven.Server.Utils;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Sharding
{
    // RavenDB-28095: ShardHelper.MoveBucket must keep BucketRanges normalized when a boundary bucket moves
    public class MoveBucketBoundaryTests : NoDisposalNeeded
    {
        private const int N = ShardHelper.NumberOfBuckets;
        private const int Last = N - 1;

        public MoveBucketBoundaryTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MoveBucketZero_FromMultiBucketRange()
        {
            var record = Record((0, 0), (524288, 1));
            Move(record, 0, 2);
            Move(record, 0, 1);
            Move(record, 0, 0);
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MoveBucketZero_WhenFirstRangeIsSingleBucket_ToNextRangeShard()
        {
            // 0->#2 covers only bucket 0; moving it to #0 must merge with the next range
            var record = Record((0, 2), (1, 0), (524288, 1));
            Move(record, 0, 0);
            AssertRanges(record, (0, 0), (524288, 1));
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MoveBucketZero_WhenFirstRangeIsSingleBucket_ToThirdShard()
        {
            var record = Record((0, 2), (1, 0), (524288, 1));
            Move(record, 0, 1);
            AssertRanges(record, (0, 1), (1, 0), (524288, 1));
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MoveLastBucket_BouncedBetweenShards()
        {
            // 0->#0, 524288->#1, 1015808->#2, then the last bucket bounced between shards
            var record = Record((0, 0), (524288, 1), (1015808, 2));
            Move(record, Last, 0);
            Move(record, Last, 1);
            Move(record, Last, 2);
            AssertRanges(record, (0, 0), (524288, 1), (1015808, 2));
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MoveLastBucket_WhenLastRangeIsSingleBucket_ToPreviousRangeShard()
        {
            // Shape before the bad move: ..., 1048575->#2 (single bucket)
            var record = Record((0, 0), (524288, 1), (Last, 2));
            Move(record, Last, 1);
            AssertRanges(record, (0, 0), (524288, 1));
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MoveLastBucket_WhenLastRangeIsSingleBucket_ToThirdShard()
        {
            var record = Record((0, 0), (524288, 1), (Last, 2));
            Move(record, Last, 0);
            AssertRanges(record, (0, 0), (524288, 1), (Last, 0));
        }

        [RavenTheory(RavenTestCategory.Sharding)]
        [InlineData(0)] // toShard == BucketRanges[^3]: neither last nor [^2]
        [InlineData(1)] // toShard == BucketRanges[^2]: merge into previous
        [InlineData(3)] // brand new shard
        public void MoveFirstBucketOfLastRange(int toShard)
        {
            var record = Record((0, 0), (349525, 1), (699050, 2));
            Move(record, 699050, toShard);
        }

        [RavenTheory(RavenTestCategory.Sharding)]
        [InlineData(0)] // prev shard
        [InlineData(2)] // next shard
        [InlineData(3)] // neither
        public void MoveSingleBucketRangeInTheMiddle(int toShard)
        {
            var record = Record((0, 0), (100, 1), (101, 2), (524288, 0));
            Move(record, 100, toShard);
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MoveSingleBucketRangeInTheMiddle_PrevAndNextOnSameShard_MergesAllThree()
        {
            var record = Record((0, 0), (100, 1), (101, 0), (524288, 2));
            Move(record, 100, 0);
            AssertRanges(record, (0, 0), (524288, 2));
        }

        [RavenTheory(RavenTestCategory.Sharding)]
        [InlineData(0)]
        [InlineData(1)]
        [InlineData(349524)]
        [InlineData(349525)]
        [InlineData(349526)]
        [InlineData(699049)]
        [InlineData(699050)]
        [InlineData(699051)]
        [InlineData(Last - 1)]
        [InlineData(Last)]
        public void MoveSameBucketRepeatedlyAcrossShards(int bucket)
        {
            var record = Record((0, 0), (349525, 1), (699050, 2));
            var shards = new[] { 1, 2, 3, 0, 2, 3, 1, 0, 3, 2, 0, 1 };
            foreach (var shard in shards)
                Move(record, bucket, shard);
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void RandomBoundaryMoves_KeepRangesNormalized()
        {
            var random = new Random(28095);
            var record = Record((0, 0), (262144, 1), (524288, 2), (786432, 3));
            var interesting = new HashSet<int> { 0, 1, 2, Last - 2, Last - 1, Last };

            for (int i = 0; i < 3000; i++)
            {
                // prefer current boundaries (and their neighbours) - that's where the bugs live
                int bucket;
                var pick = random.Next(4);
                if (pick == 0)
                {
                    bucket = interesting.ElementAt(random.Next(interesting.Count));
                }
                else
                {
                    var range = record.Sharding.BucketRanges[random.Next(record.Sharding.BucketRanges.Count)];
                    bucket = Math.Clamp(range.BucketRangeStart + random.Next(-1, 2), 0, Last);
                }

                Move(record, bucket, random.Next(5));
            }
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MoveBucket_RepairsRecordLeftByOlderVersion()
        {
            // As an older version left it: last two entries share start 1048575, bucket 1048575 stuck moving #1 -> #2
            var record = Record((0, 0), (524288, 1), (1015808, 2), (Last, 0), (Last, 1));
            record.MoveBucket(Last, 2);
            AssertRanges(record, (0, 0), (524288, 1), (1015808, 2));
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MoveBucket_DoesNotChangeAValidMappingItDoesNotNeedToChange()
        {
            // normalizing must be a no-op on a valid mapping, so a same-shard move leaves the record untouched
            var record = Record((0, 0), (1, 1), (524288, 2), (Last, 0));
            record.MoveBucket(Last, 0);
            AssertRanges(record, (0, 0), (1, 1), (524288, 2), (Last, 0));
        }

        private static DatabaseRecord StuckMigrationRecord()
        {
            // As an older version left it: bucket 1048575 is being moved from #1 to #2 and the confirm failed with "Overlap detected"
            var record = Record((0, 0), (524288, 1), (1015808, 2), (Last, 0), (Last, 1));
            record.Sharding.Shards = new Dictionary<int, DatabaseTopology>
            {
                [0] = new() { Members = new List<string> { "A" } },
                [1] = new() { Members = new List<string> { "A" } },
                [2] = new() { Members = new List<string> { "A" } }
            };
            record.Sharding.BucketMigrations = new Dictionary<int, ShardBucketMigration>
            {
                [Last] = new() { Bucket = Last, SourceShard = 1, DestinationShard = 2, MigrationIndex = 14544566, Status = MigrationStatus.Moved }
            };
            return record;
        }

        private static DestinationMigrationConfirmCommand Confirm(DatabaseRecord record, bool useNormalizedBucketRanges) =>
            new(Last, 14544566, "A", record.DatabaseName,
                ShardingStore.GenerateDestinationMigrationConfirmRaftId(Last, 14544566, "A", useNormalizedBucketRanges), useNormalizedBucketRanges);

        [RavenFact(RavenTestCategory.Sharding)]
        public void ConfirmingStuckMigration_CompletesIt()
        {
            var record = StuckMigrationRecord();

            Confirm(record, useNormalizedBucketRanges: true).UpdateDatabaseRecord(record, 14544568);

            Assert.Equal(MigrationStatus.OwnershipTransferred, record.Sharding.BucketMigrations[Last].Status);
            AssertRanges(record, (0, 0), (524288, 1), (1015808, 2));
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void ConfirmWithoutNormalizedBucketRanges_AppliesLikeOlderVersions()
        {
            // Raft entries written by older versions (or while the cluster still has older nodes) must apply exactly as they did there
            var record = StuckMigrationRecord();

            var e = Assert.Throws<InvalidOperationException>(() => Confirm(record, useNormalizedBucketRanges: false).UpdateDatabaseRecord(record, 14544568));
            Assert.Contains("Overlap detected", e.Message);
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void ConfirmWithNormalizedBucketRanges_UsesItsOwnRaftId()
        {
            // the leader answers a raft id that is already in its history with the stored result, so the failed legacy confirm must not block the new one
            Assert.NotEqual(
                ShardingStore.GenerateDestinationMigrationConfirmRaftId(Last, 14544566, "A", useNormalizedBucketRanges: false),
                ShardingStore.GenerateDestinationMigrationConfirmRaftId(Last, 14544566, "A", useNormalizedBucketRanges: true));
        }

        private static DatabaseRecord EmptyShardRecord()
        {
            // As an older version left it: shard 2 owns nothing but still has a zero-width entry
            var record = Record((0, 0), (524288, 1), (Last, 2), (Last, 1));
            record.Sharding.Shards = new Dictionary<int, DatabaseTopology>
            {
                [0] = new() { Members = new List<string> { "A" }, PriorityOrder = new List<string>(), ReplicationFactor = 1 },
                [1] = new() { Members = new List<string> { "A" }, PriorityOrder = new List<string>(), ReplicationFactor = 1 },
                [2] = new() { Members = new List<string> { "A" }, PriorityOrder = new List<string>(), ReplicationFactor = 1 }
            };
            record.Sharding.Prefixed = new List<PrefixedShardingSetting>();
            return record;
        }

        private static DeleteDatabaseCommand DeleteShard2(DatabaseRecord record, bool useNormalizedBucketRanges) =>
            new(ShardHelper.ToShardName(record.DatabaseName, 2), "raft-delete")
            {
                FromNodes = new[] { "A" },
                ClusterNodes = new[] { "A" },
                HardDelete = true,
                UseNormalizedBucketRanges = useNormalizedBucketRanges
            };

        [RavenFact(RavenTestCategory.Sharding)]
        public void DeletingLastCopyOfEmptyShard_SucceedsAndDropsItsZeroBucketEntry()
        {
            var record = EmptyShardRecord();

            DeleteShard2(record, useNormalizedBucketRanges: true).UpdateDatabaseRecord(record, 1);

            AssertRanges(record, (0, 0), (524288, 1));
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void DeleteWithoutNormalizedBucketRanges_AppliesLikeOlderVersions()
        {
            var record = EmptyShardRecord();

            var e = Assert.Throws<RachisApplyException>(() => DeleteShard2(record, useNormalizedBucketRanges: false).UpdateDatabaseRecord(record, 1));
            Assert.Contains("still contains buckets", e.Message);
            AssertRanges(record, (0, 0), (524288, 1), (Last, 2), (Last, 1));
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MoveBucket_RepairsUnsortedPrefixedRanges()
        {
            // what AddPrefixedShardingSettingCommand leaves after reusing the block of a deleted prefix: block 2M appended after block 3M.
            // A validator that checks every entry must not turn this into a migration that fails forever
            var record = Record((0, 0), (524288, 1), (N, 0), (3 * N, 2), (2 * N, 3));
            record.Sharding.Prefixed = new List<PrefixedShardingSetting>
            {
                new PrefixedShardingSetting("x/") { Shards = new List<int> { 0 }, BucketRangeStart = N }
            };

            record.MoveBucket(10, 1);

            AssertRanges(record, (0, 0), (10, 1), (11, 0), (524288, 1), (N, 0), (2 * N, 3), (3 * N, 2));
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void DoesShardHaveBuckets_IgnoresZeroBucketEntry()
        {
            // 1048575->#2 is followed by 1048575->#1, so shard 2 owns nothing
            var config = new ShardingConfiguration
            {
                BucketRanges = Ranges((0, 0), (524288, 1), (Last, 2), (Last, 1))
            };

            var raw = new RawShardingConfiguration(config);
            Assert.Equal(1, ClientShardHelper.FindBucketShard(config.BucketRanges, Last));
            Assert.False(raw.DoesShardHaveBuckets(2), "shard 2 covers zero buckets and must be deletable");
            Assert.True(raw.DoesShardHaveBuckets(1));
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MoveLastBucketOfMainRange_WithPrefixedRanges_DoesNotTouchPrefixedRanges()
        {
            // prefixed ranges live after the main range: BucketRanges[^1] is not the range holding bucket 1048575
            var record = Record((0, 0), (524288, 1), (N, 2), (N + N / 2, 3));
            record.Sharding.Prefixed = new List<PrefixedShardingSetting>
            {
                new PrefixedShardingSetting("users/") { Shards = new List<int> { 2, 3 }, BucketRangeStart = N }
            };

            Move(record, Last, 0, prefixed: true);
            Move(record, Last, 2, prefixed: true);
            Move(record, Last, 1, prefixed: true);
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MixedVersionCluster_SameConfirmOnValidPrefixedRecord_RoutesBucketDifferentlyOnOldAndNewNodes()
        {
            // Why UseNormalizedBucketRanges must travel with the Raft entry: during a rolling upgrade every node applies the same
            // DestinationMigrationConfirmCommand with its own code. On this valid record both versions succeed, but disagree on the owner
            // of bucket 1048575: the old code checks BucketRanges[^1], which belongs to the prefixed block, sees shard 3 and skips the move
            DatabaseRecord MigratingLastBucketToShard3()
            {
                var record = Record((0, 0), (524288, 1), (N, 2), (N + N / 2, 3));
                record.Sharding.Prefixed = new List<PrefixedShardingSetting>
                {
                    new PrefixedShardingSetting("users/") { Shards = new List<int> { 2, 3 }, BucketRangeStart = N }
                };
                record.Sharding.Shards = Enumerable.Range(0, 4).ToDictionary(shard => shard, _ => new DatabaseTopology { Members = new List<string> { "A" } });
                record.Sharding.BucketMigrations = new Dictionary<int, ShardBucketMigration>
                {
                    [Last] = new() { Bucket = Last, SourceShard = 1, DestinationShard = 3, MigrationIndex = 100, Status = MigrationStatus.Moved }
                };
                return record;
            }

            void ApplyConfirm(DatabaseRecord record, bool useNormalizedBucketRanges) =>
                new DestinationMigrationConfirmCommand(Last, 100, "A", record.DatabaseName,
                        ShardingStore.GenerateDestinationMigrationConfirmRaftId(Last, 100, "A", useNormalizedBucketRanges), useNormalizedBucketRanges)
                    .UpdateDatabaseRecord(record, 101);

            var onOldNode = MigratingLastBucketToShard3();
            ApplyConfirm(onOldNode, useNormalizedBucketRanges: false);

            var onNewNode = MigratingLastBucketToShard3();
            ApplyConfirm(onNewNode, useNormalizedBucketRanges: true);

            Assert.Equal(MigrationStatus.OwnershipTransferred, onOldNode.Sharding.BucketMigrations[Last].Status);
            Assert.Equal(MigrationStatus.OwnershipTransferred, onNewNode.Sharding.BucketMigrations[Last].Status);

            Assert.Equal(1, ClientShardHelper.FindBucketShard(onOldNode.Sharding.BucketRanges, Last));
            Assert.Equal(3, ClientShardHelper.FindBucketShard(onNewNode.Sharding.BucketRanges, Last));
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void Validation_AcceptsSameShardAcrossPrefixBlockBoundary()
        {
            // valid config produced by FillPrefixedSharding: main range ends on #1, prefixed range starts on #1
            var record = Record((0, 0), (524288, 1), (N, 1), (N + N / 2, 2));
            record.Sharding.Prefixed = new List<PrefixedShardingSetting>
            {
                new PrefixedShardingSetting("users/") { Shards = new List<int> { 1, 2 }, BucketRangeStart = N }
            };

            Move(record, 10, 2, prefixed: true);
        }

        [RavenFact(RavenTestCategory.Sharding, Skip = "Separate bug from RavenDB-28095: AddPrefixedShardingSettingCommand appends the ranges of a reused block out of order")]
        public void AddPrefixedSetting_ReusingGapLeftByDeletedPrefix_KeepsRangesSorted()
        {
            // not part of RavenDB-28095's MoveBucket bug, but the same class: another writer that leaves BucketRanges unsorted
            var record = Record((0, 0), (524288, 1));
            record.Sharding.Shards = new Dictionary<int, DatabaseTopology> { [0] = new(), [1] = new(), [2] = new(), [3] = new() };

            void Add(string prefix, int shard) =>
                new AddPrefixedShardingSettingCommand(
                    new PrefixedShardingSetting(prefix) { Shards = new List<int> { shard } }, record.DatabaseName, "raft-" + prefix).UpdateDatabaseRecord(record, 1);

            Add("a/", 0); // 1M block
            Add("b/", 1); // 2M block
            Add("c/", 2); // 3M block

            new DeletePrefixedShardingSettingCommand(
                new PrefixedShardingSetting("b/"), record.DatabaseName, "raft-del").UpdateDatabaseRecord(record, 2);

            Add("d/", 3); // reuses the 2M gap

            var d = record.Sharding.Prefixed.Single(p => p.Prefix == "d/");
            Assert.Equal(3, ClientShardHelper.FindBucketShard(record.Sharding.BucketRanges, d.BucketRangeStart));

            var c = record.Sharding.Prefixed.Single(p => p.Prefix == "c/");
            Assert.True(2 == ClientShardHelper.FindBucketShard(record.Sharding.BucketRanges, c.BucketRangeStart),
                $"bucket of 'c/' routed to the wrong shard: [{Describe(record.Sharding.BucketRanges)}]");

            AssertNormalized(record.Sharding.BucketRanges, prefixed: true, $"[{Describe(record.Sharding.BucketRanges)}]");
        }

        private static DatabaseRecord Record(params (int Start, int Shard)[] ranges)
        {
            return new DatabaseRecord("MoveBucketBoundaryTests")
            {
                Sharding = new ShardingConfiguration
                {
                    BucketRanges = Ranges(ranges),
                    Shards = new Dictionary<int, DatabaseTopology>()
                }
            };
        }

        private static List<ShardBucketRange> Ranges(params (int Start, int Shard)[] ranges) =>
            ranges.Select(r => new ShardBucketRange { BucketRangeStart = r.Start, ShardNumber = r.Shard }).ToList();

        private static void AssertRanges(DatabaseRecord record, params (int Start, int Shard)[] expected)
        {
            Assert.Equal(Describe(Ranges(expected)), Describe(record.Sharding.BucketRanges));
        }

        private static string Describe(List<ShardBucketRange> ranges) =>
            string.Join(", ", ranges.Select(r => $"{r.BucketRangeStart}->#{r.ShardNumber}"));

        private static void Move(DatabaseRecord record, int bucket, int toShard, bool prefixed = false)
        {
            var before = record.Sharding.BucketRanges.Select(r => new ShardBucketRange { BucketRangeStart = r.BucketRangeStart, ShardNumber = r.ShardNumber }).ToList();
            var description = $"MoveBucket({bucket}, #{toShard}) on [{Describe(before)}]";

            try
            {
                record.MoveBucket(bucket, toShard);
            }
            catch (Exception e)
            {
                throw new InvalidOperationException($"{description} threw: {e.Message}", e);
            }

            var after = record.Sharding.BucketRanges;
            AssertNormalized(after, prefixed, $"{description} produced [{Describe(after)}]");

            // ownership is piecewise constant, so comparing it at every breakpoint of both mappings proves equality everywhere
            var probes = new SortedSet<int> { bucket };
            foreach (var r in before.Concat(after))
            {
                probes.Add(r.BucketRangeStart);
                if (r.BucketRangeStart > 0)
                    probes.Add(r.BucketRangeStart - 1);
            }

            foreach (var probe in probes)
            {
                var expected = probe == bucket ? toShard : ClientShardHelper.FindBucketShard(before, probe);
                var actual = ClientShardHelper.FindBucketShard(after, probe);
                Assert.True(expected == actual, $"{description} produced [{Describe(after)}]: bucket {probe} expected on #{expected}, actual #{actual}");
            }
        }

        private static void AssertNormalized(List<ShardBucketRange> ranges, bool prefixed, string description)
        {
            Assert.True(ranges.Count > 0, description);
            Assert.True(ranges[0].BucketRangeStart == 0, $"first range must start at 0. {description}");

            for (int i = 1; i < ranges.Count; i++)
            {
                var prev = ranges[i - 1];
                var current = ranges[i];

                Assert.True(current.BucketRangeStart > prev.BucketRangeStart, $"starts must be strictly increasing at index {i}. {description}");

                var sameBlock = current.BucketRangeStart / N == prev.BucketRangeStart / N;
                if (sameBlock)
                    Assert.True(current.ShardNumber != prev.ShardNumber, $"neighbours {i - 1} and {i} must be on different shards. {description}");
                else
                    Assert.True(current.BucketRangeStart % N == 0, $"a new prefix block must start at a multiple of {N}, index {i}. {description}");
            }

            if (prefixed == false)
                Assert.True(ranges[^1].BucketRangeStart <= Last, $"last range must cover at least one bucket. {description}");
        }
    }
}
