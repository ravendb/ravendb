using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Raven.Client.Documents.Operations.ETL;
using Raven.Client.Documents.Operations.Replication;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Server;
using Raven.Server.Config;
using Raven.Server.Documents.Replication;
using Raven.Server.Documents.Replication.Stats;
using Raven.Tests.Core.Utils.Entities;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Server.Replication
{
    public class ExternalReplicationTests : ReplicationTestBase
    {
        public ExternalReplicationTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenTheory(RavenTestCategory.Replication)]
        [RavenData(3000, DatabaseMode = RavenDatabaseMode.All)]
        public async Task ExternalReplicationShouldWorkWithSmallTimeoutStress(Options options, int timeout)
        {
            using (var store1 = GetDocumentStore(new Options(options)
            {
                ModifyDatabaseName = s => $"{s}_FooBar-1"
            }))
            using (var store2 = GetDocumentStore(new Options(options)
            {
                ModifyDatabaseName = s => $"{s}_FooBar-2"
            }))
            using (var store3 = GetDocumentStore(new Options(options)
            {
                ModifyDatabaseName = s => $"{s}_FooBar-3"
            }))
            {
                await SetupReplicationAsync(store1, store2, store3);

                using (var s1 = store1.OpenSession())
                {
                    s1.Store(new User(), "foo/bar");
                    s1.SaveChanges();
                }
                // SlowTests uses the regular old value of 3000mSec. But if called from StressTests - needs more timeout
                Assert.True(WaitForDocument(store2, "foo/bar", timeout), store2.Identifier);
                Assert.True(WaitForDocument(store3, "foo/bar", timeout), store3.Identifier);
            }
        }

        [RavenTheory(RavenTestCategory.Replication)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task DelayedExternalReplication(Options options)
        {
            using (var store1 = GetDocumentStore(options))
            using (var store2 = GetDocumentStore(options))
            {
                var delay = TimeSpan.FromSeconds(5);
                var externalTask = new ExternalReplication(store2.Database, "DelayedExternalReplication")
                {
                    DelayReplicationFor = delay
                };
                await AddWatcherToReplicationTopology(store1, externalTask);
                DateTime date;

                using (var s1 = store1.OpenSession())
                {
                    s1.Store(new User(), "foo/bar");
                    date = DateTime.UtcNow;
                    s1.SaveChanges();
                }

                Assert.True(WaitForDocument(store2, "foo/bar"));
                var elapsed = DateTime.UtcNow - date;
                Assert.True(elapsed >= delay, $" only {elapsed}/{delay} ticks elapsed");
            }
        }

        [RavenFact(RavenTestCategory.Replication)]
        public async Task ExternalReplicationShouldNotBeCountedAsSiblingInWaitForReplicationWithMajority()
        {
            using (var store1 = GetDocumentStore())
            using (var store2 = GetDocumentStore())
            {
                await SetupReplicationAsync(store1, store2);

                using (var s1 = store1.OpenSession())
                {
                    s1.Store(new User(), "foo/bar");
                    s1.SaveChanges();
                }

                // once the document arrived, the external replication connection was established
                // and the destination Url was resolved to this server's own url
                Assert.True(WaitForDocument(store2, "foo/bar"));

                // any database record change will cause ReplicationLoader.HandleTopologyChange
                // to recompute the number of siblings, this time with the resolved external destination url
                await store1.Maintenance.SendAsync(new PutConnectionStringOperation<RavenConnectionString>(new RavenConnectionString
                {
                    Name = "dummy",
                    Database = "dummy",
                    TopologyDiscoveryUrls = store1.Urls
                }));

                var database = await GetDocumentDatabaseInstanceFor(store1);

                // the database group has a single node, so there are no siblings
                // and a majority write-assurance requires 0 replicas
                var minReplicas = WaitForValue(() => database.ReplicationLoader.GetMinNumberOfReplicas(), 0, timeout: 5000);
                Assert.Equal(0, minReplicas);
                Assert.Equal(0, database.ReplicationLoader.NumberOfSiblingsInInternalReplication);

                using (var s1 = store1.OpenSession())
                {
                    s1.Advanced.WaitForReplicationAfterSaveChanges(timeout: TimeSpan.FromSeconds(10), majority: true);
                    s1.Store(new User(), "foo/bar/2");
                    s1.SaveChanges();
                }
            }
        }

        [RavenTheory(RavenTestCategory.Replication | RavenTestCategory.Cluster)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task RavenDB_17187_CheckInternalShowsInStats(Options options)
        {
            var database = GetDatabaseName();
            var cluster = await CreateRaftCluster(3);
            await CreateDatabaseInClusterForMode(database, 3, cluster, options.DatabaseMode);

            using (var store1 = new DocumentStore
            {
                Urls = new[] { cluster.Nodes[0].WebUrl },
                Conventions = { DisableTopologyUpdates = true },
                Database = database,
            }.Initialize())
            using (var store2 = new DocumentStore
            {
                Urls = new[] { cluster.Nodes[1].WebUrl },
                Conventions = { DisableTopologyUpdates = true },
                Database = database,
            }.Initialize())
            using (var store3 = new DocumentStore
            {
                Urls = new[] { cluster.Nodes[2].WebUrl },
                Conventions = { DisableTopologyUpdates = true },
                Database = database
            }.Initialize())
            {
                using (var s1 = store1.OpenSession(database))
                {
                    s1.Store(new User(), "foo/bar/store1");
                    s1.SaveChanges();
                }

                using (var s2 = store2.OpenSession(database))
                {
                    s2.Store(new User(), "foo/bar/store2");
                    s2.SaveChanges();
                }

                using (var s3 = store3.OpenSession(database))
                {
                    s3.Store(new User(), "foo/bar/store3");
                    s3.SaveChanges();
                }

                WaitForDocumentInAllStores("foo/bar/store1");
                WaitForDocumentInAllStores("foo/bar/store2");
                WaitForDocumentInAllStores("foo/bar/store3");

                var db = await cluster.Nodes[0].ServerStore.DatabasesLandlord.TryGetOrCreateResourceStore(options.DatabaseMode == RavenDatabaseMode.Single
                    ? database
                    : await Sharding.GetShardDatabaseNameForDocAsync((DocumentStore)store1, "foo/bar/store1"));
                var collector = new LiveReplicationPerformanceCollector(db);
                var stats = await collector.Stats.DequeueAsync();
                var incomingCount = stats.Count(performanceStats => performanceStats is LiveReplicationPerformanceCollector.IncomingPerformanceStats perf &&
                                                                    perf.Type == LiveReplicationPerformanceCollector.ReplicationPerformanceType.IncomingInternal);
                var outgoingCount = stats.Count(performanceStats => performanceStats is LiveReplicationPerformanceCollector.OutgoingPerformanceStats perf &&
                                                                   perf.Type == LiveReplicationPerformanceCollector.ReplicationPerformanceType.OutgoingInternal);
                Assert.True(stats.Count == 4, GetFailureMessage());
                Assert.Equal(2, incomingCount);
                Assert.Equal(2, outgoingCount);

                void WaitForDocumentInAllStores(string documentId)
                {
                    Assert.True(WaitForDocument(store1, documentId));
                    Assert.True(WaitForDocument(store2, documentId));
                    Assert.True(WaitForDocument(store3, documentId));
                }

                string GetFailureMessage()
                {
                    var databaseMembers = store1.Maintenance.Server.Send(new GetDatabaseRecordOperation(db.Name)).Topology.Members;
                    var clusterMembers = cluster.Leader.ServerStore.GetClusterTopology().Members.Keys.ToList();

                    return $"Failure encountered for database '{db.Name}'.{Environment.NewLine}" +
                           $"Expected stats count: 4, but actual stats count: {stats.Count}.{Environment.NewLine}" +
                           $"Current stats:{Environment.NewLine}" +
                           $"- Incoming internal handlers count: {incomingCount}{Environment.NewLine}" +
                           $"- Outgoing internal handlers count: {outgoingCount}{Environment.NewLine}" +
                           $"Database member nodes: [{string.Join(", ", databaseMembers)}]{Environment.NewLine}" +
                           $"Cluster member nodes: [{string.Join(", ", clusterMembers)}]";
                }
            }
        }

        [RavenTheory(RavenTestCategory.Replication)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task RavenDB_17187_CheckExternalShowsInStats(Options options)
        {
            var database = GetDatabaseName();

            using (var sender = GetNewServer(new ServerCreationOptions { }))
            using (var receiver = GetNewServer(new ServerCreationOptions { }))
            using (var senderStore = GetDocumentStore(new Options(options)
            {
                Server = sender,
                CreateDatabase = true,
                ModifyDatabaseName = (s) => database
            }))
            using (var receiverStore = GetDocumentStore(new Options(options)
            {
                Server = receiver,
                CreateDatabase = true,
                ModifyDatabaseName = (s) => database
            }))
            {
                await SetupReplicationAsync(senderStore, receiverStore);

                using (var session = senderStore.OpenSession(database))
                {
                    session.Store(new User(), "foo/bar");
                    session.SaveChanges();
                }

                Assert.True(WaitForDocument(receiverStore, "foo/bar"));

                var collector = await GetPerformanceCollectorAsync(senderStore, sender);
                var stats = await collector.Stats.DequeueAsync();
                Assert.Equal(1, stats.Count);
                Assert.Equal(LiveReplicationPerformanceCollector.ReplicationPerformanceType.OutgoingExternal, ((LiveReplicationPerformanceCollector.OutgoingPerformanceStats)stats[0]).Type);

                var expectedStatsCount = options.DatabaseMode == RavenDatabaseMode.Single ? 1 : 3; // for sharding we have 3 incoming connections (one for each shard in source)

                List<LiveReplicationPerformanceCollector.IReplicationPerformanceStats> stats2 = null;
                var statsCount = await WaitForValueAsync(async () =>
                {
                    var collector2 = await GetPerformanceCollectorAsync(receiverStore, receiver);
                    stats2 = await collector2.Stats.DequeueAsync();
                    return stats2.Count;
                }, expectedStatsCount);

                Assert.NotNull(stats2);
                Assert.Equal(expectedStatsCount, statsCount);
                for (var i = 0; i < expectedStatsCount; i++)
                {
                    Assert.Equal(LiveReplicationPerformanceCollector.ReplicationPerformanceType.IncomingExternal, ((LiveReplicationPerformanceCollector.IncomingPerformanceStats)stats2[i]).Type);
                }

                async Task<LiveReplicationPerformanceCollector> GetPerformanceCollectorAsync(DocumentStore store, RavenServer server)
                {
                    var db = await server.ServerStore.DatabasesLandlord.TryGetOrCreateResourceStore(options.DatabaseMode == RavenDatabaseMode.Single
                        ? database
                        : await Sharding.GetShardDatabaseNameForDocAsync(store, "foo/bar"));
                    return new LiveReplicationPerformanceCollector(db);
                }
            }
        }

        [RavenTheory(RavenTestCategory.Replication)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task EditExternalReplication(Options options)
        {
            using (var store1 = GetDocumentStore(options))
            using (var store2 = GetDocumentStore(options))
            {
                var delay = TimeSpan.FromSeconds(5);
                var externalTask = new ExternalReplication(store2.Database, "DelayedExternalReplication")
                {
                    DelayReplicationFor = delay
                };
                await AddWatcherToReplicationTopology(store1, externalTask);
                DateTime date;

                using (var s1 = store1.OpenSession())
                {
                    s1.Store(new User(), "foo/bar");
                    date = DateTime.UtcNow;
                    s1.SaveChanges();
                }

                Assert.True(WaitForDocument(store2, "foo/bar"));
                var elapsed = DateTime.UtcNow - date;
                Assert.True(elapsed >= delay, $" only {elapsed}/{delay} ticks elapsed");

                delay = TimeSpan.Zero;
                externalTask.DelayReplicationFor = delay;
                var op = new UpdateExternalReplicationOperation(externalTask);
                await store1.Maintenance.SendAsync(op);

                using (var s1 = store1.OpenSession())
                {
                    s1.Store(new User(), "foo/bar");
                    date = DateTime.UtcNow;
                    s1.SaveChanges();
                }

                Assert.True(WaitForDocument(store2, "foo/bar"));
                var elapsedTime = DateTime.UtcNow - date;
                Assert.True(elapsedTime >= delay && elapsedTime < elapsed, $" only {elapsed}/{delay} ticks elapsed");
            }
        }

        [RavenTheory(RavenTestCategory.Replication)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task CanChangeConnectionString(Options options)
        {
            using (var store1 = GetDocumentStore(options))
            using (var store2 = GetDocumentStore(options))
            {
                var externalReplication = new ExternalReplication
                {
                    ConnectionStringName = "ExReplication"
                };
                await store1.Maintenance.SendAsync(new PutConnectionStringOperation<RavenConnectionString>(new RavenConnectionString
                {
                    Name = externalReplication.ConnectionStringName,
                    Database = "NotExist",
                    TopologyDiscoveryUrls = store1.Urls
                }));
                await store1.Maintenance.SendAsync(new UpdateExternalReplicationOperation(externalReplication));

                using (var s1 = store1.OpenSession())
                {
                    s1.Store(new User(), "foo/bar");
                    s1.SaveChanges();
                }

                Assert.False(WaitForDocument(store2, "foo/bar", timeout: 5_000));

                await store1.Maintenance.SendAsync(new PutConnectionStringOperation<RavenConnectionString>(new RavenConnectionString
                {
                    Name = externalReplication.ConnectionStringName,
                    Database = store2.Database,
                    TopologyDiscoveryUrls = store1.Urls
                }));

                Assert.True(WaitForDocument(store2, "foo/bar", timeout: 5_000));

                await store1.Maintenance.SendAsync(new PutConnectionStringOperation<RavenConnectionString>(new RavenConnectionString
                {
                    Name = externalReplication.ConnectionStringName,
                    Database = "NotExist",
                    TopologyDiscoveryUrls = store1.Urls
                }));

                using (var s1 = store1.OpenSession())
                {
                    s1.Store(new User(), "foo/bar/2");
                    s1.SaveChanges();
                }
                Assert.False(WaitForDocument(store2, "foo/bar/2", timeout: 5_000));
            }
        }

        [RavenTheory(RavenTestCategory.Replication)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task ExternalReplicationToNonExistingDatabase(Options options)
        {
            using (var store1 = GetDocumentStore(options))
            using (var store2 = GetDocumentStore(options))
            {
                var externalTask = new ExternalReplication(store2.Database + "test", $"Connection to {store2.Database} test");
                await AddWatcherToReplicationTopology(store1, externalTask);
            }
        }

        [RavenTheory(RavenTestCategory.Replication)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task ExternalReplicationToNonExistingNode(Options options)
        {
            using (var store1 = GetDocumentStore(options))
            {
                var externalTask = new ExternalReplication(store1.Database + "test", $"Connection to {store1.Database} test");
                await AddWatcherToReplicationTopology(store1, externalTask, new[] { "http://1.2.3.4:8080" });
            }
        }

        [RavenFact(RavenTestCategory.Replication | RavenTestCategory.Cluster)]
        public async Task RavenDB_28171_ExternalReplicationMustReconnectAfterFailingWhileNodeIsCandidate()
        {
            var settings = new Dictionary<string, string>(DefaultClusterSettings)
            {
                [RavenConfiguration.GetKey(x => x.Replication.RetryReplicateAfter)] = "1",
                [RavenConfiguration.GetKey(x => x.Replication.ReplicationMinimalHeartbeat)] = "1"
            };

            var (nodes, leader) = await CreateRaftCluster(numberOfNodes: 2, shouldRunInMemory: false, leaderIndex: 0, customSettings: settings);
            var follower = nodes.Single(n => n != leader);

            var destinationServer = GetNewServer();

            using (var source = GetDocumentStore(new Options
            {
                Server = follower,
                ReplicationFactor = 1,
                ModifyDatabaseRecord = r => r.Topology = new DatabaseTopology { Members = new List<string> { follower.ServerStore.NodeTag } }
            }))
            using (var destination = GetDocumentStore(new Options { Server = destinationServer }))
            {
                await SetupReplicationAsync(source, destination);

                using (var session = source.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "before" }, "users/1");
                    await session.SaveChangesAsync();
                }
                Assert.True(WaitForDocument(destination, "users/1"), "external replication did not work before the test started");

                var database = await Databases.GetDocumentDatabaseInstanceFor(follower, source);
                var loader = database.ReplicationLoader;

                // 1. Take the leader down: the follower cannot win an election in a 2-node cluster and stays a Candidate.
                var leaderInfo = await DisposeServerAndWaitForFinishOfDisposalAsync(leader);
                var becameCandidate = await WaitForValueAsync(() => follower.ServerStore.CurrentRachisState == RachisState.Candidate, true, timeout: 10_000);
                Assert.True(becameCandidate, $"follower did not become a Candidate, state is {follower.ServerStore.CurrentRachisState}");
                var candidateSince = Stopwatch.StartNew();

                // 2. Break the external replication connection while the follower is a Candidate.
                await destination.Maintenance.Server.SendAsync(new ToggleDatabasesStateOperation(destination.Database, disable: true));
                using (var session = source.OpenAsyncSession())
                {
                    // makes the outgoing handler send a batch now, so it notices the broken connection without waiting for a heartbeat
                    await session.StoreAsync(new User { Name = "during" }, "users/during");
                    await session.SaveChangesAsync();
                }

                // 3. Wait until the connection has failed, then until a reconnect attempt is due and at least one more
                //    ForceTryReconnectAll tick (Replication.RetryReplicateAfterInSec = 1) has run, all while the node is still a Candidate.
                var failed = await WaitForValueAsync(() => loader.OutgoingHandlers.Any(h => h.Destination is ExternalReplication) == false &&
                                                           GetExternalReplicationFailureInfo(loader)?.RetriesCount > 0, true, timeout: 10_000);
                Assert.True(failed, $"the external replication connection did not fail after disabling the destination ({DescribeExternalReplicationState(loader)})");

                var retryOn = GetExternalReplicationFailureInfo(loader).RetryOn;
                var delay = retryOn + TimeSpan.FromSeconds(2.5) - DateTime.UtcNow;
                if (delay > TimeSpan.Zero)
                    await Task.Delay(delay);

                Assert.True(follower.ServerStore.CurrentRachisState == RachisState.Candidate,
                    $"the follower left the Candidate state before a reconnect attempt was due, state is {follower.ServerStore.CurrentRachisState}");

                // 4. The due reconnect attempt found no responsible node, so the failed connection must still wait in the reconnect queue,
                //    unless the deferred refresh already ran while the node was a Candidate and dropped the task, which is also correct.
                var keptForRetry = await WaitForValueAsync(() => loader.ReconnectQueue.OfType<ExternalReplication>().Any() ||
                                                                 loader.Destinations.OfType<ExternalReplication>().Any() == false, true, timeout: 3_000);
                Assert.True(keptForRetry,
                    $"the failed external replication was dropped from the reconnect queue while the node was a Candidate, " +
                    $"{candidateSince.Elapsed} after the node became a Candidate ({DescribeExternalReplicationState(loader)})");

                // 5. Restore the destination and the leader.
                await destination.Maintenance.Server.SendAsync(new ToggleDatabasesStateOperation(destination.Database, disable: false));
                await ReviveNodeAsync(leaderInfo, new ServerCreationOptions
                {
                    RunInMemory = false,
                    DeletePrevious = false,
                    RegisterForDisposal = true,
                    CustomSettings = new Dictionary<string, string>(settings)
                });

                var backFromCandidate = await WaitForValueAsync(() => follower.ServerStore.CurrentRachisState is RachisState.Follower or RachisState.Leader,
                    true, timeout: 15_000);
                Assert.True(backFromCandidate, $"follower did not leave the Candidate state, state is {follower.ServerStore.CurrentRachisState}");

                // 6. New writes must reach the destination. Wait past the deferred refresh (15 s) and several reconnect ticks.
                using (var session = source.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "after" }, "users/2");
                    await session.SaveChangesAsync();
                }

                Assert.True(WaitForDocument(destination, "users/2", timeout: 40_000),
                    $"external replication did not reconnect after the node returned from the Candidate state ({DescribeExternalReplicationState(loader)})");
            }
        }

        [RavenFact(RavenTestCategory.Replication | RavenTestCategory.Cluster)]
        public async Task RavenDB_28171_RetryPutBackWhileTaskIsBeingDroppedMustLeaveReconnectQueue()
        {
            var settings = new Dictionary<string, string>(DefaultClusterSettings)
            {
                [RavenConfiguration.GetKey(x => x.Replication.RetryReplicateAfter)] = "1",
                [RavenConfiguration.GetKey(x => x.Replication.ReplicationMinimalHeartbeat)] = "1"
            };

            var (nodes, leader) = await CreateRaftCluster(numberOfNodes: 2, shouldRunInMemory: false, leaderIndex: 0, customSettings: settings);
            var follower = nodes.Single(n => n != leader);

            var destinationServer = GetNewServer();

            using (var source = GetDocumentStore(new Options
            {
                Server = follower,
                ReplicationFactor = 1,
                ModifyDatabaseRecord = r => r.Topology = new DatabaseTopology { Members = new List<string> { follower.ServerStore.NodeTag } }
            }))
            using (var destination = GetDocumentStore(new Options { Server = destinationServer }))
            {
                await SetupReplicationAsync(source, destination);

                using (var session = source.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "before" }, "users/1");
                    await session.SaveChangesAsync();
                }
                Assert.True(WaitForDocument(destination, "users/1"), "external replication did not work before the test started");

                var database = await Databases.GetDocumentDatabaseInstanceFor(follower, source);
                var loader = database.ReplicationLoader;

                // 1. Make the follower a Candidate, so the task is nobody's, and break the connection, so the task waits in the reconnect queue.
                await DisposeServerAndWaitForFinishOfDisposalAsync(leader);
                var becameCandidate = await WaitForValueAsync(() => follower.ServerStore.CurrentRachisState == RachisState.Candidate, true, timeout: 10_000);
                Assert.True(becameCandidate, $"follower did not become a Candidate, state is {follower.ServerStore.CurrentRachisState}");
                var candidateSince = Stopwatch.StartNew();

                await destination.Maintenance.Server.SendAsync(new ToggleDatabasesStateOperation(destination.Database, disable: true));
                using (var session = source.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "during" }, "users/during");
                    await session.SaveChangesAsync();
                }

                var failed = await WaitForValueAsync(() => loader.OutgoingHandlers.Any(h => h.Destination is ExternalReplication) == false &&
                                                           GetExternalReplicationFailureInfo(loader) != null, true, timeout: 10_000);
                Assert.True(failed, $"the external replication connection did not fail after disabling the destination ({DescribeExternalReplicationState(loader)})");

                // 2. While a retry tick holds the entry out of the queue (the task is not ours, so it is about to put it back),
                //    run the database refresh. As a Candidate it drops the task through DropOutgoingConnections, which cannot
                //    find the entry in the queue at that moment.
                var droppedWhileTickHeldEntry = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var hookRan = 0;
                var laterRequeues = 0;

                loader.ForTestingPurposesOnly().BeforeRequeueingNotMyExternalReplication = node =>
                {
                    if (node is ExternalReplication == false)
                        return;

                    if (Interlocked.Exchange(ref hookRan, 1) == 1)
                    {
                        Interlocked.Increment(ref laterRequeues);
                        return;
                    }

                    try
                    {
                        database.RefreshFeaturesAsync().AsTask().Wait(TimeSpan.FromSeconds(30));
                        droppedWhileTickHeldEntry.TrySetResult(loader.Destinations.OfType<ExternalReplication>().Any() == false);
                    }
                    catch (Exception e)
                    {
                        droppedWhileTickHeldEntry.TrySetException(e);
                    }
                };

                var hookFinished = await Task.WhenAny(droppedWhileTickHeldEntry.Task, Task.Delay(TimeSpan.FromSeconds(10))) == droppedWhileTickHeldEntry.Task;
                Assert.True(hookFinished, $"no retry tick reached the 'not my task' branch ({DescribeExternalReplicationState(loader)})");
                Assert.True(await droppedWhileTickHeldEntry.Task, "the refresh did not drop the external replication while the node was a Candidate");

                // 3. The tick puts the entry back. Let a few more ticks run (Replication.RetryReplicateAfterInSec = 1): a dropped task's retry
                //    must be skipped on the next tick, so it never reaches the 'not my task' branch again and is gone from the queue.
                await Task.Delay(TimeSpan.FromSeconds(3));

                Assert.True(Volatile.Read(ref laterRequeues) == 0 && loader.ReconnectQueue.OfType<ExternalReplication>().Any() == false,
                    $"the retry of a dropped external replication was put back {Volatile.Read(ref laterRequeues)} more time(s), " +
                    $"{candidateSince.Elapsed} after the node became a Candidate ({DescribeExternalReplicationState(loader)})");
            }
        }

        [RavenFact(RavenTestCategory.Replication | RavenTestCategory.Cluster)]
        public async Task RavenDB_28171_RetryOfDroppedDestinationStartedLateMustBeDiscarded()
        {
            var settings = new Dictionary<string, string>(DefaultClusterSettings)
            {
                [RavenConfiguration.GetKey(x => x.Replication.RetryReplicateAfter)] = "1",
                [RavenConfiguration.GetKey(x => x.Replication.ReplicationMinimalHeartbeat)] = "1"
            };

            var (nodes, leader) = await CreateRaftCluster(numberOfNodes: 2, shouldRunInMemory: false, leaderIndex: 0, customSettings: settings);
            var follower = nodes.Single(n => n != leader);

            var destinationServer = GetNewServer();

            using (var source = GetDocumentStore(new Options
            {
                Server = follower,
                ReplicationFactor = 1,
                ModifyDatabaseRecord = r => r.Topology = new DatabaseTopology { Members = new List<string> { follower.ServerStore.NodeTag } }
            }))
            using (var destination = GetDocumentStore(new Options { Server = destinationServer }))
            {
                await SetupReplicationAsync(source, destination);

                using (var session = source.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "before" }, "users/1");
                    await session.SaveChangesAsync();
                }
                Assert.True(WaitForDocument(destination, "users/1"), "external replication did not work before the test started");

                var database = await Databases.GetDocumentDatabaseInstanceFor(follower, source);
                var loader = database.ReplicationLoader;

                // 1. Make the follower a Candidate and break the connection.
                await DisposeServerAndWaitForFinishOfDisposalAsync(leader);
                var becameCandidate = await WaitForValueAsync(() => follower.ServerStore.CurrentRachisState == RachisState.Candidate, true, timeout: 10_000);
                Assert.True(becameCandidate, $"follower did not become a Candidate, state is {follower.ServerStore.CurrentRachisState}");

                await destination.Maintenance.Server.SendAsync(new ToggleDatabasesStateOperation(destination.Database, disable: true));
                using (var session = source.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "during" }, "users/during");
                    await session.SaveChangesAsync();
                }

                var failed = await WaitForValueAsync(() => loader.OutgoingHandlers.Any(h => h.Destination is ExternalReplication) == false &&
                                                           GetExternalReplicationFailureInfo(loader) != null, true, timeout: 10_000);
                Assert.True(failed, $"the external replication connection did not fail after disabling the destination ({DescribeExternalReplicationState(loader)})");
                var droppedNode = loader.OutgoingFailureInfo.Keys.OfType<ExternalReplication>().Single();

                // 2. The refresh drops the task, as it does while the node is a Candidate.
                await database.RefreshFeaturesAsync();
                Assert.False(loader.Destinations.OfType<ExternalReplication>().Any(), "the refresh did not drop the external replication while the node was a Candidate");

                // 3. A start of that destination that was scheduled before the drop runs only now (the unawaited Task.Run in HandleExternalReplication):
                //    it creates the failure info again and queues a retry for a destination the loader no longer has.
                var requeues = 0;
                loader.ForTestingPurposesOnly().BeforeRequeueingNotMyExternalReplication = node =>
                {
                    if (node is ExternalReplication)
                        Interlocked.Increment(ref requeues);
                };

                loader.AddAndStartOutgoingReplication(droppedNode);
                Assert.True(loader.ReconnectQueue.OfType<ExternalReplication>().Any(), $"the late start did not queue a retry ({DescribeExternalReplicationState(loader)})");

                // 4. That retry must be discarded on the next due tick, not put back while the task is not ours.
                await Task.Delay(TimeSpan.FromSeconds(4));

                Assert.True(Volatile.Read(ref requeues) == 0 && loader.ReconnectQueue.OfType<ExternalReplication>().Any() == false,
                    $"the retry of a dropped destination was put back {Volatile.Read(ref requeues)} time(s) ({DescribeExternalReplicationState(loader)})");
            }
        }

        private static ConnectionShutdownInfo GetExternalReplicationFailureInfo(ReplicationLoader loader)
        {
            return loader.OutgoingFailureInfo.Where(x => x.Key is ExternalReplication).Select(x => x.Value).FirstOrDefault();
        }

        private static string DescribeExternalReplicationState(ReplicationLoader loader)
        {
            return $"external handlers: {loader.OutgoingHandlers.Count(h => h.Destination is ExternalReplication)}, " +
                   $"in reconnect queue: {loader.ReconnectQueue.OfType<ExternalReplication>().Count()}, " +
                   $"failure info entries: {loader.OutgoingFailureInfo.Keys.OfType<ExternalReplication>().Count()}";
        }
    }
}
