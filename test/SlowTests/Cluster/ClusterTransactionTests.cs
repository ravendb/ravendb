using System;
using Raven.Client.Exceptions.Documents.Session;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using FastTests.Utils;
using Newtonsoft.Json;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Conventions;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.CompareExchange;
using Raven.Client.Documents.Operations.Revisions;
using Raven.Client.Documents.Session;
using Raven.Client.Documents.Smuggler;
using Raven.Client.Exceptions;
using Raven.Client.Http;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Client.ServerWide.Sharding;
using Raven.Client.Util;
using Raven.Server;
using Raven.Server.Config;
using Raven.Server.Config.Settings;
using Raven.Server.Documents;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.Rachis;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Commands;
using Raven.Server.ServerWide.Context;
using Raven.Server.ServerWide.Maintenance;
using Raven.Tests.Core.Utils.Entities;
using Sparrow;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Sparrow.Server;
using Tests.Infrastructure;
using Voron;
using Voron.Data.Tables;
using Xunit;
#pragma warning disable CS0618 // Type or member is obsolete

namespace SlowTests.Cluster
{
    public class ClusterTransactionTests : ReplicationTestBase
    {
        public ClusterTransactionTests(ITestOutputHelper output) : base(output)
        {
        }

        protected override RavenServer GetNewServer(ServerCreationOptions options = null, [CallerMemberName] string caller = null)
        {
            options ??= new ServerCreationOptions();
            options.CustomSettings ??= new Dictionary<string, string>();

            if (options.CustomSettings.ContainsKey(RavenConfiguration.GetKey(x => x.Cluster.OperationTimeout)) == false)
                options.CustomSettings[RavenConfiguration.GetKey(x => x.Cluster.OperationTimeout)] = "60";

            if (options.CustomSettings.ContainsKey(RavenConfiguration.GetKey(x => x.Cluster.StabilizationTime)) == false)
                options.CustomSettings[RavenConfiguration.GetKey(x => x.Cluster.StabilizationTime)] = "10";

            if (options.CustomSettings.ContainsKey(RavenConfiguration.GetKey(x => x.Cluster.TcpConnectionTimeout)) == false)
                options.CustomSettings[RavenConfiguration.GetKey(x => x.Cluster.TcpConnectionTimeout)] = "30000";

            return base.GetNewServer(options, caller);
        }

        [RavenMultiplatformTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.Cluster, RavenArchitecture.X64)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task ThrowOnTooLargeClusterTransactionRequest(Options options)
        {
            var (_, leader) = await CreateRaftCluster(3, customSettings: new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Cluster.MaxSizeOfSingleRaftCommand)] = "1"
            });
            using (var leaderStore = GetDocumentStore(new Options(options)
            {
                Server = leader,
                ReplicationFactor = 3,
            }))
            {
                var user1 = new User()
                {
                    Name = "Karmel"
                };
                var user3 = new User()
                {
                    Name = "Indych"
                };

                using (var session = leaderStore.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/ayende", new byte[2 * 256 * 1024]);
                    await session.StoreAsync(user3, "foo/bar");
                    var ex = await Assert.ThrowsAsync<RavenException>(() => session.SaveChangesAsync());
                    Assert.Contains("The command 'ClusterTransactionCommand' size of 3 MBytes exceed the max allowed size", ex.Message);
                }

                using (var session = leaderStore.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/ayende", user1);
                    await session.StoreAsync(user3, "foo/bar");
                    await session.SaveChangesAsync();

                    var user = (await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<User>("usernames/ayende")).Value;
                    Assert.Equal(user1.Name, user.Name);
                    user = await session.LoadAsync<User>("foo/bar");
                    Assert.Equal(user3.Name, user.Name);
                }
            }
        }

        [RavenMultiplatformTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.Cluster, RavenArchitecture.X64)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task CanCreateClusterTransactionRequest(Options options)
        {
            var (_, leader) = await CreateRaftCluster(3);
            options.Server = leader;
            options.ReplicationFactor = 3;
            using (var leaderStore = GetDocumentStore(options))
            {
                var user1 = new User()
                {
                    Name = "Karmel"
                };
                var user3 = new User()
                {
                    Name = "Indych"
                };

                using (var session = leaderStore.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/ayende", user1);
                    await session.StoreAsync(user3, "foo/bar");
                    await session.SaveChangesAsync();

                    var user = (await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<User>("usernames/ayende")).Value;
                    Assert.Equal(user1.Name, user.Name);
                    user = await session.LoadAsync<User>("foo/bar");
                    Assert.Equal(user3.Name, user.Name);
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task ServeSeveralClusterTransactionRequests(Options options)
        {
            using (var store = GetDocumentStore(options))
            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                var user1 = new User()
                {
                    Name = "Karmel"
                };

                session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/karmel", user1);
                await session.SaveChangesAsync();

                var result = (await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<User>("usernames/karmel"));
                Assert.Equal(user1.Name, result.Value.Name);

                await session.StoreAsync(user1, "users/1");
                await session.SaveChangesAsync();

                var user = await session.LoadAsync<User>("users/1");
                Assert.Equal(user1.Name, user.Name);
            }
        }

        [RavenMultiplatformTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.Cluster)]
        [RavenData(1, DatabaseMode = RavenDatabaseMode.All)]
        public Task CanPreformSeveralClusterTransactions(Options options, int numberOfNodes)
        {
            return CanPreformSeveralClusterTransactions_X64(options, numberOfNodes);
        }

        [RavenMultiplatformTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.Cluster, RavenArchitecture.X64)]
        [RavenData(3, DatabaseMode = RavenDatabaseMode.All)]
        [RavenData(5, DatabaseMode = RavenDatabaseMode.All)]
        public async Task CanPreformSeveralClusterTransactions_X64(Options options, int numberOfNodes)
        {
            var numOfSessions = 10;
            var docsPerSession = 2;
            var (_, leader) = await CreateRaftCluster(numberOfNodes);
            options.Server = leader;
            options.ReplicationFactor = numberOfNodes;
            using (var store = GetDocumentStore(options))
            {
                for (int j = 0; j < numOfSessions; j++)
                {
                    var trys = 5;
                    do
                    {
                        try
                        {
                            using (var session = store.OpenAsyncSession(new SessionOptions
                            {
                                TransactionMode = TransactionMode.ClusterWide
                            }))
                            {
                                for (int i = 0; i < docsPerSession; i++)
                                {
                                    var user = new User
                                    {
                                        LastName = RandomString(2048),
                                        Age = i
                                    };
                                    using (var cts = new CancellationTokenSource(TimeSpan.FromMinutes(numberOfNodes)))
                                    {
                                        await session.StoreAsync(user, "users/" + (docsPerSession * j + i + 1), cts.Token);
                                    }
                                }

                                if (numberOfNodes > 1)
                                    await ActionWithLeader(async l =>
                                    {
                                        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                                        var waitForLeaderChangeTask = l.ServerStore.Engine.WaitForLeaderChange(cts.Token);
                                        l.ServerStore.Engine.CurrentLeader?.StepDown();
                                        await waitForLeaderChangeTask;
                                    });

                                using (var cts = new CancellationTokenSource(TimeSpan.FromMinutes(numberOfNodes)))
                                {
                                    await session.SaveChangesAsync(cts.Token);
                                }

                                trys = 5;
                            }
                        }
                        catch (Exception e) when (e is ConcurrencyException)
                        {
                            trys--;
                        }
                    } while (trys < 5 && trys > 0);

                    Assert.True(trys > 0, $"Couldn't save a document after 5 retries.");
                }

                using (var session = store.OpenAsyncSession())
                {
                    using (var cts = new CancellationTokenSource(TimeSpan.FromMinutes(numberOfNodes)))
                    {
                        var res = await session.Query<User>().Customize(q => q.WaitForNonStaleResults()).ToListAsync(cts.Token);
                        Assert.Equal(numOfSessions * docsPerSession, res.Count);
                    }
                }
            }
        }

        [RavenMultiplatformTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.Cluster)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task ClusterTransactionSession(Options options)
        {
            using (var store = GetDocumentStore(options))
            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                for (int i = 0; i < 10; i++)
                {
                    var user = new User { Name = "users/" + i };
                    await session.StoreAsync(user, "users/" + i);
                }

                await session.SaveChangesAsync();

                foreach (var (key, value) in session.Advanced.GetTrackedEntities())
                {
                    var u = value.Entity as User;
                    Assert.Equal(key, u.Name);
                }
            }
        }
        
        [RavenMultiplatformTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.Cluster, RavenArchitecture.X64)]
        [RavenData(1, DatabaseMode = RavenDatabaseMode.All)]
        [RavenData(5, DatabaseMode = RavenDatabaseMode.All)]
        [RavenData(10, DatabaseMode = RavenDatabaseMode.All)]
        public async Task ClusterTransactionWaitForIndexes(Options options, int docs)
        {
            var (_, leader) = await CreateRaftCluster(3);
            options.Server = leader;
            options.ReplicationFactor = 3;
            using (var leaderStore = GetDocumentStore(options))
            {
                await new UserByName().ExecuteAsync(leaderStore);

                var users = new List<User>();
                using (var session = leaderStore.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    session.Advanced.WaitForIndexesAfterSaveChanges();
                    for (int i = 0; i < docs; i++)
                    {
                        var user = new User
                        {
                            Name = "Karmel" + i
                        };
                        users.Add(user);
                        await session.StoreAsync(user, "users/" + i);
                    }
                    await session.SaveChangesAsync();

                    var stored = await session.LoadAsync<User>(users.Select(u => u.Id));
                    Assert.Equal(stored.Select(u => u.Value.Name), users.Select(u => u.Name));
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.Cluster | RavenTestCategory.BackupExportImport)]
        [RavenData(true, DatabaseMode = RavenDatabaseMode.All)]
        [RavenData(false, DatabaseMode = RavenDatabaseMode.All)]
        public async Task CanImportExportAndBackupWithClusterTransactions(Options options, bool disableGuards)
        {
            var file = GetTempFileName();

            var (_, leader) = await CreateRaftCluster(3, watcherCluster: true);
            var user1 = new User() { Name = "Karmel" };
            var user2 = new User() { Name = "Oren" };
            var user3 = new User() { Name = "Indych" };

            var toDispose = Servers.First(s => s != leader);
            var removedTag = toDispose.ServerStore.NodeTag;

            var members = new List<string> { "A", "B", "C" };
            members.Remove(removedTag);

            Cluster.SuspendObserver(leader);
            options.Server = leader;
            if (options.DatabaseMode == RavenDatabaseMode.Single)
            {
                options.ModifyDatabaseRecord = r => r.Topology = new DatabaseTopology { Members = members };
            }
            else
            {
                options.ModifyDatabaseRecord = r =>
                {
                    r.Sharding ??= new ShardingConfiguration();
                    r.Sharding.Orchestrator = new OrchestratorConfiguration
                    {
                        Topology = new OrchestratorTopology
                        {
                            Members = members
                        }
                    };

                    r.Sharding.Shards = new Dictionary<int, DatabaseTopology>()
                    {
                        {0, new DatabaseTopology
                        {
                            Members = members
                        }},
                        {1, new DatabaseTopology
                        {
                            Members = members
                        }},
                        {2, new DatabaseTopology
                        {
                            Members = members
                        }},
                    };
                };
            }
            using (var store = GetDocumentStore(options))
            {
                // we kill one server so we would not clean the pending cluster transactions.
                await DisposeAndRemoveServer(toDispose);

                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide,
                    DisableAtomicDocumentWritesInClusterWideTransaction = disableGuards
                }))
                {
                    session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/karmel", user1);
                    await session.StoreAsync(user1, "foo/bar");
                    await session.StoreAsync(new User(), "foo/bar2");
                    await session.SaveChangesAsync();
                    session.Advanced.Clear();

                    session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/ayende", user2);
                    if (disableGuards == false)
                    {
                        var u = await session.LoadAsync<User>("foo/bar");
                        u.Name = user2.Name;
                        await session.StoreAsync(u, "foo/bar");
                    }
                    else
                    {
                        await session.StoreAsync(user2, "foo/bar");
                    }
                    await session.StoreAsync(new User(), "foo/bar3");
                    await session.SaveChangesAsync();
                    session.Advanced.Clear();

                    session.Advanced.SetTransactionMode(TransactionMode.SingleNode);
                    await session.StoreAsync(user3, "foo/bar");
                    await session.SaveChangesAsync();
                    session.Advanced.Clear();

                    session.Advanced.SetTransactionMode(TransactionMode.ClusterWide);
                    var user = (await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<User>("usernames/ayende")).Value;
                    Assert.Equal(user2.Name, user.Name);

                    user = await session.LoadAsync<User>("foo/bar");
                    Assert.Equal(user3.Name, user.Name);
                }

                var operation = await store.Smuggler.ExportAsync(new DatabaseSmugglerExportOptions(), file);
                await operation.WaitForCompletionAsync(TimeSpan.FromMinutes(1));
            }

            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(user1, "foo/bar");
                    await session.SaveChangesAsync();
                    session.Advanced.Evict(user1);

                    var operation = await store.Smuggler.ImportAsync(new DatabaseSmugglerImportOptions(), file);

                    // change the primary node
                    if (options.DatabaseMode == RavenDatabaseMode.Single)
                    {
                        // TODO
                        var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
                        record.Topology.Members.Reverse();
                        await store.Maintenance.Server.SendAsync(new ReorderDatabaseMembersOperation(store.Database, record.Topology.Members));
                        await store.GetRequestExecutor().UpdateTopologyAsync(new RequestExecutor.UpdateTopologyParameters(new ServerNode
                        {
                            Url = store.Urls[0],
                            Database = store.Database
                        }));
                    }

                    await operation.WaitForCompletionAsync(TimeSpan.FromMinutes(1));
                    Assert.True(WaitForDocument<User>(store, "foo/bar", u => user3.Name == u.Name));
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task TestSessionSequence(Options options)
        {
            var user1 = new User()
            {
                Name = "Karmel"
            };
            var user2 = new User()
            {
                Name = "Indych"
            };

            using (var store = GetDocumentStore(options))
            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide,
                DisableAtomicDocumentWritesInClusterWideTransaction = true
            }))
            {
                session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/ayende", user1);
                await session.StoreAsync(user1, "users/1");
                await session.SaveChangesAsync();

                var value = await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<User>("usernames/ayende");
                value.Value = user2;
                await session.StoreAsync(user2, "users/2");
                user1.Age = 10;
                await session.StoreAsync(user1, "users/1");
                await session.SaveChangesAsync();
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task ResolveInFavorOfClusterTransaction(Options options)
        {
            var user1 = new User()
            {
                Name = "Karmel"
            };
            var user2 = new User()
            {
                Name = "Indych"
            };
            using (var store1 = GetDocumentStore(options))
            using (var store2 = GetDocumentStore(options))
            {
                using (var session = store2.OpenAsyncSession())
                {
                    await session.StoreAsync(user2, "users/1");
                    await session.SaveChangesAsync();
                }

                using (var session = store1.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    await session.StoreAsync(user1, "users/1");
                    await session.SaveChangesAsync();
                }

                await SetupReplicationAsync(store1, store2);
                Assert.True(WaitForDocument<User>(store2, "users/1", (u) => u.Name == "Karmel"));
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task TestCleanUpClusterState(Options options)
        {
            DoNotReuseServer();
            var user1 = new User()
            {
                Name = "Karmel"
            };
            var user2 = new User()
            {
                Name = "Indych"
            };
            var user3 = new User()
            {
                Name = "Indych"
            };

            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide,
                    DisableAtomicDocumentWritesInClusterWideTransaction = true
                }))
                {
                    session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/ayende", user1);
                    await session.StoreAsync(user1);
                    await session.StoreAsync(user2);
                    await session.StoreAsync(user3);
                    await session.SaveChangesAsync();
                }

                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide,
                    DisableAtomicDocumentWritesInClusterWideTransaction = true
                }))
                {
                    session.Advanced.ClusterTransaction.DeleteCompareExchangeValue("usernames/ayende", ((DocumentStore)store).GetLastTransactionIndex(store.Database) ?? 0);
                    await session.StoreAsync(user1);
                    await session.StoreAsync(user2);
                    await session.StoreAsync(user3);
                    await session.SaveChangesAsync();
                }

                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide,
                    DisableAtomicDocumentWritesInClusterWideTransaction = true
                }))
                {
                    session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/ayende", user1);
                    await session.StoreAsync(user1);
                    await session.StoreAsync(user2);
                    await session.StoreAsync(user3);
                    await session.SaveChangesAsync();
                }

                var val = await WaitForValueAsync(() =>
                {
                    using (Server.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext ctx))
                    using (ctx.OpenReadTransaction())
                    {
                        return ClusterTransactionCommand.ReadFirstClusterTransaction(ctx, store.Database)?.PreviousCount ?? 0;
                    }
                }, 0);

                Assert.Equal(0, val);
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task TestConcurrentClusterSessions(Options options)
        {
            var user1 = new User()
            {
                Name = "Karmel"
            };
            var user3 = new User()
            {
                Name = "Indych"
            };
            var mre1 = new AsyncManualResetEvent();
            var mre2 = new AsyncManualResetEvent();
            using (var store = GetDocumentStore(options))
            {
                var task1 = Task.Run(async () =>
                {
                    using (var session = store.OpenAsyncSession(new SessionOptions
                    {
                        TransactionMode = TransactionMode.ClusterWide
                    }))
                    {
                        mre1.Set();
                        await mre2.WaitAsync();
                        session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/ayende", user1);
                        await session.StoreAsync(user1, "users/1");
                        await session.SaveChangesAsync();
                    }
                });

                var task2 = Task.Run(async () =>
                {
                    using (var session = store.OpenAsyncSession(new SessionOptions
                    {
                        TransactionMode = TransactionMode.ClusterWide
                    }))
                    {
                        mre2.Set();
                        await mre1.WaitAsync(TimeSpan.FromSeconds(30));
                        session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/karmel", user3);
                        await session.StoreAsync(user3, "users/3");
                        await session.SaveChangesAsync();
                    }
                });

                await Task.WhenAll(task1, task2);

                using (var session = store.OpenAsyncSession())
                {
                    var user = await session.LoadAsync<User>("users/1");
                    Assert.Equal(user1.Name, user.Name);
                }
                using (var session = store.OpenAsyncSession())
                {
                    var user = await session.LoadAsync<User>("users/3");
                    Assert.Equal(user3.Name, user.Name);
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task TestSessionMixture(Options options)
        {
            var user1 = new User()
            {
                Name = "Karmel"
            };
            var user3 = new User()
            {
                Name = "Indych"
            };

            using (var store = GetDocumentStore(options))
            {
                string changeVector = null;
                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/ayende", user1);
                    await session.StoreAsync(user1);
                    await session.SaveChangesAsync();
                    changeVector = session.Advanced.GetChangeVectorFor(user1);
                }
                using (var session = store.OpenAsyncSession())
                {
                    session.Advanced.UseOptimisticConcurrency = true;
                    await session.StoreAsync(user1, changeVector);
                    await session.SaveChangesAsync();
                }
            }
        }

        [RavenMultiplatformTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.Cluster, RavenArchitecture.X64)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task CreateUniqueUser(Options options)
        {
            var (_, leader) = await CreateRaftCluster(3);
            options.Server = leader;
            options.ReplicationFactor = 3;
            using (var store = GetDocumentStore(options))
            {
                var email = "grisha@ayende.com";
                var userId = $"users/{email}";

                var task1 = Task.Run(async () => await AddUser(store, email, userId));
                var task2 = Task.Run(async () => await AddUser(store, email, userId));
                var task3 = Task.Run(async () =>
                {
                    using (var session = store.OpenAsyncSession(new SessionOptions { NoTracking = true }))
                    {
                        while (true)
                        {
                            var user = await session.LoadAsync<UniqueUser>(userId);
                            if (user != null)
                                break;

                            await Task.Delay(500);
                            if (task1.IsCompleted && task2.IsCompleted)
                                break;
                        }

                        var userNew = await session.LoadAsync<UniqueUser>(userId);
                        Assert.NotNull(userNew);
                    }
                });

                await Task.WhenAll(task1, task2, task3);

                Assert.True(task1.IsCompletedSuccessfully);
                Assert.True(task2.IsCompletedSuccessfully);
                Assert.True(task3.IsCompletedSuccessfully);
                Assert.Equal(1, task1.Result + task2.Result);
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.CompareExchange)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task SessionCompareExchangeCommands(Options options)
        {
            using (var store = GetDocumentStore(options))
            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                var user1 = new User()
                {
                    Name = "Karmel"
                };
                var user3 = new User()
                {
                    Name = "Indych"
                };

                session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/ayende", user1);
                session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/karmel", user1);
                session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/grisha", user1);
                await session.SaveChangesAsync();

                var user = (await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<User>("usernames/ayende"));
                Assert.Equal(user1.Name, user.Value.Name);

                var values = await session.Advanced.ClusterTransaction.GetCompareExchangeValuesAsync<User>(new[] { "usernames/ayende", "usernames/karmel", "usernames/grisha" });
                Assert.Equal(3, values.Count);
                Assert.Equal(user.Index, values["usernames/ayende"].Index);
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.Counters)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task ClusterWideTransactionWithCounters(Options options)
        {
            using (var storeA = GetDocumentStore(options))
            {
                using (var session = storeA.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    await session.StoreAsync(new User { Name = "Aviv1" }, "users/1");
                    await session.SaveChangesAsync();
                }

                using (var session = storeA.OpenAsyncSession())
                {
                    session.CountersFor("users/1").Increment("likes", 10);
                    await session.SaveChangesAsync();
                }

                using (var session = storeA.OpenAsyncSession())
                {
                    var user = await session.LoadAsync<User>("users/1");
                    var flags = session.Advanced.GetMetadataFor(user)[Constants.Documents.Metadata.Flags];
                    var list = session.Advanced.GetCountersFor(user);
                    Assert.Equal((DocumentFlags.HasCounters).ToString(), flags);
                    Assert.Equal(1, list.Count);
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.Counters)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public void ThrowOnClusterTransactionWithCounters(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenSession())
                {
                    session.Store(new User { Name = "Aviv1" }, "users/1-A");
                    session.CountersFor("users/1-A").Increment("likes", 100);
                    session.SaveChanges();
                }

                using (var session = store.OpenSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    var user = session.Load<User>("users/1-A");
                    user.Name = "karmel";
                    var e = Assert.Throws<RavenException>(() => session.SaveChanges());
                    Assert.Equal(typeof(NotSupportedException), e.InnerException.GetType());
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.Attachments)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public void ThrowOnClusterTransactionWithAttachments(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenSession())
                {
                    var user = new User
                    {
                        Name = "Aviv1"
                    };
                    session.Store(user, "users/1-A");
                    using (var ms = new MemoryStream(new byte[] { 1, 2, 3, 4, 5 }))
                    {
                        session.Advanced.Attachments.Store(user, "dummy", ms);
                        session.SaveChanges();
                    }
                }

                using (var session = store.OpenSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    var user = session.Load<User>("users/1-A");
                    user.Name = "karmel";
                    var e = Assert.Throws<RavenException>(() => session.SaveChanges());
                    Assert.Equal(typeof(NotSupportedException), e.InnerException.GetType());
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.TimeSeries)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public void ThrowOnClusterTransactionWithTimeSeries(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenSession())
                {
                    session.Store(new User { Name = "Aviv1" }, "users/1-A");
                    session.TimeSeriesFor("users/1-A", "Heartrate").Append(RavenTestHelper.UtcToday, new[] { 55d }, "watches/apple");
                    session.SaveChanges();
                }

                using (var session = store.OpenSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    var user = session.Load<User>("users/1-A");
                    user.Name = "karmel";
                    var e = Assert.Throws<RavenException>(() => session.SaveChanges());
                    Assert.Equal(typeof(NotSupportedException), e.InnerException.GetType());
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.Revisions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task ModifyDocumentWithRevision(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var configuration = new RevisionsConfiguration { Default = new RevisionsCollectionConfiguration { Disabled = false } };
                await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(configuration));

                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide,
                    DisableAtomicDocumentWritesInClusterWideTransaction = true
                }))
                {
                    await session.StoreAsync(new User { Name = "Aviv1" }, "users/1");
                    await session.SaveChangesAsync();
                }

                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide,
                    DisableAtomicDocumentWritesInClusterWideTransaction = true
                }))
                {
                    await session.StoreAsync(new User { Name = "Aviv2" }, "users/1");
                    await session.SaveChangesAsync();

                    var list = await session.Advanced.Revisions.GetForAsync<User>("users/1");
                    Assert.Equal(2, list.Count);
                }

                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide,
                    DisableAtomicDocumentWritesInClusterWideTransaction = true
                }))
                {
                    session.Delete("users/1");
                    await session.SaveChangesAsync();

                    var list = await session.Advanced.Revisions.GetForAsync<User>("users/1");
                    Assert.Equal(3, list.Count);
                }

                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new User { Name = "Aviv2" }, "users/1");
                    await session.SaveChangesAsync();

                    var list = await session.Advanced.Revisions.GetForAsync<User>("users/1");
                    Assert.Equal(4, list.Count);
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.Revisions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task PutDocumentInDifferentCollectionWithRevision(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide,
                    DisableAtomicDocumentWritesInClusterWideTransaction = true
                }))
                {
                    await session.StoreAsync(new User { Name = "Aviv1" }, "users/1");
                    await session.SaveChangesAsync();
                }

                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide,
                    DisableAtomicDocumentWritesInClusterWideTransaction = true
                }))
                {
                    await session.StoreAsync(new Employee { FirstName = "Aviv2" }, "users/1");
                    await session.SaveChangesAsync();
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task PutDocumentInDifferentCollection(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var configuration = new RevisionsConfiguration { Default = new RevisionsCollectionConfiguration { Disabled = false } };
                await store.Maintenance.SendAsync(new ConfigureRevisionsOperation(configuration));

                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide,
                    DisableAtomicDocumentWritesInClusterWideTransaction = true
                }))
                {
                    await session.StoreAsync(new User { Name = "Aviv1" }, "users/1");
                    await session.SaveChangesAsync();
                }

                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide,
                    DisableAtomicDocumentWritesInClusterWideTransaction = true
                }))
                {
                    await session.StoreAsync(new Employee { FirstName = "Aviv2" }, "users/1");
                    await session.SaveChangesAsync();

                    var list = await session.Advanced.Revisions.GetForAsync<User>("users/1");
                    Assert.Equal(2, list.Count);
                }
            }
        }

        /// <summary>
        /// This is a comprehensive test. The general flow of the test is as following:
        /// - Create cluster with 5 nodes with a database on _all_ of them and enable revisions.
        /// - Bring one node down, he will later be used to verify the correct behavior (our SUT).
        /// - Perform a cluster transaction which involves a document.
        /// - Bring all nodes down except of the original leader.
        /// - Bring the SUT node back up and wait for the document to replicate.
        /// - Bring another node up in order to have a majority.
        /// - Wait for the raft index on the SUT to catch-up and verify that we still have one document with one revision.
        /// </summary>
        /// <returns></returns>
        [RavenMultiplatformTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.Revisions, RavenArchitecture.X64)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task ClusterTransactionRequestWithRevisions(Options options)
        {
            DefaultClusterSettings[RavenConfiguration.GetKey(x => x.Replication.RetryMaxTimeout)] = "1";
            DefaultClusterSettings[RavenConfiguration.GetKey(x => x.Replication.RetryReplicateAfter)] = "1";
            var (_, leader) = await CreateRaftCluster(5, shouldRunInMemory: false, leaderIndex: 0);
            options.DeleteDatabaseOnDispose = false;
            options.Server = leader;
            options.ReplicationFactor = 5;
            options.ModifyDocumentStore = (store) => store.Conventions.DisableTopologyUpdates = true;
            using (var leaderStore = GetDocumentStore(options))
            {
                var user1 = new User()
                {
                    Name = "Karmel"
                };
                var user3 = new User()
                {
                    Name = "Indych"
                };
                var index = await RevisionsHelper.SetupRevisionsAsync(leaderStore, modifyConfiguration: configuration => configuration.Collections["Users"].PurgeOnDelete = false);
                await Cluster.WaitForRaftIndexToBeAppliedInClusterAsync(index, TimeSpan.FromSeconds(15));

                // bring our SUT node down, but we still have a cluster and can execute cluster transaction.
                var result1 = await DisposeServerAndWaitForFinishOfDisposalAsync(Servers[1]);

                const string id = "foo/bar/2";
                using (var session = leaderStore.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                {
                    if (options.DatabaseMode == RavenDatabaseMode.Single)
                    {
                        Assert.Equal(1, session.Advanced.RequestExecutor.TopologyNodes.Count);
                    }

                    Assert.Equal(leader.WebUrl, session.Advanced.RequestExecutor.Url);
                    session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/ayende", user1);
                    await session.StoreAsync(user3, "foo/bar");
                    await session.StoreAsync(user1, id);
                    await session.SaveChangesAsync();

                    var user = (await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<User>("usernames/ayende")).Value;
                    Assert.Equal(user1.Name, user.Name);
                    user = await session.LoadAsync<User>("foo/bar");
                    Assert.Equal(user3.Name, user.Name);

                    var list = await session.Advanced.Revisions.GetForAsync<User>(user.Id);
                    Assert.Equal(1, list.Count);
                    var changeVector = session.Advanced.GetChangeVectorFor(user);
                    Assert.NotNull(await session.Advanced.Revisions.GetAsync<User>(changeVector));
                }

                using (var session = leaderStore.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                {
                    session.Delete(id);
                    session.Advanced.WaitForIndexesAfterSaveChanges();
                    await session.SaveChangesAsync();
                }

                long committedRaftIndex = 0;
                foreach (var server in Servers)
                {
                    if (server == Servers[0] || server == Servers[1])
                        continue;

                    if (server.ServerStore.Disposed || server.ServerStore.Engine.CurrentState == RachisState.Passive)
                        continue;

                    using (server.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext ctx))
                    using (ctx.OpenReadTransaction())
                    {
                        committedRaftIndex = Math.Max(committedRaftIndex, server.ServerStore.Engine.GetLastCommitIndex(ctx));
                    }
                }
                await Servers[0].ServerStore.Cluster.WaitForIndexNotification(committedRaftIndex, TimeSpan.FromSeconds(15));

                // bring more nodes down, so only one node is left
                var task2 = DisposeServerAndWaitForFinishOfDisposalAsync(Servers[2]);
                var task3 = DisposeServerAndWaitForFinishOfDisposalAsync(Servers[3]);
                var task4 = DisposeServerAndWaitForFinishOfDisposalAsync(Servers[4]);
                await Task.WhenAll(task2, task3, task4);

                var result2 = task2.Result;

                using (var session = leaderStore.OpenAsyncSession())
                {
                    Assert.Equal(leader.WebUrl, session.Advanced.RequestExecutor.Url);
                    await session.StoreAsync(user1, "foo/bar");

                    await session.SaveChangesAsync();

                    var list = await session.Advanced.Revisions.GetForAsync<User>(user1.Id);
                    Assert.Equal(2, list.Count);
                }

                long lastRaftIndex;
                using (leader.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext ctx))
                using (ctx.OpenReadTransaction())
                {
                    var documentDatabaseName = await GetDocumentDatabaseName(options, leaderStore, id);
                    var database = await GetDatabase(leader, documentDatabaseName);
                    lastRaftIndex = database.ClusterWideTransactionIndexWaiter.LastIndex;
                }

                // revive the SUT node
                var revived = Servers[1] = GetNewServer(new ServerCreationOptions
                {
                    CustomSettings = new Dictionary<string, string>
                    {
                        [RavenConfiguration.GetKey(x => x.Core.ServerUrls)] = result1.Url,
                        [RavenConfiguration.GetKey(x => x.Cluster.ElectionTimeout)] = "400"
                    },
                    RunInMemory = false,
                    DeletePrevious = false,
                    DataDirectory = result1.DataDirectory,
                    RegisterForDisposal = false
                });
                using (var revivedStore = new DocumentStore()
                {
                    Urls = new[] { revived.WebUrl },
                    Database = leaderStore.Database,
                    Conventions = new DocumentConventions
                    {
                        DisableTopologyUpdates = true
                    }
                }.Initialize())
                {
                    try
                    {
                        // let the document with the revision to replicate
                        Assert.True(WaitForDocument(revivedStore, "foo/bar"));
                    }
                    catch
                    {
                        Output.WriteLine(await CollectDebugInfo(leader, revived, leaderStore, revivedStore, options));
                        throw;
                    }
                    using (var session = revivedStore.OpenAsyncSession())
                    {
                        session.Advanced.MaxNumberOfRequestsPerSession = int.MaxValue;

                        var user = await session.LoadAsync<User>("foo/bar");
                        var changeVector = session.Advanced.GetChangeVectorFor(user);
                        Assert.NotNull(await session.Advanced.Revisions.GetAsync<User>(changeVector));
                        var count = await WaitForValueAsync((async () =>
                        {
                            var list = await session.Advanced.Revisions.GetForAsync<User>("foo/bar");
                            return list.Count;
                        }), 2);
                        Assert.Equal(2, count);

                        // revive another node so we should have a functional cluster now
                        Servers[2] = GetNewServer(new ServerCreationOptions
                        {
                            CustomSettings = new Dictionary<string, string>
                            {
                                [RavenConfiguration.GetKey(x => x.Core.ServerUrls)] = result2.Url,
                                [RavenConfiguration.GetKey(x => x.Cluster.ElectionTimeout)] = "400"
                            },
                            RunInMemory = false,
                            DeletePrevious = false,
                            DataDirectory = result2.DataDirectory
                        });

                        // wait for the log to apply on the SUT node
                        using (var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15)))
                        {
                            await leader.ServerStore.Engine.WaitForLeaveState(RachisState.Candidate, cts.Token);
                        }

                        var documentDatabaseName = await GetDocumentDatabaseName(options, revivedStore, id);
                        var database = await GetDatabase(revived, documentDatabaseName);
                        await database.ClusterWideTransactionIndexWaiter.WaitAsync(lastRaftIndex, TimeSpan.FromSeconds(15));

                        count = await WaitForValueAsync((async () =>
                        {
                            var list = await session.Advanced.Revisions.GetForAsync<User>("foo/bar");
                            return list.Count;
                        }), 2);
                        Assert.Equal(2, count);
                    }
                }
            }
        }

        private async Task<string> CollectDebugInfo(RavenServer leader, RavenServer revived, IDocumentStore leaderStore, IDocumentStore revivedStore, Options options)
        {
            var sb = new StringBuilder();
            sb.Append("*********************************************************ClusterTransactionRequestWithRevisions(").Append(options.DatabaseMode)
                .AppendLine(") Failed - Debug info -START-**********************************************************");

            var nodeA = leader; //Servers[0];
            var nodeB = revived;

            if (nodeA != Servers[0])
                sb.Append("nodeA (leader) is not Servers[0] - leader is '").Append(leader.ServerStore.NodeTag).Append("' and Servers[0] is '")
                    .Append(Servers[0].ServerStore.NodeTag).AppendLine("'");

            if (nodeB != Servers[1])
                sb.Append("nodeB (revived) is not Servers[1] - revived is '").Append(revived.ServerStore.NodeTag).Append("' and Servers[1] is '")
                    .Append(Servers[1].ServerStore.NodeTag).AppendLine("'");

            sb.AppendLine("*********************************nodeA debug view*********************************");
            GetDebugView(nodeA, sb);
            sb.AppendLine("*********************************nodeA All Replication Items**********************");

            var resA = string.Empty;
            var resB = string.Empty;
            using (var ctx = JsonOperationContext.ShortTermSingleUse())
            {
                var rA = await leaderStore.Maintenance.ForNode(nodeA.ServerStore.NodeTag).ForDatabase(leaderStore.Database)
                    .SendAsync(ctx, new GetAllReplicationItemsOperation());

                var rB = await revivedStore.Maintenance.ForNode(nodeB.ServerStore.NodeTag).ForDatabase(revivedStore.Database)
                    .SendAsync(ctx, new GetAllReplicationItemsOperation());

                resA = $"DatabaseChangeVector: {rA.DatabaseChangeVector} \nResults: {rA.Results}";
                resB = $"DatabaseChangeVector: {rB.DatabaseChangeVector} \nResults: {rB.Results}";
            }
            sb.AppendLine(resA).AppendLine();

            sb.AppendLine("*********************************nodeB debug view*********************************");
            GetDebugView(nodeB, sb);
            sb.AppendLine("*********************************nodeB All Replication Items**********************");
            sb.AppendLine(resB).AppendLine();
            
            sb.AppendLine();
            sb.Append("*********************************nodeA GetClusterDebugLogs*****************************");
            GetDebugLogsForNode(nodeA, sb);
            sb.AppendLine();
            sb.Append("*********************************nodeB GetClusterDebugLogs******************************");
            GetDebugLogsForNode(nodeB, sb);
            
            sb.AppendLine().AppendLine();
            sb.Append("*********************************************************ClusterTransactionRequestWithRevisions(").Append(options.DatabaseMode)
                .AppendLine(") Failed - Debug info -END-**********************************************************");
            return sb.ToString();
            
            void GetDebugView(RavenServer server, StringBuilder sb)
            {
                var debugViewA = server.ServerStore.Engine.DebugView();
                using (server.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext context))
                using (context.OpenReadTransaction())
                {
                    debugViewA.PopulateLogs(context, fromIndex: null, take: Int32.MaxValue, detailed: true);
                    var b = context.ReadObject(debugViewA.ToJson(), "");
                    sb.AppendLine(b.ToString());
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task ThrowOnUnsupportedOperations(Options options)
        {
            using (var store = GetDocumentStore(options))
            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                session.Advanced.Attachments.Store("asd", "test", new MemoryStream(new byte[] { 1, 2, 3, 4 }));
                await Assert.ThrowsAsync<NotSupportedException>(async () => await session.SaveChangesAsync());
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task ThrowOnOptimisticConcurrency(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    session.Advanced.UseOptimisticConcurrency = true;
                    await Assert.ThrowsAsync<NotSupportedException>(async () => await session.SaveChangesAsync());
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task ThrowOnOptimisticConcurrencyForSingleDocument(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    await session.StoreAsync(new User { Name = "Some Other Name" }, changeVector: string.Empty, "user/1");
                    await Assert.ThrowsAsync<NotSupportedException>(async () => await session.SaveChangesAsync());
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task ThrowOnInvalidTransactionMode(Options options)
        {
            var user1 = new User()
            {
                Name = "Karmel"
            };
            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenAsyncSession())
                {
                    Assert.Throws<InvalidOperationException>(() => session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/ayende", user1));
                    Assert.Throws<InvalidOperationException>(() => session.Advanced.ClusterTransaction.DeleteCompareExchangeValue("usernames/ayende", 0));
                    await Assert.ThrowsAsync<InvalidOperationException>(async () => await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<User>("usernames/ayende"));
                }

                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    session.Advanced.ClusterTransaction.CreateCompareExchangeValue("usernames/ayende", user1);
                    session.Advanced.SetTransactionMode(TransactionMode.SingleNode);
                    await Assert.ThrowsAsync<InvalidOperationException>(async () => await session.SaveChangesAsync());
                    session.Advanced.SetTransactionMode(TransactionMode.ClusterWide);
                    await session.SaveChangesAsync();

                    var u = await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<User>("usernames/ayende");
                    Assert.Equal(user1.Name, u.Value.Name);
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.CompareExchange)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task CanAddNullValueToCompareExchange(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    const string id = "test/user";
                    session.Advanced.ClusterTransaction.CreateCompareExchangeValue<string>(id, null);
                    await session.SaveChangesAsync();

                    var compareExchangeValue = await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<string>(id);
                    Assert.Equal(null, compareExchangeValue.Value);
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.CompareExchange)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task CanGetListCompareExchange(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    var value = new List<string> { "1", null, "2" };
                    const string id = "test/user";
                    session.Advanced.ClusterTransaction.CreateCompareExchangeValue(id, value);
                    await session.SaveChangesAsync();

                    var compareExchangeValue = await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<List<string>>(id);
                    Assert.True(value.SequenceEqual(compareExchangeValue.Value));
                }
            }
        }

        [RavenMultiplatformTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.Replication, RavenArchitecture.X64)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task ClusterTransactionConflict(Options options)
        {
            using (var store1 = GetDocumentStore(options))
            using (var store2 = GetDocumentStore(options))
            {
                using (var session = store1.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    await session.StoreAsync(new User()
                    {
                        Name = "Karmel"
                    }, "users/1");
                    await session.SaveChangesAsync();
                }

                await WaitAndAssertForValueAsync(async () =>
                {
                    using (var session = store1.OpenAsyncSession())
                    {
                        var u = await session.LoadAsync<User>("users/1");
                        return u.Name;
                    }
                }, "Karmel");

                using (var session = store2.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    await session.StoreAsync(new User()
                    {
                        Name = "Grisha"
                    }, "users/1");
                    await session.SaveChangesAsync();
                }

                await WaitAndAssertForValueAsync(async () =>
                {
                    using (var session = store2.OpenAsyncSession())
                    {
                        var u = await session.LoadAsync<User>("users/1");
                        return u.Name;
                    }
                }, "Grisha");

                await Task.WhenAll(SetupReplicationAsync(store1, store2), SetupReplicationAsync(store2, store1));

                await EnsureReplicatingAsync(store1, store2);
                await EnsureReplicatingAsync(store2, store1);

                using (var session = store1.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    var u = await session.LoadAsync<User>("users/1");
                    Assert.Equal("Grisha", u.Name);
                }

                using (var session = store2.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                }))
                {
                    var u = await session.LoadAsync<User>("users/1");
                    Assert.Equal("Grisha", u.Name);
                }

                Task t1, t2;
                if (options.DatabaseMode == RavenDatabaseMode.Sharded)
                {
                    await Task.Delay(3000); // wait for the replication ping-pong to settle down

                    t1 = ShardingCluster.EnsureNoReplicationLoopForSharding(Server, store1.Database);
                    t2 = ShardingCluster.EnsureNoReplicationLoopForSharding(Server, store2.Database);
                }
                else
                {
                    t1 = EnsureNoReplicationLoop(Server, store1.Database);
                    t2 = EnsureNoReplicationLoop(Server, store2.Database);
                }

                await Task.WhenAll(t1, t2);
                await t1;
                await t2;
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData("", DatabaseMode = RavenDatabaseMode.All)]
        [RavenData(" ", DatabaseMode = RavenDatabaseMode.All)]
        [RavenData(@"
", DatabaseMode = RavenDatabaseMode.All)]
        public async Task ClusterWideTransaction_WhenStoreDocWithEmptyStringId_ShouldThrowInformativeError(Options options, string id)
        {
            var e = await Assert.ThrowsAnyAsync<RavenException>(async () =>
            {
                using var store = GetDocumentStore(options);
                using var session = store.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                });

                var entity = new User { Id = id };
                await session.StoreAsync(entity);
                await session.SaveChangesAsync();
            });
            Assert.True(ContainsRachisException(e), e.ToString());

            static bool ContainsRachisException(Exception e)
            {
                while (true)
                {
                    if (e.ToString().Contains(nameof(RachisApplyException)))
                        return true;
                    if (e is AggregateException ae)
                        return ae.InnerExceptions.Any(ex => ContainsRachisException(ex));

                    if (e.InnerException == null)
                        return false;
                    e = e.InnerException;
                }
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task ClusterTransactionShouldBeRedirectedFromPromotableNode()
        {
            var (nodes, leader) = await CreateRaftCluster(3, watcherCluster: true);
            var database = GetDatabaseName();
            var dbCreation = await CreateDatabaseInClusterInner(new DatabaseRecord(database), 2, leader.WebUrl, null);

            using (var storeB = new DocumentStore
            {
                Database = database,
                Urls = new[] { dbCreation.Servers[0].WebUrl }
            }.Initialize())
            {
                await StoreInRegularMode(storeB, 3);

                var result = await leader.ServerStore.SendToLeaderAsync(new DeleteDatabaseCommand(database, Guid.NewGuid().ToString())
                {
                    HardDelete = true,
                    FromNodes = new[] { dbCreation.Servers[0].ServerStore.NodeTag },
                });

                await Cluster.WaitForRaftIndexToBeAppliedInClusterAsync(result.Index, TimeSpan.FromSeconds(10));

                await WaitAndAssertForValueAsync(async () =>
                {
                    var record = await storeB.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(database));
                    return record.DeletionInProgress.Count;
                }, 0);

                var breakRepl = await BreakReplication(dbCreation.Servers[1].ServerStore, database);

                await storeB.Maintenance.Server.SendAsync(new AddDatabaseNodeOperation(database, dbCreation.Servers[0].ServerStore.NodeTag));

                await StoreInTransactionMode(storeB, 1);

                await breakRepl.MendAsync();

                var val = await WaitForValueAsync(async () => await GetMembersCount(storeB, database), 2, 20000);
                Assert.Equal(2, val);

                await WaitAndAssertForValueAsync(async () =>
                {
                    var record = await storeB.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(database));
                    return record.DeletionInProgress.Count;
                }, 0);
            }
        }

        private Random _random = new Random();

        private string RandomString(int length)
        {
            const string chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890 ";
            var str = new char[length];
            for (int i = 0; i < length; i++)
            {
                str[i] = chars[_random.Next(chars.Length)];
            }

            return new string(str);
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task BlockWorkingWithAtomicGuardBySession(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                {
                    var doc = new User { Name = "Grisha" };
                    await session.StoreAsync(doc, "users/1");
                    await session.SaveChangesAsync();
                }

                using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                {
                    var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<string>(ClusterWideTransactionHelper.GetAtomicGuardKey("users/1")));
                    Assert.Contains($"'rvn-atomic/users/1' is an atomic guard and you cannot load it via the session", ex.Message);
                }

                using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                {
                    session.Advanced.ClusterTransaction.CreateCompareExchangeValue(ClusterWideTransactionHelper.GetAtomicGuardKey("users/2"), "foo");
                    var ex = await Assert.ThrowsAsync<CompareExchangeInvalidKeyException>(() => session.SaveChangesAsync());
                    Assert.Contains($"You cannot manipulate the atomic guard 'rvn-atomic/users/2' via the cluster-wide session", ex.Message);
                }
            }
        }

        private class AtomicGuard
        {
#pragma warning disable CS0649
            public string Id;
#pragma warning restore CS0649
            public bool Locked;
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.CompareExchange)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task CanModifyingAtomicGuardViaOperations(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                const string docId = "users/1";
                using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                {
                    var doc = new User { Name = "Grisha" };
                    await session.StoreAsync(doc, docId);
                    await session.SaveChangesAsync();
                }

                var compareExchangeKey = $"rvn-atomic/{docId}";
                var val = await store.Operations.SendAsync(new GetCompareExchangeValueOperation<AtomicGuard>(compareExchangeKey));
                val.Value.Locked = true;
                await store.Operations.SendAsync(new PutCompareExchangeValueOperation<AtomicGuard>(val.Key, val.Value, val.Index));

                val = await store.Operations.SendAsync(new GetCompareExchangeValueOperation<AtomicGuard>(compareExchangeKey));
                Assert.Equal(true, val.Value.Locked);
            }
        }

        private class UserByName : AbstractIndexCreationTask<User>
        {
            public UserByName()
            {
                Map = users => from user in users
                               select new
                               {
                                   user.Name
                               };
            }
        }

        private class UniqueUser
        {
            public string Id { get; set; }
            public string Email { get; set; }
            public string Name { get; set; }
        }

        private static async Task<int> AddUser(IDocumentStore leaderStore, string email, string userId)
        {
            try
            {
                using (var session = leaderStore.OpenAsyncSession(new SessionOptions
                { TransactionMode = TransactionMode.ClusterWide }))
                {
                    var user = new UniqueUser
                    {
                        Name = "Grisha",
                        Email = email
                    };
                    await session.StoreAsync(user, userId);
                    session.Advanced.ClusterTransaction.CreateCompareExchangeValue(email, userId);

                    await session.SaveChangesAsync();
                }
            }
            catch (ConcurrencyException)
            {
                return 1;
            }

            return 0;
        }

        class TestObj
        {
            public string Id { get; set; }
            public string Prop { get; set; }
            public string ExternalId { get; set; }
        }

        private class TestIndex : AbstractIndexCreationTask<TestObj>
        {
            public override string IndexName { get; }

            public TestIndex(string name)
            {
                IndexName = name;
                Map = testObjs => from user in testObjs
                                  select new { user.Prop };
            }
        }

        private class TestCommand : DocumentMergedTransactionCommand
        {
            private readonly ManualResetEvent _manualResetEvent;
            private readonly TimeSpan _timeout;

            public TestCommand(ManualResetEvent manualResetEvent, TimeSpan timeout)
            {
                if (Debugger.IsAttached)
                    timeout *= 10;

                _manualResetEvent = manualResetEvent;
                _timeout = timeout;
            }

            protected override long ExecuteCmd(DocumentsOperationContext context)
            {
                _manualResetEvent.WaitOne(_timeout);
                return 1;
            }

            public override IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>> ToDto(DocumentsOperationContext context)
            {
                throw new NotImplementedException();
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(true, DatabaseMode = RavenDatabaseMode.All)]
        [RavenData(false, DatabaseMode = RavenDatabaseMode.All)]
        public async Task ClusterTransaction_WhenLoadReturnEmptyAndCompareExchangeExit_ShouldStillThrowConcurrency(Options options, bool clusterTxBefore)
        {
            const string id = "testObjs/1";
            using var store = GetDocumentStore(options);

            if (clusterTxBefore)
            {
                using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });
                await session.StoreAsync(new TestObj());
                await session.SaveChangesAsync();
            }

            using var mre = new ManualResetEvent(false);
            try
            {
                var documentDatabaseName = await GetDocumentDatabaseName(options, store, id);
                var database = await GetDatabase(documentDatabaseName);
                var longCommandTask = database.TxMerger.Enqueue(new TestCommand(mre, TimeSpan.FromSeconds(15)));

                var halfProcessedTask = Task.Run(async () =>
                {
                    using var session = store.OpenAsyncSession(new SessionOptions
                    {
                        TransactionMode = TransactionMode.ClusterWide
                    });
                    {
                        await session.StoreAsync(new TestObj { Prop = "new 1" }, id);
                        await session.SaveChangesAsync();
                    }
                });
                using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });

                await Task.Delay(10);
                //The origin issue occured if a cluster operation was made between the compare exchange operation to database operation
                await store.ExecuteIndexAsync(new TestIndex("TestIndex"));
                await store.ExecuteIndexAsync(new TestIndex("TestIndex2"));

                //Load can potentially also load the atomic guard and use it to generate the document change vector
                Assert.Null(await session.LoadAsync<TestObj>(id));
                await session.StoreAsync(new TestObj { Prop = "new 2", Id = id });
                Task shouldFailTask = session.SaveChangesAsync();
                await Assert.ThrowsAnyAsync<ClusterTransactionConcurrencyException>(() => shouldFailTask);

                mre.Set();
                await Task.WhenAll(longCommandTask);
                await halfProcessedTask;
            }
            finally
            {
                mre.Set();
            }
        }

        private async Task<string> GetDocumentDatabaseName(Options options, IDocumentStore store, string id)
        {
            var shard = (options.DatabaseMode & RavenDatabaseMode.Single) != 0
                ? ""
                : $"${await Sharding.GetShardNumberForAsync(store, id)}";

            var documentDatabaseName = $"{store.Database}{shard}";
            return documentDatabaseName;
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task LoadAndIncludeClusterWideTransactionCmpxchg_WhenCmpxchgIsFromLastClusterTransactionWithNoDatabaseCommand_ShouldGetCmpxchg(Options options)
        {
            const string cmpxchgId = "cmpxchg/0";
            const string id = "testObjs/1";

            using var store = GetDocumentStore(options);

            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide, DisableAtomicDocumentWritesInClusterWideTransaction = true }))
            {
                await session.StoreAsync(new TestObj { Prop = cmpxchgId }, id);
                await session.SaveChangesAsync();
            }

            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide, DisableAtomicDocumentWritesInClusterWideTransaction = true }))
            {
                session.Advanced.ClusterTransaction.CreateCompareExchangeValue(cmpxchgId, "some-value");
                await session.SaveChangesAsync();
            }

            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide, DisableAtomicDocumentWritesInClusterWideTransaction = true }))
            {
                await session.LoadAsync<TestObj>(id, i => i.IncludeCompareExchangeValue(x => x.Prop));
                var numberOfRequests = session.Advanced.NumberOfRequests;
                var value = await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<string>(cmpxchgId);
                Assert.NotNull(value);
                Assert.Equal(numberOfRequests, session.Advanced.NumberOfRequests);
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task QueryAndIncludeClusterWideTransactionCmpxchg_WhenDocumentsCommandsDidntFinished_ShouldNotReturnNull(Options options)
        {
            const string id1 = "testObjs/0";
            const string id2 = "testObjs/1";
            using var store = GetDocumentStore(options);
            await store.ExecuteIndexAsync(new TestIndex("TestIndex"));


            using (var session = store.OpenAsyncSession())
            {
                await session.StoreAsync(new TestObj(), id1);
                await session.SaveChangesAsync();
            }
            await Indexes.WaitForIndexingAsync(store);

            using var mre = new ManualResetEvent(false);
            try
            {
                var documentDatabaseName = await GetDocumentDatabaseName(options, store, id2);
                var database = await GetDatabase(documentDatabaseName);
                var testCommandTask = database.TxMerger.Enqueue(new TestCommand(mre, TimeSpan.FromSeconds(15)));

                var halfProcessedTask = Task.Run(async () =>
                {
                    using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });
                    await session.StoreAsync(new TestObj { Prop = $"new 1", Id = id2 });
                    session.Advanced.ClusterTransaction.CreateCompareExchangeValue(id1, "somevalue");
                    await session.SaveChangesAsync();
                });

                using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });

                await Task.Delay(10);
                //The origin issue occured if a cluster operation was made between the compare exchange operation to database operation
                await store.ExecuteIndexAsync(new TestIndex("TestIndex2"));
                await store.ExecuteIndexAsync(new TestIndex("TestIndex3"));

                _ = await session.Advanced
                    .AsyncRawQuery<TestObj>(
                        @"
declare function incl(c) {
    includes.cmpxchg($ce);
    return c;
}
from index 'TestIndex' as c
select incl(c)"
                    )
                    .AddParameter("ce", id1)
                    .ToListAsync();

                var numberOfRequests = session.Advanced.NumberOfRequests;
                Assert.NotNull(await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<object>(id1));
                Assert.Equal(numberOfRequests, session.Advanced.NumberOfRequests);

                mre.Set();
                await testCommandTask;
                await halfProcessedTask;
            }
            finally
            {
                mre.Set();
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task QueryIndexAndIncludeClusterWideTransactionCmpxchg_WhenModifiedButDocumentsCommandsDidntFinished_ShouldNotBeNull(Options options)
        {
            const string id1 = "testObjs/0";
            const string id2 = "testObjs/1";
            using var store = GetDocumentStore(options);
            await store.ExecuteIndexAsync(new TestIndex("TestIndex"));

            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide, DisableAtomicDocumentWritesInClusterWideTransaction = true }))
            {
                await session.StoreAsync(new TestObj(), id1);
                session.Advanced.ClusterTransaction.CreateCompareExchangeValue(id1, "some-value");
                await session.SaveChangesAsync();
            }
            await Indexes.WaitForIndexingAsync(store);

            using var mre = new ManualResetEvent(false);
            try
            {
                var documentDatabaseName = await GetDocumentDatabaseName(options, store, id2);
                var database = await GetDatabase(documentDatabaseName);
                var testCommandTask = database.TxMerger.Enqueue(new TestCommand(mre, TimeSpan.FromSeconds(15)));

                var halfProcessedTask = Task.Run(async () =>
                {
                    using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide, DisableAtomicDocumentWritesInClusterWideTransaction = true });
                    var cmpxchg = await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<string>(id1);
                    cmpxchg.Value = "changed-value";
                    await session.StoreAsync(new TestObj { Prop = $"new 1", Id = id2 });
                    await session.SaveChangesAsync();
                });

                using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide, DisableAtomicDocumentWritesInClusterWideTransaction = true });

                await Task.Delay(10);
                //The origin issue occured if a cluster operation was made between the compare exchange operation to database operation
                await store.ExecuteIndexAsync(new TestIndex("TestIndex2"));
                await store.ExecuteIndexAsync(new TestIndex("TestIndex3"));

                _ = await session.Advanced
                    .AsyncRawQuery<TestObj>(
                        @"
declare function incl(c) {
    includes.cmpxchg($ce);
    return c;
}
from index 'TestIndex' as c
select incl(c)"
                    )
                    .AddParameter("ce", id1)
                    .ToListAsync();

                var numberOfRequests = session.Advanced.NumberOfRequests;
                var compareExchangeValueAsync = await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<object>(id1);
                Assert.NotNull(compareExchangeValueAsync);
                Assert.Equal(numberOfRequests, session.Advanced.NumberOfRequests);

                mre.Set();
                await testCommandTask;
                await halfProcessedTask;
            }
            finally
            {
                mre.Set();
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task QueryAndIncludeClusterWideTransactionCmpxchg_WhenModifiedButDocumentsCommandsDidntFinished_ShouldNotBeNull(Options options)
        {
            const string id1 = "testObjs/0";
            const string id2 = "testObjs/1";
            using var store = GetDocumentStore(options);

            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide, DisableAtomicDocumentWritesInClusterWideTransaction = true }))
            {
                await session.StoreAsync(new TestObj(), id1);
                session.Advanced.ClusterTransaction.CreateCompareExchangeValue(id1, "some-value");
                await session.SaveChangesAsync();
            }

            using var mre = new ManualResetEvent(false);
            try
            {
                var documentDatabaseName = await GetDocumentDatabaseName(options, store, id2);
                var database = await GetDatabase(documentDatabaseName);
                var testCommandTask = database.TxMerger.Enqueue(new TestCommand(mre, TimeSpan.FromSeconds(15)));

                var halfProcessedTask = Task.Run(async () =>
                {
                    using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide, DisableAtomicDocumentWritesInClusterWideTransaction = true });
                    var cmpxchg = await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<string>(id1);
                    cmpxchg.Value = "changed-value";
                    await session.StoreAsync(new TestObj { Prop = $"new 1", Id = id2 });
                    await session.SaveChangesAsync();
                });

                using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide, DisableAtomicDocumentWritesInClusterWideTransaction = true });

                await Task.Delay(10);
                //The origin issue occured if a cluster operation was made between the compare exchange operation to database operation
                await store.ExecuteIndexAsync(new TestIndex("TestIndex"));
                await store.ExecuteIndexAsync(new TestIndex("TestIndex2"));

                _ = await session.Advanced
                    .AsyncRawQuery<TestObj>(
                        @"
declare function incl(c) {
    includes.cmpxchg($ce);
    return c;
}
from TestObjs as c
select incl(c)"
                    )
                    .AddParameter("ce", id1)
                    .ToListAsync();

                var numberOfRequests = session.Advanced.NumberOfRequests;
                var compareExchangeValueAsync = await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<object>(id1);
                Assert.NotNull(compareExchangeValueAsync);
                Assert.Equal(numberOfRequests, session.Advanced.NumberOfRequests);

                mre.Set();
                await testCommandTask;
                await halfProcessedTask;
            }
            finally
            {
                mre.Set();
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task QueryIncludeCmpxchg_WhenEmpty_ShouldNotCreateAdditionalRequest(Options options)
        {
            const string notExistCmpxchgId = "not-exist";
            using var store = GetDocumentStore(options);
            await store.ExecuteIndexAsync(new TestIndex("TestIndex"));

            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
            {
                await session.StoreAsync(new TestObj());
                await session.SaveChangesAsync();
            }
            await Indexes.WaitForIndexingAsync(store);

            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
            {
                _ = await session.Advanced
                    .AsyncRawQuery<TestObj>(
                        @"
declare function incl(c) {
    includes.cmpxchg($ce);
    return c;
}
from index 'TestIndex' as c
select incl(c)"
                    )
                    .AddParameter("ce", notExistCmpxchgId)
                    .ToListAsync();

                var numberOfRequests = session.Advanced.NumberOfRequests;
                var cmpxchg = await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<object>(notExistCmpxchgId);
                Assert.Null(cmpxchg);
                Assert.Equal(numberOfRequests, session.Advanced.NumberOfRequests);
            }
        }

        [RavenTheory(RavenTestCategory.CompareExchange | RavenTestCategory.ClusterTransactions)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public void LoadIncludeCmpxchg_WhenGet_ShouldNotTriggerAdditionalRequest(Options options)
        {
            const string docId = "testObjs/0";
            const string cmpxchgId = "cmpxchg/0";

            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenSession())
                {
                    session.Store(new TestObj { Prop = cmpxchgId }, docId);
                    session.SaveChanges();

                    var test = store.Operations.Send(
                        new PutCompareExchangeValueOperation<string>(cmpxchgId, "some content", 0));
                    Assert.Equal(true, test.Successful);
                }

                using (var session = store.OpenSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                {
                    _ = session.Load<TestObj>(docId,
                        includes => includes.IncludeCompareExchangeValue(x => x.Prop));

                    Assert.Equal(1, session.Advanced.NumberOfRequests);
                    _ = session.Advanced.ClusterTransaction.GetCompareExchangeValue<string>(cmpxchgId);
                    Assert.Equal(1, session.Advanced.NumberOfRequests);
                }
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.ClientApi)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task LoadClusterWideSession_WhenDeletedWithoutClusterWideSessionAndClusterWideTransactionInProcess_ShouldNotReturnAtomicGuard(Options options)
        {
            using var store = GetDocumentStore(options);
            using var store2 = new DocumentStore { Urls = store.Urls, Database = store.Database }.Initialize();

            const string id = "foo/bar";
            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                await session.StoreAsync(new TestObj(), id);
                await session.SaveChangesAsync();
            }

            using (var session = store.OpenAsyncSession())
            {
                session.Delete(id);
                await session.SaveChangesAsync();
            }

            using var mre = new ManualResetEvent(false);
            try
            {
                var documentDatabaseName = await GetDocumentDatabaseName(options, store, id);
                var database = await GetDatabase(documentDatabaseName);
                var testCommandTask = database.TxMerger.Enqueue(new TestCommand(mre, TimeSpan.FromSeconds(15)));

                var halfProcessedTask = Task.Run(async () =>
                {
                    using var session = store.OpenAsyncSession(new SessionOptions
                    {
                        TransactionMode = TransactionMode.ClusterWide
                    });
                    {
                        Assert.Null(await session.LoadAsync<TestObj>(id));
                        await session.StoreAsync(new TestObj(), id);

                        await session.SaveChangesAsync();
                    }
                });
                using var session2 = store2.OpenAsyncSession(new SessionOptions
                {
                    TransactionMode = TransactionMode.ClusterWide
                });

                await Task.Delay(10);
                //The origin issue occured if a cluster operation was made between the compare exchange operation to database operation
                await store.ExecuteIndexAsync(new TestIndex("TestIndex1"));
                await store.ExecuteIndexAsync(new TestIndex("TestIndex2"));

                Assert.Null(await session2.LoadAsync<TestObj>(id));
                await session2.StoreAsync(new TestObj(), id);
                var shouldFailTask = session2.SaveChangesAsync();
                await Assert.ThrowsAnyAsync<ClusterTransactionConcurrencyException>(() => shouldFailTask);

                mre.Set();
                await testCommandTask;
                await halfProcessedTask;
            }
            finally
            {
                mre.Set();
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(true, DatabaseMode = RavenDatabaseMode.All)]
        [RavenData(false, DatabaseMode = RavenDatabaseMode.All)]
        public async Task DatabaseRequest_WhenHasLastClusterTransaction_ShouldWaitForIndex(Options options, bool withClusterTxBefore)
        {
            const string id = "testObjs/0";
            var cmpXchgKey = "cmpXchgKey";

            var server = GetNewServer();
            options.Server = server;
            using var store = GetDocumentStore(options);
            using var store2 = new DocumentStore { Urls = store.Urls, Database = store.Database }.Initialize();

            if (withClusterTxBefore)
            {
                using var session = store2.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });
                await session.StoreAsync(new TestObj());
                await session.SaveChangesAsync();
            }

            using (var session = store2.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
            {
                session.Advanced.ClusterTransaction.CreateCompareExchangeValue(cmpXchgKey, "some-value");
                await session.SaveChangesAsync();
            }

            var documentDatabaseName = await GetDocumentDatabaseName(options, store, id);
            var database = await GetDatabase(server, documentDatabaseName);
            var index = database.ClusterWideTransactionIndexWaiter.LastIndex + 5;

            store.SetLastTransactionIndex(store.Database, index);

            var tcs = new CancellationTokenSource();
            var shouldBeCompletedWhenReachIndexTask = Task.Run(async () =>
            {
                using var session = store.OpenAsyncSession();
                await session.LoadAsync<TestObj>(id, tcs.Token);
            });

            while (true)
            {
                using var session = store2.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });

                // ReSharper disable once MethodSupportsCancellation
                var cmpXchg = await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<string>(cmpXchgKey);
                cmpXchg.Value = Guid.NewGuid().ToString();
                // ReSharper disable once MethodSupportsCancellation
                await session.SaveChangesAsync();
                if (cmpXchg?.Index >= index)
                    break;
                // ReSharper disable once MethodSupportsCancellation
                await Task.Delay(100);
                Assert.False(shouldBeCompletedWhenReachIndexTask.IsCompleted);
            }

            tcs.CancelAfter(TimeSpan.FromSeconds(10));
            await shouldBeCompletedWhenReachIndexTask;
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(true, DatabaseMode = RavenDatabaseMode.All)]
        [RavenData(false, DatabaseMode = RavenDatabaseMode.All)]
        public async Task DatabaseRequest_WhenLastClusterWideTransactionWasDeleteCmpxchg_ShouldNotHang(Options options, bool withClusterTxBefore)
        {
            const string id = "TestObjs/1";
            var cmpXchgKey = "cmpXchgKey";

            var server = GetNewServer(new ServerCreationOptions
            {
                CustomSettings = new Dictionary<string, string>()
                {
                    [RavenConfiguration.GetKey(x => x.Cluster.SupervisorSamplePeriod)] = "50",
                    [RavenConfiguration.GetKey(x => x.Cluster.StabilizationTime)] = "1",
                }
            });

            server.Configuration.Cluster.CompareExchangeTombstonesCleanupInterval = new TimeSetting(100, TimeUnit.Milliseconds);
            options.Server = server;
            using var store = GetDocumentStore(options);
            using var store2 = new DocumentStore
            {
                Database = store.Database,
                Urls = store.Urls
            }.Initialize();

            if (withClusterTxBefore)
            {
                using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });
                await session.StoreAsync(new TestObj(), "TestObjs/0");
                await session.SaveChangesAsync();
            }

            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
            {
                session.Advanced.ClusterTransaction.CreateCompareExchangeValue(cmpXchgKey, "some-value");
                await session.SaveChangesAsync();
            }

            var mre = new ManualResetEvent(false);
            try
            {
                WaitForUserToContinueTheTest(store);
                var documentDatabaseName = await GetDocumentDatabaseName(options, store, id);
                var database = await GetDatabase(server, documentDatabaseName);
                var testCommandTask = database.TxMerger.Enqueue(new TestCommand(mre, TimeSpan.FromSeconds(15)));

                var executeClusterTransactionHangTask = Task.Run(async () =>
                {
                    //This task should hang the DocumentDatabase.ExecuteClusterTransaction
                    // ReSharper disable once AccessToDisposedClosure
                    using (var session = store2.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                    {
                        await session.StoreAsync(new TestObj(), id);
                        await session.SaveChangesAsync();
                    }
                });

                await Task.Delay(1);
                await store.ExecuteIndexAsync(new TestIndex("TestIndex1"));
                await store.ExecuteIndexAsync(new TestIndex("TestIndex2"));

                using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                {
                    var cmpXchg = await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<string>(cmpXchgKey);
                    session.Advanced.ClusterTransaction.DeleteCompareExchangeValue(cmpXchg);
                    await session.SaveChangesAsync();
                }

                await Task.Delay(1000);

                mre.Set();
                await testCommandTask;
                await executeClusterTransactionHangTask;
            }
            finally
            {
                mre.Set();
            }

            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
            {
                var tokenSource = new CancellationTokenSource();
                tokenSource.CancelAfter(TimeSpan.FromSeconds(15));

                //For the test it can be any database request and should not hang
                await session.Advanced.ClusterTransaction.GetCompareExchangeValueAsync<string>(cmpXchgKey, tokenSource.Token);
            }
        }

        [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.ClientApi)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task DatabaseRequest_WhenWaitForIndexAndClusterTransactionHasError_ShouldThrow(Options options)
        {
            const string id = "testObjs/0";

            using var store = GetDocumentStore(options);

            var documentDatabaseName = await GetDocumentDatabaseName(options, store, id);
            var database = await GetDatabase(documentDatabaseName);

            store.SetLastTransactionIndex(store.Database, long.MaxValue);

            using var session = store.OpenAsyncSession();
            var t = session.LoadAsync<TestObj>(id);
            database.ClusterWideTransactionIndexWaiter.NotifyListenersAboutError(new TestException());
            var exception = await Assert.ThrowsAnyAsync<RavenException>(() => t);
            const string expected = "Exception of type 'SlowTests.Cluster.ClusterTransactionTests+TestException' was thrown";
            Assert.Contains(expected, exception.Message);
        }

        private class TestException : Exception
        {

        }

        [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.ClientApi)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task ClusterWideTransaction_WhenLoadingDeletedDoc_ShouldNotIncludingMissingAtomicGard(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                string id;

                using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                {
                    var user = new User() { Name = "Test" };

                    await session.StoreAsync(user);
                    await session.SaveChangesAsync();

                    session.Delete(user);
                    await session.SaveChangesAsync();

                    id = user.Id;
                }
                using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                {
                    _ = await session.LoadAsync<User>(id);
                    Assert.Equal(0, ((ClusterTransactionOperationsBase)session.Advanced.ClusterTransaction).NumberOfTrackedCompareExchangeValues);
                }
            }
        }

        [RavenMultiplatformTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.ClientApi, RavenArchitecture.AllX64)]
        [RavenData(DatabaseMode = RavenDatabaseMode.Single)]
        public async Task ClusterWideTransaction_WhenExecutedBatchExceedsSpaceLimit_ShouldStoreAllDocumentsSuccessfully(Options options)
        {
            int count = 256;

            using var store = GetDocumentStore(options);

            var database = await GetDatabase(store.Database);
            var guidSize = Guid.NewGuid().ToString().Length;
            var value = (int)(2 * database._maxTransactionSize.GetValue(SizeUnit.Bytes) / guidSize / count); //To ensure that the total size of the batch exceeds the space limit for cluster transactions.

            var manualResetEvent = new ManualResetEvent(false);
            var handCommandTask = database.TxMerger.Enqueue(new TestCommand(manualResetEvent, TimeSpan.FromSeconds(15)));
            var tasks = Task.WhenAll(Enumerable.Range(0, count).Select(async i =>
            {
                using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                {
                    await session.StoreAsync(new TestObj { Prop = string.Join("", Enumerable.Range(0, value).Select(_ => Guid.NewGuid().ToString())) }, $"TestObjs/{i}");
                    await session.SaveChangesAsync();
                }
            }));

            using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            {
                await AssertWaitForTrueAsync(() =>
                {
                    using (context.OpenReadTransaction())
                        return Task.FromResult(count <= ClusterTransactionCommand.ReadCommandsBatch(context, store.Database, 0, take: long.MaxValue).Count());
                });
            }

            manualResetEvent.Set();
            await handCommandTask;
            await tasks;

            using (var session = store.OpenAsyncSession())
            {
                Assert.Equal(count, await session.Query<TestObj>().CountAsync());
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task ReadCommandsBatch_ShouldReturnAllDatabaseCommands_RespectingFromCountAndTake()
        {
            const int count = 20;

            using var store = GetDocumentStore();

            var database = await GetDatabase(store.Database);

            // Block the database tx-merger so the cluster-transaction executor cannot drain (and clean up)
            // the commands. This keeps them in the cluster-storage table while we read them back.
            using var mre = new ManualResetEvent(false);
            var blockerTask = database.TxMerger.Enqueue(new TestCommand(mre, TimeSpan.FromSeconds(30)));

            // The rows are written to the cluster-storage table when the raft command is applied, but the
            // client-side await of a cluster-wide tx only completes once the (blocked) database applies it -
            // so we fire the transactions here and await them only after releasing the merger.
            var tasks = Task.WhenAll(Enumerable.Range(0, count).Select(async i =>
            {
                using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });
                await session.StoreAsync(new TestObj(), $"TestObjs/{i}");
                await session.SaveChangesAsync();
            }));

            try
            {
                using (Server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
                {
                    // wait until all the commands were persisted to the cluster-storage table
                    await AssertWaitForTrueAsync(() =>
                    {
                        using (context.OpenReadTransaction())
                            return Task.FromResult(ClusterTransactionCommand.ReadCommandsBatch(context, store.Database, fromCount: 0, take: long.MaxValue).Count() == count);
                    });

                    using (context.OpenReadTransaction())
                    {
                        // reading from the beginning must return every command of the database, in ascending order
                        var all = ClusterTransactionCommand.ReadCommandsBatch(context, store.Database, fromCount: 0, take: long.MaxValue).ToList();
                        Assert.Equal(count, all.Count);
                        Assert.All(all, c => Assert.Equal(store.Database.ToLowerInvariant(), c.Database));
                        Assert.Equal(all.Select(c => c.PreviousCount).OrderBy(x => x), all.Select(c => c.PreviousCount));

                        // 'take' must bound the number of commands returned
                        var firstFive = ClusterTransactionCommand.ReadCommandsBatch(context, store.Database, fromCount: 0, take: 5).ToList();
                        Assert.Equal(5, firstFive.Count);
                        Assert.Equal(all.Take(5).Select(c => c.PreviousCount), firstFive.Select(c => c.PreviousCount));

                        // 'fromCount' must return the tail starting at the requested count (inclusive)
                        var from = all[12].PreviousCount;
                        var tail = ClusterTransactionCommand.ReadCommandsBatch(context, store.Database, fromCount: from, take: long.MaxValue).ToList();
                        Assert.Equal(count - 12, tail.Count);
                        Assert.Equal(from, tail[0].PreviousCount);
                        Assert.Equal(all.Skip(12).Select(c => c.PreviousCount), tail.Select(c => c.PreviousCount));
                    }
                }
            }
            finally
            {
                mre.Set();
            }

            await blockerTask;
            await tasks;

            using (var session = store.OpenAsyncSession())
                Assert.Equal(count, await session.Query<TestObj>().CountAsync());
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public void ReadCommandsBatch_ShouldSeekCorrectly_WithLargePreviousCount()
        {
            // Bootstrap the single-node cluster so the cluster-storage schema (the TransactionCommands table) exists.
            const string database = "read-commands-batch-large-count";

            // PreviousCount values chosen to exercise the big-endian key ordering, including values above
            // int.MaxValue and around the 2^32 byte-carry boundary (where 'fromCount - 1' borrows across bytes).
            var counts = new[]
            {
                0L,
                1L,
                int.MaxValue,            // 2^31 - 1
                (long)int.MaxValue + 1,  // 2^31
                (1L << 32) - 1,          // 2^32 - 1  (the lower 4 bytes are all 0xFF)
                1L << 32,                // 2^32      (carry into the 5th byte)
                1_000_000_000_000L       // 10^12
            };

            using var server = GetNewServer();
            using (server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            {
                using (var tx = context.OpenWriteTransaction())
                {
                    var items = context.Transaction.InnerTransaction.OpenTable(ClusterStateMachine.TransactionCommandsSchema, ClusterStateMachine.TransactionCommands);
                    foreach (var previousCount in counts)
                        InsertTransactionCommand(context, items, database, previousCount);

                    tx.Commit();
                }

                using (context.OpenReadTransaction())
                {
                    // reading from 0 must return every row in ascending order - validates big-endian key ordering at large values
                    var all = ClusterTransactionCommand.ReadCommandsBatch(context, database, fromCount: 0, take: long.MaxValue).ToList();
                    Assert.Equal(counts.OrderBy(x => x).ToArray(), all.Select(c => c.PreviousCount).ToArray());

                    // a 'fromCount' that exactly matches a large row must include that row.
                    // Here fromCount - 1 == (2^32 - 1), which is itself a present row and borrows across a byte boundary.
                    const long fromExact = 1L << 32; // 2^32
                    var tailExact = ClusterTransactionCommand.ReadCommandsBatch(context, database, fromCount: fromExact, take: long.MaxValue).ToList();
                    Assert.Equal(counts.Where(c => c >= fromExact).OrderBy(x => x).ToArray(), tailExact.Select(c => c.PreviousCount).ToArray());
                    Assert.Equal(fromExact, tailExact[0].PreviousCount);

                    // a 'fromCount' that falls between two large rows (no exact match) must return only the next-higher rows
                    const long fromBetween = 4_000_000_000L; // between 2^31 and (2^32 - 1)
                    var tailBetween = ClusterTransactionCommand.ReadCommandsBatch(context, database, fromCount: fromBetween, take: long.MaxValue).ToList();
                    Assert.Equal(counts.Where(c => c >= fromBetween).OrderBy(x => x).ToArray(), tailBetween.Select(c => c.PreviousCount).ToArray());
                }
            }
        }

        private static unsafe void InsertTransactionCommand(TransactionOperationContext context, Table items, string database, long previousCount)
        {
            // mirrors ClusterTransactionCommand.SaveCommandBatch: Key = db <sep> big-endian(previousCount), then the commands blittable and the raft index.
            using (ClusterTransactionCommand.GetPrefix(context, database, out Slice keySlice, previousCount))
            using (var commands = context.ReadObject(new DynamicJsonValue { ["DatabaseCommands"] = new DynamicJsonArray() }, "cmd"))
            using (items.Allocate(out TableValueBuilder tvb))
            {
                tvb.Add(keySlice.Content.Ptr, keySlice.Size);
                tvb.Add(commands.BasePointer, commands.Size);
                tvb.Add(previousCount); // RaftIndex - unique per row, not asserted on
                items.Insert(tvb);
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task RestoredDatabase_ShouldCleanUpClusterTransactionCommands_EvenWhenTruncatedCountFromBackupIsHigh()
        {
            var backupPath = NewDataPath(suffix: "BackupFolder");

            using (var source = GetDocumentStore())
            {
                const int originalCount = 64;
                for (int i = 0; i < originalCount; i++)
                {
                    using (var session = source.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                    {
                        await session.StoreAsync(new TestObj(), $"TestObjs/{i}");
                        await session.SaveChangesAsync();
                    }

                    using (var session = source.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                    {
                        session.Delete($"TestObjs/{i}");
                        await session.SaveChangesAsync();
                    }
                }

                await AssertWaitForTrueAsync(async () =>
                {
                    var r = (await source.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(source.Database)));
                    return r.TruncatedClusterTransactionCommandsCount >= originalCount;
                }, timeout: 60_000);

                var config = Backup.CreateBackupConfiguration(backupPath, BackupType.Snapshot);
                await Backup.UpdateConfigAndRunBackupAsync(Server, config, source);
            }

            using var newServer = GetNewServer();
            var restoredDatabase = GetDatabaseName();
            using var store = new DocumentStore { Urls = new[] { newServer.WebUrl }, Database = restoredDatabase }.Initialize();

            var restore = new RestoreBackupOperation(new RestoreBackupConfiguration
            {
                BackupLocation = Directory.GetDirectories(backupPath).First(),
                DatabaseName = restoredDatabase
            });
            var operation = await store.Maintenance.Server.SendAsync(restore);
            await operation.WaitForCompletionAsync(TimeSpan.FromMinutes(5));

            var restoredRecord = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(restoredDatabase));
            Assert.True(restoredRecord.TruncatedClusterTransactionCommandsCount == 0);

            const int newCount = 5;
            for (int i = 0; i < newCount; i++)
            {
                using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });
                await session.StoreAsync(new TestObj(), $"NewObjs/{i}");
                await session.SaveChangesAsync();
            }

            await AssertWaitForTrueAsync(() =>
                Task.FromResult(CountClusterTransactionCommands(newServer, restoredDatabase) <= 1), timeout: 30_000);
        }

        private static long CountClusterTransactionCommands(RavenServer server, string database)
        {
            using (server.ServerStore.Engine.ContextPool.AllocateOperationContext(out ClusterOperationContext ctx))
            using (ctx.OpenReadTransaction())
                return ClusterTransactionCommand.ReadCommandsBatch(ctx, database, fromCount: 0, take: long.MaxValue).Count();
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task ClusterTransactionCommandsCleanup_ShouldDrainLargeBacklog_WhenObserverResumes()
        {
            using var server = GetNewServer();
            using var store = GetDocumentStore(new Options { Server = server });

            // make sure the (single-node) cluster observer exists, then suspend it so a backlog can build up
            await AssertWaitForTrueAsync(() => Task.FromResult(server.ServerStore.Observer != null));
            var observer = server.ServerStore.Observer;
            observer.Suspended = true;

            // shrink this observer's cleanup batch size so a backlog spanning several cleanup batches
            // can be built with a small number of transactions
            observer._clusterTransactionsCleanupBatchSize = 64;
            var count = 2 * observer._clusterTransactionsCleanupBatchSize + 5;

            // Write 'count' cluster-wide transactions. The database executor processes them, but with the
            // observer suspended none of the transaction commands are cleaned up, so they accumulate in the
            // cluster storage.
            for (var i = 0; i < count; i++)
            {
                using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });
                await session.StoreAsync(new TestObj(), $"TestObjs/{i}");
                await session.SaveChangesAsync();
            }

            using (server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            {
                // verify the full backlog is present before enabling the observer
                using (context.OpenReadTransaction())
                    Assert.Equal(count, ClusterTransactionCommand.ReadCommandsBatch(context, store.Database, fromCount: 0, take: long.MaxValue).Count());

                // Resume cleanup. The observer must drain the whole backlog - in bounded batches, over several
                // cleanup commands - leaving at most the single retained marker. If batching were broken (e.g. the
                // cleanup command id didn't advance) rows would be orphaned and this would time out.
                observer.Suspended = false;

                await AssertWaitForTrueAsync(() =>
                {
                    using (context.OpenReadTransaction())
                        return Task.FromResult(ClusterTransactionCommand.ReadCommandsBatch(context, store.Database, fromCount: 0, take: long.MaxValue).Count() <= 1);
                }, timeout: 120_000);
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task ClusterTransactionCommandsCleanup_ShouldDrainBacklog_WhenSingleTransactionExceedsTwoCleanupBatches()
        {
            // A single cluster-wide transaction is stored as one row in the cluster's TransactionCommands table, and
            // cleanup deletes whole rows. When such a row spans more than 2x ClusterTransactionsCleanupBatchSize
            // commands, the first cleanup round deletes it but advances TruncatedClusterTransactionCommandsCount only
            // to truncatedCount + batchSize, which lands more than a batch below the next row. Every following round
            // then computes the same capped target (truncatedCount never moves because nothing gets deleted), so the
            // cleanup command id never changes, ContainsCommandId blocks the re-issue and the remaining rows are
            // orphaned forever.
            using var server = GetNewServer();
            using var store = GetDocumentStore(new Options { Server = server });

            // make sure the (single-node) cluster observer exists, then suspend it so a backlog can build up
            await AssertWaitForTrueAsync(() => Task.FromResult(server.ServerStore.Observer != null));
            var observer = server.ServerStore.Observer;
            observer.Suspended = true;

            // shrink this observer's cleanup batch size so the oversized transaction stays small
            observer._clusterTransactionsCleanupBatchSize = 64;
            var hugeCount = 2 * observer._clusterTransactionsCleanupBatchSize + 100;
            const int tailCount = 128;

            // one oversized cluster-wide transaction -> a single commands row spanning 'hugeCount' commands
            // (atomic guards are disabled only to keep the raft command lean, they don't affect the commands count)
            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide,
                DisableAtomicDocumentWritesInClusterWideTransaction = true
            }))
            {
                for (var i = 0; i < hugeCount; i++)
                    await session.StoreAsync(new TestObj(), $"TestObjs/huge/{i}");

                await session.SaveChangesAsync();
            }

            // followed by regular single-command transactions - the rows a stalled cleanup would orphan
            for (var i = 0; i < tailCount; i++)
            {
                using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });
                await session.StoreAsync(new TestObj(), $"TestObjs/{i}");
                await session.SaveChangesAsync();
            }

            using (server.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            {
                // sanity: the backlog is one oversized row followed by 'tailCount' single-command rows
                using (context.OpenReadTransaction())
                {
                    var rows = ClusterTransactionCommand.ReadCommandsBatch(context, store.Database, fromCount: 0, take: long.MaxValue).ToList();
                    Assert.Equal(1 + tailCount, rows.Count);
                    Assert.Equal(0L, rows[0].PreviousCount);
                    Assert.Equal((long)hugeCount, rows[1].PreviousCount);
                }

                // Resume cleanup. The observer must keep advancing the truncated commands count past the oversized
                // row until the tail drains, leaving at most the single retained marker.
                observer.Suspended = false;

                await AssertWaitForTrueAsync(() =>
                {
                    using (context.OpenReadTransaction())
                        return Task.FromResult(ClusterTransactionCommand.ReadCommandsBatch(context, store.Database, fromCount: 0, take: long.MaxValue).Count() <= 1);
                }, timeout: 120_000);
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions | RavenTestCategory.Sharding)]
        public async Task ClusterTransactionCommandsCleanup_ShouldCleanupCommands_ForShardedDatabase()
        {
            const int count = 100;

            using var server = GetNewServer();
            using var store = Sharding.GetDocumentStore(new Options { Server = server });

            // make sure the (single-node) cluster observer exists, then suspend it so a backlog can build up
            await AssertWaitForTrueAsync(() => Task.FromResult(server.ServerStore.Observer != null));
            var observer = server.ServerStore.Observer;
            observer.Suspended = true;

            for (var i = 0; i < count; i++)
            {
                using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });
                await session.StoreAsync(new TestObj(), $"TestObjs/{i}");
                await session.SaveChangesAsync();
            }

            // The cleanup point is the minimum over the shards of the last *executed own-command* position, so a
            // shard whose last own command sits early in the stream would hold the whole tail back. Append one
            // command per shard so every shard's completed position reaches the end of the backlog, which makes
            // the drained state deterministic: at most one retained marker row per shard.
            var record = await store.Maintenance.Server.SendAsync(new GetDatabaseRecordOperation(store.Database));
            var shardCount = record.Sharding.Shards.Count;
            var remainingShards = new HashSet<int>(record.Sharding.Shards.Keys);
            for (var i = 0; remainingShards.Count > 0; i++)
            {
                var id = $"TestObjs/tail/{i}";
                var shardNumber = await Sharding.GetShardNumberForAsync(store, id);
                if (remainingShards.Remove(shardNumber) == false)
                    continue;

                using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });
                await session.StoreAsync(new TestObj(), id);
                await session.SaveChangesAsync();
            }

            // the commands are stored under the sharded (parent) database name, one row per shard batch
            Assert.Equal(count + shardCount, CountClusterTransactionCommands(server, store.Database));

            // Resume cleanup. The observer computes the cleanup point from the shard states, but must read the
            // first command row under the sharded database name - if it used the shard name ('db$0') the lookup
            // would find nothing and no cleanup would ever be issued for a sharded database.
            observer.Suspended = false;

            await AssertWaitForTrueAsync(() =>
                Task.FromResult(CountClusterTransactionCommands(server, store.Database) <= shardCount), timeout: 60_000);
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task ClusterTransactionStore_CanStoreNewDocument()
        {
            using var store = GetDocumentStore();

            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                // Empty string means NEW document (no existing atomic guard)
                session.Advanced.ClusterTransaction
                    .Store("users/1", new User { Name = "NewDoc" }, atomicGuardChangeVector: string.Empty);

                await session.SaveChangesAsync();
            }

            using (var session = store.OpenAsyncSession())
            {
                var loaded = await session.LoadAsync<User>("users/1");
                Assert.NotNull(loaded);
                Assert.Equal("NewDoc", loaded.Name);
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task ClusterTransactionStore_EmptyGuardFailsOnExistingDocument()
        {
            using var store = GetDocumentStore();

            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                await session.StoreAsync(new User { Name = "Karmel" }, "users/1");
                await session.SaveChangesAsync();
            }

            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                // Empty string means NEW but the document already exists → concurrency error
                session.Advanced.ClusterTransaction
                    .Store("users/1", new User { Name = "Indych" }, atomicGuardChangeVector: string.Empty);

                await Assert.ThrowsAsync<ClusterTransactionConcurrencyException>(() =>
                    session.SaveChangesAsync());
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task CanReplaceDocumentUsingClusterTransactionStore()
        {
            using var store = GetDocumentStore();
            var user1 = new User { Name = "Karmel" };
            var user2 = new User { Name = "Indych" };

            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                await session.StoreAsync(user1, "users/1");
                await session.SaveChangesAsync();
            }

            // Verify initial state
            using (var session = store.OpenAsyncSession())
            {
                var loaded = await session.LoadAsync<User>("users/1");
                Assert.Equal("Karmel", loaded.Name);
            }

            // Replace the document using the new Store API
            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                var atomicGuard = await session.Advanced.ClusterTransaction
                    .GetAtomicGuardAsync("users/1");
                Assert.NotNull(atomicGuard);

                session.Advanced.ClusterTransaction
                    .Store("users/1", user2, atomicGuard);

                await session.SaveChangesAsync();
            }

            // Verify the document was replaced
            using (var session = store.OpenAsyncSession())
            {
                var loaded = await session.LoadAsync<User>("users/1");
                Assert.Equal("Indych", loaded.Name);
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task ClusterTransactionStore_ThrowsWhenDocumentIdAlreadyTracked()
        {
            using var store = GetDocumentStore();
            var user1 = new User { Name = "Karmel" };

            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                await session.StoreAsync(user1, "users/1");
                await session.SaveChangesAsync();
            }

            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                // Track the document by loading it
                await session.LoadAsync<User>("users/1");

                var atomicGuard = await session.Advanced.ClusterTransaction
                    .GetAtomicGuardAsync("users/1");

                var user2 = new User { Name = "Indych" };
                Assert.Throws<NonUniqueObjectException>(() =>
                {
                    session.Advanced.ClusterTransaction
                        .Store("users/1", user2, atomicGuard);
                });
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task ClusterTransactionStore_ThrowsWhenEntityTrackedUnderDifferentId()
        {
            using var store = GetDocumentStore();

            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                var user = new User { Name = "Karmel" };
                await session.StoreAsync(user, "users/1");
                await session.SaveChangesAsync();

                var atomicGuard = await session.Advanced.ClusterTransaction
                    .GetAtomicGuardAsync("users/2");

                Assert.Throws<NonUniqueObjectException>(() =>
                {
                    session.Advanced.ClusterTransaction
                        .Store("users/2", user, atomicGuard);
                });
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task ClusterTransactionStore_ThrowsOnStaleAtomicGuard()
        {
            using var store = GetDocumentStore();
            var user1 = new User { Name = "Karmel" };

            // First transaction: store the document
            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                await session.StoreAsync(user1, "users/1");
                await session.SaveChangesAsync();
            }

            // Get the atomic guard in a session that won't save
            string staleGuard;
            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                staleGuard = await session.Advanced.ClusterTransaction
                    .GetAtomicGuardAsync("users/1");
            }

            // Second transaction: modify the document, updating the atomic guard
            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                var loaded = await session.LoadAsync<User>("users/1");
                loaded.Name = "Indych";
                await session.SaveChangesAsync();
            }

            // Third transaction: try to replace with the stale guard
            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                session.Advanced.ClusterTransaction
                    .Store("users/1", new User { Name = "Oren" }, staleGuard);

                await Assert.ThrowsAsync<ClusterTransactionConcurrencyException>(() =>
                    session.SaveChangesAsync());
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task ClusterTransactionStore_PolymorphicReplacement()
        {
            using var store = GetDocumentStore();
            var user = new User { Name = "Karmel", Age = 30 };

            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                await session.StoreAsync(user, "users/1");
                await session.SaveChangesAsync();
            }

            // Replace User with a different type (TestObj)
            var replacement = new TestObj { Id = "users/1", Prop = "swapped" };

            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                var atomicGuard = await session.Advanced.ClusterTransaction
                    .GetAtomicGuardAsync("users/1");

                session.Advanced.ClusterTransaction
                    .Store("users/1", replacement, atomicGuard);

                await session.SaveChangesAsync();
            }

            // Verify the document now has TestObj shape
            using (var session = store.OpenAsyncSession())
            {
                var loaded = await session.LoadAsync<TestObj>("users/1");
                Assert.NotNull(loaded);
                Assert.Equal("swapped", loaded.Prop);
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task ClusterTransactionStore_SameEntitySameId_UsesTheLastAtomicGuardCV()
        {
            using var store = GetDocumentStore();

            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
            {
                await session.StoreAsync(new User { Name = "Karmel" }, "users/1");
                await session.SaveChangesAsync();
            }

            // The second Store of an entity that is already tracked under the same ID only replaces its atomic guard
            // change vector. Each session stores twice, in both orders, to show that the save checks the last one.
            // a stale guard, then the current one: the save checks the current one
            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
            {
                var current = await session.Advanced.ClusterTransaction.GetAtomicGuardAsync("users/1");
                Assert.NotNull(current);

                var user = new User { Name = "Indych" };
                session.Advanced.ClusterTransaction.Store("users/1", user, atomicGuardChangeVector: string.Empty);
                session.Advanced.ClusterTransaction.Store("users/1", user, atomicGuardChangeVector: current);
                await session.SaveChangesAsync();
            }

            // the current guard, then a stale one: the save checks the stale one and fails
            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
            {
                var current = await session.Advanced.ClusterTransaction.GetAtomicGuardAsync("users/1");
                Assert.NotNull(current);

                var user = new User { Name = "Oren" };
                session.Advanced.ClusterTransaction.Store("users/1", user, atomicGuardChangeVector: current);
                session.Advanced.ClusterTransaction.Store("users/1", user, atomicGuardChangeVector: string.Empty);
                await Assert.ThrowsAsync<ClusterTransactionConcurrencyException>(() => session.SaveChangesAsync());
            }

            using (var session = store.OpenAsyncSession())
            {
                var loaded = await session.LoadAsync<User>("users/1");
                Assert.Equal("Indych", loaded.Name);
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task ClusterTransactionGetAtomicGuards_Lazily()
        {
            using var store = GetDocumentStore();

            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
            {
                await session.StoreAsync(new User { Name = "Karmel" }, "users/1");
                await session.StoreAsync(new User { Name = "Indych" }, "users/2");
                await session.SaveChangesAsync();
            }

            Dictionary<string, string> expected;
            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                expected = await session.Advanced.ClusterTransaction.GetAtomicGuardsAsync(["users/1", "users/2", "users/3"]);

            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
            {
                var single = session.Advanced.ClusterTransaction.Lazily.GetAtomicGuardAsync("users/1");
                var batch = session.Advanced.ClusterTransaction.Lazily.GetAtomicGuardsAsync(["users/2", "users/3"]);
                var user = session.Advanced.Lazily.LoadAsync<User>("users/2");

                var requests = session.Advanced.NumberOfRequests;
                await session.Advanced.Eagerly.ExecuteAllPendingLazyOperationsAsync();
                Assert.Equal(requests + 1, session.Advanced.NumberOfRequests);

                Assert.Equal(expected["users/1"], await single.Value);
                var guards = await batch.Value;
                Assert.Equal(2, guards.Count);
                Assert.Equal(expected["users/2"], guards["users/2"]);
                Assert.Null(guards["users/3"]);
                Assert.Equal("Indych", (await user.Value).Name);

                // the session keeps the guards: a lazy request for them is answered without the server
                var again = session.Advanced.ClusterTransaction.Lazily.GetAtomicGuardsAsync(["users/1", "users/2"]);
                Assert.Equal(expected["users/1"], (await again.Value)["users/1"]);
                Assert.Equal(requests + 1, session.Advanced.NumberOfRequests);

                session.Advanced.ClusterTransaction.Store("users/1", new User { Name = "Oren" }, await single.Value);
                await session.SaveChangesAsync();
            }

            using (var session = store.OpenAsyncSession())
                Assert.Equal("Oren", (await session.LoadAsync<User>("users/1")).Name);
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task ClusterTransactionGetAtomicGuards_ReturnsTheGuardsOfAllDocumentsInOneRequest()
        {
            using var store = GetDocumentStore();

            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
            {
                await session.StoreAsync(new User { Name = "Karmel" }, "users/1");
                await session.StoreAsync(new User { Name = "Indych" }, "users/2");
                await session.SaveChangesAsync();
            }

            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
            {
                var requests = session.Advanced.NumberOfRequests;
                var guards = await session.Advanced.ClusterTransaction.GetAtomicGuardsAsync(["users/1", "users/2", "users/3"]);
                Assert.Equal(requests + 1, session.Advanced.NumberOfRequests);

                Assert.Equal(3, guards.Count);
                Assert.NotNull(guards["users/1"]);
                Assert.NotNull(guards["users/2"]);
                Assert.Null(guards["users/3"]);

                // the session keeps them: the single-document call does not go to the server again
                Assert.Equal(guards["users/1"], await session.Advanced.ClusterTransaction.GetAtomicGuardAsync("users/1"));
                Assert.Equal(requests + 1, session.Advanced.NumberOfRequests);

                session.Advanced.ClusterTransaction.Store("users/1", new User { Name = "Oren" }, guards["users/1"]);
                session.Advanced.ClusterTransaction.Store("users/2", new User { Name = "Ayende" }, guards["users/2"]);
                session.Advanced.ClusterTransaction.Store("users/3", new User { Name = "New" }, string.Empty);
                await session.SaveChangesAsync();
            }

            using (var session = store.OpenAsyncSession())
            {
                var loaded = await session.LoadAsync<User>(["users/1", "users/2", "users/3"]);
                Assert.Equal("Oren", loaded["users/1"].Name);
                Assert.Equal("Ayende", loaded["users/2"].Name);
                Assert.Equal("New", loaded["users/3"].Name);
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task ClusterTransactionStore_ThrowsWhenDeferredCommandExists()
        {
            using var store = GetDocumentStore();

            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                await session.StoreAsync(new User { Name = "Karmel" }, "users/1");
                await session.SaveChangesAsync();
            }

            using (var session = store.OpenAsyncSession(new SessionOptions
            {
                TransactionMode = TransactionMode.ClusterWide
            }))
            {
                var atomicGuard = await session.Advanced.ClusterTransaction
                    .GetAtomicGuardAsync("users/1");

                // Defer a delete command for users/1
                session.Advanced.Defer(new Raven.Client.Documents.Commands.Batches.DeleteCommandData("users/1", null));

                Assert.Throws<InvalidOperationException>(() =>
                {
                    session.Advanced.ClusterTransaction
                        .Store("users/1", new User { Name = "Indych" }, atomicGuard);
                });
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task TestCase()
        {
            using var store = GetDocumentStore();
            using (var session = store.OpenAsyncSession(new SessionOptions{TransactionMode = TransactionMode.ClusterWide}))
            {
                await session.StoreAsync(new TestObj());
                await session.SaveChangesAsync();
            }
            
            var httpClient = store.GetRequestExecutor().HttpClient;
            var response = await httpClient.GetAsync($"{store.Urls[0]}/databases/{store.Database}/admin/debug/cluster/txinfo");
            var textResult = await response.Content.ReadAsStringAsync();
            var result = JsonConvert.DeserializeObject<RequestResult>(textResult);
            Assert.Equal(1, result.Results.Count());
        }
    
        private class RequestResult
        {
            public IEnumerable<object> Results { get; set; }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions)]
        public async Task ClusterTransactionAfterAttachingDatabaseFilesToNewServer()
        {
            var dbPath = NewDataPath(suffix: "DatabaseFiles");
            var dbName = GetDatabaseName();
            const string docId = "users/new";

            using (var store = GetDocumentStore(new Options
                   {
                       RunInMemory = false,
                       Path = dbPath,
                       ModifyDatabaseName = _ => dbName
                   }))
            {
                for (int i = 0; i < 16; i++)
                {
                    using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                    {
                        await session.StoreAsync(new User { Name = $"User{i}" }, $"users/{i}");
                        await session.SaveChangesAsync();
                    }
                }
            }

            using (var server = GetNewServer())
            using (var store = GetDocumentStore(new Options
            {
                Server = server,
                RunInMemory = false,
                Path = dbPath,
                ModifyDatabaseName = _ => dbName
            }))
            {
                using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                {
                    await session.StoreAsync(new User { Name = "NewUser" }, docId);
                    await session.SaveChangesAsync();
                }

                using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                {
                    var user = await session.LoadAsync<User>(docId);
                    Assert.NotNull(user);
                    Assert.Equal("NewUser", user.Name);
                }
            }
        }

        [RavenFact(RavenTestCategory.ClusterTransactions | RavenTestCategory.Sharding)]
        public async Task ClusterTransactionAfterAttachingShardedDatabaseFilesToNewServer()
        {
            var dbPath = NewDataPath(suffix: "DatabaseFiles");
            var dbName = GetDatabaseName();
            const string docId = "users/new";

            using (var server = GetNewServer())
            {
                var options = Sharding.GetOptionsForCluster(server, shards: 2, shardReplicationFactor: 1, orchestratorReplicationFactor: 1);
                options.RunInMemory = false;
                options.Path = dbPath;
                options.ModifyDatabaseName = _ => dbName;

                using (var store = GetDocumentStore(options))
                {
                    for (int i = 0; i < 16; i++)
                    {
                        using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                        {
                            await session.StoreAsync(new User { Name = $"User{i}" }, $"users/{i}");
                            await session.SaveChangesAsync();
                        }
                    }
                }
            }

            using (var server = GetNewServer())
            {
                var options = Sharding.GetOptionsForCluster(server, shards: 2, shardReplicationFactor: 1, orchestratorReplicationFactor: 1);
                options.RunInMemory = false;
                options.Path = dbPath;
                options.ModifyDatabaseName = _ => dbName;

                using (var store = GetDocumentStore(options))
                {
                    using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                    {
                        await session.StoreAsync(new User { Name = "NewUser" }, docId);
                        await session.SaveChangesAsync();
                    }

                    using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                    {
                        var user = await session.LoadAsync<User>(docId);
                        Assert.NotNull(user);
                        Assert.Equal("NewUser", user.Name);
                    }
                }
            }
        }

        // The database applies a cluster transaction after Raft commits it. In between, the atomic guard is already
        // the new one while the document is still the old one. A cluster-wide Load does not return a guard newer than
        // what the database applied; GetAtomicGuardAsync must not either, or Store(id, entity, guard) of the old
        // document overwrites the committed write.
        [RavenTheory(RavenTestCategory.ClusterTransactions)]
        [RavenData(false, DatabaseMode = RavenDatabaseMode.All)]
        [RavenData(true, DatabaseMode = RavenDatabaseMode.All)]
        public async Task ClusterTransactionStore_WithAGuardReadBeforeTheDatabaseApplied_DoesNotOverwriteTheCommittedWrite(Options options, bool writtenClusterWide)
        {
            const string id = "users/1";
            using var store = GetDocumentStore(options);

            // the database that applies the cluster transactions of this document: the shard that owns it
            var database = options.DatabaseMode == RavenDatabaseMode.Sharded
                ? await Sharding.GetShardedDocumentDatabaseForBucketAsync(store.Database, await Sharding.GetBucketAsync(store, id))
                : await Databases.GetDocumentDatabaseInstanceFor(store);

            using (var session = store.OpenAsyncSession(new SessionOptions
                   {
                       TransactionMode = writtenClusterWide ? TransactionMode.ClusterWide : TransactionMode.SingleNode
                   }))
            {
                await session.StoreAsync(new User { Age = 7 }, id);
                await session.SaveChangesAsync();
            }

            // stop the database before it applies the next cluster transaction
            var reached = new ManualResetEventSlim();
            var release = new ManualResetEventSlim();
            var blocked = 0;
            database.ForTestingPurposesOnly().BeforeExecutingClusterTransactions = () =>
            {
                if (Interlocked.Exchange(ref blocked, 1) == 1)
                    return;

                reached.Set();
                release.Wait(TimeSpan.FromMinutes(1));
            };

            try
            {
                var otherWriter = Task.Run(async () =>
                {
                    using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });
                    (await session.LoadAsync<User>(id)).Age = 5;
                    await session.SaveChangesAsync();
                });

                // Raft committed the other writer's transaction (its guard is in the cluster state), the database did not apply it
                Assert.True(reached.Wait(TimeSpan.FromSeconds(30)), "the cluster transaction did not reach the database");

                using var clusterSession = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });
                var guard = await clusterSession.Advanced.ClusterTransaction.GetAtomicGuardAsync(id);

                User stale;
                using (var read = store.OpenAsyncSession())
                    stale = await read.LoadAsync<User>(id);
                Assert.Equal(7, stale.Age);

                release.Set();
                await otherWriter;

                stale.Age -= 1;
                clusterSession.Advanced.ClusterTransaction.Store(id, stale, guard ?? string.Empty);
                await Assert.ThrowsAsync<ClusterTransactionConcurrencyException>(() => clusterSession.SaveChangesAsync());
            }
            finally
            {
                release.Set();
                database.ForTestingPurposesOnly().BeforeExecutingClusterTransactions = null;
            }

            using (var session = store.OpenAsyncSession())
                Assert.Equal(5, (await session.LoadAsync<User>(id)).Age);
        }

        // Cluster-wide reads hide an atomic guard above the index the database applied. A guard changed outside a cluster transaction
        // must wake the database's cluster transaction loop, so the change does not wait for its timer (5 minutes by default).
        [RavenTheory(RavenTestCategory.ClusterTransactions | RavenTestCategory.CompareExchange)]
        [RavenData(DatabaseMode = RavenDatabaseMode.All)]
        public async Task GetAtomicGuard_AfterTheGuardChangedOutsideAClusterTransaction_ReturnsTheNewGuard(Options options)
        {
            const string id = "users/1";
            var guardKey = ClusterWideTransactionHelper.GetAtomicGuardKey(id);
            using var store = GetDocumentStore(options);

            using (var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
            {
                await session.StoreAsync(new User { Name = "Grisha" }, id);
                await session.SaveChangesAsync();
            }

            var guard = await store.Operations.SendAsync(new GetCompareExchangeValueOperation<AtomicGuard>(guardKey));
            guard.Value.Locked = true;
            var put = await store.Operations.SendAsync(new PutCompareExchangeValueOperation<AtomicGuard>(guardKey, guard.Value, guard.Index));
            Assert.True(put.Successful);

            // the guard's change vector carries the index of the put
            var expectedPrefix = $"{Constants.ChangeVector.TrxnTag}:{put.Index}-";

            string actual = null;
            var seen = await WaitForValueAsync(async () =>
            {
                using var session = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide });
                actual = await session.Advanced.ClusterTransaction.GetAtomicGuardAsync(id);
                return actual?.StartsWith(expectedPrefix, StringComparison.Ordinal) == true;
            }, true, timeout: 15_000, interval: 100);

            Assert.True(seen, $"expected an atomic guard starting with '{expectedPrefix}', got '{actual}'");
        }
    }
}
