using System;
using System.Collections.Generic;
using System.Linq;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Raven.Client.Documents.Operations.ETL;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Client.Documents.Operations.Replication;
using Raven.Server;
using Raven.Server.Config;
using Raven.Server.Documents.Replication.Incoming;
using Raven.Tests.Core.Utils.Entities;
using Tests.Infrastructure;
using Xunit;
using static Raven.Server.Web.System.DatabasesDebugHandler;

namespace SlowTests.Issues
{
    public class RavenDB_25623 : ReplicationTestBase
    {
        public RavenDB_25623(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Replication)]
        public async Task IdleHubMustAcceptSinkThatMissedDocuments()
        {
            var name = $"pull-replication {GetDatabaseName()}";

            using (var hubServer = GetNewServer(new ServerCreationOptions { CustomSettings = IdleSettings() }))
            using (var sinkServer = GetNewServer(new ServerCreationOptions { CustomSettings = FastRetrySettings() }))
            using (var hub = GetDocumentStore(new Options { Server = hubServer, ModifyDatabaseName = s => $"Hub_{s}", RunInMemory = false }))
            using (var sink = GetDocumentStore(new Options { Server = sinkServer, ModifyDatabaseName = s => $"Sink_{s}", RunInMemory = false }))
            {
                hubServer.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().SkipIncreasingLastWorkTimeBasedOnDatabaseSize = true;

                await hub.Maintenance.SendAsync(new PutPullReplicationAsHubOperation(name));
                var sinkTaskId = await DefineSinkAsync(sink, hub, name, PullReplicationMode.HubToSink);

                StoreUser(hub, "users/1");
                Assert.True(WaitForDocument(sink, "users/1", 15_000));

                var hubLoader = (await GetDatabase(hubServer, hub.Database)).ReplicationLoader;
                await sink.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(sinkTaskId, OngoingTaskType.PullReplicationAsSink, disable: true));
                Assert.True(await WaitUntilAsync(() => hubLoader.OutgoingHandlers.Any() == false, TimeSpan.FromSeconds(30)), "the session of the sink wasn't closed");
                StoreUser(hub, "users/2");

                // from here we don't touch the hub: only the sink can wake it up
                var idleDatabases = hubServer.ServerStore.IdleDatabases;
                Assert.True(await WaitUntilAsync(() => idleDatabases.ContainsKey(hub.Database), TimeSpan.FromSeconds(90)),
                    string.Join(Environment.NewLine, GetIdleStatistics(hubServer, hub.Database).Explanations));

                using (var session = sink.OpenSession())
                    Assert.Null(session.Load<User>("users/2"));

                await sink.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(sinkTaskId, OngoingTaskType.PullReplicationAsSink, disable: false));

                Assert.True(WaitForDocument(sink, "users/2", 30_000), "the idle hub didn't deliver the document that the sink has missed");
            }
        }

        [RavenFact(RavenTestCategory.Replication)]
        public async Task ReconnectionOfSinkMustSurviveWhileItsNodeIsNotResponsibleForTheTask()
        {
            var name = $"pull-replication {GetDatabaseName()}";

            using (var hubServer = GetNewServer(new ServerCreationOptions { RunInMemory = false }))
            using (var sinkServer = GetNewServer(new ServerCreationOptions { CustomSettings = FastRetrySettings() }))
            using (var hub = GetDocumentStore(new Options { Server = hubServer, ModifyDatabaseName = s => $"Hub_{s}", RunInMemory = false }))
            using (var sink = GetDocumentStore(new Options { Server = sinkServer, ModifyDatabaseName = s => $"Sink_{s}", RunInMemory = false }))
            {
                var hubTask = await hub.Maintenance.SendAsync(new PutPullReplicationAsHubOperation(name));
                await DefineSinkAsync(sink, hub, name, PullReplicationMode.HubToSink);

                StoreUser(hub, "users/1");
                Assert.True(WaitForDocument(sink, "users/1", 15_000));

                var loader = (await GetDatabase(sinkServer, sink.Database)).ReplicationLoader;

                await hub.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(hubTask.TaskId, OngoingTaskType.PullReplicationAsHub, disable: true));
                Assert.True(await WaitUntilAsync(() => loader.ReconnectQueue.Any(), TimeSpan.FromSeconds(30)), "the sink isn't retrying");

                // as it is during an election
                var ownerEvaluations = 0;
                var connectorStarts = 0;
                loader.ForTestingPurposesOnly().OnOutgoingReplicationStart = _ => Interlocked.Increment(ref connectorStarts);
                loader.ForTestingPurposesOnly().ShouldOwnExternalReplicationTask = _ =>
                {
                    Interlocked.Increment(ref ownerEvaluations);
                    return false;
                };

                try
                {
                    await hub.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(hubTask.TaskId, OngoingTaskType.PullReplicationAsHub, disable: false));
                    StoreUser(hub, "users/2");

                    Assert.True(await WaitUntilAsync(() => Volatile.Read(ref ownerEvaluations) >= 3, TimeSpan.FromSeconds(30)), "the retry of the sink wasn't evaluated");
                    // a retry that is being evaluated is out of the queue for a moment
                    Assert.True(await WaitUntilAsync(() => loader.ReconnectQueue.Any(), TimeSpan.FromSeconds(10)), "the retry of the sink was forgotten");
                    Assert.Equal(0, Volatile.Read(ref connectorStarts));
                    using (var session = sink.OpenSession())
                        Assert.Null(session.Load<User>("users/2"));
                }
                finally
                {
                    loader.ForTestingPurposesOnly().ShouldOwnExternalReplicationTask = null;
                }

                Assert.True(WaitForDocument(sink, "users/2", 30_000), "the sink didn't reconnect after its node became responsible for the task again");
                Assert.Equal(1, Volatile.Read(ref connectorStarts));
            }
        }

        [RavenFact(RavenTestCategory.Replication)]
        public async Task SinkThatCannotConnectToItsHubMustStayLoaded()
        {
            var name = $"pull-replication {GetDatabaseName()}";

            using (var hubServer = GetNewServer(new ServerCreationOptions { RunInMemory = false }))
            using (var sinkServer = GetNewServer(new ServerCreationOptions { CustomSettings = IdleSettings() }))
            using (var hub = GetDocumentStore(new Options { Server = hubServer, ModifyDatabaseName = s => $"Hub_{s}", RunInMemory = false }))
            using (var sink = GetDocumentStore(new Options { Server = sinkServer, ModifyDatabaseName = s => $"Sink_{s}", RunInMemory = false }))
            using (var control = GetDocumentStore(new Options { Server = sinkServer, ModifyDatabaseName = s => $"Control_{s}", RunInMemory = false }))
            {
                sinkServer.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().SkipIncreasingLastWorkTimeBasedOnDatabaseSize = true;

                var hubTask = await hub.Maintenance.SendAsync(new PutPullReplicationAsHubOperation(name));
                await DefineSinkAsync(sink, hub, name, PullReplicationMode.HubToSink);

                StoreUser(hub, "users/1");
                Assert.True(WaitForDocument(sink, "users/1", 15_000));
                StoreUser(control, "users/1");

                var loader = (await GetDatabase(sinkServer, sink.Database)).ReplicationLoader;
                var hubLoader = (await GetDatabase(hubServer, hub.Database)).ReplicationLoader;

                await hub.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(hubTask.TaskId, OngoingTaskType.PullReplicationAsHub, disable: true));
                Assert.True(await WaitUntilAsync(() => loader.IncomingHandlers.Any() == false && loader.ReconnectQueue.Any(), TimeSpan.FromSeconds(30)), "the sink isn't retrying");

                // from here we don't touch the databases of the sink server
                var idleDatabases = sinkServer.ServerStore.IdleDatabases;
                Assert.True(await WaitUntilAsync(() => idleDatabases.ContainsKey(control.Database), TimeSpan.FromSeconds(90)), "the control database didn't go idle");
                Assert.False(await WaitUntilAsync(() => idleDatabases.ContainsKey(sink.Database), TimeSpan.FromSeconds(20)), "the sink went idle");

                var statistics = GetIdleStatistics(sinkServer, sink.Database);
                Assert.True(1 == statistics.NumberOfPullReplicationSinkTasksPreventingUnload, string.Join(Environment.NewLine, statistics.Explanations));

                // as it is during a short election, before the node refreshes its tasks
                loader.ForTestingPurposesOnly().ShouldOwnExternalReplicationTask = _ => false;
                try
                {
                    Assert.False(await WaitUntilAsync(() => idleDatabases.ContainsKey(sink.Database), TimeSpan.FromSeconds(20)),
                        "the sink went idle while its node wasn't responsible for the task for a moment");
                }
                finally
                {
                    loader.ForTestingPurposesOnly().ShouldOwnExternalReplicationTask = null;
                }

                await hub.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(hubTask.TaskId, OngoingTaskType.PullReplicationAsHub, disable: false));
                StoreUser(hub, "users/2");

                Assert.True(await WaitUntilAsync(() => hubLoader.OutgoingHandlers.Any(), TimeSpan.FromSeconds(30)), "the sink didn't reconnect to the hub");
                Assert.True(WaitForDocument(sink, "users/2", 30_000));
            }
        }

        [RavenFact(RavenTestCategory.Replication | RavenTestCategory.Certificates)]
        public async Task SinkThatOnlyPushesAndItsHub()
        {
            var name = $"pull-replication {GetDatabaseName()}";

            var settings = IdleSettings();
            var certificates = Certificates.SetupServerAuthentication(customSettings: settings);
            var adminCertificate = certificates.ServerCertificateForCommunication.Value;
            var sinkCertificate = certificates.ClientCertificate1.Value;

            using (var server = GetNewServer(new ServerCreationOptions { CustomSettings = settings }))
            using (var hub = GetDocumentStore(SecuredOptions(server, adminCertificate, "Hub")))
            using (var sink = GetDocumentStore(SecuredOptions(server, adminCertificate, "Sink")))
            using (var control = GetDocumentStore(SecuredOptions(server, adminCertificate, "Control")))
            {
                server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().SkipIncreasingLastWorkTimeBasedOnDatabaseSize = true;

                var hubTask = await hub.Maintenance.SendAsync(new PutPullReplicationAsHubOperation(new PullReplicationDefinition(name)
                {
                    Mode = PullReplicationMode.SinkToHub
                }));
                await hub.Maintenance.SendAsync(new RegisterReplicationHubAccessOperation(name, new ReplicationHubAccess
                {
                    Name = name,
                    CertificateBase64 = Convert.ToBase64String(sinkCertificate.Export(X509ContentType.Cert))
                }));

                // a session that is registered, but wasn't verified and started yet, is not a reason to keep the hub loaded
                var hubLoader = (await GetDatabase(server, hub.Database)).ReplicationLoader;
                var countedBeforeStart = 0;
                hubLoader.IncomingReplicationAdded += _ => Interlocked.Add(ref countedBeforeStart, hubLoader.GetNumberOfLivePullReplicationHubSessions());

                var sinkTaskId = await DefineSinkAsync(sink, hub, name, PullReplicationMode.SinkToHub, sinkCertificate);

                StoreUser(sink, "users/1");
                Assert.True(WaitForDocument(hub, "users/1", 15_000));
                Assert.Equal(0, Volatile.Read(ref countedBeforeStart));
                StoreUser(control, "users/1");

                // from here we don't touch the databases
                var idleDatabases = server.ServerStore.IdleDatabases;
                Assert.True(await WaitUntilAsync(() => idleDatabases.ContainsKey(control.Database), TimeSpan.FromSeconds(90)), "the control database didn't go idle");
                Assert.False(await WaitUntilAsync(() => idleDatabases.ContainsKey(sink.Database) || idleDatabases.ContainsKey(hub.Database), TimeSpan.FromSeconds(20)),
                    "the sink or the hub went idle");

                var statistics = GetIdleStatistics(server, sink.Database);
                Assert.True(1 == statistics.NumberOfPullReplicationSinkTasksPreventingUnload, string.Join(Environment.NewLine, statistics.Explanations));
                statistics = GetIdleStatistics(server, hub.Database);
                Assert.True(1 == statistics.NumberOfLivePullReplicationHubSessions, string.Join(Environment.NewLine, statistics.Explanations));

                await sink.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(sinkTaskId, OngoingTaskType.PullReplicationAsSink, disable: true));
                Assert.True(await WaitUntilAsync(() => idleDatabases.ContainsKey(hub.Database), TimeSpan.FromSeconds(90)),
                    string.Join(Environment.NewLine, GetIdleStatistics(server, hub.Database).Explanations));

                StoreUser(sink, "users/2");
                await sink.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(sinkTaskId, OngoingTaskType.PullReplicationAsSink, disable: false));

                // we don't touch the hub until the sink has woken it up
                Assert.True(await WaitUntilAsync(() => idleDatabases.ContainsKey(hub.Database) == false, TimeSpan.FromSeconds(30)), "the sink didn't wake up the idle hub");
                Assert.True(WaitForDocument(hub, "users/2", 30_000));

                hubLoader = (await GetDatabase(server, hub.Database)).ReplicationLoader; // the hub was loaded again
                Assert.True(await WaitUntilAsync(() => hubLoader.IncomingHandlers.OfType<IncomingPullReplicationHandlerAsHub>().Any(), TimeSpan.FromSeconds(30)));

                await hub.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(hubTask.TaskId, OngoingTaskType.PullReplicationAsHub, disable: true));
                Assert.True(await WaitUntilAsync(() => hubLoader.IncomingHandlers.OfType<IncomingPullReplicationHandlerAsHub>().Any() == false, TimeSpan.FromSeconds(30)),
                    "the session of the sink is still running although the hub definition is disabled");
            }
        }

        [RavenFact(RavenTestCategory.Replication | RavenTestCategory.Certificates)]
        public async Task SinkThatConnectsWhileItsHubIsBeingDisabledMustNotReplicate()
        {
            var name = $"pull-replication {GetDatabaseName()}";

            var settings = FastRetrySettings();
            var certificates = Certificates.SetupServerAuthentication(customSettings: settings);
            var adminCertificate = certificates.ServerCertificateForCommunication.Value;
            var sinkCertificate = certificates.ClientCertificate1.Value;

            using (var server = GetNewServer(new ServerCreationOptions { CustomSettings = settings }))
            using (var hub = GetDocumentStore(SecuredOptions(server, adminCertificate, "Hub")))
            using (var sink = GetDocumentStore(SecuredOptions(server, adminCertificate, "Sink")))
            using (var connecting = new ManualResetEventSlim())
            using (var hubDisabled = new ManualResetEventSlim())
            {
                var hubTask = await hub.Maintenance.SendAsync(new PutPullReplicationAsHubOperation(new PullReplicationDefinition(name)
                {
                    Mode = PullReplicationMode.SinkToHub
                }));
                await hub.Maintenance.SendAsync(new RegisterReplicationHubAccessOperation(name, new ReplicationHubAccess
                {
                    Name = name,
                    CertificateBase64 = Convert.ToBase64String(sinkCertificate.Export(X509ContentType.Cert))
                }));

                // the session of the sink is held after the hub has admitted it and before it is registered
                var hubDatabase = await GetDatabase(server, hub.Database);
                var hubLoader = hubDatabase.ReplicationLoader;
                var heldUntilHubWasDisabled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                hubLoader.ForTestingPurposesOnly().WrapIncomingReplicationStream = stream =>
                {
                    connecting.Set();
                    heldUntilHubWasDisabled.TrySetResult(hubDisabled.Wait(TimeSpan.FromSeconds(30)));
                    return stream;
                };

                try
                {
                    await DefineSinkAsync(sink, hub, name, PullReplicationMode.SinkToHub, sinkCertificate);
                    Assert.True(connecting.Wait(TimeSpan.FromSeconds(30)), "the sink didn't connect");

                    // the cleanup of this change is over before the session is registered, so it cannot see the session
                    var disabled = await hub.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(hubTask.TaskId, OngoingTaskType.PullReplicationAsHub, disable: true));
                    await hubDatabase.RachisLogIndexNotifications.WaitForIndexNotification(disabled.RaftCommandIndex, TimeSpan.FromSeconds(15));
                }
                finally
                {
                    hubLoader.ForTestingPurposesOnly().WrapIncomingReplicationStream = null;
                    hubDisabled.Set();
                }

                Assert.True(await heldUntilHubWasDisabled.Task.WaitAsync(TimeSpan.FromSeconds(30)), "the session wasn't held until the hub was disabled");

                StoreUser(sink, "users/1");

                Assert.False(WaitForDocument(hub, "users/1", 10_000), "the hub accepts documents through a hub definition that is disabled");
                Assert.Empty(hubLoader.IncomingHandlers.OfType<IncomingPullReplicationHandlerAsHub>());
            }
        }

        private static Dictionary<string, string> FastRetrySettings() => new()
        {
            [RavenConfiguration.GetKey(x => x.Replication.RetryReplicateAfter)] = "1",
            [RavenConfiguration.GetKey(x => x.Replication.RetryMaxTimeout)] = "1",
            [RavenConfiguration.GetKey(x => x.Core.RunInMemory)] = "false"
        };

        private static Dictionary<string, string> IdleSettings()
        {
            var settings = FastRetrySettings();
            settings[RavenConfiguration.GetKey(x => x.Databases.MaxIdleTime)] = "10";
            settings[RavenConfiguration.GetKey(x => x.Databases.FrequencyToCheckForIdle)] = "3";
            return settings;
        }

        private static Options SecuredOptions(RavenServer server, X509Certificate2 certificate, string prefix) => new Options
        {
            Server = server,
            ModifyDatabaseName = s => $"{prefix}_{s}",
            RunInMemory = false,
            ClientCertificate = certificate,
            AdminCertificate = certificate
        };

        private static void StoreUser(DocumentStore store, string id)
        {
            using (var session = store.OpenSession())
            {
                session.Store(new User(), id);
                session.SaveChanges();
            }
        }

        private static async Task<long> DefineSinkAsync(DocumentStore sink, DocumentStore hub, string hubTaskName, PullReplicationMode mode, X509Certificate2 certificate = null)
        {
            var connectionStringName = $"ConnectionString-{hub.Database}";
            await sink.Maintenance.SendAsync(new PutConnectionStringOperation<RavenConnectionString>(new RavenConnectionString
            {
                Name = connectionStringName,
                Database = hub.Database,
                TopologyDiscoveryUrls = hub.Urls
            }));

            var result = await sink.Maintenance.SendAsync(new UpdatePullReplicationAsSinkOperation(new PullReplicationAsSink(hub.Database, connectionStringName, hubTaskName)
            {
                Mode = mode,
                CertificateWithPrivateKey = certificate == null ? null : Convert.ToBase64String(certificate.Export(X509ContentType.Pfx))
            }));

            return result.TaskId;
        }

        private static async Task<bool> WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (DateTime.UtcNow < deadline)
            {
                if (condition())
                    return true;

                await Task.Delay(500);
            }

            return condition();
        }

        // this doesn't touch the database, it only explains why it cannot be unloaded
        private static IdleDatabaseStatistics GetIdleStatistics(RavenServer server, string database)
        {
            var lastRecentlyUsed = server.ServerStore.DatabasesLandlord.LastRecentlyUsed.FirstOrDefault(x => x.Key.Value.Equals(database, StringComparison.OrdinalIgnoreCase));
            var statistics = new IdleDatabaseStatistics { Name = database };
            server.ServerStore.CanUnloadDatabase(lastRecentlyUsed.Key, lastRecentlyUsed.Value, statistics, out _);
            return statistics;
        }
    }
}
