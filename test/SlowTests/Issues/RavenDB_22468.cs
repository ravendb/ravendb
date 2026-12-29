using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Expiration;
using Raven.Server;
using Raven.Server.Config;
using Raven.Server.Documents;
using Raven.Server.Documents.Operations;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Raven.Tests.Core.Utils.Entities;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Issues
{
    public class RavenDB_22468 : RavenTestBase
    {
        public RavenDB_22468(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task DatabaseWokenUpForBackupShouldBeUnloadedAfterBackupWhenIdle()
        {
            using var server = GetServerWithFrequentIdleSweep();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var taskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);

            UnloadWithBackupWakeupDueNow(server, store.Database);
            await AssertBackupRanAsync(server, store.Database, taskId);

            await AssertUnloadedAsync(server, store.Database);
            Assert.True(server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().HasWakeupTimer(store.Database),
                "The database was unloaded without a wakeup timer for its next backup");
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task DatabaseWokenUpForBackupShouldStayLoadedIfAccessedDuringBackup()
        {
            using var server = GetServerWithFrequentIdleSweep();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var taskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);

            using var holdBackup = new ManualResetEvent(false);
            var getWokenUpDatabase = ConfigureBackupRunnerOfNextLoadedDatabase(server, testing => testing.HoldBackupFromFinishing = holdBackup);

            try
            {
                UnloadWithBackupWakeupDueNow(server, store.Database);
                await WaitForHeldBackupAsync(getWokenUpDatabase);

                using (var session = store.OpenAsyncSession())
                {
                    var user = await session.LoadAsync<User>("users/1");
                    Assert.NotNull(user);
                }
            }
            finally
            {
                holdBackup.Set();
            }

            await AssertBackupRanAsync(server, store.Database, taskId);

            await AssertStaysLoadedAsync(server, store.Database, getWokenUpDatabase(), "it was accessed during the backup");
            Assert.True(getWokenUpDatabase().HasActivitySinceWokenUpForBackup(), "The access during the backup wasn't recorded as an activity");
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task DatabaseLoadedByRequestShouldStayLoadedAfterBackup()
        {
            using var server = GetServerWithFrequentIdleSweep();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var taskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);

            var database = await server.ServerStore.DatabasesLandlord.TryGetOrCreateResourceStore(store.Database);
            Assert.False(database.IsWokenUpForBackup, "The database was loaded by a request, not woken up for a backup");

            await Backup.RunBackupAsync(server, taskId, store);

            await AssertStaysLoadedAsync(server, store.Database, database, "it was loaded by a request");
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task DatabaseWokenUpForBackupShouldStayLoadedIfOperationIsActiveAfterBackup()
        {
            using var server = GetServerWithFrequentIdleSweep();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var taskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);

            using var holdBackup = new ManualResetEvent(false);
            var getWokenUpDatabase = ConfigureBackupRunnerOfNextLoadedDatabase(server, testing => testing.HoldBackupFromFinishing = holdBackup);
            var completeOperation = new TaskCompletionSource<IOperationResult>(TaskCreationOptions.RunContinuationsAsynchronously);

            try
            {
                try
                {
                    UnloadWithBackupWakeupDueNow(server, store.Database);
                    var database = await WaitForHeldBackupAsync(getWokenUpDatabase);

                    // registered on the server side, so unlike a request it doesn't touch the activity markers
                    var token = new OperationCancelToken(database.DatabaseShutdown, CancellationToken.None);
                    _ = database.Operations.AddLocalOperation(database.Operations.GetNextOperationId(), OperationType.DumpRawIndexData, "RavenDB-22468 active operation",
                        detailedDescription: null, _ => completeOperation.Task, token: token);
                }
                finally
                {
                    holdBackup.Set();
                }

                await AssertBackupRanAsync(server, store.Database, taskId);

                await AssertStaysLoadedAsync(server, store.Database, getWokenUpDatabase(), "it had an active operation");
                Assert.False(getWokenUpDatabase().HasActivitySinceWokenUpForBackup(), "The operation should be the only reason the database stayed loaded");
            }
            finally
            {
                completeOperation.TrySetResult(null);
            }
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task DatabaseWokenUpForBackupShouldBeUnloadedOnlyAfterAllBackupsCompleted()
        {
            using var server = GetServerWithFrequentIdleSweep();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var firstTaskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);
            var secondTaskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "SecondBackupFolder"), name: "second"), store);

            UnloadWithBackupWakeupDueNow(server, store.Database);

            // unloading while one of the backups is still running would cancel it, so it would never complete
            await AssertBackupRanAsync(server, store.Database, firstTaskId);
            await AssertBackupRanAsync(server, store.Database, secondTaskId);

            await AssertUnloadedAsync(server, store.Database);
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task DatabaseWokenUpForBackupShouldBeUnloadedAfterFailedBackup()
        {
            using var server = GetServerWithFrequentIdleSweep();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var taskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);

            ConfigureBackupRunnerOfNextLoadedDatabase(server, testing => testing.SimulateFailedBackup = true);
            UnloadWithBackupWakeupDueNow(server, store.Database);

            // a failed backup still updates the last backup time, so the next one isn't due right away and the database can go back to sleep
            var backupFailed = await WaitForValueAsync(() =>
                server.ServerStore.DatabaseInfoCache.BackupStatusStorage.GetBackupStatus(store.Database, taskId)?.Error != null, true, timeout: 60_000);
            Assert.True(backupFailed, "The database wasn't woken up to run the backup");

            await AssertUnloadedAsync(server, store.Database);
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task RequestThatArrivedWhileWokenUpDatabaseWasLoadingShouldKeepItLoaded()
        {
            using var server = GetServerWithFrequentIdleSweep();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var taskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);

            DocumentDatabase wokenUpDatabase = null;
            using var loadStarted = new ManualResetEventSlim(false);
            using var releaseLoad = new ManualResetEventSlim(false);
            var landlordTesting = server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly();
            landlordTesting.OnBeforeDocumentDatabaseInitialization = database =>
            {
                landlordTesting.OnBeforeDocumentDatabaseInitialization = null;
                wokenUpDatabase = database;
                loadStarted.Set();
                releaseLoad.Wait(TimeSpan.FromMinutes(1));
            };

            try
            {
                UnloadWithBackupWakeupDueNow(server, store.Database);
                Assert.True(loadStarted.Wait(TimeSpan.FromMinutes(1)), "The wakeup timer didn't load the database for its backup");

                using var requestWaiting = new ManualResetEventSlim(false);
                landlordTesting.OnRequestWaitingForDatabaseToLoad = name =>
                {
                    if (name == store.Database)
                        requestWaiting.Set();
                };

                var load = Task.Run(async () =>
                {
                    using (var session = store.OpenAsyncSession())
                        return await session.LoadAsync<User>("users/1");
                });

                Assert.True(requestWaiting.Wait(TimeSpan.FromMinutes(1)), "The request didn't reach the database while it was loading");

                releaseLoad.Set();
                Assert.NotNull(await load);
            }
            finally
            {
                landlordTesting.OnRequestWaitingForDatabaseToLoad = null;
                releaseLoad.Set();
            }

            await AssertBackupRanAsync(server, store.Database, taskId);

            await AssertStaysLoadedAsync(server, store.Database, wokenUpDatabase, "a request reached it while it was loading");
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task DatabaseWokenUpForBackupShouldStayLoadedIfItsNextBackupComesBeforeItsMaxIdleTimeEnds()
        {
            using var server = GetServerWithFrequentIdleSweep();
            using var store = GetDocumentStore(new Options
            {
                Server = server,
                RunInMemory = false,
                ModifyDatabaseRecord = record => record.Settings[RavenConfiguration.GetKey(x => x.Databases.MaxIdleTime)] = "3600"
            });

            // hourly, about 30 minutes from now: far enough for the 5 minutes rule of the unload, but before the max idle time of an hour ends,
            // so the regular idle rules would keep the database loaded until that backup anyway
            var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"), fullBackupFrequency: $"{DateTime.Now.AddMinutes(30).Minute} * * * *");
            var taskId = await Backup.UpdateConfigAsync(server, config, store);

            var getWokenUpDatabase = ConfigureBackupRunnerOfNextLoadedDatabase(server, _ => { });
            UnloadWithBackupWakeupDueNow(server, store.Database);
            await AssertBackupRanAsync(server, store.Database, taskId);

            await AssertStaysLoadedAsync(server, store.Database, getWokenUpDatabase(), "its next backup comes before its max idle time ends");
        }

        [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.ExpirationRefresh)]
        public async Task DatabaseWokenUpForBackupShouldStayLoadedIfExpirationDeletedDocumentsDuringTheBackup()
        {
            using var server = GetServerWithFrequentIdleSweep();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var taskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);

            await store.Maintenance.SendAsync(new ConfigureExpirationOperation(new ExpirationConfiguration { Disabled = false, DeleteFrequencyInSec = 1 }));
            using (var session = store.OpenAsyncSession())
            {
                var user = new User { Name = "Expired" };
                await session.StoreAsync(user, "users/expired");
                // expires while the database is awake for the backup, after the activity snapshot of the wakeup
                session.Advanced.GetMetadataFor(user)[Constants.Documents.Metadata.Expires] = DateTime.UtcNow.AddSeconds(10);
                await session.SaveChangesAsync();
            }

            using var holdBackup = new ManualResetEvent(false);
            var getWokenUpDatabase = ConfigureBackupRunnerOfNextLoadedDatabase(server, testing => testing.HoldBackupFromFinishing = holdBackup);

            try
            {
                UnloadWithBackupWakeupDueNow(server, store.Database);
                var database = await WaitForHeldBackupAsync(getWokenUpDatabase);

                // checked on the server side, since a request would be an activity by itself
                var expired = await WaitForValueAsync(() =>
                {
                    using (database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
                    using (context.OpenReadTransaction())
                        return database.DocumentsStorage.Get(context, "users/expired") == null;
                }, true, timeout: 60_000);
                Assert.True(expired, "The expiration didn't delete the expired document while the database was awake for the backup");
            }
            finally
            {
                holdBackup.Set();
            }

            await AssertBackupRanAsync(server, store.Database, taskId);

            // like in the regular idle rules, the work of the automatic cleaners is an activity of the database
            await AssertStaysLoadedAsync(server, store.Database, getWokenUpDatabase(), "the expiration deleted documents while it was awake for the backup");
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task DatabaseWokenUpForBackupShouldStayLoadedUntilItsBackupStarts()
        {
            using var server = GetServerWithFrequentIdleSweep();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var taskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);

            using var backupStarting = new ManualResetEventSlim(false);
            using var releaseBackupStart = new ManualResetEventSlim(false);
            var getWokenUpDatabase = ConfigureBackupRunnerOfNextLoadedDatabase(server, testing => testing.BeforeStartingBackupTask = () =>
            {
                backupStarting.Set();
                releaseBackupStart.Wait(TimeSpan.FromMinutes(1));
            });

            try
            {
                UnloadWithBackupWakeupDueNow(server, store.Database);
                Assert.True(backupStarting.Wait(TimeSpan.FromMinutes(1)), "The database wasn't woken up to run the backup");

                // the database is awake, unused, and has no running backup, but the backup it was woken up for didn't run yet
                await AssertStaysLoadedAsync(server, store.Database, getWokenUpDatabase(), "the backup it was woken up for didn't start yet");
            }
            finally
            {
                releaseBackupStart.Set();
            }

            await AssertBackupRanAsync(server, store.Database, taskId);

            await AssertUnloadedAsync(server, store.Database);
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task DatabaseWokenUpForBackupShouldStayLoadedUntilItsBackupTasksAreRegistered()
        {
            using var server = GetServerWithFrequentIdleSweep();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var taskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);

            var landlordTesting = server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly();
            DocumentDatabase wokenUpDatabase = null;
            using var registrationReached = new ManualResetEventSlim(false);
            using var releaseRegistration = new ManualResetEventSlim(false);
            landlordTesting.OnBeforeDocumentDatabaseInitialization = database =>
            {
                landlordTesting.OnBeforeDocumentDatabaseInitialization = null;
                Volatile.Write(ref wokenUpDatabase, database);
            };
            landlordTesting.OnUpdateOnStateChange = database =>
            {
                if (ReferenceEquals(database, Volatile.Read(ref wokenUpDatabase)) == false)
                    return;

                landlordTesting.OnUpdateOnStateChange = null;
                registrationReached.Set();
                releaseRegistration.Wait(TimeSpan.FromMinutes(1));
            };

            var unloadStarted = false;
            try
            {
                UnloadWithBackupWakeupDueNow(server, store.Database);
                Assert.True(registrationReached.Wait(TimeSpan.FromMinutes(1)), "The wakeup load didn't start registering the backup tasks");

                // the backup runner of the woken up database has no tasks yet, so it has no next backup to wake it up for
                unloadStarted = await WaitForValueAsync(() =>
                    server.ServerStore.DatabasesLandlord.DatabasesCache.TryGetValue(store.Database, out var databaseTask) == false ||
                    databaseTask.IsCompletedSuccessfully == false ||
                    ReferenceEquals(databaseTask.Result, wokenUpDatabase) == false, true, timeout: 6_000);
            }
            finally
            {
                landlordTesting.OnUpdateOnStateChange = null;
                releaseRegistration.Set();
            }

            var backupRan = await WaitForValueAsync(() =>
                server.ServerStore.DatabaseInfoCache.BackupStatusStorage.GetBackupStatus(store.Database, taskId)?.LastFullBackup != null, true, timeout: 60_000);
            Assert.True(backupRan,
                $"The backup the database was woken up for never ran: the sweep unloaded it before its backup tasks were registered = {unloadStarted}, unloaded = {IsUnloaded(server, store.Database)}, wakeup timer exists = {landlordTesting.HasWakeupTimer(store.Database)}");
        }

        private RavenServer GetServerWithFrequentIdleSweep()
        {
            // the idle sweep is the one that puts a database woken up for a backup back to sleep, so it shouldn't take the default minute to run
            return GetNewServer(new ServerCreationOptions
            {
                CustomSettings = new Dictionary<string, string>
                {
                    [RavenConfiguration.GetKey(x => x.Databases.FrequencyToCheckForIdle)] = "2"
                }
            });
        }

        private async Task<long> StoreDocumentAndCreateBackupTaskAsync(RavenServer server, DocumentStore store)
        {
            using (var session = store.OpenAsyncSession())
            {
                await session.StoreAsync(new User { Name = "Liel" }, "users/1");
                await session.SaveChangesAsync();
            }

            // yearly full backup that never ran: the first backup is due right after the wakeup,
            // and the one after it is far enough to let the database be unloaded
            var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"));
            return await Backup.UpdateConfigAsync(server, config, store);
        }

        private static void UnloadWithBackupWakeupDueNow(RavenServer server, string databaseName)
        {
            // a wakeup scheduled 2 years ago makes the timer fire immediately, and the yearly backup that was missed since then runs right after the load
            var landlord = server.ServerStore.DatabasesLandlord;
            landlord.ForTestingPurposesOnly().SkipShouldContinueDisposeCheck = true;
            try
            {
                server.ServerStore.IdleDatabases[databaseName] = new Dictionary<string, long>();
                Assert.True(landlord.UnloadDirectly(databaseName, new IdleDatabaseActivity(IdleDatabaseActivityType.WakeUpDatabase, DateTime.UtcNow.AddYears(-2))),
                    $"Failed to unload database '{databaseName}'");
            }
            finally
            {
                landlord.ForTestingPurposesOnly().SkipShouldContinueDisposeCheck = false;
            }
        }

        private static Func<DocumentDatabase> ConfigureBackupRunnerOfNextLoadedDatabase(RavenServer server, Action<PeriodicBackupRunner.TestingStuff> configure)
        {
            // the backup tasks are registered, and their timers armed, by the first state change of the database, which runs asynchronously
            // after its initialization, so configuring the backup runner before that state change runs it before any backup can start
            DocumentDatabase loadedDatabase = null;
            var landlordTesting = server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly();
            landlordTesting.OnBeforeDocumentDatabaseInitialization = database =>
            {
                // only the next load is the wakeup, a later reload must not replace the captured instance
                landlordTesting.OnBeforeDocumentDatabaseInitialization = null;
                Volatile.Write(ref loadedDatabase, database);
            };
            landlordTesting.OnUpdateOnStateChange = database =>
            {
                if (ReferenceEquals(database, Volatile.Read(ref loadedDatabase)) == false)
                    return;

                landlordTesting.OnUpdateOnStateChange = null;
                configure(database.PeriodicBackupRunner.ForTestingPurposesOnly());
            };
            return () => Volatile.Read(ref loadedDatabase);
        }

        private async Task<DocumentDatabase> WaitForHeldBackupAsync(Func<DocumentDatabase> getWokenUpDatabase)
        {
            var backupRunning = await WaitForValueAsync(() => getWokenUpDatabase()?.PeriodicBackupRunner.HasRunningBackups() == true, true, timeout: 60_000);
            Assert.True(backupRunning, "The database wasn't woken up to run the backup");
            return getWokenUpDatabase();
        }

        private async Task AssertBackupRanAsync(RavenServer server, string databaseName, long taskId)
        {
            var backupRan = await WaitForValueAsync(() =>
                server.ServerStore.DatabaseInfoCache.BackupStatusStorage.GetBackupStatus(databaseName, taskId)?.LastFullBackup != null, true, timeout: 60_000);
            Assert.True(backupRan, $"The database wasn't woken up to run the backup of task '{taskId}'");
        }

        private async Task AssertUnloadedAsync(RavenServer server, string databaseName)
        {
            var unloaded = await WaitForValueAsync(() => IsUnloaded(server, databaseName), true, timeout: 30_000);
            Assert.True(unloaded, "The database that was woken up only for the backup wasn't unloaded after the backup");
        }

        private async Task AssertStaysLoadedAsync(RavenServer server, string databaseName, DocumentDatabase expectedDatabase, string reason)
        {
            var unloaded = await WaitForValueAsync(() => IsUnloaded(server, databaseName), true, timeout: 5_000);
            Assert.False(unloaded, $"The database was unloaded after the backup although {reason}");

            // a reload would also leave the database loaded, so make sure it's still the same instance
            Assert.True(server.ServerStore.DatabasesLandlord.DatabasesCache.TryGetValue(databaseName, out var databaseTask) &&
                        ReferenceEquals(await databaseTask, expectedDatabase),
                "The database was reloaded, so the scenario didn't happen on the expected instance");
        }

        private static bool IsUnloaded(RavenServer server, string databaseName) =>
            server.ServerStore.DatabasesLandlord.DatabasesCache.TryGetValue(databaseName, out _) == false &&
            server.ServerStore.IdleDatabases.ContainsKey(databaseName);
    }
}
